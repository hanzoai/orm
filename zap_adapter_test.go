package orm

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	ormdb "hanzo.ai/orm/db"
)

// kvStore is an in-memory KV stand-in that speaks Pure Native Binary PQ ZAP
// (0x82 OpRequest / 0x83 OpResponse over lux.network/zap + Strict Pure-PQ mTLS
// 1.3 ML-KEM-1024 + ML-DSA-65, NextProtos nil):
//
//	POST /set  {"key","value"}          -> 200
//	POST /get  {"key"}                  -> 200 + raw value bytes, or 404
//	POST /cmd  {"cmd":"DEL","args":[…]} -> 200
//
// Served over a real Pure-PQ mTLS 1.3 loopback TCP listener so the driver
// exercises the full binary ZAP codec, framing, and Pure-PQ TLS 1.3 handshake
// end to end.
type kvStore struct {
	mu   sync.Mutex
	data map[string]string
}

func (s *kvStore) handle(opID string, payload []byte) (uint32, []byte) {
	_, path, ok := strings.Cut(opID, " ")
	if !ok {
		path = opID
	}
	switch path {
	case "/set":
		var m struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if err := json.Unmarshal(payload, &m); err != nil {
			return http.StatusBadRequest, nil
		}
		s.mu.Lock()
		s.data[m.Key] = m.Value
		s.mu.Unlock()
		return http.StatusOK, nil
	case "/get":
		var m struct {
			Key string `json:"key"`
		}
		if err := json.Unmarshal(payload, &m); err != nil {
			return http.StatusBadRequest, nil
		}
		s.mu.Lock()
		v, found := s.data[m.Key]
		s.mu.Unlock()
		if !found {
			return http.StatusNotFound, nil
		}
		return http.StatusOK, []byte(v)
	case "/cmd":
		var m struct {
			Cmd  string   `json:"cmd"`
			Args []string `json:"args"`
		}
		if err := json.Unmarshal(payload, &m); err != nil {
			return http.StatusBadRequest, nil
		}
		if m.Cmd == "DEL" {
			s.mu.Lock()
			for _, k := range m.Args {
				delete(s.data, k)
			}
			s.mu.Unlock()
		}
		return http.StatusOK, nil
	default:
		return http.StatusNotFound, nil
	}
}

func genTestMLDSA65PKI(t *testing.T) (serverTLS, clientTLS *tls.Config) {
	t.Helper()
	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa.GenerateKey(CA): %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "orm-zap-pure-pq-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatalf("CreateCertificate(CA): %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("ParseCertificate(CA): %v", err)
	}
	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	signLeaf := func(serial int64, cn string, extUsage x509.ExtKeyUsage) tls.Certificate {
		leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			t.Fatalf("mldsa.GenerateKey(%s): %v", cn, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{extUsage},
			DNSNames:     []string{"localhost"},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, leafKey.Public(), caKey)
		if err != nil {
			t.Fatalf("CreateCertificate(%s): %v", cn, err)
		}
		leaf, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatalf("ParseCertificate(%s): %v", cn, err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leafKey, Leaf: leaf}
	}

	srvCfg, err := ormdb.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{signLeaf(2, "orm-zap-server", x509.ExtKeyUsageServerAuth)},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	if err != nil {
		t.Fatalf("PurePQTLSConfig(server): %v", err)
	}
	cliCfg, err := ormdb.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{signLeaf(3, "orm-zap-client", x509.ExtKeyUsageClientAuth)},
		RootCAs:      caPool,
		ServerName:   "localhost",
	})
	if err != nil {
		t.Fatalf("PurePQTLSConfig(client): %v", err)
	}
	return srvCfg, cliCfg
}

// startZapKVServer stands up the in-process Pure Native Binary PQ ZAP KV server
// on a loopback port and returns its zap+pq:// address and client mTLS config.
func startZapKVServer(t *testing.T) (string, *tls.Config) {
	t.Helper()
	srvTLS, cliTLS := genTestMLDSA65PKI(t)
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := tls.NewListener(rawLn, srvTLS)
	store := &kvStore{data: map[string]string{}}
	go func() {
		for {
			conn, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				if tc, ok := c.(*tls.Conn); ok {
					if err := tc.Handshake(); err != nil {
						return
					}
					st := tc.ConnectionState()
					if err := ormdb.VerifyPurePQTLSState(&st); err != nil {
						return
					}
				}
				br := bufio.NewReader(c)
				for {
					raw, rerr := ormdb.ReadNativeZAPFrame(br)
					if rerr != nil {
						return
					}
					opID, _, payload, derr := ormdb.DecodeNativeOpRequest(raw)
					if derr != nil {
						return
					}
					status, body := store.handle(opID, payload)
					respFrame := ormdb.EncodeNativeOpResponse(status, []ormdb.ZapHeaderPair{
						{Key: "Content-Type", Value: "application/json"},
					}, body)
					if werr := ormdb.WriteNativeZAPFrame(c, respFrame); werr != nil {
						return
					}
				}
			}(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return "zap+pq://" + rawLn.Addr().String(), cliTLS
}

// newTestZapKV opens an orm.DB over Pure Native Binary PQ ZAP against the
// in-process KV server. Mirrors newTestSQLite so the ZAP path is proven with
// the same entity and the same lifecycle as the SQLite path.
func newTestZapKV(t *testing.T) DB {
	t.Helper()
	addr, cliTLS := startZapKVServer(t)
	db, err := OpenKV(&ormdb.ZapConfig{Addr: addr, TLSConfig: cliTLS})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestZapAdapterCreate(t *testing.T) {
	db := newTestZapKV(t)

	user := New[intgUser](db)
	user.Name = "Alice"
	user.Email = "alice@example.com"
	user.Age = 30

	if err := user.Create(); err != nil {
		t.Fatal("Create failed:", err)
	}

	if user.Id() == "" {
		t.Error("expected non-empty ID after create")
	}
	if user.CreatedAt.IsZero() {
		t.Error("expected CreatedAt to be set")
	}
}

func TestZapAdapterGetById(t *testing.T) {
	db := newTestZapKV(t)

	user := New[intgUser](db)
	user.Name = "Bob"
	user.Email = "bob@example.com"
	user.Age = 25
	if err := user.Create(); err != nil {
		t.Fatal(err)
	}

	got, err := Get[intgUser](db, user.Id())
	if err != nil {
		t.Fatal("Get failed:", err)
	}
	if got.Name != "Bob" {
		t.Errorf("expected Bob, got %s", got.Name)
	}
	if got.Email != "bob@example.com" {
		t.Errorf("expected bob@example.com, got %s", got.Email)
	}
	if got.Age != 25 {
		t.Errorf("expected age 25, got %d", got.Age)
	}
}

func TestZapAdapterUpdate(t *testing.T) {
	db := newTestZapKV(t)

	user := New[intgUser](db)
	user.Name = "Charlie"
	user.Email = "charlie@example.com"
	user.Age = 35
	if err := user.Create(); err != nil {
		t.Fatal(err)
	}

	got, err := Get[intgUser](db, user.Id())
	if err != nil {
		t.Fatal(err)
	}
	got.Name = "Charlie Updated"
	got.Age = 36
	if err := got.Update(); err != nil {
		t.Fatal("Update failed:", err)
	}

	got2, err := Get[intgUser](db, user.Id())
	if err != nil {
		t.Fatal(err)
	}
	if got2.Name != "Charlie Updated" {
		t.Errorf("expected 'Charlie Updated', got %s", got2.Name)
	}
	if got2.Age != 36 {
		t.Errorf("expected age 36, got %d", got2.Age)
	}
}

func TestZapAdapterDelete(t *testing.T) {
	db := newTestZapKV(t)

	user := New[intgUser](db)
	user.Name = "Dave"
	user.Email = "dave@example.com"
	if err := user.Create(); err != nil {
		t.Fatal(err)
	}

	if err := user.Delete(); err != nil {
		t.Fatal("Delete failed:", err)
	}

	_, err := Get[intgUser](db, user.Id())
	if err != ErrNotFound {
		t.Errorf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestZapAdapterModelQuery(t *testing.T) {
	db := newTestZapKV(t)

	user := New[intgUser](db)
	user.Name = "QueryUser"
	user.Email = "query@example.com"
	user.Age = 30
	if err := user.Create(); err != nil {
		t.Fatal(err)
	}

	q := TypedQuery[intgUser](db)
	found, err := q.ById(user.Id())
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Error("expected to find entity by ID")
	}
}

func TestZapAdapterExists(t *testing.T) {
	db := newTestZapKV(t)

	user := New[intgUser](db)
	user.Name = "ExistsUser"
	user.Email = "exists@example.com"
	if err := user.Create(); err != nil {
		t.Fatal(err)
	}

	exists, err := user.Exists()
	if err != nil {
		t.Fatal(err)
	}
	if !exists {
		t.Error("expected entity to exist")
	}
}

func TestZapAdapterHooks(t *testing.T) {
	db := newTestZapKV(t)

	entity := New[intgHooked](db)
	entity.Name = "Hooked"
	if err := entity.Create(); err != nil {
		t.Fatal(err)
	}

	if !entity.BeforeHook {
		t.Error("expected BeforeCreate hook to fire")
	}
	if !entity.AfterHook {
		t.Error("expected AfterCreate hook to fire")
	}

	got, err := Get[intgHooked](db, entity.Id())
	if err != nil {
		t.Fatal(err)
	}
	if !got.BeforeHook {
		t.Error("expected BeforeHook=true in stored entity")
	}
}

// TestOpenZapGeneric proves the generic OpenZap entry point (not just the
// OpenKV convenience wrapper) opens a working orm.DB over Pure Native Binary PQ ZAP.
func TestOpenZapGeneric(t *testing.T) {
	addr, cliTLS := startZapKVServer(t)
	db, err := OpenZap(&ormdb.ZapConfig{
		Addr:      addr,
		Backend:   ormdb.ZapKV,
		TLSConfig: cliTLS,
	})
	if err != nil {
		t.Fatal("OpenZap failed:", err)
	}
	t.Cleanup(func() { db.Close() })

	user := New[intgUser](db)
	user.Name = "Zed"
	user.Email = "zed@example.com"
	user.Age = 40
	if err := user.Create(); err != nil {
		t.Fatal("Create failed:", err)
	}

	got, err := Get[intgUser](db, user.Id())
	if err != nil {
		t.Fatal("Get failed:", err)
	}
	if got.Name != "Zed" || got.Age != 40 {
		t.Errorf("round-trip mismatch: got %+v", got)
	}
}

// TestOpenZapRejectsLegacyZapHTTP proves legacy zap-http*:// schemes fail closed.
func TestOpenZapRejectsLegacyZapHTTP(t *testing.T) {
	for _, addr := range []string{
		"zap-http://127.0.0.1:9651",
		"zap-https://127.0.0.1:9651",
		"zap+http://sql.hanzo.svc:9651",
		"zap+https://sql.hanzo.svc:9651",
		"zaphttp://127.0.0.1:9651",
		"ZAP-HTTP://127.0.0.1:9651",
	} {
		_, err := OpenZap(&ormdb.ZapConfig{Addr: addr, Backend: ormdb.ZapSQL})
		if !errors.Is(err, ormdb.ErrZapHTTPForbidden) {
			t.Errorf("OpenZap(%q) err = %v, want ErrZapHTTPForbidden", addr, err)
		}
	}
}

// TestOpenZapRejectsP256AndALPN proves P-256 curves, classical P-256
// certificates, and non-empty ALPN fail closed.
func TestOpenZapRejectsP256AndALPN(t *testing.T) {
	if _, err := OpenZap(&ormdb.ZapConfig{
		Addr:    "zap+pq://127.0.0.1:9651",
		Backend: ormdb.ZapSQL,
		TLSConfig: &tls.Config{
			CurvePreferences: []tls.CurveID{tls.CurveP256},
		},
	}); !errors.Is(err, ormdb.ErrPurePQRequired) {
		t.Fatalf("P-256 CurvePreferences err = %v, want ErrPurePQRequired", err)
	}

	if _, err := OpenZap(&ormdb.ZapConfig{
		Addr:    "zap+pq://127.0.0.1:9651",
		Backend: ormdb.ZapSQL,
		TLSConfig: &tls.Config{
			NextProtos: []string{"h2"},
		},
	}); !errors.Is(err, ormdb.ErrPurePQRequired) {
		t.Fatalf("non-empty ALPN err = %v, want ErrPurePQRequired", err)
	}

	p256Key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "p256-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, p256Key.Public(), p256Key)
	if err != nil {
		t.Fatalf("CreateCertificate(P256): %v", err)
	}
	if _, err := OpenZap(&ormdb.ZapConfig{
		Addr:    "zap+pq://127.0.0.1:9651",
		Backend: ormdb.ZapSQL,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: p256Key}},
		},
	}); !errors.Is(err, ormdb.ErrPurePQRequired) {
		t.Fatalf("P-256 certificate err = %v, want ErrPurePQRequired", err)
	}
}
