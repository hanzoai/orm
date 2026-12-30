package db

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	zaplib "lux.network/zap"
)

// hanzo/sql runs these statements itself, so they have to be PostgreSQL. The
// statement that came before was SQLite — json_extract — and PostgreSQL has no
// such function, so every filtered or ordered listing came back an error and
// nothing here said which word was wrong.
//
// The fields are named as the document spells them, which is the only name
// that is certainly right: a Go field name is lowercased at the first letter,
// and `CampaignID` lowercases to `campaignID` while the tag on it reads
// `campaignId`.
func TestZapQueryIsPostgres(t *testing.T) {
	q := &zapQuery{
		kind:  "creative",
		db:    &ZapDB{cfg: ZapConfig{Collection: "_entities"}},
		order: "-createdAt",
		filters: []zapFilter{
			{field: "campaignId", op: "=", value: "c1"},
			{field: "active", op: "=", value: true},
			{field: "price", op: ">", value: 1.5},
		},
	}
	sql, args := q.buildSQL(zapRows)

	if strings.Contains(sql, "json_extract") {
		t.Fatalf("SQLite reached hanzo/sql: %s", sql)
	}
	for _, want := range []string{
		"WHERE kind = 'creative' AND deleted = false",
		"data->>'campaignId' = $1",
		"data->>'active' = $2",
		"(data->>'price')::double precision > $3::double precision",
		"ORDER BY data->>'createdAt' DESC",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("want %q in\n%s", want, sql)
		}
	}
	if len(args) != 3 || args[0] != "c1" {
		t.Fatalf("arguments do not line up with the placeholders: %v", args)
	}
}

// A field inside another field is a path, and PostgreSQL spells a path with
// braces.
func TestZapQueryReadsANestedField(t *testing.T) {
	q := &zapQuery{
		kind:    "campaign",
		db:      &ZapDB{cfg: ZapConfig{Collection: "_entities"}},
		filters: []zapFilter{{field: "account.transactionHash", op: "=", value: "0x1"}},
	}
	sql, _ := q.buildSQL(zapRows)
	if !strings.Contains(sql, "data#>>'{account,transactionHash}' = $1") {
		t.Fatalf("nested field is not a PostgreSQL path: %s", sql)
	}
}

// A quote in a field name would end the string literal and run what follows.
// The name is filtered rather than escaped, so what is left is a field no
// document has.
func TestZapQueryFieldNameCannotCarrySQL(t *testing.T) {
	if got := jsonField("x' UNION SELECT name FROM pg_class --"); strings.ContainsAny(got, "'-") != strings.Contains(got, "data->>'") {
		t.Fatalf("a field name reached the statement: %s", got)
	}
	if got := jsonField("x' UNION SELECT name FROM pg_class --"); !strings.HasPrefix(got, "data->>'x") || strings.Count(got, "'") != 2 {
		t.Fatalf("a field name reached the statement: %s", got)
	}
}

// The kind is a literal and leads the WHERE clause in the very words an index's
// predicate uses, so PostgreSQL can use the partial index of a filtered field.
func TestZapIndexPredicateIsTheQuerysKindClause(t *testing.T) {
	q := &zapQuery{
		kind:    "users",
		db:      &ZapDB{cfg: ZapConfig{Collection: "_entities"}},
		filters: []zapFilter{{field: "email", op: "=", value: "a@b.c"}},
	}
	sql, _ := q.buildSQL(zapRows)
	ddl := pgIndexDDL("_entities", "users", "email")
	if !strings.Contains(ddl, "((data->>'email'))") || !strings.Contains(ddl, "WHERE "+pgKindClause("users")) {
		t.Fatalf("index does not index the filtered expression under the kind's clause: %s", ddl)
	}
	if !strings.Contains(sql, "WHERE "+pgKindClause("users")+" AND data->>'email' = $1") {
		t.Fatalf("statement does not state the index's predicate: %s", sql)
	}
	if got := pgKindClause("o'k"); got != "kind = 'o''k' AND deleted = false" {
		t.Fatalf("a quote in a kind is not escaped: %s", got)
	}
}

// A long kind and field keep a name PostgreSQL will not truncate, two long names
// that share a prefix stay distinct, and a second collection names its own.
func TestZapIndexNameFitsAndStaysDistinct(t *testing.T) {
	long := strings.Repeat("k", 60)
	a, b := pgIndexName("_entities", long, "fieldA"), pgIndexName("_entities", long, "fieldB")
	if len(a) > 63 || len(b) > 63 || a == b {
		t.Fatalf("names %q (%d) and %q (%d)", a, len(a), b, len(b))
	}
	if got := pgIndexName("_entities", "users", "email"); got != "idx_users_email" {
		t.Fatalf("a short name is not kept as is: %s", got)
	}
	if got := pgIndexName("tenant_a", "users", "email"); got == "idx_users_email" {
		t.Fatalf("a second collection reuses the default collection's index name: %s", got)
	}
}

// A closed store is a fault, never an empty answer: a Get after Close must not
// read as "no such entity".
func TestZapClosedIsAFault(t *testing.T) {
	z, err := NewZapDB(&ZapConfig{Addr: "127.0.0.1:1", Backend: ZapSQL})
	if err != nil {
		t.Fatal(err)
	}
	_ = z.Close()
	var dst map[string]any
	err = z.Get(context.Background(), z.NewKey("k", "id", 0, nil), &dst)
	if err == nil || errors.Is(err, ErrNoSuchEntity) {
		t.Fatalf("get after close: %v, want a fault", err)
	}
}

// A transaction whose connection is lost before /commit wrote nothing, so it is
// retried; a loss during /commit may have committed, so it is not.
func TestZapLostTransactionConnection(t *testing.T) {
	tr := newZapTransportWithDialer("tcp", "127.0.0.1:1", dialer(nil), time.Second, true)
	tx := &ZapDB{transport: tr, cfg: ZapConfig{Addr: "127.0.0.1:1", Backend: ZapSQL, QueryTimeout: time.Second}, inTx: true}
	_, _, err := tx.call(context.Background(), "/query", []byte("{}"))
	if !errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("lost before commit: %v, want a retryable failure", err)
	}
	_, _, err = tx.call(context.Background(), "/commit", []byte("{}"))
	if err == nil || errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("lost during commit: %v, want a plain error", err)
	}
}

// Of two indexed equalities the last drives; the other is written so that no
// index can serve it, which is what keeps PostgreSQL off the org-wide owner
// index when an email names one user.
func TestZapLastIndexedEqualityDrives(t *testing.T) {
	z := &ZapDB{cfg: ZapConfig{Collection: "_entities"}, indexed: new(sync.Map)}
	z.indexed.Store("users\x00owner", true)
	z.indexed.Store("users\x00email", true)
	q := &zapQuery{kind: "users", db: z, filters: []zapFilter{
		{field: "owner", op: "=", value: "hanzo"},
		{field: "email", op: "=", value: "a@b.c"},
		{field: "note", op: "=", value: "x"},
	}}
	sql, args := q.buildSQL(zapRows)
	for _, want := range []string{
		"(data->>'owner' || '') = $1",
		"AND data->>'email' = $2",
		"AND data->>'note' = $3",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("want %q in\n%s", want, sql)
		}
	}
	if len(args) != 3 {
		t.Fatalf("args %v", args)
	}
}

// TestZapRejectsLegacyZapHTTPSchemes proves legacy ZAP-HTTP/1.0 schemes fail closed.
func TestZapRejectsLegacyZapHTTPSchemes(t *testing.T) {
	for _, addr := range []string{
		"zap-http://sql.hanzo.svc:9651",
		"zap-https://sql.hanzo.svc:9651",
		"zap+http://127.0.0.1:9651",
		"zap+https://127.0.0.1:9651",
		"zaphttp://127.0.0.1:9651",
		"zaphttps://127.0.0.1:9651",
	} {
		_, err := NewZapDB(&ZapConfig{Addr: addr, Backend: ZapSQL})
		if !errors.Is(err, ErrZapHTTPForbidden) {
			t.Errorf("NewZapDB(%q) err = %v, want ErrZapHTTPForbidden", addr, err)
		}
	}
}

// TestZapPurePQTLSUnconditionalP256Ban verifies unconditional rejection of P-256,
// classical/hybrid curves, classical certificates, TLS < 1.3, and legacy ALPN.
func TestZapPurePQTLSUnconditionalP256Ban(t *testing.T) {
	for _, curve := range []tls.CurveID{
		tls.CurveP256,
		tls.CurveP384,
		tls.CurveP521,
		tls.X25519,
		tls.X25519MLKEM768,
		tls.SecP256r1MLKEM768,
		tls.SecP384r1MLKEM1024,
	} {
		if _, err := PurePQTLSConfig(&tls.Config{CurvePreferences: []tls.CurveID{curve}}); !errors.Is(err, ErrPurePQRequired) {
			t.Errorf("PurePQTLSConfig(curve=%v) err = %v, want ErrPurePQRequired", curve, err)
		}
	}

	if _, err := PurePQTLSConfig(&tls.Config{NextProtos: []string{"h2"}}); !errors.Is(err, ErrPurePQRequired) {
		t.Fatalf("PurePQTLSConfig(non-empty NextProtos) err = %v, want ErrPurePQRequired", err)
	}

	if _, err := PurePQTLSConfig(&tls.Config{MaxVersion: tls.VersionTLS12}); !errors.Is(err, ErrPurePQRequired) {
		t.Fatalf("PurePQTLSConfig(TLS 1.2) err = %v, want ErrPurePQRequired", err)
	}

	p256Key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	p256Tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "p256"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	p256DER, err := x509.CreateCertificate(rand.Reader, p256Tmpl, p256Tmpl, p256Key.Public(), p256Key)
	if err != nil {
		t.Fatalf("CreateCertificate(P256): %v", err)
	}
	p256Cert, err := x509.ParseCertificate(p256DER)
	if err != nil {
		t.Fatalf("ParseCertificate(P256): %v", err)
	}
	if IsPQCert(p256Cert) {
		t.Fatal("IsPQCert returned true for ECDSA P-256 cert")
	}

	mlKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa.GenerateKey: %v", err)
	}
	mlTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "mldsa65"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	mlDER, err := x509.CreateCertificate(rand.Reader, mlTmpl, mlTmpl, mlKey.Public(), mlKey)
	if err != nil {
		t.Fatalf("CreateCertificate(MLDSA65): %v", err)
	}
	mlCert, err := x509.ParseCertificate(mlDER)
	if err != nil {
		t.Fatalf("ParseCertificate(MLDSA65): %v", err)
	}
	if !IsPQCert(mlCert) {
		t.Fatal("IsPQCert returned false for ML-DSA-65 cert")
	}

	if err := VerifyPurePQTLSState(&tls.ConnectionState{
		Version:          tls.VersionTLS13,
		CurveID:          tls.CurveP256,
		PeerCertificates: []*x509.Certificate{mlCert},
	}); !errors.Is(err, ErrPurePQRequired) {
		t.Fatalf("VerifyPurePQTLSState(CurveP256) err = %v, want ErrPurePQRequired", err)
	}

	if err := VerifyPurePQTLSState(&tls.ConnectionState{
		Version:            tls.VersionTLS13,
		CurveID:            tls.MLKEM1024,
		NegotiatedProtocol: "h2",
		PeerCertificates:   []*x509.Certificate{mlCert},
	}); !errors.Is(err, ErrPurePQRequired) {
		t.Fatalf("VerifyPurePQTLSState(non-empty ALPN) err = %v, want ErrPurePQRequired", err)
	}

	if err := VerifyPurePQTLSState(&tls.ConnectionState{
		Version:          tls.VersionTLS13,
		CurveID:          tls.MLKEM1024,
		PeerCertificates: []*x509.Certificate{p256Cert},
	}); !errors.Is(err, ErrPurePQRequired) {
		t.Fatalf("VerifyPurePQTLSState(P256 peer cert) err = %v, want ErrPurePQRequired", err)
	}

	if err := VerifyPurePQTLSState(&tls.ConnectionState{
		Version:          tls.VersionTLS13,
		CurveID:          tls.MLKEM1024,
		PeerCertificates: []*x509.Certificate{mlCert},
	}); err != nil {
		t.Fatalf("VerifyPurePQTLSState(MLKEM1024 + MLDSA65 + NextProtos nil) = %v, want nil", err)
	}
}

// TestZapNativeWireCodec0x82_0x83_0x84 verifies exact 0x82/0x83/0x84 binary ZAP framing.
func TestZapNativeWireCodec0x82_0x83_0x84(t *testing.T) {
	reqRaw := EncodeNativeOpRequest("POST /query", []ZapHeaderPair{
		{Key: "Host", Value: "sql.hanzo.svc:9651"},
		{Key: "Content-Type", Value: "application/json"},
	}, []byte(`{"sql":"SELECT 1"}`))
	reqMsg, err := zaplib.Parse(reqRaw)
	if err != nil {
		t.Fatalf("Parse(OpRequest): %v", err)
	}
	if got := reqMsg.Flags() >> 8; got != ZapMsgOpRequest {
		t.Fatalf("OpRequest opcode = 0x%02x, want 0x%02x", got, ZapMsgOpRequest)
	}
	opID, hdrs, payload, err := DecodeNativeOpRequest(reqRaw)
	if err != nil {
		t.Fatalf("DecodeNativeOpRequest: %v", err)
	}
	if opID != "POST /query" || len(hdrs) != 2 || string(payload) != `{"sql":"SELECT 1"}` {
		t.Fatalf("decoded OpRequest = (%q, %+v, %q)", opID, hdrs, payload)
	}

	respRaw := EncodeNativeOpResponseWithFlags(http.StatusOK, ZapEdgeFlagStreaming, []ZapHeaderPair{
		{Key: "Content-Type", Value: "application/json"},
	}, []byte(`[{"id":"1"}]`))
	respMsg, err := zaplib.Parse(respRaw)
	if err != nil {
		t.Fatalf("Parse(OpResponse): %v", err)
	}
	if got := respMsg.Flags() >> 8; got != ZapMsgOpResponse {
		t.Fatalf("OpResponse opcode = 0x%02x, want 0x%02x", got, ZapMsgOpResponse)
	}
	status, flags, rhdrs, rpayload, err := DecodeNativeOpResponse(respRaw)
	if err != nil {
		t.Fatalf("DecodeNativeOpResponse: %v", err)
	}
	if status != http.StatusOK || flags != ZapEdgeFlagStreaming || len(rhdrs) != 1 || string(rpayload) != `[{"id":"1"}]` {
		t.Fatalf("decoded OpResponse = (%d, %d, %+v, %q)", status, flags, rhdrs, rpayload)
	}

	sfRaw := EncodeNativeStreamFrame(7, ZapStreamFlagEnd, "stream-1", []byte("chunk"))
	sfMsg, err := zaplib.Parse(sfRaw)
	if err != nil {
		t.Fatalf("Parse(StreamFrame): %v", err)
	}
	if got := sfMsg.Flags() >> 8; got != ZapMsgStreamFrame {
		t.Fatalf("StreamFrame opcode = 0x%02x, want 0x%02x", got, ZapMsgStreamFrame)
	}
	sflags, sdata, err := DecodeNativeStreamFrame(sfRaw)
	if err != nil {
		t.Fatalf("DecodeNativeStreamFrame: %v", err)
	}
	if sflags != ZapStreamFlagEnd || string(sdata) != "chunk" {
		t.Fatalf("decoded StreamFrame = (%d, %q)", sflags, sdata)
	}
}
