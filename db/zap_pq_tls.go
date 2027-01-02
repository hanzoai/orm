// Copyright 2025-2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package db

import (
	"context"
	"crypto/mldsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var (
	// ErrZapHTTPForbidden is returned fail-closed when a legacy ZAP-HTTP/1.0
	// scheme (zap-http://, zap+http://, zaphttp://, etc.) is configured.
	ErrZapHTTPForbidden = errors.New("db: legacy ZAP-HTTP/1.0 scheme is forbidden; use Pure Native Binary PQ ZAP (zap://)")

	// ErrPurePQRequired is returned fail-closed when Pure-PQ mTLS 1.3 TLS
	// credentials are missing, partial, non-ML-DSA, or the config/peer violates
	// strict Pure-PQ TLS 1.3 (ML-KEM-1024 + FIPS 204 ML-DSA, NextProtos nil),
	// including any P-256 or classical curve.
	ErrPurePQRequired = errors.New("db: zap: pure post-quantum mTLS 1.3 (MLKEM1024 + ML-DSA, NextProtos nil) required")

	// ErrClusterLocalForbidden is returned fail-closed when a Kubernetes
	// *.svc.cluster.local address is configured instead of Hanzo ZT (.zt)
	// or ZAP over UDS (zap:///path/to.sock).
	ErrClusterLocalForbidden = errors.New("db: zap: *.svc.cluster.local addresses are forbidden; use zap://<service>.zt or zap:///path/to.sock")
)

// IsPQCert reports whether cert uses a pure post-quantum FIPS 204 ML-DSA
// public key and signature algorithm (ML-DSA-44, ML-DSA-65, or ML-DSA-87).
// Classical keys/signatures (ECDSA/P-256/P-384/P-521, RSA, Ed25519) return false.
func IsPQCert(cert *x509.Certificate) bool {
	if cert == nil {
		return false
	}
	if _, ok := cert.PublicKey.(*mldsa.PublicKey); !ok && cert.PublicKeyAlgorithm != x509.MLDSA {
		return false
	}
	switch cert.SignatureAlgorithm {
	case x509.MLDSA44, x509.MLDSA65, x509.MLDSA87:
		return true
	case x509.UnknownSignatureAlgorithm:
		return len(cert.Raw) == 0
	default:
		return false
	}
}

func zapCertPubAlgo(cert *x509.Certificate) x509.PublicKeyAlgorithm {
	if cert == nil {
		return x509.UnknownPublicKeyAlgorithm
	}
	return cert.PublicKeyAlgorithm
}

func zapCertSigAlgo(cert *x509.Certificate) x509.SignatureAlgorithm {
	if cert == nil {
		return x509.UnknownSignatureAlgorithm
	}
	return cert.SignatureAlgorithm
}

func verifyRawCertChainPQ(chain [][]byte, label string) error {
	if len(chain) == 0 {
		return fmt.Errorf("%w: empty %s chain", ErrPurePQRequired, label)
	}
	for i, der := range chain {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return fmt.Errorf("%w: parse %s[%d]: %v", ErrPurePQRequired, label, i, err)
		}
		if !IsPQCert(cert) {
			return fmt.Errorf("%w: %s[%d] uses %v/%v, want FIPS 204 ML-DSA",
				ErrPurePQRequired, label, i, cert.PublicKeyAlgorithm, cert.SignatureAlgorithm)
		}
	}
	return nil
}

func verifyPurePQTLSCert(cert *tls.Certificate) error {
	if cert == nil {
		return fmt.Errorf("%w: nil certificate", ErrPurePQRequired)
	}
	if len(cert.Certificate) > 0 {
		return verifyRawCertChainPQ(cert.Certificate, "certificate")
	}
	if cert.Leaf != nil {
		if !IsPQCert(cert.Leaf) {
			return fmt.Errorf("%w: leaf certificate uses %v/%v, want FIPS 204 ML-DSA",
				ErrPurePQRequired, cert.Leaf.PublicKeyAlgorithm, cert.Leaf.SignatureAlgorithm)
		}
		return nil
	}
	return fmt.Errorf("%w: empty certificate", ErrPurePQRequired)
}

func verifyPurePQCAPEM(pemBytes []byte, source string) error {
	found := 0
	for len(pemBytes) > 0 {
		var block *pem.Block
		block, pemBytes = pem.Decode(pemBytes)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return fmt.Errorf("%w: parse CA cert[%d] in %s: %v", ErrPurePQRequired, found, source, err)
		}
		if !IsPQCert(cert) {
			return fmt.Errorf("%w: CA cert[%d] in %s uses %v/%v, want FIPS 204 ML-DSA",
				ErrPurePQRequired, found, source, cert.PublicKeyAlgorithm, cert.SignatureAlgorithm)
		}
		found++
	}
	if found == 0 {
		return fmt.Errorf("%w: CA bundle %s contains no certificates", ErrPurePQRequired, source)
	}
	return nil
}

// VerifyPurePQTLSState verifies that st negotiated 100% pure post-quantum TLS 1.3:
//  1. TLS 1.3 only, no session resumption
//  2. CurveID == tls.MLKEM1024 (unconditional ban on P-256, classical, and hybrid KEMs)
//  3. NegotiatedProtocol == "" (no ALPN negotiation; NextProtos must be nil)
//  4. Peer, verified-chain, and local certificates are FIPS 204 ML-DSA
func VerifyPurePQTLSState(st *tls.ConnectionState) error {
	return verifyPurePQTLSState(st, true)
}

func verifyPurePQTLSState(st *tls.ConnectionState, requirePeerCert bool) error {
	if st == nil {
		return fmt.Errorf("%w: missing TLS connection state", ErrPurePQRequired)
	}
	if st.DidResume {
		return fmt.Errorf("%w: TLS session resumption forbidden", ErrPurePQRequired)
	}
	if st.Version != tls.VersionTLS13 {
		return fmt.Errorf("%w: negotiated TLS version 0x%04x, want TLS 1.3", ErrPurePQRequired, st.Version)
	}
	if st.CurveID != tls.MLKEM1024 {
		return fmt.Errorf("%w: negotiated curve %v forbidden, want MLKEM1024", ErrPurePQRequired, st.CurveID)
	}
	if st.NegotiatedProtocol != "" {
		return fmt.Errorf("%w: negotiated ALPN %q forbidden, want empty (NextProtos nil)", ErrPurePQRequired, st.NegotiatedProtocol)
	}
	if len(st.PeerCertificates) == 0 {
		if requirePeerCert {
			return fmt.Errorf("%w: missing peer ML-DSA certificate", ErrPurePQRequired)
		}
	} else {
		for i, cert := range st.PeerCertificates {
			if !IsPQCert(cert) {
				return fmt.Errorf("%w: peer certificate[%d] uses %v/%v, want FIPS 204 ML-DSA",
					ErrPurePQRequired, i, zapCertPubAlgo(cert), zapCertSigAlgo(cert))
			}
		}
	}
	for ci, chain := range st.VerifiedChains {
		for i, cert := range chain {
			if !IsPQCert(cert) {
				return fmt.Errorf("%w: verified chain[%d][%d] uses %v/%v, want FIPS 204 ML-DSA",
					ErrPurePQRequired, ci, i, zapCertPubAlgo(cert), zapCertSigAlgo(cert))
			}
		}
	}
	if len(st.LocalCertificate) > 0 {
		if err := verifyRawCertChainPQ(st.LocalCertificate, "local certificate"); err != nil {
			return err
		}
	}
	return nil
}

// PurePQTLSConfig validates and hardens base into a strict Pure-PQ TLS 1.3
// configuration (ML-KEM-1024 + FIPS 204 ML-DSA + NextProtos nil). Any classical
// or hybrid curve preference (including P-256), non-empty NextProtos ALPN,
// TLS < 1.3 max version, or non-ML-DSA certificate fails closed immediately.
func PurePQTLSConfig(base *tls.Config) (*tls.Config, error) {
	var c *tls.Config
	if base != nil {
		c = base.Clone()
	} else {
		c = &tls.Config{}
	}
	if c.MaxVersion != 0 && c.MaxVersion < tls.VersionTLS13 {
		return nil, fmt.Errorf("%w: MaxVersion 0x%04x below TLS 1.3", ErrPurePQRequired, c.MaxVersion)
	}
	for _, curve := range c.CurvePreferences {
		if curve != tls.MLKEM1024 {
			return nil, fmt.Errorf("%w: curve %v forbidden (P-256 and non-MLKEM1024 curves banned)", ErrPurePQRequired, curve)
		}
	}
	if len(c.NextProtos) > 0 {
		return nil, fmt.Errorf("%w: NextProtos %v forbidden (Pure Native Binary PQ ZAP requires NextProtos nil)", ErrPurePQRequired, c.NextProtos)
	}
	for i := range c.Certificates {
		if err := verifyPurePQTLSCert(&c.Certificates[i]); err != nil {
			return nil, err
		}
	}

	c.MinVersion = tls.VersionTLS13
	c.MaxVersion = tls.VersionTLS13
	c.CurvePreferences = []tls.CurveID{tls.MLKEM1024}
	c.NextProtos = nil
	c.SessionTicketsDisabled = true

	if prevGetCert := c.GetCertificate; prevGetCert != nil {
		c.GetCertificate = func(chi *tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, err := prevGetCert(chi)
			if err != nil || cert == nil {
				return cert, err
			}
			if err := verifyPurePQTLSCert(cert); err != nil {
				return nil, err
			}
			return cert, nil
		}
	}
	if prevGetClientCert := c.GetClientCertificate; prevGetClientCert != nil {
		c.GetClientCertificate = func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := prevGetClientCert(cri)
			if err != nil || cert == nil || (len(cert.Certificate) == 0 && cert.Leaf == nil) {
				return cert, err
			}
			if err := verifyPurePQTLSCert(cert); err != nil {
				return nil, err
			}
			return cert, nil
		}
	}

	clientAuth := c.ClientAuth
	prevVerify := c.VerifyConnection
	c.VerifyConnection = func(cs tls.ConnectionState) error {
		requirePeerCert := len(cs.PeerCertificates) > 0 ||
			clientAuth >= tls.RequireAnyClientCert ||
			(len(cs.LocalCertificate) == 0 && !cs.DidResume)
		if err := verifyPurePQTLSState(&cs, requirePeerCert); err != nil {
			return err
		}
		if prevVerify != nil {
			return prevVerify(cs)
		}
		return nil
	}

	if prevGetCfg := c.GetConfigForClient; prevGetCfg != nil {
		c.GetConfigForClient = func(chi *tls.ClientHelloInfo) (*tls.Config, error) {
			sub, err := prevGetCfg(chi)
			if err != nil || sub == nil {
				return sub, err
			}
			return PurePQTLSConfig(sub)
		}
	}
	return c, nil
}

func envORMZapPQ() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("HANZO_ORM_ZAP_PQ")))
	return v == "1" || v == "true" || v == "yes" || v == "on"
}

func firstNonEmptyEnv(names ...string) string {
	for _, name := range names {
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			return v
		}
	}
	return ""
}

// loadPurePQClientTLSFromEnv loads a fail-closed Pure-PQ mTLS 1.3 client config
// from HANZO_ZAP_TLS_CERT, HANZO_ZAP_TLS_KEY, and HANZO_ZAP_TLS_CA (with
// fallback to ZAP_TLS_* or ZAP_TLS_DIR when explicitly configured).
func loadPurePQClientTLSFromEnv(serverName string) (*tls.Config, error) {
	certPath := firstNonEmptyEnv("HANZO_ZAP_TLS_CERT", "ZAP_TLS_CERT")
	keyPath := firstNonEmptyEnv("HANZO_ZAP_TLS_KEY", "ZAP_TLS_KEY")
	caPath := firstNonEmptyEnv("HANZO_ZAP_TLS_CA", "ZAP_TLS_CA")
	if certPath == "" && keyPath == "" && caPath == "" {
		if dir := strings.TrimSpace(os.Getenv("ZAP_TLS_DIR")); dir != "" {
			certPath = filepath.Join(dir, "tls.crt")
			keyPath = filepath.Join(dir, "tls.key")
			caPath = filepath.Join(dir, "ca.crt")
		}
	}
	if certPath == "" || keyPath == "" || caPath == "" {
		return nil, fmt.Errorf("%w: HANZO_ZAP_TLS_CERT, HANZO_ZAP_TLS_KEY, and HANZO_ZAP_TLS_CA are required", ErrPurePQRequired)
	}
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("%w: load client keypair: %v", ErrPurePQRequired, err)
	}
	if err := verifyPurePQTLSCert(&pair); err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("%w: read CA %q: %v", ErrPurePQRequired, caPath, err)
	}
	if err := verifyPurePQCAPEM(caPEM, caPath); err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("%w: invalid CA PEM in %q", ErrPurePQRequired, caPath)
	}
	sni := strings.TrimSpace(serverName)
	if sni == "" {
		sni = firstNonEmptyEnv("HANZO_ZAP_TLS_SERVER_NAME", "ZAP_TLS_SERVER_NAME")
	}
	if sni == "" {
		sni = "hanzo-pq-zap.internal"
	}
	return PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{pair},
		RootCAs:      pool,
		ServerName:   sni,
	})
}

func serverNameFromAddr(addr string) string {
	s := strings.TrimSpace(addr)
	if idx := strings.Index(s, "://"); idx >= 0 {
		s = s[idx+3:]
	}
	if host, _, err := net.SplitHostPort(s); err == nil && host != "" {
		return host
	}
	return s
}

func isClusterLocalHost(raw string) bool {
	s := strings.TrimSpace(raw)
	if idx := strings.Index(s, "://"); idx >= 0 {
		s = s[idx+3:]
	}
	if i := strings.IndexAny(s, "/?#"); i >= 0 {
		s = s[:i]
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		s = host
	}
	host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(s), "."))
	return host == "svc.cluster.local" || strings.HasSuffix(host, ".svc.cluster.local")
}

func stripUnixQuery(sock string) string {
	if i := strings.IndexAny(sock, "?#"); i >= 0 {
		sock = sock[:i]
	}
	return strings.TrimSpace(sock)
}

// resolveZapEndpoint parses the backend address, rejects legacy ZAP-HTTP/1.0
// schemes and *.svc.cluster.local hosts fail-closed, detects unix sockets
// (unix://, zap+unix://, sql+unix://, zap:///path/to.sock, /path/to.sock), and
// resolves strict Pure-PQ mTLS 1.3 configuration when explicitly requested by
// scheme, cfg.TLSConfig, cfg.PurePQ, or HANZO_ORM_ZAP_PQ=true.
func resolveZapEndpoint(cfg *ZapConfig) (network, addr string, tlsCfg *tls.Config, err error) {
	addr = strings.TrimSpace(cfg.Addr)
	if addr == "" {
		return "", "", nil, errors.New("db: zap addr required")
	}
	explicitScheme := false
	lower := strings.ToLower(addr)
	switch {
	case strings.HasPrefix(lower, "zap-http://"),
		strings.HasPrefix(lower, "zap-https://"),
		strings.HasPrefix(lower, "zap+http://"),
		strings.HasPrefix(lower, "zap+https://"),
		strings.HasPrefix(lower, "zaphttp://"),
		strings.HasPrefix(lower, "zaphttps://"):
		return "", "", nil, fmt.Errorf("%w: %q", ErrZapHTTPForbidden, cfg.Addr)
	case strings.HasPrefix(lower, "unix://"):
		addr = stripUnixQuery(addr[len("unix://"):])
		if addr == "" {
			return "", "", nil, errors.New("db: zap unix socket path required")
		}
		if cfg.TLSConfig != nil {
			if _, err := PurePQTLSConfig(cfg.TLSConfig); err != nil {
				return "", "", nil, err
			}
		}
		return "unix", addr, nil, nil
	case strings.HasPrefix(lower, "zap+unix://"):
		addr = stripUnixQuery(addr[len("zap+unix://"):])
		if addr == "" {
			return "", "", nil, errors.New("db: zap unix socket path required")
		}
		if cfg.TLSConfig != nil {
			if _, err := PurePQTLSConfig(cfg.TLSConfig); err != nil {
				return "", "", nil, err
			}
		}
		return "unix", addr, nil, nil
	case strings.HasPrefix(lower, "sql+unix://"):
		addr = stripUnixQuery(addr[len("sql+unix://"):])
		if addr == "" {
			return "", "", nil, errors.New("db: zap unix socket path required")
		}
		if cfg.TLSConfig != nil {
			if _, err := PurePQTLSConfig(cfg.TLSConfig); err != nil {
				return "", "", nil, err
			}
		}
		return "unix", addr, nil, nil
	case strings.HasPrefix(lower, "sql+purepq+zt://"),
		strings.HasPrefix(lower, "sql+pq+zt://"),
		strings.HasPrefix(lower, "zap+native+pq+zt://"),
		strings.HasPrefix(lower, "zap+purepq+zt://"),
		strings.HasPrefix(lower, "zap+pq+zt://"):
		explicitScheme = true
	case strings.HasPrefix(lower, "sql+purepq://"):
		addr = addr[len("sql+purepq://"):]
		explicitScheme = true
	case strings.HasPrefix(lower, "sql+pq://"):
		addr = addr[len("sql+pq://"):]
		explicitScheme = true
	case strings.HasPrefix(lower, "sql+tls://"):
		addr = addr[len("sql+tls://"):]
		explicitScheme = true
	case strings.HasPrefix(lower, "zap+native+pq://"):
		addr = addr[len("zap+native+pq://"):]
		explicitScheme = true
	case strings.HasPrefix(lower, "zap+purepq://"):
		addr = addr[len("zap+purepq://"):]
		explicitScheme = true
	case strings.HasPrefix(lower, "zap+pq://"):
		addr = addr[len("zap+pq://"):]
		explicitScheme = true
	case strings.HasPrefix(lower, "zap+tls://"):
		addr = addr[len("zap+tls://"):]
		explicitScheme = true
	case strings.HasPrefix(lower, "sql://"):
		addr = addr[len("sql://"):]
	case strings.HasPrefix(lower, "zap://"):
		addr = addr[len("zap://"):]
	}

	addr = strings.TrimRight(addr, "/")
	if addr == "" {
		return "", "", nil, errors.New("db: zap addr required")
	}
	if strings.HasPrefix(addr, "/") || strings.HasPrefix(addr, "./") || strings.HasPrefix(addr, "@") {
		addr = stripUnixQuery(addr)
		if addr == "" {
			return "", "", nil, errors.New("db: zap unix socket path required")
		}
		if cfg.TLSConfig != nil {
			if _, err := PurePQTLSConfig(cfg.TLSConfig); err != nil {
				return "", "", nil, err
			}
		}
		return "unix", addr, nil, nil
	}
	if isClusterLocalHost(addr) {
		return "", "", nil, fmt.Errorf("%w: %q", ErrClusterLocalForbidden, cfg.Addr)
	}

	if cfg.TLSConfig != nil {
		hardened, err := PurePQTLSConfig(cfg.TLSConfig)
		if err != nil {
			return "", "", nil, err
		}
		if hardened.ServerName == "" && !hardened.InsecureSkipVerify {
			if sni := strings.TrimSpace(cfg.ServerName); sni != "" {
				hardened.ServerName = sni
			} else {
				hardened.ServerName = serverNameFromAddr(addr)
			}
		}
		return "tcp", addr, hardened, nil
	}

	if !explicitScheme && !cfg.PurePQ && !envORMZapPQ() {
		return "tcp", addr, nil, nil
	}
	tlsCfg, err = loadPurePQClientTLSFromEnv(cfg.ServerName)
	if err != nil {
		return "", "", nil, err
	}
	return "tcp", addr, tlsCfg, nil
}

// resolveZapTLSConfig enforces fail-closed Pure-PQ mTLS 1.3 (TLS 1.3 +
// MLKEM1024 + FIPS 204 ML-DSA + NextProtos nil) when explicitly requested by
// scheme (sql+pq://, sql+purepq://, sql+tls://, zap+native+pq://, zap+pq://,
// zap+purepq://, zap+tls://, and their +zt variants), cfg.TLSConfig,
// cfg.PurePQ, or HANZO_ORM_ZAP_PQ=true. Plain sql:// / zap:// / zt:// addresses
// do not blindly layer an inner TLS handshake solely because HANZO_ZAP_TLS_* is
// set in the process environment for other services (e.g. s3, egress, cloud);
// zt:// / *.zt already encrypts the transport inside hanzozt, and
// sql+pq://*.zt layers Pure-PQ mTLS on top.
func resolveZapTLSConfig(cfg *ZapConfig) (addr string, tlsCfg *tls.Config, err error) {
	_, addr, tlsCfg, err = resolveZapEndpoint(cfg)
	return addr, tlsCfg, err
}

func newZAPTLSDialContext(tlsCfg *tls.Config) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		d := tls.Dialer{
			NetDialer: &net.Dialer{Timeout: 10 * time.Second},
			Config:    tlsCfg,
		}
		conn, err := d.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		tc := conn.(*tls.Conn)
		st := tc.ConnectionState()
		if err := VerifyPurePQTLSState(&st); err != nil {
			_ = tc.Close()
			return nil, err
		}
		return tc, nil
	}
}
