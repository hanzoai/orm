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
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
)

var (
	// ErrPurePQRequired is returned fail-closed when Pure-PQ mTLS 1.3 TLS
	// credentials are missing, partial, non-ML-DSA, or the peer fails MLKEM1024 /
	// FIPS 204 ML-DSA verification.
	ErrPurePQRequired = errors.New("db: zap: pure post-quantum mTLS 1.3 (MLKEM1024 + ML-DSA) required")
)

func isMLDSACert(c *x509.Certificate) bool {
	if c == nil {
		return false
	}
	if _, ok := c.PublicKey.(*mldsa.PublicKey); !ok {
		return false
	}
	return c.SignatureAlgorithm == x509.MLDSA65 || c.SignatureAlgorithm == x509.MLDSA87 || c.SignatureAlgorithm == x509.MLDSA44
}

func verifyPurePQPeer(st tls.ConnectionState) error {
	if st.DidResume || st.Version != tls.VersionTLS13 || st.CurveID != tls.MLKEM1024 {
		return fmt.Errorf("%w: negotiated version=0x%04x curve=%v resumed=%v", ErrPurePQRequired, st.Version, st.CurveID, st.DidResume)
	}
	if len(st.VerifiedChains) == 0 || len(st.PeerCertificates) == 0 {
		return fmt.Errorf("%w: missing verified peer certificate chain", ErrPurePQRequired)
	}
	for _, chain := range st.VerifiedChains {
		for i, c := range chain {
			if !isMLDSACert(c) {
				return fmt.Errorf("%w: peer certificate[%d] uses %v/%v, want FIPS 204 ML-DSA", ErrPurePQRequired, i, c.PublicKeyAlgorithm, c.SignatureAlgorithm)
			}
		}
	}
	return nil
}

func envORMZapPQ() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("HANZO_ORM_ZAP_PQ")))
	return v == "1" || v == "true" || v == "yes" || v == "on"
}

// loadPurePQClientTLSFromEnv loads a fail-closed Pure-PQ mTLS 1.3 client config
// from HANZO_ZAP_TLS_CERT, HANZO_ZAP_TLS_KEY, and HANZO_ZAP_TLS_CA.
func loadPurePQClientTLSFromEnv(serverName string) (*tls.Config, error) {
	certPath := strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_CERT"))
	keyPath := strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_KEY"))
	caPath := strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_CA"))
	if certPath == "" || keyPath == "" || caPath == "" {
		return nil, fmt.Errorf("%w: HANZO_ZAP_TLS_CERT, HANZO_ZAP_TLS_KEY, and HANZO_ZAP_TLS_CA are required", ErrPurePQRequired)
	}
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("%w: load client keypair: %v", ErrPurePQRequired, err)
	}
	for i, der := range pair.Certificate {
		parsed, err := x509.ParseCertificate(der)
		if err != nil || !isMLDSACert(parsed) {
			return nil, fmt.Errorf("%w: client certificate[%d] must be FIPS 204 ML-DSA", ErrPurePQRequired, i)
		}
	}
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("%w: read CA %q: %v", ErrPurePQRequired, caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("%w: invalid CA PEM in %q", ErrPurePQRequired, caPath)
	}
	sni := strings.TrimSpace(serverName)
	if sni == "" {
		sni = strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_SERVER_NAME"))
	}
	if sni == "" {
		sni = "hanzo-pq-zap.internal"
	}
	return &tls.Config{
		Certificates:           []tls.Certificate{pair},
		RootCAs:                pool,
		ServerName:             sni,
		MinVersion:             tls.VersionTLS13,
		MaxVersion:             tls.VersionTLS13,
		CurvePreferences:       []tls.CurveID{tls.MLKEM1024},
		SessionTicketsDisabled: true,
		VerifyConnection:       verifyPurePQPeer,
	}, nil
}

// resolveZapTLSConfig enforces fail-closed Pure-PQ mTLS 1.3 (TLS 1.3 +
// MLKEM1024 + FIPS 204 ML-DSA) when explicitly requested by scheme
// (sql+pq://, sql+purepq://, sql+tls://, zap+pq://, zap+purepq://, zap+tls://,
// and their +zt variants), cfg.TLSConfig, cfg.PurePQ, or HANZO_ORM_ZAP_PQ=true.
// Plain sql:// / zap:// / zt:// addresses do not blindly layer an inner TLS
// handshake solely because HANZO_ZAP_TLS_* is set in the process environment
// for other services (e.g. s3, egress, cloud); zt:// / *.zt already encrypts
// the transport inside hanzozt, and sql+pq://*.zt layers Pure-PQ mTLS on top.
func resolveZapTLSConfig(cfg *ZapConfig) (addr string, tlsCfg *tls.Config, err error) {
	addr = strings.TrimSpace(cfg.Addr)
	explicitScheme := false
	lower := strings.ToLower(addr)
	switch {
	case strings.HasPrefix(lower, "sql+purepq+zt://"),
		strings.HasPrefix(lower, "sql+pq+zt://"),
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

	if cfg.TLSConfig != nil {
		cloned := cfg.TLSConfig.Clone()
		cloned.MinVersion = tls.VersionTLS13
		cloned.MaxVersion = tls.VersionTLS13
		cloned.CurvePreferences = []tls.CurveID{tls.MLKEM1024}
		cloned.SessionTicketsDisabled = true
		prev := cloned.VerifyConnection
		cloned.VerifyConnection = func(st tls.ConnectionState) error {
			if err := verifyPurePQPeer(st); err != nil {
				return err
			}
			if prev != nil {
				return prev(st)
			}
			return nil
		}
		return addr, cloned, nil
	}

	if !explicitScheme && !cfg.PurePQ && !envORMZapPQ() {
		return addr, nil, nil
	}
	tlsCfg, err = loadPurePQClientTLSFromEnv(cfg.ServerName)
	if err != nil {
		return "", nil, err
	}
	return addr, tlsCfg, nil
}

func newZAPTLSDialContext(tlsCfg *tls.Config) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		d := tls.Dialer{Config: tlsCfg}
		return d.DialContext(ctx, network, addr)
	}
}
