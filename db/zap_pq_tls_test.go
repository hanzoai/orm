// Copyright 2025-2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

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
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func mintTestMLDSABundle(t *testing.T) (caPath, certPath, keyPath string, serverTLS *tls.Config) {
	t.Helper()
	dir := t.TempDir()

	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "hanzo-orm-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatalf("write ca.crt: %v", err)
	}

	leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "hanzo-pq-zap.internal"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"hanzo-pq-zap.internal", "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	certPath = filepath.Join(dir, "tls.crt")
	keyPath = filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write tls.crt: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write tls.key: %v", err)
	}

	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	serverTLS = &tls.Config{
		Certificates:           []tls.Certificate{pair},
		ClientCAs:              pool,
		ClientAuth:             tls.RequireAndVerifyClientCert,
		MinVersion:             tls.VersionTLS13,
		MaxVersion:             tls.VersionTLS13,
		CurvePreferences:       []tls.CurveID{tls.MLKEM1024},
		SessionTicketsDisabled: true,
	}
	return caPath, certPath, keyPath, serverTLS
}

func TestZapPurePQDialer_PositiveAndFailClosed(t *testing.T) {
	caPath, certPath, keyPath, serverTLS := mintTestMLDSABundle(t)

	// Missing env certs with zap+purepq:// MUST fail closed.
	t.Setenv("HANZO_ZAP_TLS_CERT", "")
	t.Setenv("HANZO_ZAP_TLS_KEY", "")
	t.Setenv("HANZO_ZAP_TLS_CA", "")
	if _, err := NewZapDB(&ZapConfig{Addr: "zap+purepq://127.0.0.1:9655", Backend: ZapSQL}); !errors.Is(err, ErrPurePQRequired) {
		t.Fatalf("expected ErrPurePQRequired without env certs, got %v", err)
	}

	// Partial HANZO_ZAP_TLS_* MUST fail closed (never silently fall back to plaintext).
	t.Setenv("HANZO_ZAP_TLS_CERT", certPath)
	if _, err := NewZapDB(&ZapConfig{Addr: "127.0.0.1:9655", Backend: ZapSQL}); !errors.Is(err, ErrPurePQRequired) {
		t.Fatalf("expected ErrPurePQRequired on partial HANZO_ZAP_TLS_*, got %v", err)
	}

	// Valid ML-DSA-65 bundle unconditionally activates Pure-PQ mTLS 1.3 (MLKEM1024 + ML-DSA)
	// with ZERO opt-in env flags.
	t.Setenv("HANZO_ZAP_TLS_CERT", certPath)
	t.Setenv("HANZO_ZAP_TLS_KEY", keyPath)
	t.Setenv("HANZO_ZAP_TLS_CA", caPath)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverTLS)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	srvErr := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			srvErr <- err
			return
		}
		defer c.Close()
		tc := c.(*tls.Conn)
		srvErr <- tc.Handshake()
	}()

	addr, tlsCfg, err := resolveZapTLSConfig(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL})
	if err != nil || tlsCfg == nil {
		t.Fatalf("resolveZapTLSConfig: addr=%q cfg=%v err=%v", addr, tlsCfg, err)
	}
	dialFn := newZAPTLSDialContext(tlsCfg)
	conn, err := dialFn(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatalf("Pure-PQ dial failed: %v", err)
	}
	conn.Close()
	if err := <-srvErr; err != nil {
		t.Fatalf("server Pure-PQ handshake failed: %v", err)
	}

	// Classical ECDSA P-256 server cert MUST be rejected by Pure-PQ verifier.
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ecTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(9),
		Subject:      pkix.Name{CommonName: "hanzo-pq-zap.internal"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"hanzo-pq-zap.internal"},
		IsCA:         true,
		BasicConstraintsValid: true,
	}
	ecDER, _ := x509.CreateCertificate(rand.Reader, ecTmpl, ecTmpl, &ecKey.PublicKey, ecKey)
	ecCert, _ := x509.ParseCertificate(ecDER)
	ecPool := x509.NewCertPool()
	ecPool.AddCert(ecCert)
	ecPair := tls.Certificate{Certificate: [][]byte{ecDER}, PrivateKey: ecKey}

	ecLn, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{ecPair},
		MinVersion:   tls.VersionTLS13,
	})
	if err != nil {
		t.Fatalf("classical listen: %v", err)
	}
	defer ecLn.Close()
	go func() {
		if c, err := ecLn.Accept(); err == nil {
			_ = c.(*tls.Conn).Handshake()
			_ = c.Close()
		}
	}()

	_, badCfg, err := resolveZapTLSConfig(&ZapConfig{
		Addr:      "zap+purepq://" + ecLn.Addr().String(),
		Backend:   ZapSQL,
		TLSConfig: &tls.Config{RootCAs: ecPool, ServerName: "hanzo-pq-zap.internal"},
	})
	if err != nil {
		t.Fatalf("resolveZapTLSConfig classical test: %v", err)
	}
	if c, err := newZAPTLSDialContext(badCfg)(context.Background(), "tcp", ecLn.Addr().String()); err == nil {
		c.Close()
		t.Fatalf("expected classical ECDSA server cert to be rejected under Pure-PQ")
	}
}
