// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"path/filepath"
	"sync"
	"testing"
)

func TestParseZTAddr(t *testing.T) {
	cases := []struct {
		in       string
		wantSvc  string
		wantAddr string
		wantZT   bool
	}{
		{"zap://datastore.zt", "datastore", "datastore.zt:9999", true},
		{"zt://datastore", "datastore", "datastore.zt:9999", true},
		{"zt://datastore.zt", "datastore", "datastore.zt:9999", true},
		{"datastore.zt", "datastore", "datastore.zt:9999", true},
		{"datastore.zt:9999", "datastore", "datastore.zt:9999", true},
		{"datastore.zt:9010", "datastore", "datastore.zt:9010", true},
		{"tcp://datastore.zt:9010?username=hanzo", "datastore", "datastore.zt:9010", true},
		{"unix:///run/hanzo/datastore.sock", "unix:///run/hanzo/datastore.sock", "/run/hanzo/datastore.sock", true},
		{"zap+unix:///run/hanzo/datastore.sock?username=hanzo", "unix:///run/hanzo/datastore.sock", "/run/hanzo/datastore.sock", true},
		{"zap:///run/hanzo/hanzod.zap.sock", "unix:///run/hanzo/hanzod.zap.sock", "/run/hanzo/hanzod.zap.sock", true},
		{"/run/hanzo/hanzod.zap.sock", "unix:///run/hanzo/hanzod.zap.sock", "/run/hanzo/hanzod.zap.sock", true},
		{"unix://", "", "unix://", false},
		{"datastore.hanzo.svc.cluster.local:9010", "", "datastore.hanzo.svc.cluster.local:9010", false},
		{"127.0.0.1:9000", "", "127.0.0.1:9000", false},
	}
	for _, tc := range cases {
		svc, addr, ok := parseZTAddr(tc.in)
		if ok != tc.wantZT || svc != tc.wantSvc || addr != tc.wantAddr {
			t.Errorf("parseZTAddr(%q) = (%q, %q, %v), want (%q, %q, %v)",
				tc.in, svc, addr, ok, tc.wantSvc, tc.wantAddr, tc.wantZT)
		}
	}
}

func TestZTDialContext(t *testing.T) {
	t.Cleanup(func() { RegisterZTDialer(nil) })

	RegisterZTDialer(nil)
	dial := ztDialContext("datastore")
	if _, err := dial(context.Background(), "datastore.zt:9999"); err == nil {
		t.Fatal("expected fail-closed error when ZT dialer not registered")
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	var mu sync.Mutex
	var got []string
	RegisterZTDialer(func(ctx context.Context, service string) (net.Conn, error) {
		mu.Lock()
		got = append(got, service)
		mu.Unlock()
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	})

	conn, err := dial(context.Background(), "datastore.zt:9999")
	if err != nil {
		t.Fatalf("dial via ZT: %v", err)
	}
	_ = conn.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != "datastore" {
		t.Fatalf("dialed = %v, want [datastore]", got)
	}
}

func TestUDSDialContext(t *testing.T) {
	t.Cleanup(func() { RegisterZTDialer(nil) })
	RegisterZTDialer(nil)

	sock := filepath.Join(t.TempDir(), "datastore.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	for _, raw := range []string{"unix://" + sock, "zap://" + sock} {
		svc, addr, ok := parseZTAddr(raw)
		if !ok || addr != sock {
			t.Fatalf("parseZTAddr(%q) = (%q, %q, %v), want (_, %q, true)", raw, svc, addr, ok, sock)
		}
		dial := ztDialContext(svc)
		conn, err := dial(context.Background(), addr)
		if err != nil {
			t.Fatalf("dial via UDS (%q): %v", raw, err)
		}
		_ = conn.Close()
	}
}

func TestClusterLocalAddrRejected(t *testing.T) {
	for _, raw := range []string{
		"datastore.hanzo.svc.cluster.local:9999",
		"zap://datastore.hanzo.svc.cluster.local",
		"tcp://datastore.hanzo.svc.cluster.local:9010",
	} {
		if !isClusterLocalAddr(raw) {
			t.Errorf("isClusterLocalAddr(%q) = false, want true", raw)
		}
		c := Open(Config{Addr: raw, Log: slog.New(slog.DiscardHandler)})
		if c.Ready() {
			t.Errorf("Open(%q) unexpectedly ready", raw)
		}
		if err := c.Wait(context.Background()); !errors.Is(err, ErrUnavailable) {
			t.Errorf("Open(%q).Wait() = %v, want ErrUnavailable", raw, err)
		}
		if _, err := c.dial(); !errors.Is(err, ErrClusterLocalForbidden) {
			t.Errorf("Open(%q).dial() = %v, want ErrClusterLocalForbidden", raw, err)
		}
		_ = c.Close()
	}
}
