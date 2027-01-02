// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package db

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
)

func TestDefaultZAPPortsAre9999(t *testing.T) {
	for _, b := range []ZapBackend{ZapSQL, ZapKV, ZapDocumentDB, ZapDatastore} {
		if got := DefaultPorts[b]; got != DefaultZAPPort || got != 9999 {
			t.Errorf("DefaultPorts[%d] = %d, want 9999", b, got)
		}
	}
}

func TestZTServiceName(t *testing.T) {
	cases := []struct {
		in       string
		defPort  int
		wantSvc  string
		wantAddr string
		wantZT   bool
	}{
		{"zt://sql-zap", DefaultZAPPort, "sql-zap", "sql-zap.zt:9999", true},
		{"zap://sql-zap.zt", DefaultZAPPort, "sql-zap", "sql-zap.zt:9999", true},
		{"sql://sql-zap.zt:9999", DefaultZAPPort, "sql-zap", "sql-zap.zt:9999", true},
		{"sql-zap.zt:9999", DefaultZAPPort, "sql-zap", "sql-zap.zt:9999", true},
		{"sql-zap.zt", DefaultZAPPort, "sql-zap", "sql-zap.zt:9999", true},
		{"zap+pq+zt://sql-zap", DefaultZAPPort, "sql-zap", "sql-zap.zt:9999", true},
		{"zap+purepq+zt://sql-zap", DefaultZAPPort, "sql-zap", "sql-zap.zt:9999", true},
		{"sql-ha.hanzo.svc.cluster.local:9999", DefaultZAPPort, "", "sql-ha.hanzo.svc.cluster.local:9999", false},
		{"127.0.0.1:9999", DefaultZAPPort, "", "127.0.0.1:9999", false},
	}
	for _, tc := range cases {
		svc, addr, ok := ztServiceName(tc.in, tc.defPort)
		if ok != tc.wantZT || svc != tc.wantSvc || addr != tc.wantAddr {
			t.Errorf("ztServiceName(%q, %d) = (%q, %q, %v), want (%q, %q, %v)",
				tc.in, tc.defPort, svc, addr, ok, tc.wantSvc, tc.wantAddr, tc.wantZT)
		}
	}
}

func TestZapEndpointUDSAndClusterLocalRejection(t *testing.T) {
	for _, raw := range []string{
		"zap:///run/hanzo/hanzod.zap.sock",
		"unix:///run/hanzo/hanzod.zap.sock",
		"zap+unix:///run/hanzo/hanzod.zap.sock",
		"sql+unix:///run/hanzo/hanzod.zap.sock?timeout=5s",
		"/run/hanzo/hanzod.zap.sock",
	} {
		netw, addr, tlsCfg, err := resolveZapEndpoint(&ZapConfig{Addr: raw, Backend: ZapSQL})
		if err != nil || netw != "unix" || addr != "/run/hanzo/hanzod.zap.sock" || tlsCfg != nil {
			t.Errorf("resolveZapEndpoint(%q) = (%q, %q, %v, %v), want (unix, /run/hanzo/hanzod.zap.sock, nil, nil)",
				raw, netw, addr, tlsCfg, err)
		}
	}

	for _, raw := range []string{
		"sql-ha.hanzo.svc.cluster.local:9999",
		"zap://sql.hanzo.svc.cluster.local",
		"sql://sql-ha.hanzo.svc.cluster.local:9999",
		"zap+pq://kv.hanzo.svc.cluster.local:9999",
	} {
		if _, err := NewZapDB(&ZapConfig{Addr: raw, Backend: ZapSQL}); !errors.Is(err, ErrClusterLocalForbidden) {
			t.Errorf("NewZapDB(%q) err = %v, want ErrClusterLocalForbidden", raw, err)
		}
	}
}

func TestZAPDialContextZT(t *testing.T) {
	t.Cleanup(func() { RegisterZTDialer(nil) })

	// Fail closed when no dialer registered.
	RegisterZTDialer(nil)
	d := newZAPDialContext(nil, "sql-zap")
	if _, err := d(context.Background(), "tcp", "sql-zap.zt:9655"); err == nil {
		t.Fatal("expected error when ZT dialer not registered")
	}

	// Dials logical service via registered dialer.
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
	var dialed []string
	RegisterZTDialer(func(ctx context.Context, service string) (net.Conn, error) {
		mu.Lock()
		dialed = append(dialed, service)
		mu.Unlock()
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	})

	conn, err := d(context.Background(), "tcp", "sql-zap.zt:9655")
	if err != nil {
		t.Fatalf("dial via registered ZT dialer: %v", err)
	}
	_ = conn.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(dialed) != 1 || dialed[0] != "sql-zap" {
		t.Fatalf("dialed services = %v, want [sql-zap]", dialed)
	}
}
