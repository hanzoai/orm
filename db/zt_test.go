// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package db

import (
	"context"
	"net"
	"sync"
	"testing"
)

func TestZTServiceName(t *testing.T) {
	cases := []struct {
		in       string
		defPort  int
		wantSvc  string
		wantAddr string
		wantZT   bool
	}{
		{"zt://sql-zap", 9655, "sql-zap", "sql-zap.zt:9655", true},
		{"sql://sql-zap.zt:9655", 9655, "sql-zap", "sql-zap.zt:9655", true},
		{"sql-zap.zt:9655", 9655, "sql-zap", "sql-zap.zt:9655", true},
		{"sql-zap.zt", 9651, "sql-zap", "sql-zap.zt:9651", true},
		{"zap+pq+zt://sql-zap", 9655, "sql-zap", "sql-zap.zt:9655", true},
		{"zap+purepq+zt://sql-zap", 9655, "sql-zap", "sql-zap.zt:9655", true},
		{"sql-ha.hanzo.svc.cluster.local:9655", 9655, "", "sql-ha.hanzo.svc.cluster.local:9655", false},
		{"127.0.0.1:9651", 9651, "", "127.0.0.1:9651", false},
	}
	for _, tc := range cases {
		svc, addr, ok := ztServiceName(tc.in, tc.defPort)
		if ok != tc.wantZT || svc != tc.wantSvc || addr != tc.wantAddr {
			t.Errorf("ztServiceName(%q, %d) = (%q, %q, %v), want (%q, %q, %v)",
				tc.in, tc.defPort, svc, addr, ok, tc.wantSvc, tc.wantAddr, tc.wantZT)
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
