// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"context"
	"net"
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
		{"zt://datastore", "datastore", "datastore.zt:9010", true},
		{"zt://datastore.zt", "datastore", "datastore.zt:9010", true},
		{"datastore.zt:9010", "datastore", "datastore.zt:9010", true},
		{"datastore.zt", "datastore", "datastore.zt:9010", true},
		{"tcp://datastore.zt:9010?username=hanzo", "datastore", "datastore.zt:9010", true},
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
	if _, err := dial(context.Background(), "datastore.zt:9010"); err == nil {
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

	conn, err := dial(context.Background(), "datastore.zt:9010")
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
