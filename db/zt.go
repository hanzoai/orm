// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package db

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
)

// ZTDialFunc dials a logical Hanzo Zero Trust (hanzozt) service name (e.g.
// "sql-zap") over the process's shared fabric context.
type ZTDialFunc func(ctx context.Context, service string) (net.Conn, error)

var (
	ztDialMu      sync.RWMutex
	defaultZTDial ZTDialFunc
)

// RegisterZTDialer registers the process-wide Hanzo Zero Trust fabric dialer
// used whenever a ZAP database address targets a logical ZT service
// ("zt://<svc>", "zap+pq+zt://<svc>", "zap+purepq+zt://<svc>", or "<svc>.zt[:port]").
func RegisterZTDialer(fn ZTDialFunc) {
	ztDialMu.Lock()
	defaultZTDial = fn
	ztDialMu.Unlock()
}

func registeredZTDialer() ZTDialFunc {
	ztDialMu.RLock()
	fn := defaultZTDial
	ztDialMu.RUnlock()
	return fn
}

// ztServiceName extracts the logical hanzozt service name and canonical
// "<svc>.zt:<port>" address from a ZAP backend address.
func ztServiceName(raw string, defaultPort int) (service, dialAddr string, isZT bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", raw, false
	}
	explicitZT := false
	if idx := strings.Index(s, "://"); idx >= 0 {
		scheme := strings.ToLower(strings.TrimSpace(s[:idx]))
		for _, tok := range strings.Split(scheme, "+") {
			if tok == "zt" {
				explicitZT = true
				break
			}
		}
		s = s[idx+3:]
	}
	if i := strings.IndexAny(s, "/?#"); i >= 0 {
		s = s[:i]
	}
	host, port, err := net.SplitHostPort(s)
	if err != nil {
		host = s
		port = ""
	}
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if host == "" {
		return "", raw, false
	}
	if strings.HasSuffix(host, ".zt") {
		svc := strings.TrimSuffix(host, ".zt")
		if svc == "" {
			return "", raw, false
		}
		if port == "" && defaultPort > 0 {
			port = fmt.Sprintf("%d", defaultPort)
		}
		if port != "" {
			return svc, net.JoinHostPort(svc+".zt", port), true
		}
		return svc, svc + ".zt", true
	}
	if explicitZT {
		if port == "" && defaultPort > 0 {
			port = fmt.Sprintf("%d", defaultPort)
		}
		if port != "" {
			return host, net.JoinHostPort(host+".zt", port), true
		}
		return host, host + ".zt", true
	}
	return "", raw, false
}

func newZAPDialContext(tlsCfg *tls.Config, ztSvc string) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if ztSvc == "" {
		if tlsCfg == nil {
			return nil
		}
		return newZAPTLSDialContext(tlsCfg)
	}
	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		fn := registeredZTDialer()
		if fn == nil {
			return nil, errors.New("db: zap: zt:// dialer not registered (call db.RegisterZTDialer)")
		}
		raw, err := fn(ctx, ztSvc)
		if err != nil {
			return nil, err
		}
		if tlsCfg == nil {
			return raw, nil
		}
		tc := tls.Client(raw, tlsCfg.Clone())
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, err
		}
		st := tc.ConnectionState()
		if err := VerifyPurePQTLSState(&st); err != nil {
			_ = tc.Close()
			return nil, err
		}
		return tc, nil
	}
}
