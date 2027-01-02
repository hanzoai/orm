// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
)

// DefaultZAPPort is the canonical Pure-PQ mTLS 1.3 ZAP port used when a .zt
// address omits an explicit port.
const DefaultZAPPort = "9999"

// ErrClusterLocalForbidden is returned fail-closed when a Kubernetes
// *.svc.cluster.local address is configured instead of Hanzo ZT (.zt) or UDS.
var ErrClusterLocalForbidden = errors.New("datastore: *.svc.cluster.local addresses are forbidden; use zap://<service>.zt or zap:///path/to.sock")

// ZTDialFunc dials a logical Hanzo Zero Trust (hanzozt) service name (e.g.
// "datastore") over the process's shared fabric context.
type ZTDialFunc func(ctx context.Context, service string) (net.Conn, error)

var (
	ztDialMu      sync.RWMutex
	defaultZTDial ZTDialFunc
)

// RegisterZTDialer registers the process-wide Hanzo Zero Trust fabric dialer
// used whenever DATASTORE_ADDR targets a logical ZT service ("zap://datastore.zt",
// "zt://datastore", "datastore.zt", or "datastore.zt:9999").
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

func stripUDSQuery(sock string) string {
	if i := strings.IndexAny(sock, "?#"); i >= 0 {
		sock = sock[:i]
	}
	return strings.TrimSpace(sock)
}

func isClusterLocalAddr(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	if _, ok := parseUDSAddr(s); ok {
		return false
	}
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

func parseUDSAddr(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", false
	}
	if strings.HasPrefix(s, "/") || strings.HasPrefix(s, "./") || strings.HasPrefix(s, "@") {
		sock := stripUDSQuery(s)
		if sock == "" {
			return "", false
		}
		return sock, true
	}
	idx := strings.Index(s, "://")
	if idx < 0 {
		return "", false
	}
	scheme := strings.ToLower(strings.TrimSpace(s[:idx]))
	rest := s[idx+3:]
	isUnix := false
	isZAP := false
	for _, tok := range strings.Split(scheme, "+") {
		switch tok {
		case "unix":
			isUnix = true
		case "zap":
			isZAP = true
		}
	}
	if isUnix {
		sock := stripUDSQuery(rest)
		if sock == "" {
			return "", false
		}
		return sock, true
	}
	if isZAP && (strings.HasPrefix(rest, "/") || strings.HasPrefix(rest, "./") || strings.HasPrefix(rest, "@")) {
		sock := stripUDSQuery(rest)
		if sock == "" {
			return "", false
		}
		return sock, true
	}
	return "", false
}

func parseZTAddr(raw string) (service, dialAddr string, isZT bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", raw, false
	}
	if sock, ok := parseUDSAddr(s); ok {
		return "unix://" + sock, sock, true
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
	if port == "" {
		port = DefaultZAPPort
	}
	if strings.HasSuffix(host, ".zt") {
		svc := strings.TrimSuffix(host, ".zt")
		if svc == "" {
			return "", raw, false
		}
		return svc, net.JoinHostPort(svc+".zt", port), true
	}
	if explicitZT {
		return host, net.JoinHostPort(host+".zt", port), true
	}
	return "", raw, false
}

func ztDialContext(service string) func(ctx context.Context, addr string) (net.Conn, error) {
	if sock, ok := parseUDSAddr(service); ok {
		return func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}
	}
	return func(ctx context.Context, _ string) (net.Conn, error) {
		fn := registeredZTDialer()
		if fn == nil {
			return nil, errors.New("datastore: zt:// dialer not registered (call datastore.RegisterZTDialer)")
		}
		return fn(ctx, service)
	}
}
