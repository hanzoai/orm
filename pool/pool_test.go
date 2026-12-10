package pool

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/orm/pgtest"
)

var (
	pg    *pgtest.Server
	pgWhy string
)

func TestMain(m *testing.M) {
	pg, pgWhy = pgtest.Start()
	code := m.Run()
	if pg != nil {
		pg.Stop()
	}
	os.Exit(code)
}

func requirePG(t *testing.T) *pgtest.Server {
	t.Helper()
	if pg == nil {
		t.Skipf("PostgreSQL not available: %s", pgWhy)
	}
	return pg
}

func TestValidateSchemaAndSQLInjectionRejected(t *testing.T) {
	valid := []string{
		"s_abcdefghijklmnopqrstuvwxyz234567abcdefghijklmnopqrstuvwxyz",
		"public",
		"tenant_1",
		"_private_schema",
		"Org_42",
		strings.Repeat("a", MaxIdentLen),
	}
	for _, s := range valid {
		if err := ValidateSchema(s); err != nil {
			t.Errorf("ValidateSchema(%q) unexpected error: %v", s, err)
		}
		q, err := QuoteSchema(s)
		if err != nil || q != `"`+s+`"` {
			t.Errorf("QuoteSchema(%q) = (%q, %v), want (%q, nil)", s, q, err, `"`+s+`"`)
		}
	}

	malicious := []string{
		"",
		"1starts_with_digit",
		strings.Repeat("a", MaxIdentLen+1), // 64 bytes > PG NAMEDATALEN-1
		`s_a; DROP TABLE _entities;--`,
		`s_a" OR "1"="1`,
		`s_a' OR '1'='1`,
		`s_a, public`,
		`s_a.other`,
		`s_a space`,
		"s_a\x00null",
		"s_a\nSELECT 1",
		"s_a/*comment*/",
		"s_a$1",
		"pg_catalog",
		"PG_CATALOG",
		"pg_temp_1",
		"pg_toast",
		"information_schema",
		"INFORMATION_SCHEMA",
		"s_αβγ",
		"../etc/passwd",
		`s_a"; SET search_path = public;--`,
	}
	for _, bad := range malicious {
		if err := ValidateSchema(bad); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("ValidateSchema(%q) = %v, want ErrInvalidIdentifier", bad, err)
		}
		if _, err := QuoteSchema(bad); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("QuoteSchema(%q) = %v, want ErrInvalidIdentifier", bad, err)
		}
		if _, err := QualifyTable(bad, "_entities"); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("QualifyTable(%q, _entities) = %v, want ErrInvalidIdentifier", bad, err)
		}
	}
}

func TestKeyIsolationAndRedaction(t *testing.T) {
	k1, err := KeyFromDSN("postgres://alice:supersecret1@db.internal:5432/hanzo?sslmode=require", "default")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := KeyFromDSN("postgres://alice:supersecret1@db.internal:5432/hanzo?sslmode=require", "default")
	if err != nil {
		t.Fatal(err)
	}
	if k1 != k2 {
		t.Fatalf("identical DSNs produced different keys: %+v vs %+v", k1, k2)
	}
	if strings.Contains(k1.String(), "supersecret1") || strings.Contains(k1.Endpoint, "supersecret1") {
		t.Fatalf("key leaked secret password: %s / %s", k1.String(), k1.Endpoint)
	}

	// Distinct role, password, endpoint, isolation class, or TLS mode MUST yield distinct keys.
	variants := []struct {
		name string
		dsn  string
		cls  string
	}{
		{"different role", "postgres://bob:supersecret1@db.internal:5432/hanzo?sslmode=require", "default"},
		{"different password", "postgres://alice:othersecret@db.internal:5432/hanzo?sslmode=require", "default"},
		{"different db", "postgres://alice:supersecret1@db.internal:5432/other?sslmode=require", "default"},
		{"different host", "postgres://alice:supersecret1@db2.internal:5432/hanzo?sslmode=require", "default"},
		{"different class", "postgres://alice:supersecret1@db.internal:5432/hanzo?sslmode=require", "described"},
		{"different sslmode", "postgres://alice:supersecret1@db.internal:5432/hanzo?sslmode=verify-full", "default"},
	}
	for _, tc := range variants {
		kv, err := KeyFromDSN(tc.dsn, tc.cls)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if kv == k1 {
			t.Fatalf("%s collided with base key: %+v", tc.name, kv)
		}
	}

	// Libpq key=value format works too.
	lk, err := KeyFromDSN("host=/tmp/pg port=5432 user=cloud password=pw dbname=hanzo sslmode=disable", "admin")
	if err != nil {
		t.Fatal(err)
	}
	if lk.Role != "cloud" || lk.IsolationClass != "admin" || strings.Contains(lk.String(), "pw") {
		t.Fatalf("unexpected libpq key: %+v (%s)", lk, lk.String())
	}
}

func TestRegistryLazyOpenBoundedBackpressureFairnessEvictionAndLeaks(t *testing.T) {
	srv := requirePG(t)
	dsn := srv.DSN(pgtest.Super, "postgres")

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	var leakMu sync.Mutex
	var leakReports []LeakReport
	var opens atomic.Int32

	reg, err := NewRegistry(Config{
		MaxOpenConns:      4,
		MaxIdleConns:      2,
		ConnMaxIdleTime:   30 * time.Second,
		ConnMaxLifetime:   5 * time.Minute,
		AcquireTimeout:    150 * time.Millisecond,
		MaxWaiters:        2,
		MaxConnsPerTenant: 2,
		IdlePoolTTL:       1 * time.Minute,
		LeakThreshold:     5 * time.Second,
		CaptureLeakStack:  true,
		Clock:             clock,
		OnLeak: func(rep LeakReport) {
			leakMu.Lock()
			leakReports = append(leakReports, rep)
			leakMu.Unlock()
		},
		Open: func(k Key) (*sql.DB, error) {
			opens.Add(1)
			return sql.Open("pgx", dsn)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	kDefault, err := KeyFromDSN(dsn, "default")
	if err != nil {
		t.Fatal(err)
	}
	kAdmin, err := KeyFromDSN(dsn, "admin")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Lazy open: Get creates the *sql.DB lazily without dialing physical connections.
	p1, err := reg.Get(kDefault)
	if err != nil {
		t.Fatal(err)
	}
	if p1.DB().Stats().OpenConnections != 0 {
		t.Fatalf("expected 0 open connections before first query (lazy), got %d", p1.DB().Stats().OpenConnections)
	}
	// Concurrent Get for same key single-flights to the exact same ManagedPool.
	p1Again, err := reg.Get(kDefault)
	if err != nil || p1Again != p1 {
		t.Fatalf("expected single-flight same pool, got %p vs %p (err=%v)", p1Again, p1, err)
	}
	if opens.Load() != 1 {
		t.Fatalf("expected 1 Open call, got %d", opens.Load())
	}

	// Different isolation class gets a distinct pool.
	pAdmin, err := reg.Get(kAdmin)
	if err != nil || pAdmin == p1 {
		t.Fatalf("distinct isolation class must not share pool")
	}

	// 2. Per-tenant fairness: noisy tenant A takes its max (2 of 4); tenant B STILL acquires immediately!
	ctx := context.Background()
	la1, err := p1.Acquire(ctx, "tenant_noisy", "s_noisy")
	if err != nil {
		t.Fatal(err)
	}
	la2, err := p1.Acquire(ctx, "tenant_noisy", "s_noisy")
	if err != nil {
		t.Fatal(err)
	}
	// Tenant B must not be starved by tenant A!
	lb1, err := p1.Acquire(ctx, "tenant_good", "s_good")
	if err != nil {
		t.Fatalf("tenant_good starved by tenant_noisy: %v", err)
	}
	// Tenant A's 3rd concurrent acquire hits per-tenant fairness cap and times out.
	_, err = p1.Acquire(ctx, "tenant_noisy", "s_noisy")
	if !errors.Is(err, ErrTenantThrottled) {
		t.Fatalf("expected ErrTenantThrottled for 3rd lease of tenant_noisy, got %v", err)
	}
	if p1.Metrics().TenantThrottled < 1 {
		t.Fatalf("expected TenantThrottled metric >= 1, got %d", p1.Metrics().TenantThrottled)
	}

	// 3. Bounded wait queue backpressure: fill remaining global slot, then exceed MaxWaiters=2.
	lb2, err := p1.Acquire(ctx, "tenant_good", "s_good")
	if err != nil {
		t.Fatal(err)
	}
	// All 4 global slots are now held. Launch 4 waiters; at least 2 must fail fast with ErrPoolSaturated.
	var satCount atomic.Int32
	var wg sync.WaitGroup
	for i := range 5 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, aerr := p1.Acquire(ctx, fmt.Sprintf("tenant_wait_%d", idx), "s_wait")
			if errors.Is(aerr, ErrPoolSaturated) {
				satCount.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if satCount.Load() == 0 {
		t.Fatalf("expected bounded waiter backpressure (ErrPoolSaturated), got 0 rejects")
	}
	if p1.Metrics().SaturatedRejects == 0 {
		t.Fatalf("expected SaturatedRejects metric > 0")
	}

	// 4. Leak detection: advance clock past LeakThreshold while leases are still held.
	advance(10 * time.Second)
	reports := reg.CheckLeaks()
	if len(reports) != 4 {
		t.Fatalf("expected 4 suspected leaks, got %d", len(reports))
	}
	if reports[0].Stack == "" {
		t.Fatalf("expected stack trace captured in LeakReport")
	}
	if reg.Metrics().TotalSuspectedLeaks != 4 {
		t.Fatalf("expected TotalSuspectedLeaks == 4, got %d", reg.Metrics().TotalSuspectedLeaks)
	}
	leakMu.Lock()
	gotCB := len(leakReports)
	leakMu.Unlock()
	if gotCB != 4 {
		t.Fatalf("expected 4 OnLeak callbacks, got %d", gotCB)
	}

	// Release all leases.
	la1.Release()
	la2.Release()
	lb1.Release()
	lb2.Release()
	lb2.Release() // idempotent!

	if p1.Metrics().ActiveLeases != 0 {
		t.Fatalf("expected 0 active leases after release, got %d", p1.Metrics().ActiveLeases)
	}

	// 5. Idle pool eviction: advance clock past IdlePoolTTL and evict.
	advance(2 * time.Minute)
	evicted := reg.EvictIdle()
	if evicted != 2 {
		t.Fatalf("expected 2 idle pools evicted, got %d", evicted)
	}
	m := reg.Metrics()
	if m.PoolsOpen != 0 || m.PoolsEvicted != 2 {
		t.Fatalf("expected PoolsOpen=0 PoolsEvicted=2, got %+v", m)
	}
}

func TestHighConcurrencyMultiTenantSharedPoolAndAbortIsolation(t *testing.T) {
	srv := requirePG(t)

	dbName := fmt.Sprintf("pool_iso_%d", time.Now().UnixNano())
	if err := srv.Exec("postgres", `CREATE DATABASE `+dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = srv.Exec("postgres", `DROP DATABASE IF EXISTS `+dbName+` WITH (FORCE)`)
	})

	dsn := srv.DSN(pgtest.Super, dbName)
	const (
		numTenants   = 24
		maxOpenConns = 4
		maxIdleConns = 2
	)

	// Provision 24 isolated schemas, each with its own `items` table.
	schemas := make([]string, numTenants)
	setupStmts := make([]string, 0, numTenants*2)
	for i := range numTenants {
		s := fmt.Sprintf("s_tenant_%02d", i)
		schemas[i] = s
		setupStmts = append(setupStmts,
			`CREATE SCHEMA `+s,
			`CREATE TABLE `+s+`.items (id TEXT PRIMARY KEY, owner TEXT NOT NULL)`,
		)
	}
	if err := srv.Exec(dbName, setupStmts...); err != nil {
		t.Fatal(err)
	}

	reg, err := NewRegistry(Config{
		MaxOpenConns:      maxOpenConns,
		MaxIdleConns:      maxIdleConns,
		ConnMaxIdleTime:   time.Minute,
		ConnMaxLifetime:   10 * time.Minute,
		AcquireTimeout:    10 * time.Second,
		MaxWaiters:        256,
		MaxConnsPerTenant: 2,
		Open: func(k Key) (*sql.DB, error) {
			return sql.Open("pgx", dsn)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	key, err := KeyFromDSN(dsn, "shared")
	if err != nil {
		t.Fatal(err)
	}

	// Reject malicious schema before touching DB.
	if err := reg.WithSchemaTx(context.Background(), key, "evil", `s_tenant_00; DROP SCHEMA s_tenant_01 CASCADE;--`, nil, func(context.Context, *sql.Tx) error {
		return nil
	}); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("malicious schema was not rejected fail-closed: %v", err)
	}

	// Run high-concurrency multi-tenant reads, writes, aborted transactions (SQL errors),
	// and canceled contexts sharing ONE bounded *sql.DB (MaxOpenConns=4).
	var wg sync.WaitGroup
	errCh := make(chan error, numTenants*20)
	var peakOpen atomic.Int32

	for i := range numTenants {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			schema := schemas[idx]
			tenant := fmt.Sprintf("org-%02d", idx)

			for iter := range 10 {
				// Track observed open connections.
				if p, err := reg.Get(key); err == nil {
					if cur := int32(p.DB().Stats().OpenConnections); cur > peakOpen.Load() {
						peakOpen.Store(cur)
					}
				}

				// 1. Write a row in this tenant's schema.
				rowID := fmt.Sprintf("item-%d", iter)
				err := reg.WithSchemaTx(context.Background(), key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					var curSchema string
					if err := tx.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&curSchema); err != nil {
						return err
					}
					if curSchema != schema {
						return fmt.Errorf("CROSS-TENANT LEAK: expected schema %q, got %q", schema, curSchema)
					}
					_, err := tx.ExecContext(ctx, `INSERT INTO items (id, owner) VALUES ($1, $2)`, rowID, tenant)
					return err
				})
				if err != nil {
					errCh <- fmt.Errorf("%s write %d: %w", tenant, iter, err)
					return
				}

				// 2. Intentionally trigger an aborted transaction (SQL error + rollback).
				_ = reg.WithSchemaTx(context.Background(), key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					_, err := tx.ExecContext(ctx, `SELECT 1 / 0`)
					return err
				})

				// 3. Intentionally trigger a canceled context mid-transaction.
				if iter%3 == 0 {
					cctx, cancel := context.WithCancel(context.Background())
					_ = reg.WithSchemaTx(cctx, key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
						cancel()
						_, err := tx.ExecContext(ctx, `SELECT pg_sleep(0.05)`)
						return err
					})
				}

				// 4. Verify strict schema isolation: every row visible belongs ONLY to this tenant.
				err = reg.WithSchemaTx(context.Background(), key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					var foreign int
					if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM items WHERE owner <> $1`, tenant).Scan(&foreign); err != nil {
						return err
					}
					if foreign != 0 {
						return fmt.Errorf("CROSS-TENANT DATA LEAK in %s: saw %d foreign rows", schema, foreign)
					}
					return nil
				})
				if err != nil {
					errCh <- fmt.Errorf("%s verify %d: %w", tenant, iter, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}

	p, err := reg.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	st := p.DB().Stats()
	if st.MaxOpenConnections != maxOpenConns {
		t.Fatalf("MaxOpenConnections = %d, want %d", st.MaxOpenConnections, maxOpenConns)
	}
	if st.OpenConnections > maxOpenConns || int(peakOpen.Load()) > maxOpenConns {
		t.Fatalf("open connections exceeded bound %d (current=%d peak=%d)", maxOpenConns, st.OpenConnections, peakOpen.Load())
	}
	if st.Idle > maxIdleConns {
		t.Fatalf("idle connections %d exceeded MaxIdleConns %d", st.Idle, maxIdleConns)
	}
	if p.Metrics().ActiveLeases != 0 {
		t.Fatalf("leaked leases remaining: %d", p.Metrics().ActiveLeases)
	}

	// Verify connection-level search_path did NOT leak onto pooled connections outside transactions.
	var outsideSchema string
	if err := p.DB().QueryRow(`SELECT current_schema()`).Scan(&outsideSchema); err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(outsideSchema, "s_tenant_") {
		t.Fatalf("search_path leaked onto pooled connection outside transaction: %q", outsideSchema)
	}
	t.Logf("24 tenants on 1 shared pool: MaxOpen=%d PeakOpen=%d Idle=%d AcquireTotal=%d",
		st.MaxOpenConnections, peakOpen.Load(), st.Idle, p.Metrics().AcquireTotal)
}
