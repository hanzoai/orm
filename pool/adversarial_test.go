package pool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/orm/pgtest"
)

func TestSafeSharedDSNAndQualifiedIdentifiers(t *testing.T) {
	u, err := SafeSharedDSN("postgres://app:secret@db.internal:5432/hanzo?sslmode=require")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"default_query_exec_mode=exec",
		"statement_cache_capacity=0",
		"description_cache_capacity=0",
	} {
		if !strings.Contains(u, want) {
			t.Errorf("SafeSharedDSN URL missing %q: %s", want, u)
		}
	}

	// Preserve simple_protocol when explicitly requested.
	sp, err := SafeSharedDSN("postgresql://app:secret@db.internal:5432/hanzo?default_query_exec_mode=simple_protocol")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sp, "default_query_exec_mode=simple_protocol") {
		t.Errorf("SafeSharedDSN clobbered simple_protocol: %s", sp)
	}

	// Libpq key=value format.
	kv, err := SafeSharedDSN("host=/tmp/pg port=5432 user=app dbname=hanzo sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"default_query_exec_mode=exec",
		"statement_cache_capacity=0",
		"description_cache_capacity=0",
	} {
		if !strings.Contains(kv, want) {
			t.Errorf("SafeSharedDSN libpq missing %q: %s", want, kv)
		}
	}

	if _, err := SafeSharedDSN("mysql://root@localhost/db"); err == nil {
		t.Fatalf("expected error for unsupported scheme")
	}
	if _, err := SafeSharedDSN(""); err == nil {
		t.Fatalf("expected error for empty DSN")
	}

	obj, err := QualifyObject("s_tenant_1", "items_seq")
	if err != nil || obj != `"s_tenant_1"."items_seq"` {
		t.Fatalf("QualifyObject = (%q, %v)", obj, err)
	}
	col, err := QualifyColumn("s_tenant_1", "items", "owner")
	if err != nil || col != `"s_tenant_1"."items"."owner"` {
		t.Fatalf("QualifyColumn = (%q, %v)", col, err)
	}
	if _, err := QualifyColumn("pg_catalog", "pg_class", "relname"); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for system schema, got %v", err)
	}
	if _, err := QualifyColumn("s_tenant_1", "items", `owner"; DROP TABLE items;--`); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for malicious column, got %v", err)
	}
}

func TestAdversarialTempTablePreparedStmtGUCsAndPanicIsolation(t *testing.T) {
	srv := requirePG(t)

	dbName := fmt.Sprintf("pool_adv_%d", time.Now().UnixNano())
	if err := srv.Exec("postgres", `CREATE DATABASE `+dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = srv.Exec("postgres", `DROP DATABASE IF EXISTS `+dbName+` WITH (FORCE)`)
	})

	// Provision two tenant schemas with identically named `items` tables and
	// differently shaped `shape_diff` tables (2 cols vs 3 cols) to catch any
	// driver-side prepared statement or row-description cache leakage.
	if err := srv.Exec(dbName,
		`CREATE SCHEMA s_adv_a`,
		`CREATE TABLE s_adv_a.items (id TEXT PRIMARY KEY, owner TEXT NOT NULL)`,
		`INSERT INTO s_adv_a.items (id, owner) VALUES ('row1', 'tenant_a')`,
		`CREATE TABLE s_adv_a.shape_diff (a TEXT, b INT)`,
		`INSERT INTO s_adv_a.shape_diff (a, b) VALUES ('alpha', 1)`,

		`CREATE SCHEMA s_adv_b`,
		`CREATE TABLE s_adv_b.items (id TEXT PRIMARY KEY, owner TEXT NOT NULL)`,
		`INSERT INTO s_adv_b.items (id, owner) VALUES ('row1', 'tenant_b')`,
		`CREATE TABLE s_adv_b.shape_diff (a TEXT, b INT, c TEXT)`,
		`INSERT INTO s_adv_b.shape_diff (a, b, c) VALUES ('beta', 2, 'extra')`,
	); err != nil {
		t.Fatal(err)
	}

	// Intentionally use raw DSN (default pgx QueryExecModeCacheStatement) AND
	// MaxOpenConns=1 so Tenant B is forced to reuse Tenant A's EXACT physical
	// PostgreSQL backend session!
	dsn := srv.DSN(pgtest.Super, dbName)
	reg, err := NewRegistry(Config{
		MaxOpenConns:      1,
		MaxIdleConns:      1,
		MaxWaiters:        16,
		MaxConnsPerTenant: 1,
		AcquireTimeout:    5 * time.Second,
		Open: func(k Key) (*sql.DB, error) {
			return sql.Open("pgx", dsn)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	key, err := KeyFromDSN(dsn, "adv")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Attack 1-5 in one hostile Tenant A transaction that commits:
	//   - Creates TEMP TABLE shadowing `items` + extra TEMP TABLE `secret_tmp`
	//   - Runs session-level `SET search_path = s_adv_a` (without LOCAL)
	//   - Runs session-level `SET app.secret_token = 'tenant-a-token'`
	//   - Creates SQL-level `PREPARE leak_plan AS SELECT owner FROM items`
	//   - Runs `LISTEN tenant_a_chan` and acquires session advisory lock 998877
	//   - Queries `SELECT * FROM shape_diff` to populate pgx's statement cache
	var pidA int
	err = reg.WithTenantTx(ctx, key, "tenant_a", "s_adv_a", nil, func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pidA); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE items (id TEXT, owner TEXT)`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO pg_temp.items VALUES ('poison', 'evil_temp_a')`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE secret_tmp (secret TEXT)`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO secret_tmp VALUES ('top_secret_a')`); err != nil {
			return err
		}
		// Because search_path = "s_adv_a", pg_temp (pg_temp LAST), unqualified
		// `items` must STILL resolve to s_adv_a.items, NOT pg_temp.items!
		var owner string
		if err := tx.QueryRowContext(ctx, `SELECT owner FROM items WHERE id = 'row1'`).Scan(&owner); err != nil {
			return err
		}
		if owner != "tenant_a" {
			return fmt.Errorf("temp table shadowed tenant_a.items: got owner %q", owner)
		}
		// Attempt session-level escapes.
		if _, err := tx.ExecContext(ctx, `SET search_path = s_adv_a`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `SET app.secret_token = 'tenant-a-token'`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `PREPARE leak_plan AS SELECT owner FROM items`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `LISTEN tenant_a_chan`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_lock(998877)`); err != nil {
			return err
		}
		var a string
		var b int
		if err := tx.QueryRowContext(ctx, `SELECT * FROM shape_diff`).Scan(&a, &b); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("tenant_a hostile tx failed: %v", err)
	}

	// Now Tenant B runs on the REUSED physical connection (MaxOpenConns=1).
	var pidB int
	err = reg.WithTenantTx(ctx, key, "tenant_b", "s_adv_b", nil, func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pidB); err != nil {
			return err
		}
		// 1. Schema must be s_adv_b and data must belong ONLY to tenant_b.
		var curSchema, owner string
		if err := tx.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&curSchema); err != nil {
			return err
		}
		if curSchema != "s_adv_b" {
			return fmt.Errorf("search_path leaked: got %q, want s_adv_b", curSchema)
		}
		if err := tx.QueryRowContext(ctx, `SELECT owner FROM items WHERE id = 'row1'`).Scan(&owner); err != nil {
			return err
		}
		if owner != "tenant_b" {
			return fmt.Errorf("CROSS-TENANT DATA LEAK: got owner %q, want tenant_b", owner)
		}
		// 2. Temp tables from Tenant A MUST be completely gone.
		var tempCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_tables WHERE schemaname LIKE 'pg_temp%'`).Scan(&tempCount); err != nil {
			return err
		}
		if tempCount != 0 {
			return fmt.Errorf("TEMP TABLE LEAK: %d temp tables survived session reset", tempCount)
		}
		// 3. Session GUC from Tenant A MUST be cleared.
		var leakedToken sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT current_setting('app.secret_token', true)`).Scan(&leakedToken); err != nil {
			return err
		}
		if leakedToken.Valid && leakedToken.String != "" {
			return fmt.Errorf("SESSION GUC LEAK: app.secret_token = %q", leakedToken.String)
		}
		// 4. SQL-level PREPARE statement from Tenant A MUST be deallocated.
		var prepCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_prepared_statements WHERE name = 'leak_plan'`).Scan(&prepCount); err != nil {
			return err
		}
		if prepCount != 0 {
			return fmt.Errorf("PREPARED STATEMENT LEAK: leak_plan still exists")
		}
		// 5. LISTEN channels from Tenant A MUST be cleared.
		var chanCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_listening_channels()`).Scan(&chanCount); err != nil {
			return err
		}
		if chanCount != 0 {
			return fmt.Errorf("LISTEN CHANNEL LEAK: %d channels active", chanCount)
		}
		// 6. Session advisory lock from Tenant A MUST have been released.
		var lockCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()`).Scan(&lockCount); err != nil {
			return err
		}
		if lockCount != 0 {
			return fmt.Errorf("ADVISORY LOCK LEAK: %d advisory locks still held on backend", lockCount)
		}
		// 7. Identical SQL `SELECT * FROM shape_diff` with 3 columns (vs Tenant A's 2)
		//    MUST succeed without stale pgx statement/description cache errors!
		var a, c string
		var b int
		if err := tx.QueryRowContext(ctx, `SELECT * FROM shape_diff`).Scan(&a, &b, &c); err != nil {
			return fmt.Errorf("pgx statement/description cache leaked across schemas: %w", err)
		}
		if a != "beta" || b != 2 || c != "extra" {
			return fmt.Errorf("unexpected shape_diff row: (%q, %d, %q)", a, b, c)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("tenant_b verification failed: %v", err)
	}
	if pidA != pidB {
		t.Fatalf("expected physical connection reuse on MaxOpenConns=1 (pidA=%d pidB=%d)", pidA, pidB)
	}

	// Verify session-level search_path did NOT leak outside WithTenantTx.
	p, err := reg.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	var outsideSchema string
	if err := p.DB().QueryRowContext(ctx, `SELECT current_schema()`).Scan(&outsideSchema); err != nil {
		t.Fatal(err)
	}
	if outsideSchema == "s_adv_a" || outsideSchema == "s_adv_b" {
		t.Fatalf("search_path leaked outside tx: %q", outsideSchema)
	}

	// Attack 6: Panic inside WithTenantTx MUST rollback, evict the physical
	// connection (new PID next time), and release all leases.
	beforeEvicts := p.Metrics().DirtyConnsEvicted
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expected panic to propagate")
			}
		}()
		_ = reg.WithTenantTx(ctx, key, "tenant_a", "s_adv_a", nil, func(ctx context.Context, tx *sql.Tx) error {
			_, _ = tx.ExecContext(ctx, `INSERT INTO items (id, owner) VALUES ('panicked', 'tenant_a')`)
			_, _ = tx.ExecContext(ctx, `CREATE TEMP TABLE panic_tmp (x INT)`)
			panic("simulated handler panic")
		})
	}()

	if p.Metrics().DirtyConnsEvicted != beforeEvicts+1 {
		t.Fatalf("expected DirtyConnsEvicted to increment on panic: got %d, want %d", p.Metrics().DirtyConnsEvicted, beforeEvicts+1)
	}
	if p.Metrics().ActiveLeases != 0 {
		t.Fatalf("lease leaked after panic: ActiveLeases=%d", p.Metrics().ActiveLeases)
	}

	var pidAfterPanic int
	err = reg.WithTenantTx(ctx, key, "tenant_a", "s_adv_a", nil, func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pidAfterPanic); err != nil {
			return err
		}
		var cnt int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM items WHERE id = 'panicked'`).Scan(&cnt); err != nil {
			return err
		}
		if cnt != 0 {
			return fmt.Errorf("panicked tx was not rolled back")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("post-panic tx failed: %v", err)
	}
	if pidAfterPanic == pidB {
		t.Fatalf("panicked connection was reused instead of evicted (pid=%d)", pidAfterPanic)
	}
	t.Logf("adversarial session hygiene PASS: reused_pid=%d evicted_to_pid=%d session_resets=%d dirty_evicts=%d",
		pidA, pidAfterPanic, p.Metrics().SessionResets, p.Metrics().DirtyConnsEvicted)
}

func TestAdversarial50TenantsOver4ConnectionsUnderRace(t *testing.T) {
	srv := requirePG(t)

	dbName := fmt.Sprintf("pool_50t_%d", time.Now().UnixNano())
	if err := srv.Exec("postgres", `CREATE DATABASE `+dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = srv.Exec("postgres", `DROP DATABASE IF EXISTS `+dbName+` WITH (FORCE)`)
	})

	const (
		numTenants   = 50
		maxOpenConns = 4
		maxIdleConns = 2
	)

	schemas := make([]string, numTenants)
	setup := make([]string, 0, numTenants*2)
	for i := range numTenants {
		s := fmt.Sprintf("s_t50_%02d", i)
		schemas[i] = s
		setup = append(setup,
			`CREATE SCHEMA `+s,
			`CREATE TABLE `+s+`.items (id TEXT PRIMARY KEY, owner TEXT NOT NULL)`,
		)
	}
	if err := srv.Exec(dbName, setup...); err != nil {
		t.Fatal(err)
	}

	safeDSN, err := SafeSharedDSN(srv.DSN(pgtest.Super, dbName))
	if err != nil {
		t.Fatal(err)
	}

	reg, err := NewRegistry(Config{
		MaxOpenConns:      maxOpenConns,
		MaxIdleConns:      maxIdleConns,
		ConnMaxIdleTime:   time.Minute,
		ConnMaxLifetime:   10 * time.Minute,
		AcquireTimeout:    15 * time.Second,
		MaxWaiters:        256,
		MaxConnsPerTenant: 2,
		Open: func(k Key) (*sql.DB, error) {
			return sql.Open("pgx", safeDSN)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	key, err := KeyFromDSN(safeDSN, "fleet50")
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numTenants*4)
	var peakOpen atomic.Int32

	for i := range numTenants {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			schema := schemas[idx]
			tenant := fmt.Sprintf("tenant-%02d", idx)

			// Malicious schema injection attempt per tenant must fail closed.
			badSchema := fmt.Sprintf(`%s"; DROP SCHEMA s_t50_00 CASCADE;--`, schema)
			if err := reg.WithTenantTx(context.Background(), key, tenant, badSchema, nil, func(context.Context, *sql.Tx) error {
				return nil
			}); !errors.Is(err, ErrInvalidIdentifier) {
				errCh <- fmt.Errorf("%s: malicious schema not rejected: %v", tenant, err)
				return
			}

			for iter := range 6 {
				if p, err := reg.Get(key); err == nil {
					if cur := int32(p.DB().Stats().OpenConnections); cur > peakOpen.Load() {
						peakOpen.Store(cur)
					}
				}

				// 1. Write row + attempt temp table + session GUC + PREPARE pollution.
				rowID := fmt.Sprintf("row-%d", iter)
				err := reg.WithTenantTx(context.Background(), key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					var curSchema string
					if err := tx.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&curSchema); err != nil {
						return err
					}
					if curSchema != schema {
						return fmt.Errorf("CROSS-TENANT SCHEMA LEAK: want %q got %q", schema, curSchema)
					}
					if _, err := tx.ExecContext(ctx, `INSERT INTO items (id, owner) VALUES ($1, $2)`, rowID, tenant); err != nil {
						return err
					}
					if iter%2 == 0 {
						if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE items (id TEXT, owner TEXT)`); err != nil {
							return err
						}
						if _, err := tx.ExecContext(ctx, `SET app.tenant_leak = '`+tenant+`'`); err != nil {
							return err
						}
						if _, err := tx.ExecContext(ctx, `PREPARE p_leak AS SELECT 1`); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					errCh <- fmt.Errorf("%s write %d: %w", tenant, iter, err)
					return
				}

				// 2. Deliberate SQL error / aborted transaction.
				_ = reg.WithTenantTx(context.Background(), key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					_, err := tx.ExecContext(ctx, `SELECT 1 / 0`)
					return err
				})

				// 3. Deliberate mid-transaction context cancellation.
				if iter == 2 {
					cctx, cancel := context.WithCancel(context.Background())
					_ = reg.WithTenantTx(cctx, key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
						cancel()
						_, err := tx.ExecContext(ctx, `SELECT pg_sleep(0.05)`)
						return err
					})
				}

				// 4. Verify zero cross-tenant data, temp table, GUC, or prepared statement leakage.
				err = reg.WithTenantTx(context.Background(), key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					var foreign int
					if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM items WHERE owner <> $1`, tenant).Scan(&foreign); err != nil {
						return err
					}
					if foreign != 0 {
						return fmt.Errorf("CROSS-TENANT DATA LEAK in %s: %d foreign rows", schema, foreign)
					}
					var tempCnt int
					if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_class WHERE relnamespace = pg_my_temp_schema()`).Scan(&tempCnt); err != nil {
						return err
					}
					if tempCnt != 0 {
						return fmt.Errorf("TEMP TABLE LEAK in %s: %d temp objects on session", schema, tempCnt)
					}
					var leakedGUC sql.NullString
					if err := tx.QueryRowContext(ctx, `SELECT current_setting('app.tenant_leak', true)`).Scan(&leakedGUC); err != nil {
						return err
					}
					if leakedGUC.Valid && leakedGUC.String != "" {
						return fmt.Errorf("GUC LEAK in %s: %q", schema, leakedGUC.String)
					}
					var prepCnt int
					if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_prepared_statements WHERE name = 'p_leak'`).Scan(&prepCnt); err != nil {
						return err
					}
					if prepCnt != 0 {
						return fmt.Errorf("PREPARED STATEMENT LEAK in %s: %d", schema, prepCnt)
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

	if err := reg.CheckBudget(maxOpenConns); err != nil {
		t.Fatalf("fleet budget check failed: %v", err)
	}
	m := reg.Metrics()
	if m.TotalOpenConns > maxOpenConns || int(peakOpen.Load()) > maxOpenConns {
		t.Fatalf("exceeded connection bound %d (current=%d peak=%d)", maxOpenConns, m.TotalOpenConns, peakOpen.Load())
	}
	if m.TotalIdle > maxIdleConns {
		t.Fatalf("idle %d exceeded MaxIdleConns %d", m.TotalIdle, maxIdleConns)
	}
	if m.TotalActiveLeases != 0 || m.TotalCurrentWaiters != 0 || m.TotalSuspectedLeaks != 0 {
		t.Fatalf("unexpected residual state: active=%d waiters=%d leaks=%d",
			m.TotalActiveLeases, m.TotalCurrentWaiters, m.TotalSuspectedLeaks)
	}
	if m.TotalSessionResets == 0 {
		t.Fatalf("expected TotalSessionResets > 0")
	}
	if m.TotalDirtyConnsEvicted == 0 {
		t.Fatalf("expected TotalDirtyConnsEvicted > 0 from mid-tx cancellations")
	}
	if m.TotalAcquireWaitCount == 0 || m.TotalAcquireWaitDuration <= 0 {
		t.Fatalf("expected contention wait telemetry > 0 (count=%d dur=%v)", m.TotalAcquireWaitCount, m.TotalAcquireWaitDuration)
	}

	rawJSON, err := reg.SnapshotJSON()
	if err != nil {
		t.Fatalf("SnapshotJSON failed: %v", err)
	}
	var decoded RegistryMetrics
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("SnapshotJSON invalid JSON: %v", err)
	}
	if decoded.TotalMaxOpenConns != maxOpenConns || decoded.TotalSessionResets != m.TotalSessionResets {
		t.Fatalf("decoded JSON mismatch: %+v vs %+v", decoded, m)
	}

	t.Logf("50 tenants over %d conns PASS: peak_open=%d acquire_total=%d wait_count=%d wait_dur=%v session_resets=%d dirty_evicted=%d",
		maxOpenConns, peakOpen.Load(), m.TotalAcquireTotal, m.TotalAcquireWaitCount, m.TotalAcquireWaitDuration,
		m.TotalSessionResets, m.TotalDirtyConnsEvicted)
}

// --- Pure-Go unit mock database/sql/driver for deterministic offline verification ---

type mockSQLState struct {
	mu              sync.Mutex
	nextConnID      int64
	openConns       int64
	closedConns     int64
	execLog         map[int64][]string
	failFirstBegin  atomic.Bool
	failDiscardNext atomic.Bool
}

type mockDriver struct {
	state *mockSQLState
}

func (d *mockDriver) Open(name string) (driver.Conn, error) {
	d.state.mu.Lock()
	defer d.state.mu.Unlock()
	d.state.nextConnID++
	id := d.state.nextConnID
	d.state.openConns++
	if d.state.execLog == nil {
		d.state.execLog = make(map[int64][]string)
	}
	return &mockConn{id: id, state: d.state}, nil
}

type mockConn struct {
	id    int64
	state *mockSQLState
}

func (c *mockConn) Prepare(query string) (driver.Stmt, error) { return mockStmt{}, nil }
func (c *mockConn) Begin() (driver.Tx, error)                 { return c.BeginTx(context.Background(), driver.TxOptions{}) }
func (c *mockConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.state.failFirstBegin.CompareAndSwap(true, false) {
		return nil, driver.ErrBadConn
	}
	return &mockTx{conn: c}, nil
}
func (c *mockConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.mu.Lock()
	c.state.execLog[c.id] = append(c.state.execLog[c.id], query)
	c.state.mu.Unlock()
	if strings.EqualFold(strings.TrimSpace(query), "DISCARD ALL") && c.state.failDiscardNext.CompareAndSwap(true, false) {
		return nil, errors.New("mock discard failed")
	}
	return driver.RowsAffected(1), nil
}
func (c *mockConn) Close() error {
	c.state.mu.Lock()
	c.state.closedConns++
	c.state.openConns--
	c.state.mu.Unlock()
	return nil
}

type mockTx struct{ conn *mockConn }

func (t *mockTx) Commit() error   { return nil }
func (t *mockTx) Rollback() error { return nil }

type mockStmt struct{}

func (mockStmt) Close() error                               { return nil }
func (mockStmt) NumInput() int                              { return -1 }
func (mockStmt) Exec([]driver.Value) (driver.Result, error) { return driver.RowsAffected(1), nil }
func (mockStmt) Query([]driver.Value) (driver.Rows, error)  { return nil, io.EOF }

var (
	mockRegisterOnce sync.Once
	mockStatesMu     sync.Mutex
	mockStates       = map[string]*mockSQLState{}
)

type dispatchMockDriver struct{}

func (dispatchMockDriver) Open(name string) (driver.Conn, error) {
	mockStatesMu.Lock()
	st := mockStates[name]
	mockStatesMu.Unlock()
	return (&mockDriver{state: st}).Open(name)
}

func openMockSQLDB(t *testing.T, name string) (*sql.DB, *mockSQLState) {
	t.Helper()
	mockRegisterOnce.Do(func() {
		sql.Register("orm_pool_mock", dispatchMockDriver{})
	})
	st := &mockSQLState{}
	mockStatesMu.Lock()
	mockStates[name] = st
	mockStatesMu.Unlock()
	t.Cleanup(func() {
		mockStatesMu.Lock()
		delete(mockStates, name)
		mockStatesMu.Unlock()
	})
	db, err := sql.Open("orm_pool_mock", name)
	if err != nil {
		t.Fatal(err)
	}
	return db, st
}

func TestUnitMockDriverSessionHygieneDirtyEvictionAndBudgetMetrics(t *testing.T) {
	var state *mockSQLState
	reg, err := NewRegistry(Config{
		MaxOpenConns:      2,
		MaxIdleConns:      2,
		MaxConnsPerTenant: 1,
		MaxWaiters:        8,
		AcquireTimeout:    2 * time.Second,
		Open: func(k Key) (*sql.DB, error) {
			db, st := openMockSQLDB(t, "unit_hygiene_"+k.IsolationClass)
			state = st
			return db, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	key := Key{Endpoint: "mock:5432/db", Role: "app", IsolationClass: "unit", CredHash: "deadbeef1234"}

	// 1. Normal WithTenantTx executes SET LOCAL search_path = "<schema>", pg_temp
	//    and DISCARD ALL on the exact same physical connection.
	err = reg.WithTenantTx(context.Background(), key, "t1", "s_unit_1", nil, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "SELECT 1")
		return err
	})
	if err != nil {
		t.Fatalf("normal WithTenantTx failed: %v", err)
	}
	state.mu.Lock()
	log1 := append([]string(nil), state.execLog[1]...)
	closedAfterNormal := state.closedConns
	state.mu.Unlock()
	if closedAfterNormal != 0 {
		t.Fatalf("healthy connection should be returned to pool, not closed (closed=%d)", closedAfterNormal)
	}
	if len(log1) != 3 || log1[0] != `SET LOCAL search_path = "s_unit_1", pg_temp` || log1[1] != "SELECT 1" || log1[2] != "DISCARD ALL" {
		t.Fatalf("unexpected SQL sequence on conn 1: %#v", log1)
	}

	// 2. Pre-callback driver.ErrBadConn retries transparently on a fresh connection.
	state.failFirstBegin.Store(true)
	err = reg.WithTenantTx(context.Background(), key, "t1", "s_unit_1", nil, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "SELECT 2")
		return err
	})
	if err != nil {
		t.Fatalf("expected transparent retry on pre-callback ErrBadConn, got: %v", err)
	}

	// 3. Session reset failure increments SessionResetErrors + DirtyConnsEvicted and closes physical conn.
	state.failDiscardNext.Store(true)
	err = reg.WithTenantTx(context.Background(), key, "t2", "s_unit_2", nil, func(ctx context.Context, tx *sql.Tx) error {
		return nil
	})
	if err != nil {
		t.Fatalf("tx itself succeeded; reset failure should evict conn silently, got err=%v", err)
	}
	p, _ := reg.Get(key)
	pm := p.Metrics()
	if pm.SessionResetErrors != 1 {
		t.Fatalf("expected SessionResetErrors=1, got %d", pm.SessionResetErrors)
	}
	if pm.DirtyConnsEvicted < 2 {
		t.Fatalf("expected DirtyConnsEvicted >= 2 (ErrBadConn retry + reset error), got %d", pm.DirtyConnsEvicted)
	}

	// 4. Context cancellation inside WithTenantTx MUST evict physical connection.
	beforeEvict := p.Metrics().DirtyConnsEvicted
	cctx, cancel := context.WithCancel(context.Background())
	_ = reg.WithTenantTx(cctx, key, "t3", "s_unit_3", nil, func(ctx context.Context, tx *sql.Tx) error {
		cancel()
		return ctx.Err()
	})
	if p.Metrics().DirtyConnsEvicted != beforeEvict+1 {
		t.Fatalf("expected DirtyConnsEvicted to increment on cancelled ctx: got %d want %d",
			p.Metrics().DirtyConnsEvicted, beforeEvict+1)
	}

	// 5. Active tenant fairness snapshot + CheckBudget enforcement.
	lease1, err := p.Acquire(context.Background(), "tenant_alpha", "s_alpha")
	if err != nil {
		t.Fatal(err)
	}
	defer lease1.Release()

	snap := reg.Metrics()
	if len(snap.Pools) != 1 || len(snap.Pools[0].ActiveTenants) != 1 {
		t.Fatalf("expected 1 active tenant in snapshot, got %+v", snap.Pools)
	}
	at := snap.Pools[0].ActiveTenants[0]
	if at.Tenant != "tenant_alpha" || at.ActiveLeases != 1 || at.Limit != 1 {
		t.Fatalf("unexpected ActiveTenant metrics: %+v", at)
	}

	// Open a physical connection and verify CheckBudget enforces ceiling.
	if err := p.DB().Ping(); err != nil {
		t.Fatal(err)
	}
	if err := reg.CheckBudget(10); err != nil {
		t.Fatalf("CheckBudget(10) unexpected error: %v", err)
	}
	// Force a 2nd open conn via concurrent Conn() so TotalOpenConns == 2 > budget 1.
	c1, err := p.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := p.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if err := reg.CheckBudget(1); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when 2 conns open with budget 1, got %v", err)
	}
}
