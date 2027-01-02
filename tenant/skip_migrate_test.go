package tenant_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"hanzo.ai/orm/tenant"
)

// ddlKeywords are SQL tokens that SkipMigrate validation mode must never issue.
var ddlKeywords = []string{
	"CREATE ",
	"ALTER ",
	"DROP ",
	"GRANT ",
	"REVOKE ",
	"CREATE POLICY",
	"DROP POLICY",
	"COMMENT ON POLICY",
	"SET ROLE",
	"PG_ADVISORY_XACT_LOCK",
}

func assertZeroDDL(t *testing.T, stmts []string) {
	t.Helper()
	for _, s := range stmts {
		up := strings.ToUpper(strings.TrimSpace(s))
		for _, kw := range ddlKeywords {
			if strings.Contains(up, kw) {
				t.Fatalf("unexpected DDL/lock/role statement executed under SkipMigrate: %q (matched %q)", s, kw)
			}
		}
		if strings.Contains(up, "SET_CONFIG") && strings.Contains(strings.ToLower(s), "_owner") {
			t.Fatalf("unexpected owner role switch executed under SkipMigrate: %q", s)
		}
	}
}

// ---- Recording wrapper around a real database/sql driver (used for SQLite)

type sqlRecorder struct {
	mu    sync.Mutex
	stmts []string
}

func (r *sqlRecorder) record(q string) {
	r.mu.Lock()
	r.stmts = append(r.stmts, q)
	r.mu.Unlock()
}

func (r *sqlRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.stmts))
	copy(out, r.stmts)
	return out
}

func (r *sqlRecorder) reset() {
	r.mu.Lock()
	r.stmts = nil
	r.mu.Unlock()
}

type recordingConnector struct {
	drv driver.Driver
	dsn string
	rec *sqlRecorder
}

func (c *recordingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	raw, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &recordingConn{Conn: raw, rec: c.rec}, nil
}

func (c *recordingConnector) Driver() driver.Driver { return c.drv }

type recordingConn struct {
	driver.Conn
	rec *sqlRecorder
}

func (c *recordingConn) Prepare(query string) (driver.Stmt, error) {
	c.rec.record(query)
	return c.Conn.Prepare(query)
}

func (c *recordingConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	c.rec.record(query)
	if pc, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext(ctx, query)
	}
	return c.Conn.Prepare(query)
}

func (c *recordingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.rec.record(query)
	if ec, ok := c.Conn.(driver.ExecerContext); ok {
		return ec.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *recordingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.rec.record(query)
	if qc, ok := c.Conn.(driver.QueryerContext); ok {
		return qc.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *recordingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if bt, ok := c.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return c.Conn.Begin()
}

func openRecordedSQLite(t *testing.T, path string) (*sql.DB, *sqlRecorder) {
	t.Helper()
	probe, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	drv := probe.Driver()
	_ = probe.Close()

	rec := &sqlRecorder{}
	db := sql.OpenDB(&recordingConnector{drv: drv, dsn: path, rec: rec})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db, rec
}

func TestSkipMigrateSQLiteMissingTable(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "fresh.db")
	db, rec := openRecordedSQLite(t, path)

	_, err := tenant.Open(ctx, tenant.Config{
		Driver:      "sqlite",
		DB:          db,
		Tables:      []tenant.Table{spaces},
		Tenant:      orgOf,
		SkipMigrate: true,
	})
	if !errors.Is(err, tenant.ErrSchemaDrift) {
		t.Fatalf("SkipMigrate on fresh db: got %v, want ErrSchemaDrift", err)
	}
	if !strings.Contains(err.Error(), "spaces") {
		t.Fatalf("SkipMigrate error should name missing table spaces: %v", err)
	}
	assertZeroDDL(t, rec.snapshot())

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'spaces'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("SkipMigrate created table on unmigrated db: count=%d err=%v", count, err)
	}
}

func TestSkipMigrateSQLiteMissingColumnAndIndex(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "drift.db")

	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	raw.SetMaxOpenConns(1)
	defer raw.Close()

	// Dedicated migrator initializes the schema once.
	if _, err := tenant.Open(ctx, tenant.Config{
		Driver: "sqlite",
		DB:     raw,
		Tables: []tenant.Table{spaces},
		Tenant: orgOf,
	}); err != nil {
		t.Fatalf("initial migrate: %v", err)
	}

	watched, rec := openRecordedSQLite(t, path)

	// 1. Missing declared column must fail fast with ErrSchemaDrift and zero DDL.
	withExtraCol := spaces
	withExtraCol.Fields = append(append([]tenant.Field(nil), spaces.Fields...), tenant.Field{
		Name:    "tier",
		Type:    tenant.Text,
		Default: "free",
	})
	_, err = tenant.Open(ctx, tenant.Config{
		Driver:      "sqlite",
		DB:          watched,
		Tables:      []tenant.Table{withExtraCol},
		Tenant:      orgOf,
		SkipMigrate: true,
	})
	if !errors.Is(err, tenant.ErrSchemaDrift) {
		t.Fatalf("missing column under SkipMigrate: got %v, want ErrSchemaDrift", err)
	}
	if !strings.Contains(err.Error(), "tier") || !strings.Contains(err.Error(), "spaces") {
		t.Fatalf("missing column error should name table and column: %v", err)
	}
	assertZeroDDL(t, rec.snapshot())

	var colExists int
	if err := raw.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('spaces') WHERE name = 'tier'`).Scan(&colExists); err != nil || colExists != 0 {
		t.Fatalf("SkipMigrate altered table to add missing column: colExists=%d err=%v", colExists, err)
	}

	// 2. Missing declared index must fail fast with ErrSchemaDrift and zero DDL.
	rec.reset()
	withExtraIdx := spaces
	withExtraIdx.Index = append(append([][]string(nil), spaces.Index...), []string{"seats"})
	_, err = tenant.Open(ctx, tenant.Config{
		Driver:      "sqlite",
		DB:          watched,
		Tables:      []tenant.Table{withExtraIdx},
		Tenant:      orgOf,
		SkipMigrate: true,
	})
	if !errors.Is(err, tenant.ErrSchemaDrift) {
		t.Fatalf("missing index under SkipMigrate: got %v, want ErrSchemaDrift", err)
	}
	if !strings.Contains(err.Error(), "ix_spaces_seats") {
		t.Fatalf("missing index error should name ix_spaces_seats: %v", err)
	}
	assertZeroDDL(t, rec.snapshot())
}

func TestSkipMigrateSQLiteMigratedAllowsReadsAndWritesZeroDDL(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "migrated.db")

	migratorRaw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	migratorRaw.SetMaxOpenConns(1)
	defer migratorRaw.Close()

	migrated, err := tenant.Open(ctx, tenant.Config{
		Driver: "sqlite",
		DB:     migratorRaw,
		Tables: []tenant.Table{spaces},
		Tenant: orgOf,
	})
	if err != nil {
		t.Fatalf("initial migrate: %v", err)
	}
	must(t, migrated.Insert(as("acme"), "spaces", space{ID: "s1", Slug: "home", Name: "Home", Seats: 2}))

	// 1. Read-only handle (PRAGMA query_only = ON) with SkipMigrate succeeds and reads.
	ro, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	ro.SetMaxOpenConns(1)
	defer ro.Close()
	if _, err := ro.Exec(`PRAGMA query_only = ON`); err != nil {
		t.Fatal(err)
	}
	roDB, err := tenant.Open(ctx, tenant.Config{
		Driver:      "sqlite",
		DB:          ro,
		Tables:      []tenant.Table{spaces},
		Tenant:      orgOf,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("SkipMigrate on migrated query_only db: %v", err)
	}
	got, err := roDB.Select[space]("spaces").Where(tenant.Eq("id", "s1")).One(as("acme"))
	if err != nil || got.Name != "Home" {
		t.Fatalf("read via query_only SkipMigrate store: got=%+v err=%v", got, err)
	}

	// 2. Writable serving replica handle with SkipMigrate succeeds with zero DDL
	// and performs normal tenant-scoped reads and writes with zero DDL.
	servingRaw, rec := openRecordedSQLite(t, path)
	servingDB, err := tenant.Open(ctx, tenant.Config{
		Driver:      "sqlite",
		DB:          servingRaw,
		Tables:      []tenant.Table{spaces},
		Tenant:      orgOf,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("SkipMigrate on migrated writable db: %v", err)
	}
	assertZeroDDL(t, rec.snapshot())

	// Write as acme and globex, verify tenant isolation and zero DDL.
	must(t, servingDB.Insert(as("acme"), "spaces", space{ID: "s2", Slug: "work", Name: "Work", Seats: 5}))
	must(t, servingDB.Insert(as("globex"), "spaces", space{ID: "s1", Slug: "home", Name: "Globex Home", Seats: 10}))
	if _, err := servingDB.Update(as("acme"), "spaces", tenant.Row{"name": "Work Updated"}, tenant.Eq("id", "s2")); err != nil {
		t.Fatalf("tenant update via SkipMigrate store: %v", err)
	}
	acmeRows, err := servingDB.Select[space]("spaces").OrderBy("id").All(as("acme"))
	if err != nil || len(acmeRows) != 2 || acmeRows[1].Name != "Work Updated" {
		t.Fatalf("acme rows: got=%+v err=%v", acmeRows, err)
	}
	globexRows, err := servingDB.Select[space]("spaces").All(as("globex"))
	if err != nil || len(globexRows) != 1 || globexRows[0].Name != "Globex Home" {
		t.Fatalf("globex rows: got=%+v err=%v", globexRows, err)
	}
	if _, err := servingDB.Delete(as("acme"), "spaces", tenant.Eq("id", "s2")); err != nil {
		t.Fatalf("tenant delete via SkipMigrate store: %v", err)
	}
	assertZeroDDL(t, rec.snapshot())
}

// ---- Deterministic Hanzo SQL ("pgx") dialect driver stub for SkipMigrate tests

type pgMockState struct {
	login         string
	ownerMember   bool
	schemaExists  bool
	schemaUsage   bool
	tableExists   bool
	owner         string
	rls           bool
	forced        bool
	rights        bool
	excess        bool
	columns       string
	key           string
	leads         string
	policies      [][2]string
	restrictive   int
	mu            sync.Mutex
	stmts         []string
	txReadOnlyOps []bool
}

func (s *pgMockState) recordStmt(q string) {
	s.mu.Lock()
	s.stmts = append(s.stmts, q)
	s.mu.Unlock()
}

func (s *pgMockState) recordTx(ro bool) {
	s.mu.Lock()
	s.txReadOnlyOps = append(s.txReadOnlyOps, ro)
	s.mu.Unlock()
}

func (s *pgMockState) snapshot() ([]string, []bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stmts := append([]string(nil), s.stmts...)
	txs := append([]bool(nil), s.txReadOnlyOps...)
	return stmts, txs
}

type pgMockConnector struct{ st *pgMockState }

func (c *pgMockConnector) Connect(context.Context) (driver.Conn, error) {
	return &pgMockConn{st: c.st}, nil
}
func (c *pgMockConnector) Driver() driver.Driver { return nil }

type pgMockConn struct{ st *pgMockState }

func (c *pgMockConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *pgMockConn) Close() error                        { return nil }
func (c *pgMockConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *pgMockConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.st.recordTx(opts.ReadOnly)
	return &pgMockTx{}, nil
}

func (c *pgMockConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	c.st.recordStmt(q)
	return driver.RowsAffected(0), fmt.Errorf("unexpected ExecContext under SkipMigrate: %s", q)
}

func (c *pgMockConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.st.recordStmt(q)
	switch {
	case strings.Contains(q, "FROM pg_roles r WHERE r.rolname = session_user"):
		return newMockRows([]string{"rolname", "rolsuper", "rolbypassrls", "rolinherit"},
			[][]driver.Value{{c.st.login, false, false, false}}), nil

	case strings.Contains(q, "FROM pg_roles WHERE rolname ="):
		roleName := fmt.Sprint(args[0].Value)
		member := true
		if roleName == c.st.login+"_owner" {
			member = c.st.ownerMember
		}
		return newMockRows([]string{"exists", "rolsuper", "rolbypassrls", "member", "usage"},
			[][]driver.Value{{true, false, false, member, false}}), nil

	case strings.Contains(q, "SELECT pg_has_role("):
		return newMockRows([]string{"member"}, [][]driver.Value{{false}}), nil

	case strings.Contains(q, "FROM pg_namespace WHERE nspname ="):
		return newMockRows([]string{"exists", "usage"},
			[][]driver.Value{{c.st.schemaExists, c.st.schemaUsage}}), nil

	case strings.Contains(q, "AS excess"):
		return newMockRows(
			[]string{"exists", "owner", "rls", "forced", "rights", "excess", "columns", "key", "leads"},
			[][]driver.Value{{
				c.st.tableExists,
				c.st.owner,
				c.st.rls,
				c.st.forced,
				c.st.rights,
				c.st.excess,
				c.st.columns,
				c.st.key,
				c.st.leads,
			}},
		), nil

	case strings.Contains(q, "FROM pg_policy p") && strings.Contains(q, "AND p.polpermissive"):
		rows := make([][]driver.Value, 0, len(c.st.policies))
		for _, p := range c.st.policies {
			rows = append(rows, []driver.Value{p[0], p[1]})
		}
		return newMockRows([]string{"name", "sig"}, rows), nil

	case strings.Contains(q, "FROM pg_policy p") && strings.Contains(q, "NOT p.polpermissive"):
		return newMockRows([]string{"count"}, [][]driver.Value{{int64(c.st.restrictive)}}), nil

	default:
		return nil, fmt.Errorf("unexpected query in Hanzo SQL mock: %s", q)
	}
}

type pgMockTx struct{}

func (*pgMockTx) Commit() error   { return nil }
func (*pgMockTx) Rollback() error { return nil }

type mockRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func newMockRows(cols []string, rows [][]driver.Value) *mockRows {
	return &mockRows{cols: cols, rows: rows}
}

func (r *mockRows) Columns() []string { return r.cols }
func (r *mockRows) Close() error      { return nil }
func (r *mockRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func validPGMockState() *pgMockState {
	return &pgMockState{
		login:        "app",
		ownerMember:  false, // hardened runtime replica login without owner role membership
		schemaExists: true,
		schemaUsage:  true,
		tableExists:  true,
		owner:        "app_owner",
		rls:          true,
		forced:       true,
		rights:       true,
		excess:       false,
		columns:      "org_id,id,slug,name,seats,open,score,blob",
		key:          "org_id,id",
		leads:        "spaces_pkey:org_id,ux_spaces_slug:org_id,ix_spaces_name:org_id",
		policies: [][2]string{
			{"tenant", "app_tenant|orm/tenant 1"},
			{"platform", "app_platform|orm/tenant 1"},
		},
	}
}

func TestSkipMigrateHanzoSQLDialectValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("valid schema succeeds in read-only tx without owner membership or DDL", func(t *testing.T) {
		st := validPGMockState()
		db := sql.OpenDB(&pgMockConnector{st: st})
		defer db.Close()

		if _, err := tenant.Open(ctx, tenant.Config{
			Driver:      "pgx",
			DB:          db,
			Schema:      "cloud_app",
			Tables:      []tenant.Table{spaces},
			Tenant:      orgOf,
			SkipMigrate: true,
		}); err != nil {
			t.Fatalf("SkipMigrate on valid Hanzo SQL schema: %v", err)
		}
		stmts, txs := st.snapshot()
		assertZeroDDL(t, stmts)
		if len(txs) != 1 || !txs[0] {
			t.Fatalf("expected exactly one ReadOnly transaction, got %v", txs)
		}
	})

	t.Run("non-SkipMigrate still requires owner membership", func(t *testing.T) {
		st := validPGMockState() // ownerMember == false
		db := sql.OpenDB(&pgMockConnector{st: st})
		defer db.Close()

		_, err := tenant.Open(ctx, tenant.Config{
			Driver:      "pgx",
			DB:          db,
			Schema:      "cloud_app",
			Tables:      []tenant.Table{spaces},
			Tenant:      orgOf,
			SkipMigrate: false,
		})
		if err == nil || !strings.Contains(err.Error(), "app_owner") {
			t.Fatalf("expected owner membership refusal without SkipMigrate, got %v", err)
		}
	})

	cases := []struct {
		name   string
		mutate func(*pgMockState)
		want   string
	}{
		{
			name:   "missing schema",
			mutate: func(s *pgMockState) { s.schemaExists = false },
			want:   "cloud_app",
		},
		{
			name:   "missing schema USAGE privilege",
			mutate: func(s *pgMockState) { s.schemaUsage = false },
			want:   "USAGE",
		},
		{
			name:   "missing table",
			mutate: func(s *pgMockState) { s.tableExists = false },
			want:   "spaces",
		},
		{
			name:   "missing column",
			mutate: func(s *pgMockState) { s.columns = "org_id,id,slug,name,open,score,blob" },
			want:   "seats",
		},
		{
			name:   "missing declared index",
			mutate: func(s *pgMockState) { s.leads = "spaces_pkey:org_id,ux_spaces_slug:org_id" },
			want:   "ix_spaces_name",
		},
		{
			name:   "missing forced RLS",
			mutate: func(s *pgMockState) { s.forced = false },
			want:   "row-level security",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := validPGMockState()
			tc.mutate(st)
			db := sql.OpenDB(&pgMockConnector{st: st})
			defer db.Close()

			_, err := tenant.Open(ctx, tenant.Config{
				Driver:      "pgx",
				DB:          db,
				Schema:      "cloud_app",
				Tables:      []tenant.Table{spaces},
				Tenant:      orgOf,
				SkipMigrate: true,
			})
			if !errors.Is(err, tenant.ErrSchemaDrift) {
				t.Fatalf("%s: got %v, want ErrSchemaDrift", tc.name, err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%s: error %q should mention %q", tc.name, err.Error(), tc.want)
			}
			stmts, txs := st.snapshot()
			assertZeroDDL(t, stmts)
			if len(txs) != 1 || !txs[0] {
				t.Fatalf("%s: expected one ReadOnly tx, got %v", tc.name, txs)
			}
		})
	}
}

func TestSkipMigrateHanzoSQLIntegration(t *testing.T) {
	onlyPG(t)
	ctx := context.Background()
	schema := fresh()
	pool := pgPool(t, login)

	// Unmigrated schema must fail closed with ErrSchemaDrift.
	if _, err := tenant.Open(ctx, tenant.Config{
		Driver:      "pgx",
		DB:          pool,
		Schema:      schema,
		Tables:      []tenant.Table{spaces},
		Tenant:      orgOf,
		SkipMigrate: true,
	}); !errors.Is(err, tenant.ErrSchemaDrift) {
		t.Fatalf("unmigrated Hanzo SQL schema under SkipMigrate: got %v, want ErrSchemaDrift", err)
	}

	// Dedicated migrator creates schema and tables.
	migrated := mustOpen(t, tenant.Config{
		Driver: "pgx",
		DB:     pool,
		Schema: schema,
		Tables: []tenant.Table{spaces},
		Tenant: orgOf,
	})
	must(t, migrated.Insert(as("acme"), "spaces", space{ID: "s1", Slug: "home", Name: "Home"}))

	// Serving replica opens in SkipMigrate mode and reads/writes normally.
	serving, err := tenant.Open(ctx, tenant.Config{
		Driver:      "pgx",
		DB:          pool,
		Schema:      schema,
		Tables:      []tenant.Table{spaces},
		Tenant:      orgOf,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("migrated Hanzo SQL schema under SkipMigrate: %v", err)
	}
	got, err := serving.Select[space]("spaces").Where(tenant.Eq("id", "s1")).One(as("acme"))
	if err != nil || got.Name != "Home" {
		t.Fatalf("read via Hanzo SQL SkipMigrate store: got=%+v err=%v", got, err)
	}
	must(t, serving.Insert(as("acme"), "spaces", space{ID: "s2", Slug: "work", Name: "Work"}))

	// Missing column fails closed with ErrSchemaDrift without adding it.
	upgraded := spaces
	upgraded.Fields = append(append([]tenant.Field(nil), spaces.Fields...), tenant.Field{
		Name:    "tier",
		Type:    tenant.Text,
		Default: "free",
	})
	if _, err := tenant.Open(ctx, tenant.Config{
		Driver:      "pgx",
		DB:          pool,
		Schema:      schema,
		Tables:      []tenant.Table{upgraded},
		Tenant:      orgOf,
		SkipMigrate: true,
	}); !errors.Is(err, tenant.ErrSchemaDrift) {
		t.Fatalf("missing column on Hanzo SQL under SkipMigrate: got %v, want ErrSchemaDrift", err)
	}
}
