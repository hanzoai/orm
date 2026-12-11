package pool

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type principalCtxKey struct{}

func withPrincipal(ctx context.Context, principal string) context.Context {
	return context.WithValue(ctx, principalCtxKey{}, principal)
}

func principalFrom(ctx context.Context) string {
	v, _ := ctx.Value(principalCtxKey{}).(string)
	return v
}

func TestValidateRoleRejectsInjectionAndReservedRoles(t *testing.T) {
	valid := []string{
		"role_tenant_a",
		"tenant_0001",
		"_least_priv_ro",
		"Role_42",
		strings.Repeat("r", MaxIdentLen),
	}
	for _, r := range valid {
		if err := ValidateRole(r); err != nil {
			t.Errorf("ValidateRole(%q) unexpected error: %v", r, err)
		}
		q, err := QuoteRole(r)
		if err != nil || q != `"`+r+`"` {
			t.Errorf("QuoteRole(%q) = (%q, %v), want (%q, nil)", r, q, err, `"`+r+`"`)
		}
	}

	rejected := []string{
		"",
		"1digit_start",
		strings.Repeat("r", MaxIdentLen+1),
		"none",
		"NONE",
		"None",
		"public",
		"PUBLIC",
		"current_user",
		"CURRENT_USER",
		"current_role",
		"CURRENT_ROLE",
		"session_user",
		"SESSION_USER",
		"pg_read_all_data",
		"PG_EXECUTE_SERVER_PROGRAM",
		"pg_monitor",
		`role_a; DROP SCHEMA s_b CASCADE;--`,
		`role_a" OR "1"="1`,
		`role_a' OR '1'='1`,
		`role_a, postgres`,
		`role_a space`,
		"role_a\x00null",
		"role_a\nRESET ROLE",
		"role_a/*comment*/",
		"role_αβγ",
	}
	for _, bad := range rejected {
		if err := ValidateRole(bad); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("ValidateRole(%q) = %v, want ErrInvalidIdentifier", bad, err)
		}
		if _, err := QuoteRole(bad); !errors.Is(err, ErrInvalidIdentifier) {
			t.Errorf("QuoteRole(%q) = %v, want ErrInvalidIdentifier", bad, err)
		}
	}
}

func TestUnauthorizedTenantRejectedBeforeDBAcquire(t *testing.T) {
	var (
		openCalls atomic.Int32
		state     *mockSQLState
	)
	key := Key{Endpoint: "mock:5432/authz", Role: "app_pool", IsolationClass: "authz", CredHash: "abc123def456"}

	errForbidden := errors.New("principal mismatch")
	reg, err := NewRegistry(Config{
		MaxOpenConns:      2,
		MaxIdleConns:      2,
		MaxConnsPerTenant: 2,
		AcquireTimeout:    2 * time.Second,
		RequireRole:       true,
		TenantAuthorizer: func(ctx context.Context, req TenantAuthRequest) (TenantAuthDecision, error) {
			if principalFrom(ctx) != req.Tenant {
				return TenantAuthDecision{}, errForbidden
			}
			return TenantAuthDecision{Role: "role_" + req.Tenant}, nil
		},
		Open: func(k Key) (*sql.DB, error) {
			openCalls.Add(1)
			db, st := openMockSQLDB(t, "unit_authz_"+k.IsolationClass)
			state = st
			return db, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	// 1. Unauthorized call BEFORE pool is even opened: 0 Open calls, 0 DB conns, 0 SQL.
	fnCalled := false
	err = reg.WithTenantTx(withPrincipal(context.Background(), "tenant_a"), key, "tenant_b", "s_tenant_b", nil, func(ctx context.Context, tx *sql.Tx) error {
		fnCalled = true
		return nil
	})
	if !errors.Is(err, ErrUnauthorizedTenant) || !errors.Is(err, errForbidden) {
		t.Fatalf("expected ErrUnauthorizedTenant wrapping errForbidden, got %v", err)
	}
	if fnCalled {
		t.Fatalf("callback was invoked for unauthorized tenant")
	}
	if openCalls.Load() != 0 {
		t.Fatalf("Config.Open was called %d times on unauthorized request, want 0", openCalls.Load())
	}
	if snap := reg.Metrics(); snap.PoolsOpen != 0 || snap.TotalOpenConns != 0 || snap.TotalAcquireTotal != 0 || snap.TotalAuthzRejects != 1 {
		t.Fatalf("unexpected metrics after pre-open rejection: %+v", snap)
	}

	// 2. Authorized call succeeds and executes SET LOCAL ROLE -> SET LOCAL search_path -> user SQL -> RESET ROLE -> DISCARD ALL.
	err = reg.WithTenantTx(withPrincipal(context.Background(), "tenant_a"), key, "tenant_a", "s_tenant_a", nil, func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(ctx, "SELECT secret FROM secrets")
		return execErr
	})
	if err != nil {
		t.Fatalf("authorized WithTenantTx failed: %v", err)
	}
	if openCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 Open call, got %d", openCalls.Load())
	}
	state.mu.Lock()
	log1 := append([]string(nil), state.execLog[1]...)
	state.mu.Unlock()
	wantSeq := []string{
		`SET LOCAL ROLE "role_tenant_a"`,
		`SET LOCAL search_path = "s_tenant_a", pg_temp`,
		`SELECT secret FROM secrets`,
		`RESET ROLE`,
		`DISCARD ALL`,
	}
	if len(log1) != len(wantSeq) {
		t.Fatalf("SQL sequence mismatch:\n got: %#v\nwant: %#v", log1, wantSeq)
	}
	for i := range wantSeq {
		if log1[i] != wantSeq[i] {
			t.Fatalf("SQL step %d mismatch: got %q, want %q (full: %#v)", i, log1[i], wantSeq[i], log1)
		}
	}

	// 3. Unauthorized call AFTER pool is warm still acquires 0 leases and runs 0 SQL.
	p, err := reg.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	beforeAcquires := p.Metrics().AcquireTotal
	err = reg.WithTenantTx(withPrincipal(context.Background(), "tenant_a"), key, "tenant_b", "s_tenant_b", nil, func(ctx context.Context, tx *sql.Tx) error {
		fnCalled = true
		return nil
	})
	if !errors.Is(err, ErrUnauthorizedTenant) {
		t.Fatalf("expected ErrUnauthorizedTenant, got %v", err)
	}
	if _, err := p.Acquire(withPrincipal(context.Background(), "tenant_a"), "tenant_b", "s_tenant_b"); !errors.Is(err, ErrUnauthorizedTenant) {
		t.Fatalf("expected p.Acquire ErrUnauthorizedTenant, got %v", err)
	}
	if fnCalled {
		t.Fatalf("callback invoked on unauthorized warm-pool request")
	}
	if p.Metrics().AcquireTotal != beforeAcquires {
		t.Fatalf("AcquireTotal changed on unauthorized requests: got %d, want %d", p.Metrics().AcquireTotal, beforeAcquires)
	}
	state.mu.Lock()
	logAfterReject := append([]string(nil), state.execLog[1]...)
	state.mu.Unlock()
	if len(logAfterReject) != len(wantSeq) {
		t.Fatalf("SQL executed despite authorization rejection: %#v", logAfterReject)
	}
	if m := reg.Metrics(); m.TotalAuthzRejects != 3 || m.TotalRoleSwitches != 1 {
		t.Fatalf("unexpected authz/role metrics: rejects=%d switches=%d", m.TotalAuthzRejects, m.TotalRoleSwitches)
	}
}

func TestRequireRoleConflictingRolesAndDisableResetStillResetsRole(t *testing.T) {
	key := Key{Endpoint: "mock:5432/policy", Role: "app_pool", IsolationClass: "policy", CredHash: "fedcba987654"}

	// Case A: RequireRole=true with empty resolved role fails closed before Open.
	var opens atomic.Int32
	regReq, err := NewRegistry(Config{
		RequireRole: true,
		Open: func(k Key) (*sql.DB, error) {
			opens.Add(1)
			db, _ := openMockSQLDB(t, "unit_req_role")
			return db, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = regReq.Close() }()

	if err := regReq.WithTenantTx(context.Background(), key, "t1", "s_t1", nil, func(context.Context, *sql.Tx) error {
		return nil
	}); !errors.Is(err, ErrUnauthorizedTenant) {
		t.Fatalf("RequireRole with no role: got %v, want ErrUnauthorizedTenant", err)
	}
	if opens.Load() != 0 {
		t.Fatalf("expected 0 Open calls when RequireRole fails closed, got %d", opens.Load())
	}

	// Case B: Conflicting roles from TenantAuthorizer vs RoleResolver fail closed.
	regConflict, err := NewRegistry(Config{
		TenantAuthorizer: func(context.Context, TenantAuthRequest) (TenantAuthDecision, error) {
			return TenantAuthDecision{Role: "role_a"}, nil
		},
		RoleResolver: StaticRoleMap(map[string]string{"t1": "role_b"}),
		Open: func(k Key) (*sql.DB, error) {
			opens.Add(1)
			db, _ := openMockSQLDB(t, "unit_conflict_role")
			return db, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = regConflict.Close() }()

	if err := regConflict.WithTenantTx(context.Background(), key, "t1", "s_t1", nil, func(context.Context, *sql.Tx) error {
		return nil
	}); !errors.Is(err, ErrUnauthorizedTenant) {
		t.Fatalf("conflicting roles: got %v, want ErrUnauthorizedTenant", err)
	}
	if opens.Load() != 0 {
		t.Fatalf("expected 0 Open calls on role conflict, got %d", opens.Load())
	}

	// Case C: StaticRoleMap rejects unmapped tenant and invalid/malicious role fails closed.
	regBadRole, err := NewRegistry(Config{
		RoleResolver: StaticRoleMap(map[string]string{
			"evil": "none",
		}),
		Open: func(k Key) (*sql.DB, error) {
			opens.Add(1)
			db, _ := openMockSQLDB(t, "unit_bad_role")
			return db, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = regBadRole.Close() }()

	if err := regBadRole.WithTenantTx(context.Background(), key, "unknown", "s_u", nil, func(context.Context, *sql.Tx) error {
		return nil
	}); !errors.Is(err, ErrUnauthorizedTenant) {
		t.Fatalf("unmapped tenant: got %v, want ErrUnauthorizedTenant", err)
	}
	if err := regBadRole.WithTenantTx(context.Background(), key, "evil", "s_evil", nil, func(context.Context, *sql.Tx) error {
		return nil
	}); !errors.Is(err, ErrInvalidIdentifier) {
		t.Fatalf("reserved role 'none': got %v, want ErrInvalidIdentifier", err)
	}
	if opens.Load() != 0 {
		t.Fatalf("expected 0 Open calls on invalid role, got %d", opens.Load())
	}

	// Case D: DisableSessionReset=true STILL executes RESET ROLE when a role was assumed.
	var stateD *mockSQLState
	regNoDiscard, err := NewRegistry(Config{
		MaxOpenConns:        1,
		MaxIdleConns:        1,
		DisableSessionReset: true,
		RoleResolver:        StaticRoleMap(map[string]string{"t1": "role_t1"}),
		Open: func(k Key) (*sql.DB, error) {
			db, st := openMockSQLDB(t, "unit_role_only_reset")
			stateD = st
			return db, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = regNoDiscard.Close() }()

	if err := regNoDiscard.WithTenantTx(context.Background(), key, "t1", "s_t1", nil, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "SELECT 42")
		return err
	}); err != nil {
		t.Fatalf("WithTenantTx with DisableSessionReset + RoleResolver failed: %v", err)
	}
	stateD.mu.Lock()
	logD := append([]string(nil), stateD.execLog[1]...)
	stateD.mu.Unlock()
	wantD := []string{
		`SET LOCAL ROLE "role_t1"`,
		`SET LOCAL search_path = "s_t1", pg_temp`,
		`SELECT 42`,
		`RESET ROLE`,
	}
	if len(logD) != len(wantD) {
		t.Fatalf("DisableSessionReset role-only reset mismatch:\n got: %#v\nwant: %#v", logD, wantD)
	}
	for i := range wantD {
		if logD[i] != wantD[i] {
			t.Fatalf("step %d mismatch: got %q, want %q", i, logD[i], wantD[i])
		}
	}
}

func TestAdversarialPG16RoleBoundaryBlocksCrossSchemaReadsAndPreventsRoleLeak(t *testing.T) {
	srv := requirePG(t)

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	dbName := "pool_rb_" + suffix
	loginRole := "app_pool_" + suffix
	roleAlpha := "role_alpha_" + suffix
	roleBeta := "role_beta_" + suffix
	roleUngranted := "role_ungranted_" + suffix

	if err := srv.Exec("postgres",
		`CREATE DATABASE `+dbName,
		`CREATE ROLE `+loginRole+` LOGIN NOINHERIT`,
		`CREATE ROLE `+roleAlpha+` NOLOGIN`,
		`CREATE ROLE `+roleBeta+` NOLOGIN`,
		`CREATE ROLE `+roleUngranted+` NOLOGIN`,
		`GRANT `+roleAlpha+` TO `+loginRole,
		`GRANT `+roleBeta+` TO `+loginRole,
		`GRANT CONNECT ON DATABASE `+dbName+` TO `+loginRole,
	); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = srv.Exec("postgres",
			`DROP DATABASE IF EXISTS `+dbName+` WITH (FORCE)`,
			`DROP ROLE IF EXISTS `+loginRole,
			`DROP ROLE IF EXISTS `+roleAlpha,
			`DROP ROLE IF EXISTS `+roleBeta,
			`DROP ROLE IF EXISTS `+roleUngranted,
		)
	})

	// Provision isolated tenant schemas with least-privilege RBAC.
	// Neither PUBLIC nor app_pool_login (NOINHERIT) can read any tenant schema directly.
	if err := srv.Exec(dbName,
		`REVOKE ALL ON SCHEMA public FROM PUBLIC`,

		`CREATE SCHEMA s_rb_alpha`,
		`REVOKE ALL ON SCHEMA s_rb_alpha FROM PUBLIC`,
		`CREATE TABLE s_rb_alpha.secrets (id TEXT PRIMARY KEY, secret TEXT NOT NULL)`,
		`INSERT INTO s_rb_alpha.secrets (id, secret) VALUES ('k1', 'alpha-top-secret')`,
		`GRANT USAGE ON SCHEMA s_rb_alpha TO `+roleAlpha,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA s_rb_alpha TO `+roleAlpha,

		`CREATE SCHEMA s_rb_beta`,
		`REVOKE ALL ON SCHEMA s_rb_beta FROM PUBLIC`,
		`CREATE TABLE s_rb_beta.secrets (id TEXT PRIMARY KEY, secret TEXT NOT NULL)`,
		`INSERT INTO s_rb_beta.secrets (id, secret) VALUES ('k1', 'beta-top-secret')`,
		`GRANT USAGE ON SCHEMA s_rb_beta TO `+roleBeta,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA s_rb_beta TO `+roleBeta,
	); err != nil {
		t.Fatal(err)
	}

	safeDSN, err := SafeSharedDSN(srv.DSN(loginRole, dbName))
	if err != nil {
		t.Fatal(err)
	}
	key, err := KeyFromDSN(safeDSN, "role_boundary")
	if err != nil {
		t.Fatal(err)
	}

	roleMap := map[string]string{
		"alpha": roleAlpha,
		"beta":  roleBeta,
	}

	var openCalls atomic.Int32
	reg, err := NewRegistry(Config{
		MaxOpenConns:      1, // Force physical PG backend reuse across tenants!
		MaxIdleConns:      1,
		MaxConnsPerTenant: 1,
		AcquireTimeout:    5 * time.Second,
		RequireRole:       true,
		TenantAuthorizer: func(ctx context.Context, req TenantAuthRequest) (TenantAuthDecision, error) {
			if principalFrom(ctx) != req.Tenant {
				return TenantAuthDecision{}, fmt.Errorf("principal %q not authorized for tenant %q", principalFrom(ctx), req.Tenant)
			}
			role, ok := roleMap[req.Tenant]
			if !ok {
				return TenantAuthDecision{}, fmt.Errorf("unknown tenant %q", req.Tenant)
			}
			return TenantAuthDecision{Role: role}, nil
		},
		Open: func(k Key) (*sql.DB, error) {
			openCalls.Add(1)
			return sql.Open("pgx", safeDSN)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	ctxAlpha := withPrincipal(context.Background(), "alpha")
	ctxBeta := withPrincipal(context.Background(), "beta")

	// Proof 1: Unauthorized tenant access fails closed BEFORE opening pool or acquiring any PG connection.
	err = reg.WithTenantTx(ctxAlpha, key, "beta", "s_rb_beta", nil, func(ctx context.Context, tx *sql.Tx) error {
		t.Errorf("unauthorized callback should never run")
		return nil
	})
	if !errors.Is(err, ErrUnauthorizedTenant) {
		t.Fatalf("expected ErrUnauthorizedTenant, got %v", err)
	}
	if openCalls.Load() != 0 {
		t.Fatalf("pool opened on unauthorized request: opens=%d", openCalls.Load())
	}

	// Proof 2: Inside Alpha's transaction, SET LOCAL ROLE blocks explicit cross-schema
	// `SELECT * FROM s_rb_beta.secrets` and `INSERT INTO s_rb_beta.secrets` even though
	// both schemas live in the same database on the same shared pool!
	var pidAlpha int
	err = reg.WithTenantTx(ctxAlpha, key, "alpha", "s_rb_alpha", nil, func(ctx context.Context, tx *sql.Tx) error {
		var curUser, sessUser, curSchema, secret string
		if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid(), current_user, session_user, current_schema()`).
			Scan(&pidAlpha, &curUser, &sessUser, &curSchema); err != nil {
			return err
		}
		if curUser != roleAlpha || sessUser != loginRole || curSchema != "s_rb_alpha" {
			return fmt.Errorf("unexpected identity: current_user=%q session_user=%q schema=%q", curUser, sessUser, curSchema)
		}
		if err := tx.QueryRowContext(ctx, `SELECT secret FROM secrets WHERE id = 'k1'`).Scan(&secret); err != nil {
			return err
		}
		if secret != "alpha-top-secret" {
			return fmt.Errorf("unexpected alpha secret %q", secret)
		}

		// Adversarial cross-schema READ attack (explicit schema qualification bypasses search_path,
		// so ONLY the PostgreSQL role boundary can stop it!).
		if _, err := tx.ExecContext(ctx, `SAVEPOINT sp_read_attack`); err != nil {
			return err
		}
		var stolen string
		readAttackErr := tx.QueryRowContext(ctx, `SELECT secret FROM s_rb_beta.secrets WHERE id = 'k1'`).Scan(&stolen)
		if readAttackErr == nil {
			return fmt.Errorf("CROSS-SCHEMA READ BREACH: alpha read beta secret %q", stolen)
		}
		if !strings.Contains(strings.ToLower(readAttackErr.Error()), "permission denied") {
			return fmt.Errorf("expected permission denied for cross-schema read, got: %v", readAttackErr)
		}
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_read_attack`); err != nil {
			return err
		}

		// Adversarial cross-schema WRITE attack.
		if _, err := tx.ExecContext(ctx, `SAVEPOINT sp_write_attack`); err != nil {
			return err
		}
		_, writeAttackErr := tx.ExecContext(ctx, `INSERT INTO s_rb_beta.secrets (id, secret) VALUES ('pwn', 'evil')`)
		if writeAttackErr == nil {
			return fmt.Errorf("CROSS-SCHEMA WRITE BREACH: alpha wrote into s_rb_beta.secrets")
		}
		if !strings.Contains(strings.ToLower(writeAttackErr.Error()), "permission denied") {
			return fmt.Errorf("expected permission denied for cross-schema write, got: %v", writeAttackErr)
		}
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_write_attack`); err != nil {
			return err
		}

		// Adversarial session-level persistence attempt: SET ROLE (without LOCAL), GUC, temp table.
		if _, err := tx.ExecContext(ctx, `SET ROLE `+roleAlpha); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `SET app.role_leak = 'alpha_leaked'`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE role_tmp (x INT)`); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("alpha role-boundary tx failed: %v", err)
	}

	// Proof 3: Immediately after Alpha commits, inspect the REUSED physical connection directly.
	// RESET ROLE + DISCARD ALL MUST have restored current_user to NOINHERIT app_pool_login,
	// wiped GUCs & temp tables, and stripped all tenant privileges!
	p, err := reg.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	var outsidePID int
	var outsideUser string
	var leakedGUC sql.NullString
	var tempCnt int
	if err := p.DB().QueryRowContext(context.Background(),
		`SELECT pg_backend_pid(), current_user, current_setting('app.role_leak', true), (SELECT COUNT(*) FROM pg_tables WHERE schemaname LIKE 'pg_temp%')`).
		Scan(&outsidePID, &outsideUser, &leakedGUC, &tempCnt); err != nil {
		t.Fatal(err)
	}
	if outsidePID != pidAlpha {
		t.Fatalf("expected physical backend reuse on MaxOpenConns=1: outsidePID=%d pidAlpha=%d", outsidePID, pidAlpha)
	}
	if outsideUser != loginRole {
		t.Fatalf("ROLE LEAK outside tx: current_user=%q, want %q", outsideUser, loginRole)
	}
	if leakedGUC.Valid && leakedGUC.String != "" {
		t.Fatalf("GUC LEAK outside tx: app.role_leak=%q", leakedGUC.String)
	}
	if tempCnt != 0 {
		t.Fatalf("TEMP TABLE LEAK outside tx: %d temp tables remain", tempCnt)
	}
	// Verify NOINHERIT login role itself cannot read either tenant schema!
	var shouldFail string
	if err := p.DB().QueryRowContext(context.Background(), `SELECT secret FROM s_rb_alpha.secrets WHERE id = 'k1'`).Scan(&shouldFail); err == nil {
		t.Fatalf("NOINHERIT login role unexpectedly read s_rb_alpha.secrets: %q", shouldFail)
	}

	// Proof 4: Beta reuses the EXACT same physical backend (pidBeta == pidAlpha),
	// assumes role_beta, reads its own secret, and is blocked from s_rb_alpha.secrets!
	var pidBeta int
	err = reg.WithTenantTx(ctxBeta, key, "beta", "s_rb_beta", nil, func(ctx context.Context, tx *sql.Tx) error {
		var curUser, curSchema, secret string
		if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid(), current_user, current_schema()`).
			Scan(&pidBeta, &curUser, &curSchema); err != nil {
			return err
		}
		if curUser != roleBeta || curSchema != "s_rb_beta" {
			return fmt.Errorf("unexpected beta identity: current_user=%q schema=%q", curUser, curSchema)
		}
		if err := tx.QueryRowContext(ctx, `SELECT secret FROM secrets WHERE id = 'k1'`).Scan(&secret); err != nil {
			return err
		}
		if secret != "beta-top-secret" {
			return fmt.Errorf("unexpected beta secret %q", secret)
		}
		if _, err := tx.ExecContext(ctx, `SAVEPOINT sp_beta_attack`); err != nil {
			return err
		}
		var stolen string
		attackErr := tx.QueryRowContext(ctx, `SELECT secret FROM s_rb_alpha.secrets WHERE id = 'k1'`).Scan(&stolen)
		if attackErr == nil {
			return fmt.Errorf("CROSS-SCHEMA READ BREACH: beta read alpha secret %q", stolen)
		}
		if !strings.Contains(strings.ToLower(attackErr.Error()), "permission denied") {
			return fmt.Errorf("expected permission denied for beta->alpha read, got: %v", attackErr)
		}
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_beta_attack`); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("beta role-boundary tx failed: %v", err)
	}
	if pidBeta != pidAlpha {
		t.Fatalf("expected physical backend reuse across alpha->beta: pidAlpha=%d pidBeta=%d", pidAlpha, pidBeta)
	}

	// Proof 5: Attempting to switch to an ungranted role fails closed in PG before fn runs and evicts the conn.
	regEsc, err := NewRegistry(Config{
		MaxOpenConns: 1,
		MaxIdleConns: 1,
		RequireRole:  true,
		RoleResolver: StaticRoleMap(map[string]string{"alpha": roleUngranted}),
		Open: func(k Key) (*sql.DB, error) {
			return sql.Open("pgx", safeDSN)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = regEsc.Close() }()

	escFnCalled := false
	err = regEsc.WithTenantTx(context.Background(), key, "alpha", "s_rb_alpha", nil, func(ctx context.Context, tx *sql.Tx) error {
		escFnCalled = true
		return nil
	})
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "permission denied") {
		t.Fatalf("expected PostgreSQL permission denied for ungranted role, got: %v", err)
	}
	if escFnCalled {
		t.Fatalf("callback ran despite failed SET LOCAL ROLE")
	}
	if em := regEsc.Metrics(); em.TotalDirtyConnsEvicted < 1 {
		t.Fatalf("expected dirty conn eviction on failed SET LOCAL ROLE, got %+v", em)
	}

	t.Logf("PG16 role-boundary PASS: reused_pid=%d authz_rejects=%d role_switches=%d session_resets=%d",
		pidAlpha, reg.Metrics().TotalAuthzRejects, reg.Metrics().TotalRoleSwitches, reg.Metrics().TotalSessionResets)
}

func TestAdversarialPG16Concurrent20RolesOver4ConnsUnderRace(t *testing.T) {
	srv := requirePG(t)

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	dbName := "pool_rb20_" + suffix
	loginRole := "app_rb20_" + suffix
	const (
		numTenants   = 20
		maxOpenConns = 4
	)

	clusterStmts := []string{
		`CREATE DATABASE ` + dbName,
		`CREATE ROLE ` + loginRole + ` LOGIN NOINHERIT`,
		`GRANT CONNECT ON DATABASE ` + dbName + ` TO ` + loginRole,
	}
	dropStmts := []string{
		`DROP DATABASE IF EXISTS ` + dbName + ` WITH (FORCE)`,
		`DROP ROLE IF EXISTS ` + loginRole,
	}
	roleNames := make([]string, numTenants)
	schemaNames := make([]string, numTenants)
	dbStmts := []string{`REVOKE ALL ON SCHEMA public FROM PUBLIC`}

	for i := range numTenants {
		r := fmt.Sprintf("role_r20_%02d_%s", i, suffix)
		s := fmt.Sprintf("s_r20_%02d", i)
		roleNames[i] = r
		schemaNames[i] = s
		clusterStmts = append(clusterStmts,
			`CREATE ROLE `+r+` NOLOGIN`,
			`GRANT `+r+` TO `+loginRole,
		)
		dropStmts = append(dropStmts, `DROP ROLE IF EXISTS `+r)
		dbStmts = append(dbStmts,
			`CREATE SCHEMA `+s,
			`REVOKE ALL ON SCHEMA `+s+` FROM PUBLIC`,
			`CREATE TABLE `+s+`.secrets (id INT PRIMARY KEY, owner TEXT NOT NULL)`,
			fmt.Sprintf(`INSERT INTO %s.secrets VALUES (1, 'tenant_%02d')`, s, i),
			`GRANT USAGE ON SCHEMA `+s+` TO `+r,
			`GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA `+s+` TO `+r,
		)
	}
	if err := srv.Exec("postgres", clusterStmts...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = srv.Exec("postgres", dropStmts...)
	})
	if err := srv.Exec(dbName, dbStmts...); err != nil {
		t.Fatal(err)
	}

	safeDSN, err := SafeSharedDSN(srv.DSN(loginRole, dbName))
	if err != nil {
		t.Fatal(err)
	}
	key, err := KeyFromDSN(safeDSN, "rb20")
	if err != nil {
		t.Fatal(err)
	}

	roleMap := make(map[string]string, numTenants)
	for i := range numTenants {
		roleMap[fmt.Sprintf("tenant_%02d", i)] = roleNames[i]
	}

	reg, err := NewRegistry(Config{
		MaxOpenConns:      maxOpenConns,
		MaxIdleConns:      2,
		MaxWaiters:        128,
		MaxConnsPerTenant: 2,
		AcquireTimeout:    15 * time.Second,
		RequireRole:       true,
		TenantAuthorizer: func(ctx context.Context, req TenantAuthRequest) (TenantAuthDecision, error) {
			if principalFrom(ctx) != req.Tenant {
				return TenantAuthDecision{}, ErrUnauthorizedTenant
			}
			return TenantAuthDecision{}, nil
		},
		RoleResolver: StaticRoleMap(roleMap),
		Open: func(k Key) (*sql.DB, error) {
			return sql.Open("pgx", safeDSN)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Close() }()

	var wg sync.WaitGroup
	errCh := make(chan error, numTenants*4)

	for i := range numTenants {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tenant := fmt.Sprintf("tenant_%02d", idx)
			schema := schemaNames[idx]
			otherIdx := (idx + 1) % numTenants
			otherTenant := fmt.Sprintf("tenant_%02d", otherIdx)
			otherSchema := schemaNames[otherIdx]
			ctx := withPrincipal(context.Background(), tenant)

			// 1. Unauthorized attempt targeting neighbor tenant must fail before DB.
			if err := reg.WithTenantTx(ctx, key, otherTenant, otherSchema, nil, func(context.Context, *sql.Tx) error {
				return nil
			}); !errors.Is(err, ErrUnauthorizedTenant) {
				errCh <- fmt.Errorf("%s -> %s not rejected: %v", tenant, otherTenant, err)
				return
			}

			// 2. Authorized transactions read own secrets and verify cross-schema query fails.
			for range 4 {
				err := reg.WithTenantTx(ctx, key, tenant, schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					var curUser, owner string
					if err := tx.QueryRowContext(ctx, `SELECT current_user, owner FROM secrets WHERE id = 1`).Scan(&curUser, &owner); err != nil {
						return err
					}
					if curUser != roleNames[idx] || owner != tenant {
						return fmt.Errorf("identity mismatch: user=%q owner=%q", curUser, owner)
					}
					if _, err := tx.ExecContext(ctx, `SAVEPOINT sp_x`); err != nil {
						return err
					}
					var stolen string
					if xErr := tx.QueryRowContext(ctx, `SELECT owner FROM `+otherSchema+`.secrets WHERE id = 1`).Scan(&stolen); xErr == nil {
						return fmt.Errorf("CROSS-SCHEMA BREACH: %s read %s (%q)", tenant, otherSchema, stolen)
					}
					if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_x`); err != nil {
						return err
					}
					return nil
				})
				if err != nil {
					errCh <- fmt.Errorf("%s tx failed: %w", tenant, err)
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

	m := reg.Metrics()
	if m.TotalOpenConns > maxOpenConns {
		t.Fatalf("exceeded MaxOpenConns %d: got %d", maxOpenConns, m.TotalOpenConns)
	}
	if m.TotalAuthzRejects != numTenants {
		t.Fatalf("expected %d authz rejects, got %d", numTenants, m.TotalAuthzRejects)
	}
	if m.TotalRoleSwitches != numTenants*4 {
		t.Fatalf("expected %d role switches, got %d", numTenants*4, m.TotalRoleSwitches)
	}
	if m.TotalSessionResets != numTenants*4 || m.TotalSessionResetErrors != 0 {
		t.Fatalf("expected %d clean session resets (0 errors), got resets=%d errors=%d",
			numTenants*4, m.TotalSessionResets, m.TotalSessionResetErrors)
	}
	t.Logf("20 roles over %d conns PASS: open=%d authz_rejects=%d role_switches=%d session_resets=%d",
		maxOpenConns, m.TotalOpenConns, m.TotalAuthzRejects, m.TotalRoleSwitches, m.TotalSessionResets)
}
