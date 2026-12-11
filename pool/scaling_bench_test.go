package pool

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/orm/pgtest"
)

type pgProcStats struct {
	OpenBackends int
	IdleBackends int
	PSSBytes     int64
	RSSBytes     int64
}

type scalingCellResult struct {
	Mode              string
	RegisteredTenants int
	ActiveConcurrency int
	TxCount           int
	PeakOpenBackends  int
	PostOpenBackends  int
	PostIdleBackends  int
	PGPSSMB           float64
	PGRSSMB           float64
	GoHeapMB          float64
	P50               time.Duration
	P95               time.Duration
	P99               time.Duration
	BytesPerOp        int64
	AllocsPerOp       int64
	Err               string
}

func readProcMemRollup(pid int) (pssBytes, rssBytes int64) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/smaps_rollup", pid))
	if err != nil {
		// Fallback to /proc/<pid>/status VmRSS when smaps_rollup is unavailable.
		st, serr := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
		if serr != nil {
			return 0, 0
		}
		for _, line := range strings.Split(string(st), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, perr := strconv.ParseInt(fields[1], 10, 64); perr == nil {
						return kb * 1024, kb * 1024
					}
				}
			}
		}
		return 0, 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "Pss:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if kb, perr := strconv.ParseInt(fields[1], 10, 64); perr == nil {
					pssBytes = kb * 1024
				}
			}
		} else if strings.HasPrefix(line, "Rss:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if kb, perr := strconv.ParseInt(fields[1], 10, 64); perr == nil {
					rssBytes = kb * 1024
				}
			}
		}
	}
	return pssBytes, rssBytes
}

func samplePGBackends(ctx context.Context, adminDB *sql.DB, targetDB string) (pgProcStats, error) {
	rows, err := adminDB.QueryContext(ctx,
		`SELECT pid, COALESCE(state, '') FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`,
		targetDB)
	if err != nil {
		return pgProcStats{}, err
	}
	defer rows.Close()

	var stats pgProcStats
	for rows.Next() {
		var pid int
		var state string
		if err := rows.Scan(&pid, &state); err != nil {
			return pgProcStats{}, err
		}
		stats.OpenBackends++
		if state == "idle" {
			stats.IdleBackends++
		}
		pss, rss := readProcMemRollup(pid)
		stats.PSSBytes += pss
		stats.RSSBytes += rss
	}
	return stats, rows.Err()
}

func percentileDuration(sorted []time.Duration, pct float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * pct)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// benchPGTarget returns an admin DSN (connected to "postgres") and a helper to
// construct per-database DSNs. If HANZO_ORM_BENCH_DSN is set (pointing to an
// external ephemeral PG16 server's postgres DB), it is used directly; otherwise
// it falls back to the package's pgtest cluster.
func benchPGTarget(tb testing.TB) (adminDSN string, dbDSN func(dbName string) string) {
	tb.Helper()
	if envDSN := strings.TrimSpace(os.Getenv("HANZO_ORM_BENCH_DSN")); envDSN != "" {
		return envDSN, func(dbName string) string {
			// Replace dbname=postgres with dbname=<dbName>.
			if strings.Contains(envDSN, "dbname=postgres") {
				return strings.Replace(envDSN, "dbname=postgres", "dbname="+dbName, 1)
			}
			return envDSN + " dbname=" + dbName
		}
	}
	if pg == nil {
		tb.Skipf("PostgreSQL not available: %s", pgWhy)
	}
	return pg.DSN(pgtest.Super, "postgres"), func(dbName string) string {
		return pg.DSN(pgtest.Super, dbName)
	}
}

func provisionBenchSchemas(tb testing.TB, targetDB *sql.DB, count int) []string {
	tb.Helper()
	schemas := make([]string, count)
	for i := range count {
		schemas[i] = fmt.Sprintf("t_%05d", i)
	}

	const batchSize = 100
	ctx := context.Background()
	for start := 0; start < count; start += batchSize {
		end := start + batchSize
		if end > count {
			end = count
		}
		block := fmt.Sprintf(`DO $$
DECLARE
    i INT;
    s TEXT;
BEGIN
    FOR i IN %d..%d LOOP
        s := 't_' || lpad(i::text, 5, '0');
        EXECUTE format('CREATE SCHEMA IF NOT EXISTS %%I', s);
        EXECUTE format('CREATE TABLE IF NOT EXISTS %%I.items (id INT PRIMARY KEY, owner TEXT NOT NULL)', s);
        EXECUTE format('INSERT INTO %%I.items (id, owner) VALUES (1, %%L) ON CONFLICT (id) DO NOTHING', s, s);
    END LOOP;
END $$;`, start, end-1)
		if _, err := targetDB.ExecContext(ctx, block); err != nil {
			tb.Fatalf("provision schemas [%d..%d): %v", start, end, err)
		}
	}
	return schemas
}

func runSeamSharedCell(
	ctx context.Context,
	adminDB *sql.DB,
	dbName string,
	safeDSN string,
	schemas []string,
	nRegistered int,
	aConcurrent int,
	txPerWorker int,
) scalingCellResult {
	res := scalingCellResult{
		Mode:              "seam_shared_pool",
		RegisteredTenants: nRegistered,
		ActiveConcurrency: aConcurrent,
	}

	// Register all N tenants in-memory (each holds its tenant ID, schema, and pool key).
	type registeredTenant struct {
		tenant string
		schema string
	}
	tenants := make([]registeredTenant, nRegistered)
	for i := range nRegistered {
		tenants[i] = registeredTenant{
			tenant: fmt.Sprintf("tenant-%05d", i),
			schema: schemas[i],
		}
	}

	maxOpen := 64
	if aConcurrent > maxOpen {
		maxOpen = aConcurrent
	}
	reg, err := NewRegistry(Config{
		MaxOpenConns:      maxOpen,
		MaxIdleConns:      min(32, maxOpen),
		ConnMaxIdleTime:   2 * time.Minute,
		ConnMaxLifetime:   15 * time.Minute,
		AcquireTimeout:    15 * time.Second,
		MaxWaiters:        max(256, aConcurrent*4),
		MaxConnsPerTenant: maxOpen,
		Open: func(k Key) (*sql.DB, error) {
			return sql.Open("pgx", safeDSN)
		},
	})
	if err != nil {
		res.Err = err.Error()
		return res
	}
	defer func() { _ = reg.Close() }()

	key, err := KeyFromDSN(safeDSN, fmt.Sprintf("scale_%d_%d", nRegistered, aConcurrent))
	if err != nil {
		res.Err = err.Error()
		return res
	}

	// Brief warmup (1 tx per active worker) so initial connections are established before timing.
	var warmWG sync.WaitGroup
	for w := range aConcurrent {
		warmWG.Add(1)
		go func(idx int) {
			defer warmWG.Done()
			rt := tenants[idx%nRegistered]
			_ = reg.WithTenantTx(ctx, key, rt.tenant, rt.schema, nil, func(ctx context.Context, tx *sql.Tx) error {
				var owner string
				return tx.QueryRowContext(ctx, `SELECT owner FROM items WHERE id = 1`).Scan(&owner)
			})
		}(w)
	}
	warmWG.Wait()

	totalOps := aConcurrent * txPerWorker
	latencies := make([]time.Duration, totalOps)

	// Measure Go allocations across the timed workload.
	runtime.GC()
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)

	var (
		seq       atomic.Int64
		peakOpen  atomic.Int64
		firstErr  atomic.Value
		stopProbe = make(chan struct{})
		probeWG   sync.WaitGroup
	)
	probeWG.Add(1)
	go func() {
		defer probeWG.Done()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			if st, serr := samplePGBackends(ctx, adminDB, dbName); serr == nil {
				for {
					cur := peakOpen.Load()
					if int64(st.OpenBackends) <= cur || peakOpen.CompareAndSwap(cur, int64(st.OpenBackends)) {
						break
					}
				}
			}
			select {
			case <-stopProbe:
				return
			case <-ticker.C:
			}
		}
	}()

	var wg sync.WaitGroup
	for w := range aConcurrent {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			base := workerID * txPerWorker
			for i := range txPerWorker {
				n := seq.Add(1) - 1
				rt := tenants[int(n)%nRegistered]
				start := time.Now()
				txErr := reg.WithTenantTx(ctx, key, rt.tenant, rt.schema, nil, func(ctx context.Context, tx *sql.Tx) error {
					var owner string
					if err := tx.QueryRowContext(ctx, `SELECT owner FROM items WHERE id = 1`).Scan(&owner); err != nil {
						return err
					}
					if owner != rt.schema {
						return fmt.Errorf("isolation violation: want %q got %q", rt.schema, owner)
					}
					return nil
				})
				latencies[base+i] = time.Since(start)
				if txErr != nil {
					firstErr.CompareAndSwap(nil, txErr.Error())
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stopProbe)
	probeWG.Wait()

	runtime.ReadMemStats(&mAfter)

	if v := firstErr.Load(); v != nil {
		res.Err = v.(string)
		return res
	}

	postStats, err := samplePGBackends(ctx, adminDB, dbName)
	if err == nil {
		res.PostOpenBackends = postStats.OpenBackends
		res.PostIdleBackends = postStats.IdleBackends
		res.PGPSSMB = float64(postStats.PSSBytes) / (1024 * 1024)
		res.PGRSSMB = float64(postStats.RSSBytes) / (1024 * 1024)
		if int64(postStats.OpenBackends) > peakOpen.Load() {
			peakOpen.Store(int64(postStats.OpenBackends))
		}
	}
	res.PeakOpenBackends = int(peakOpen.Load())

	// Snapshot steady-state Go heap while N tenants + Registry remain live.
	runtime.GC()
	var liveMem runtime.MemStats
	runtime.ReadMemStats(&liveMem)
	res.GoHeapMB = float64(liveMem.HeapAlloc) / (1024 * 1024)
	runtime.KeepAlive(tenants)
	runtime.KeepAlive(reg)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	res.TxCount = totalOps
	res.P50 = percentileDuration(latencies, 0.50)
	res.P95 = percentileDuration(latencies, 0.95)
	res.P99 = percentileDuration(latencies, 0.99)
	if totalOps > 0 {
		if mAfter.TotalAlloc >= mBefore.TotalAlloc {
			res.BytesPerOp = int64(mAfter.TotalAlloc-mBefore.TotalAlloc) / int64(totalOps)
		}
		if mAfter.Mallocs >= mBefore.Mallocs {
			res.AllocsPerOp = int64(mAfter.Mallocs-mBefore.Mallocs) / int64(totalOps)
		}
	}
	return res
}

func runNaivePerTenantCell(
	ctx context.Context,
	adminDB *sql.DB,
	dbName string,
	rawDSN string,
	schemas []string,
	nRegistered int,
	aConcurrent int,
	txPerWorker int,
) scalingCellResult {
	res := scalingCellResult{
		Mode:              "naive_per_tenant_db",
		RegisteredTenants: nRegistered,
		ActiveConcurrency: aConcurrent,
	}

	// Naive pre-Seam architecture: one dedicated *sql.DB per registered tenant
	// (even with minimal MaxOpenConns=2, MaxIdleConns=1).
	pools := make([]*sql.DB, 0, nRegistered)
	defer func() {
		for _, db := range pools {
			_ = db.Close()
		}
	}()

	for i := range nRegistered {
		db, err := sql.Open("pgx", rawDSN)
		if err != nil {
			res.Err = fmt.Sprintf("open tenant %d: %v", i, err)
			return res
		}
		db.SetMaxOpenConns(2)
		db.SetMaxIdleConns(1)
		db.SetConnMaxIdleTime(2 * time.Minute)
		pools = append(pools, db)
	}

	// Each registered tenant serves at least 1 request (warming its per-tenant pool,
	// matching real multi-tenant fleets where tenants have touched their own *sql.DB).
	for i := range nRegistered {
		var owner string
		tx, err := pools[i].BeginTx(ctx, nil)
		if err != nil {
			st, _ := samplePGBackends(ctx, adminDB, dbName)
			res.PeakOpenBackends = st.OpenBackends
			res.PostOpenBackends = st.OpenBackends
			res.PostIdleBackends = st.IdleBackends
			res.PGPSSMB = float64(st.PSSBytes) / (1024 * 1024)
			res.PGRSSMB = float64(st.RSSBytes) / (1024 * 1024)
			res.Err = fmt.Sprintf("exhausted at tenant %d/%d: %v", i+1, nRegistered, err)
			return res
		}
		if _, err := tx.ExecContext(ctx, `SET LOCAL search_path = "`+schemas[i]+`", pg_temp`); err != nil {
			_ = tx.Rollback()
			res.Err = fmt.Sprintf("tenant %d set search_path: %v", i+1, err)
			return res
		}
		if err := tx.QueryRowContext(ctx, `SELECT owner FROM items WHERE id = 1`).Scan(&owner); err != nil {
			_ = tx.Rollback()
			res.Err = fmt.Sprintf("tenant %d query: %v", i+1, err)
			return res
		}
		if err := tx.Commit(); err != nil {
			res.Err = fmt.Sprintf("tenant %d commit: %v", i+1, err)
			return res
		}
	}

	totalOps := aConcurrent * txPerWorker
	latencies := make([]time.Duration, totalOps)

	runtime.GC()
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)

	var (
		seq      atomic.Int64
		peakOpen atomic.Int64
		firstErr atomic.Value
	)
	if st, serr := samplePGBackends(ctx, adminDB, dbName); serr == nil {
		peakOpen.Store(int64(st.OpenBackends))
	}

	var wg sync.WaitGroup
	for w := range aConcurrent {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			base := workerID * txPerWorker
			for i := range txPerWorker {
				n := seq.Add(1) - 1
				idx := int(n) % nRegistered
				start := time.Now()
				tx, err := pools[idx].BeginTx(ctx, nil)
				if err != nil {
					firstErr.CompareAndSwap(nil, err.Error())
					return
				}
				if _, err := tx.ExecContext(ctx, `SET LOCAL search_path = "`+schemas[idx]+`", pg_temp`); err != nil {
					_ = tx.Rollback()
					firstErr.CompareAndSwap(nil, err.Error())
					return
				}
				var owner string
				if err := tx.QueryRowContext(ctx, `SELECT owner FROM items WHERE id = 1`).Scan(&owner); err != nil {
					_ = tx.Rollback()
					firstErr.CompareAndSwap(nil, err.Error())
					return
				}
				if err := tx.Commit(); err != nil {
					firstErr.CompareAndSwap(nil, err.Error())
					return
				}
				latencies[base+i] = time.Since(start)
			}
		}(w)
	}
	wg.Wait()
	runtime.ReadMemStats(&mAfter)

	if v := firstErr.Load(); v != nil {
		res.Err = v.(string)
		return res
	}

	postStats, err := samplePGBackends(ctx, adminDB, dbName)
	if err == nil {
		res.PostOpenBackends = postStats.OpenBackends
		res.PostIdleBackends = postStats.IdleBackends
		res.PGPSSMB = float64(postStats.PSSBytes) / (1024 * 1024)
		res.PGRSSMB = float64(postStats.RSSBytes) / (1024 * 1024)
		if int64(postStats.OpenBackends) > peakOpen.Load() {
			peakOpen.Store(int64(postStats.OpenBackends))
		}
	}
	res.PeakOpenBackends = int(peakOpen.Load())

	runtime.GC()
	var liveMem runtime.MemStats
	runtime.ReadMemStats(&liveMem)
	res.GoHeapMB = float64(liveMem.HeapAlloc) / (1024 * 1024)
	runtime.KeepAlive(pools)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	res.TxCount = totalOps
	res.P50 = percentileDuration(latencies, 0.50)
	res.P95 = percentileDuration(latencies, 0.95)
	res.P99 = percentileDuration(latencies, 0.99)
	if totalOps > 0 {
		if mAfter.TotalAlloc >= mBefore.TotalAlloc {
			res.BytesPerOp = int64(mAfter.TotalAlloc-mBefore.TotalAlloc) / int64(totalOps)
		}
		if mAfter.Mallocs >= mBefore.Mallocs {
			res.AllocsPerOp = int64(mAfter.Mallocs-mBefore.Mallocs) / int64(totalOps)
		}
	}
	return res
}

// TestScalingHarnessSmoke runs a fast always-on verification of the scaling
// harness under -race so the measurement helpers never bitrot.
func TestScalingHarnessSmoke(t *testing.T) {
	adminDSN, dbDSN := benchPGTarget(t)
	adminDB, err := sql.Open("pgx", adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = adminDB.Close() }()

	dbName := fmt.Sprintf("pool_scale_smoke_%d", time.Now().UnixNano())
	if _, err := adminDB.Exec(`CREATE DATABASE ` + dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = adminDB.Exec(`DROP DATABASE IF EXISTS ` + dbName + ` WITH (FORCE)`)
	})

	targetDB, err := sql.Open("pgx", dbDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	schemas := provisionBenchSchemas(t, targetDB, 10)
	_ = targetDB.Close()

	safeDSN, err := SafeSharedDSN(dbDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	seamRes := runSeamSharedCell(ctx, adminDB, dbName, safeDSN, schemas, 10, 4, 5)
	if seamRes.Err != "" {
		t.Fatalf("seam smoke failed: %s", seamRes.Err)
	}
	if seamRes.PeakOpenBackends > 4 {
		t.Fatalf("seam smoke exceeded active concurrency 4: peak=%d", seamRes.PeakOpenBackends)
	}

	naiveRes := runNaivePerTenantCell(ctx, adminDB, dbName, dbDSN(dbName), schemas, 10, 4, 5)
	if naiveRes.Err != "" {
		t.Fatalf("naive smoke failed: %s", naiveRes.Err)
	}
	if naiveRes.PostOpenBackends < 10 {
		t.Fatalf("expected naive per-tenant pools to hold >= 10 backends, got %d", naiveRes.PostOpenBackends)
	}
	t.Logf("scaling smoke PASS: seam(N=10,A=4) backends=%d pss=%.2fMB vs naive(N=10,A=4) backends=%d pss=%.2fMB",
		seamRes.PostOpenBackends, seamRes.PGPSSMB, naiveRes.PostOpenBackends, naiveRes.PGPSSMB)
}

// TestSeam10kScalingMatrix executes the full empirical scaling matrix at
// N = 1, 10, 100, 1,000, and 10,000 registered tenants across active
// concurrency A = 1, 10, 50 against live PostgreSQL 16, plus the naive
// per-tenant *sql.DB comparison up to PostgreSQL's max_connections ceiling.
//
// Run with:
//
//	HANZO_ORM_RUN_10K_BENCH=1 go test -v -run TestSeam10kScalingMatrix -timeout 15m ./pool
func TestSeam10kScalingMatrix(t *testing.T) {
	if os.Getenv("HANZO_ORM_RUN_10K_BENCH") == "" {
		t.Skip("set HANZO_ORM_RUN_10K_BENCH=1 to execute the full 10,000-tenant PostgreSQL 16 scaling matrix")
	}

	adminDSN, dbDSN := benchPGTarget(t)
	adminDB, err := sql.Open("pgx", adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = adminDB.Close() }()

	var maxConns string
	if err := adminDB.QueryRow(`SHOW max_connections`).Scan(&maxConns); err != nil {
		t.Fatal(err)
	}

	dbName := fmt.Sprintf("pool_scale_10k_%d", time.Now().UnixNano())
	if _, err := adminDB.Exec(`CREATE DATABASE ` + dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = adminDB.Exec(`DROP DATABASE IF EXISTS ` + dbName + ` WITH (FORCE)`)
	})

	provStart := time.Now()
	targetDB, err := sql.Open("pgx", dbDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	const maxTenants = 10000
	schemas := provisionBenchSchemas(t, targetDB, maxTenants)
	_ = targetDB.Close()
	t.Logf("Provisioned %d tenant schemas + tables in %v (PG max_connections=%s)", maxTenants, time.Since(provStart).Round(time.Millisecond), maxConns)

	safeDSN, err := SafeSharedDSN(dbDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	var results []scalingCellResult

	// 1. Before (Naive per-tenant *sql.DB pools): measure N = 1, 10, 100 across A = 1, 10, 50
	//    and empirically verify exhaustion at N = 1,000 (hits PG max_connections!).
	naiveNs := []int{1, 10, 100, 1000}
	for _, n := range naiveNs {
		concurrencies := []int{1, 10, 50}
		if n == 1000 {
			concurrencies = []int{1} // Single worker is enough to prove connection exhaustion.
		}
		for _, a := range concurrencies {
			txPerWorker := 40
			if a == 50 {
				txPerWorker = 10
			} else if a == 10 {
				txPerWorker = 20
			}
			r := runNaivePerTenantCell(ctx, adminDB, dbName, dbDSN(dbName), schemas, n, a, txPerWorker)
			results = append(results, r)
			if r.Err != "" && n < 1000 {
				t.Logf("naive(N=%d,A=%d) hit PG limit: %s", n, a, r.Err)
			}
			// Wait briefly for closed sockets to drain in pg_stat_activity.
			time.Sleep(150 * time.Millisecond)
		}
	}

	// 2. After (Seam shared pool.Registry): full 1 -> 10,000 x A = 1, 10, 50 matrix.
	seamNs := []int{1, 10, 100, 1000, 10000}
	for _, n := range seamNs {
		for _, a := range []int{1, 10, 50} {
			txPerWorker := 60
			if a == 50 {
				txPerWorker = 20
			} else if a == 10 {
				txPerWorker = 30
			}
			r := runSeamSharedCell(ctx, adminDB, dbName, safeDSN, schemas, n, a, txPerWorker)
			if r.Err != "" {
				t.Fatalf("seam(N=%d,A=%d) unexpectedly failed: %s", n, a, r.Err)
			}
			// Core O(active) scaling invariant: Seam backends MUST stay bounded by O(A),
			// never growing with N even at 10,000 registered tenants!
			if r.PeakOpenBackends > a+2 {
				t.Fatalf("seam(N=%d,A=%d) violated O(active) bound: peak_open=%d > %d", n, a, r.PeakOpenBackends, a+2)
			}
			results = append(results, r)
			time.Sleep(100 * time.Millisecond)
		}
	}

	var b strings.Builder
	b.WriteString("\n| Mode | Registered Tenants (N) | Active Concurrency (A) | PG Open (Peak/Post) | PG Idle (Post) | PG PSS (MB) | PG RSS (MB) | Go Heap (MB) | p50 (us) | p95 (us) | p99 (us) | B/op | allocs/op | Status |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		status := "OK"
		if r.Err != "" {
			status = "FAIL: " + r.Err
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %d / %d | %d | %.2f | %.2f | %.2f | %d | %d | %d | %d | %d | %s |\n",
			r.Mode,
			r.RegisteredTenants,
			r.ActiveConcurrency,
			r.PeakOpenBackends,
			r.PostOpenBackends,
			r.PostIdleBackends,
			r.PGPSSMB,
			r.PGRSSMB,
			r.GoHeapMB,
			r.P50.Microseconds(),
			r.P95.Microseconds(),
			r.P99.Microseconds(),
			r.BytesPerOp,
			r.AllocsPerOp,
			status,
		)
	}
	t.Log(b.String())
}

// BenchmarkSeamScalingSharedPool is a standard Go benchmark exercising the Seam
// shared pool across registered tenant scales N = 1, 10, 100, 1,000, 10,000 and
// active concurrencies A = 1, 10, 50 with full memory and PG backend reporting.
func BenchmarkSeamScalingSharedPool(b *testing.B) {
	adminDSN, dbDSN := benchPGTarget(b)
	adminDB, err := sql.Open("pgx", adminDSN)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = adminDB.Close() }()

	dbName := fmt.Sprintf("pool_bench_10k_%d", time.Now().UnixNano())
	if _, err := adminDB.Exec(`CREATE DATABASE ` + dbName); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_, _ = adminDB.Exec(`DROP DATABASE IF EXISTS ` + dbName + ` WITH (FORCE)`)
	})

	targetDB, err := sql.Open("pgx", dbDSN(dbName))
	if err != nil {
		b.Fatal(err)
	}
	schemas := provisionBenchSchemas(b, targetDB, 10000)
	_ = targetDB.Close()

	safeDSN, err := SafeSharedDSN(dbDSN(dbName))
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()

	for _, n := range []int{1, 10, 100, 1000, 10000} {
		for _, a := range []int{1, 10, 50} {
			name := fmt.Sprintf("N=%d/A=%d", n, a)
			b.Run(name, func(b *testing.B) {
				reg, err := NewRegistry(Config{
					MaxOpenConns:      64,
					MaxIdleConns:      32,
					MaxWaiters:        256,
					MaxConnsPerTenant: 64,
					AcquireTimeout:    15 * time.Second,
					Open: func(k Key) (*sql.DB, error) {
						return sql.Open("pgx", safeDSN)
					},
				})
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = reg.Close() }()

				key, err := KeyFromDSN(safeDSN, name)
				if err != nil {
					b.Fatal(err)
				}

				var seq atomic.Int64
				var latMu sync.Mutex
				lats := make([]time.Duration, 0, b.N)

				b.ReportAllocs()
				b.ResetTimer()

				var wg sync.WaitGroup
				perWorker := b.N / a
				rem := b.N % a
				for w := range a {
					count := perWorker
					if w < rem {
						count++
					}
					if count == 0 {
						continue
					}
					wg.Add(1)
					go func(ops int) {
						defer wg.Done()
						local := make([]time.Duration, 0, ops)
						for range ops {
							idx := int(seq.Add(1)-1) % n
							s := schemas[idx]
							start := time.Now()
							err := reg.WithTenantTx(ctx, key, s, s, nil, func(ctx context.Context, tx *sql.Tx) error {
								var owner string
								return tx.QueryRowContext(ctx, `SELECT owner FROM items WHERE id = 1`).Scan(&owner)
							})
							if err != nil {
								b.Errorf("tx failed: %v", err)
								return
							}
							local = append(local, time.Since(start))
						}
						latMu.Lock()
						lats = append(lats, local...)
						latMu.Unlock()
					}(count)
				}
				wg.Wait()
				b.StopTimer()

				sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
				b.ReportMetric(float64(percentileDuration(lats, 0.50).Microseconds()), "p50_us")
				b.ReportMetric(float64(percentileDuration(lats, 0.95).Microseconds()), "p95_us")
				b.ReportMetric(float64(percentileDuration(lats, 0.99).Microseconds()), "p99_us")
				if st, serr := samplePGBackends(ctx, adminDB, dbName); serr == nil {
					b.ReportMetric(float64(st.OpenBackends), "pg_open")
					b.ReportMetric(float64(st.IdleBackends), "pg_idle")
					b.ReportMetric(float64(st.PSSBytes)/(1024*1024), "pg_pss_mb")
				}
			})
		}
	}
}
