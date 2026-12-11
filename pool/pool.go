package pool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxOpenConns        = 16
	defaultMaxIdleConns        = 8
	defaultConnMaxIdleTime     = 2 * time.Minute
	defaultConnMaxLifetime     = 30 * time.Minute
	defaultAcquireTimeout      = 10 * time.Second
	defaultIdlePoolTTL         = 10 * time.Minute
	defaultLeakThreshold       = 30 * time.Second
	defaultSessionResetTimeout = 2 * time.Second
)

var (
	// ErrClosed is returned when acquiring from a closed pool or registry.
	ErrClosed = errors.New("pool: closed")
	// ErrPoolSaturated is returned immediately when the bounded waiter queue is full.
	ErrPoolSaturated = errors.New("pool: saturated (max waiters reached)")
	// ErrAcquireTimeout is returned when a caller waits longer than AcquireTimeout.
	ErrAcquireTimeout = errors.New("pool: acquire deadline exceeded")
	// ErrTenantThrottled is returned when a caller fails to acquire its per-tenant fairness slot.
	ErrTenantThrottled = errors.New("pool: tenant concurrency limit reached")
	// ErrBudgetExceeded is returned by Registry.CheckBudget when open connections exceed a fleet ceiling.
	ErrBudgetExceeded = errors.New("pool: fleet connection budget exceeded")
)

// Config configures a Registry and every ManagedPool it creates.
type Config struct {
	// MaxOpenConns bounds total physical connections per managed pool.
	// Defaults to 16.
	MaxOpenConns int

	// MaxIdleConns bounds warm idle connections per managed pool.
	// Defaults to min(8, MaxOpenConns). Clamped to MaxOpenConns.
	// Set to -1 for 0 idle connections.
	MaxIdleConns int

	// ConnMaxIdleTime evicts idle physical connections after this duration.
	// Defaults to 2m.
	ConnMaxIdleTime time.Duration

	// ConnMaxLifetime recycles physical connections after this duration.
	// Defaults to 30m.
	ConnMaxLifetime time.Duration

	// AcquireTimeout bounds how long Acquire/WithTenantTx/WithSchemaTx waits for a slot.
	// Defaults to 10s.
	AcquireTimeout time.Duration

	// MaxWaiters bounds queued callers waiting on a saturated pool.
	// Excess callers fail fast with ErrPoolSaturated.
	// Defaults to max(MaxOpenConns*4, 64).
	MaxWaiters int

	// MaxConnsPerTenant caps concurrent in-flight leases any single tenant may
	// hold simultaneously on a shared pool, preventing noisy-neighbor starvation.
	// Defaults to max(2, MaxOpenConns/2) when MaxOpenConns >= 4, else MaxOpenConns.
	// Set to -1 to disable per-tenant capping.
	MaxConnsPerTenant int

	// IdlePoolTTL evicts an entire ManagedPool from the Registry when it has
	// zero active leases and has been unused for at least this duration.
	// Defaults to 10m. Set to -1 to disable idle pool eviction.
	IdlePoolTTL time.Duration

	// LeakThreshold marks an active lease as a suspected leak when held longer
	// than this duration. Defaults to 30s. Set to -1 to disable leak detection.
	LeakThreshold time.Duration

	// CaptureLeakStack records a goroutine stack trace on each Acquire so
	// LeakReport includes the caller site. Off by default for zero hot-path overhead.
	CaptureLeakStack bool

	// OnLeak is invoked whenever CheckLeaks or a tardy Release detects a lease
	// held longer than LeakThreshold.
	OnLeak func(LeakReport)

	// SessionResetTimeout bounds the cleanup query executed on a pinned
	// connection before returning it to the shared pool after WithTenantTx /
	// WithSchemaTx. Defaults to 2s.
	SessionResetTimeout time.Duration

	// DisableSessionReset disables the automatic post-transaction session reset
	// (DISCARD ALL / pgx DeallocateAll) in WithTenantTx / WithSchemaTx.
	// Leave false (default) for multi-tenant PostgreSQL pools so temporary
	// tables, session GUCs, listeners, and prepared statements cannot leak.
	DisableSessionReset bool

	// SessionReset overrides the default post-transaction session hygiene
	// function run on the pinned *sql.Conn before returning it to *sql.DB.
	// Returning a non-nil error causes the physical connection to be evicted
	// via driver.ErrBadConn rather than reused.
	SessionReset func(ctx context.Context, conn *sql.Conn) error

	// TenantAuthorizer authorizes tenant/schema access BEFORE acquiring any
	// semaphore slot or physical DB connection. Returning a non-nil error fails
	// closed with ErrUnauthorizedTenant and zero DB connections acquired.
	// May optionally return a least-privilege PostgreSQL role in
	// TenantAuthDecision.Role to enforce via `SET LOCAL ROLE`.
	TenantAuthorizer TenantAuthorizer

	// RoleResolver optionally resolves a least-privilege PostgreSQL role name
	// for `SET LOCAL ROLE "<role>"` inside WithTenantTx / WithSchemaTx.
	// If both TenantAuthorizer and RoleResolver return non-empty roles that
	// differ, WithTenantTx fails closed with ErrUnauthorizedTenant.
	RoleResolver RoleResolver

	// RequireRole fails closed with ErrUnauthorizedTenant in WithTenantTx /
	// WithSchemaTx whenever no PostgreSQL role is resolved from TenantAuthorizer
	// or RoleResolver, preventing silent fallback to search_path-only isolation.
	RequireRole bool

	// Open lazily creates a *sql.DB for key. It MUST NOT eagerly ping or hold
	// connections open on construction; database/sql establishes connections
	// lazily on first query. Required.
	Open func(key Key) (*sql.DB, error)

	// Clock returns the current time. Defaults to time.Now. Intended for testing.
	Clock func() time.Time
}

func (c Config) normalized() (Config, error) {
	if c.Open == nil {
		return Config{}, errors.New("pool: Config.Open is required")
	}
	if c.MaxOpenConns <= 0 {
		c.MaxOpenConns = defaultMaxOpenConns
	}
	switch {
	case c.MaxIdleConns < 0:
		c.MaxIdleConns = 0
	case c.MaxIdleConns == 0:
		c.MaxIdleConns = min(defaultMaxIdleConns, c.MaxOpenConns)
	case c.MaxIdleConns > c.MaxOpenConns:
		c.MaxIdleConns = c.MaxOpenConns
	}
	if c.ConnMaxIdleTime == 0 {
		c.ConnMaxIdleTime = defaultConnMaxIdleTime
	}
	if c.ConnMaxLifetime == 0 {
		c.ConnMaxLifetime = defaultConnMaxLifetime
	}
	if c.AcquireTimeout <= 0 {
		c.AcquireTimeout = defaultAcquireTimeout
	}
	if c.MaxWaiters <= 0 {
		c.MaxWaiters = max(c.MaxOpenConns*4, 64)
	}
	switch {
	case c.MaxConnsPerTenant < 0:
		c.MaxConnsPerTenant = 0 // disabled
	case c.MaxConnsPerTenant == 0:
		if c.MaxOpenConns >= 4 {
			c.MaxConnsPerTenant = max(2, c.MaxOpenConns/2)
		} else {
			c.MaxConnsPerTenant = c.MaxOpenConns
		}
	case c.MaxConnsPerTenant > c.MaxOpenConns:
		c.MaxConnsPerTenant = c.MaxOpenConns
	}
	if c.IdlePoolTTL == 0 {
		c.IdlePoolTTL = defaultIdlePoolTTL
	}
	if c.LeakThreshold == 0 {
		c.LeakThreshold = defaultLeakThreshold
	}
	if c.SessionResetTimeout <= 0 {
		c.SessionResetTimeout = defaultSessionResetTimeout
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	return c, nil
}

// LeakReport describes a lease held longer than Config.LeakThreshold.
type LeakReport struct {
	Pool       Key           `json:"pool"`
	LeaseID    uint64        `json:"lease_id"`
	Tenant     string        `json:"tenant"`
	Schema     string        `json:"schema"`
	AcquiredAt time.Time     `json:"acquired_at"`
	HeldFor    time.Duration `json:"held_for_ns"`
	Stack      string        `json:"stack,omitempty"`
}

// TenantFairnessMetrics captures active per-tenant fairness utilization on a
// shared ManagedPool without unbounded cardinality retention.
type TenantFairnessMetrics struct {
	Tenant       string `json:"tenant"`
	ActiveLeases int64  `json:"active_leases"`
	Waiting      int64  `json:"waiting"`
	Throttled    int64  `json:"throttled"`
	Limit        int    `json:"limit"`
}

// PoolMetrics is a point-in-time snapshot of a ManagedPool's utilization,
// wait latency, saturation, session hygiene, fairness throttling, and leaks.
type PoolMetrics struct {
	Key                 Key                     `json:"key"`
	DBStats             sql.DBStats             `json:"db_stats"`
	MaxOpenConns        int                     `json:"max_open_conns"`
	MaxIdleConns        int                     `json:"max_idle_conns"`
	MaxWaiters          int                     `json:"max_waiters"`
	MaxConnsPerTenant   int                     `json:"max_conns_per_tenant"`
	AcquireTotal        int64                   `json:"acquire_total"`
	AcquireWaitCount    int64                   `json:"acquire_wait_count"`
	AcquireWaitDuration time.Duration           `json:"acquire_wait_duration_ns"`
	AcquireTimeouts     int64                   `json:"acquire_timeouts"`
	SaturatedRejects    int64                   `json:"saturated_rejects"`
	TenantThrottled     int64                   `json:"tenant_throttled"`
	ActiveLeases        int64                   `json:"active_leases"`
	CurrentWaiters      int64                   `json:"current_waiters"`
	SuspectedLeaks      int64                   `json:"suspected_leaks"`
	SessionResets       int64                   `json:"session_resets"`
	SessionResetErrors  int64                   `json:"session_reset_errors"`
	DirtyConnsEvicted   int64                   `json:"dirty_conns_evicted"`
	AuthzRejects        int64                   `json:"authz_rejects"`
	RoleSwitches        int64                   `json:"role_switches"`
	ActiveTenants       []TenantFairnessMetrics `json:"active_tenants,omitempty"`
	LastUsed            time.Time               `json:"last_used"`
}

// RegistryMetrics aggregates fleet-wide connection budget metrics across every
// ManagedPool in a Registry.
type RegistryMetrics struct {
	PoolsOpen                int           `json:"pools_open"`
	PoolsEvicted             int64         `json:"pools_evicted"`
	TotalMaxOpenConns        int           `json:"total_max_open_conns"`
	TotalOpenConns           int           `json:"total_open_conns"`
	TotalInUse               int           `json:"total_in_use"`
	TotalIdle                int           `json:"total_idle"`
	UtilizationRatio         float64       `json:"utilization_ratio"`
	TotalAcquireTotal        int64         `json:"total_acquire_total"`
	TotalAcquireWaitCount    int64         `json:"total_acquire_wait_count"`
	TotalAcquireWaitDuration time.Duration `json:"total_acquire_wait_duration_ns"`
	TotalDBWaitCount         int64         `json:"total_db_wait_count"`
	TotalDBWaitDuration      time.Duration `json:"total_db_wait_duration_ns"`
	TotalActiveLeases        int64         `json:"total_active_leases"`
	TotalCurrentWaiters      int64         `json:"total_current_waiters"`
	TotalSuspectedLeaks      int64         `json:"total_suspected_leaks"`
	TotalSaturatedRejects    int64         `json:"total_saturated_rejects"`
	TotalAcquireTimeouts     int64         `json:"total_acquire_timeouts"`
	TotalTenantThrottled     int64         `json:"total_tenant_throttled"`
	TotalSessionResets       int64         `json:"total_session_resets"`
	TotalSessionResetErrors  int64         `json:"total_session_reset_errors"`
	TotalDirtyConnsEvicted   int64         `json:"total_dirty_conns_evicted"`
	TotalAuthzRejects        int64         `json:"total_authz_rejects"`
	TotalRoleSwitches        int64         `json:"total_role_switches"`
	Pools                    []PoolMetrics `json:"pools"`
}

// Registry manages a bounded set of shared *sql.DB pools keyed by Key.
type Registry struct {
	cfg Config

	mu      sync.RWMutex
	pools   map[Key]*ManagedPool
	pending map[Key]*dialState
	closed  bool

	evicted            atomic.Int64
	orphanAuthzRejects atomic.Int64
}

type dialState struct {
	done chan struct{}
	pool *ManagedPool
	err  error
}

// NewRegistry creates a new shared connection-pool registry.
func NewRegistry(cfg Config) (*Registry, error) {
	norm, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	return &Registry{
		cfg:     norm,
		pools:   make(map[Key]*ManagedPool),
		pending: make(map[Key]*dialState),
	}, nil
}

// Get returns the shared ManagedPool for key, creating it lazily on first use.
// Concurrent calls for the same key are single-flighted so only one *sql.DB is
// constructed per trust boundary.
func (r *Registry) Get(key Key) (*ManagedPool, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return nil, ErrClosed
	}
	if p, ok := r.pools[key]; ok {
		r.mu.RUnlock()
		p.touch()
		return p, nil
	}
	r.mu.RUnlock()

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, ErrClosed
	}
	if p, ok := r.pools[key]; ok {
		r.mu.Unlock()
		p.touch()
		return p, nil
	}
	if ds, ok := r.pending[key]; ok {
		r.mu.Unlock()
		<-ds.done
		if ds.err != nil {
			return nil, ds.err
		}
		ds.pool.touch()
		return ds.pool, nil
	}
	ds := &dialState{done: make(chan struct{})}
	r.pending[key] = ds
	r.mu.Unlock()

	p, err := newManagedPool(key, r.cfg)

	r.mu.Lock()
	delete(r.pending, key)
	if err == nil && r.closed {
		r.mu.Unlock()
		_ = p.Close()
		ds.err = ErrClosed
		close(ds.done)
		return nil, ErrClosed
	}
	if err == nil {
		r.pools[key] = p
		ds.pool = p
	} else {
		ds.err = err
	}
	r.mu.Unlock()
	close(ds.done)
	return p, err
}

// WithTenantTx runs fn inside a transaction on key's shared pool strictly
// scoped to tenant/schema with pre-acquire authorization, optional
// transaction-local `SET LOCAL ROLE "<validated_role>"`, transaction-local
// `SET LOCAL search_path = "<validated_schema>", pg_temp`, AND full
// post-transaction session hygiene (`RESET ROLE` + `DISCARD ALL` + driver
// statement-cache reset) on the pinned connection.
//
// Authorization (TenantAuthorizer, RoleResolver, RequireRole, QuoteSchema,
// QuoteRole) is enforced fail-closed BEFORE any pool is opened or any database
// connection is acquired.
//
// If the context is cancelled, the callback panics, rollback fails, or session
// reset fails, the physical connection is evicted via driver.ErrBadConn rather
// than returned to the shared pool.
func (r *Registry) WithTenantTx(ctx context.Context, key Key, tenant, schema string, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	if fn == nil {
		return errors.New("pool: WithTenantTx requires non-nil callback")
	}
	if err := key.Validate(); err != nil {
		return err
	}
	quotedSchema, quotedRole, authzFailed, err := authorizeTenantTx(ctx, key, r.cfg, tenant, schema)
	if err != nil {
		if authzFailed {
			r.recordAuthzReject(key)
		}
		return err
	}
	p, err := r.Get(key)
	if err != nil {
		return err
	}
	return p.withTenantTxAuthorized(ctx, tenant, schema, quotedSchema, quotedRole, opts, fn)
}

func (r *Registry) recordAuthzReject(key Key) {
	r.mu.RLock()
	p := r.pools[key]
	r.mu.RUnlock()
	if p != nil {
		p.authzRejects.Add(1)
		return
	}
	r.orphanAuthzRejects.Add(1)
}

// WithSchemaTx runs fn inside a transaction on key's shared pool with
// pre-acquire authorization, optional `SET LOCAL ROLE`, transaction-local
// `SET LOCAL search_path = "<validated_schema>", pg_temp`, and post-transaction
// session hygiene. Equivalent to WithTenantTx.
func (r *Registry) WithSchemaTx(ctx context.Context, key Key, tenant, schema string, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	return r.WithTenantTx(ctx, key, tenant, schema, opts, fn)
}

// EvictIdle closes and removes pools that have zero active leases and have been
// idle for at least Config.IdlePoolTTL. Returns the number of evicted pools.
func (r *Registry) EvictIdle() int {
	if r.cfg.IdlePoolTTL < 0 {
		return 0
	}
	now := r.cfg.Clock()
	var doomed []*ManagedPool

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0
	}
	for k, p := range r.pools {
		if p.isIdleFor(now, r.cfg.IdlePoolTTL) {
			delete(r.pools, k)
			doomed = append(doomed, p)
		}
	}
	r.mu.Unlock()

	for _, p := range doomed {
		_ = p.Close()
		r.evicted.Add(1)
	}
	return len(doomed)
}

// CheckLeaks inspects all active leases across all managed pools and returns
// any that have been held for at least Config.LeakThreshold. Each newly
// detected leak increments SuspectedLeaks and invokes Config.OnLeak once.
func (r *Registry) CheckLeaks() []LeakReport {
	r.mu.RLock()
	pools := make([]*ManagedPool, 0, len(r.pools))
	for _, p := range r.pools {
		pools = append(pools, p)
	}
	r.mu.RUnlock()

	var reports []LeakReport
	for _, p := range pools {
		reports = append(reports, p.CheckLeaks()...)
	}
	return reports
}

// Metrics returns an aggregated fleet-wide snapshot across every pool in the registry.
func (r *Registry) Metrics() RegistryMetrics {
	r.mu.RLock()
	pools := make([]*ManagedPool, 0, len(r.pools))
	for _, p := range r.pools {
		pools = append(pools, p)
	}
	r.mu.RUnlock()

	out := RegistryMetrics{
		PoolsOpen:         len(pools),
		PoolsEvicted:      r.evicted.Load(),
		TotalAuthzRejects: r.orphanAuthzRejects.Load(),
		Pools:             make([]PoolMetrics, 0, len(pools)),
	}
	for _, p := range pools {
		pm := p.Metrics()
		out.Pools = append(out.Pools, pm)
		out.TotalMaxOpenConns += pm.MaxOpenConns
		out.TotalOpenConns += pm.DBStats.OpenConnections
		out.TotalInUse += pm.DBStats.InUse
		out.TotalIdle += pm.DBStats.Idle
		out.TotalAcquireTotal += pm.AcquireTotal
		out.TotalAcquireWaitCount += pm.AcquireWaitCount
		out.TotalAcquireWaitDuration += pm.AcquireWaitDuration
		out.TotalDBWaitCount += pm.DBStats.WaitCount
		out.TotalDBWaitDuration += pm.DBStats.WaitDuration
		out.TotalActiveLeases += pm.ActiveLeases
		out.TotalCurrentWaiters += pm.CurrentWaiters
		out.TotalSuspectedLeaks += pm.SuspectedLeaks
		out.TotalSaturatedRejects += pm.SaturatedRejects
		out.TotalAcquireTimeouts += pm.AcquireTimeouts
		out.TotalTenantThrottled += pm.TenantThrottled
		out.TotalSessionResets += pm.SessionResets
		out.TotalSessionResetErrors += pm.SessionResetErrors
		out.TotalDirtyConnsEvicted += pm.DirtyConnsEvicted
		out.TotalAuthzRejects += pm.AuthzRejects
		out.TotalRoleSwitches += pm.RoleSwitches
	}
	sort.Slice(out.Pools, func(i, j int) bool {
		return out.Pools[i].Key.String() < out.Pools[j].Key.String()
	})
	if out.TotalMaxOpenConns > 0 {
		out.UtilizationRatio = float64(out.TotalInUse) / float64(out.TotalMaxOpenConns)
	}
	return out
}

// SnapshotJSON marshals the fleet-wide RegistryMetrics snapshot as structured JSON
// suitable for telemetry endpoints, receipts, and regression gates.
func (r *Registry) SnapshotJSON() ([]byte, error) {
	return json.Marshal(r.Metrics())
}

// CheckBudget verifies that total open connections across all pools in the
// registry do not exceed maxOpenConns. Returns ErrBudgetExceeded if breached.
func (r *Registry) CheckBudget(maxOpenConns int) error {
	if maxOpenConns <= 0 {
		return nil
	}
	m := r.Metrics()
	if m.TotalOpenConns > maxOpenConns {
		return fmt.Errorf("%w: %d open connections across %d pools exceeds budget %d",
			ErrBudgetExceeded, m.TotalOpenConns, m.PoolsOpen, maxOpenConns)
	}
	return nil
}

// Close closes every pool owned by the registry. Subsequent Get calls return ErrClosed.
func (r *Registry) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	pools := make([]*ManagedPool, 0, len(r.pools))
	for k, p := range r.pools {
		pools = append(pools, p)
		delete(r.pools, k)
	}
	r.mu.Unlock()

	var errs []error
	for _, p := range pools {
		if err := p.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ManagedPool wraps a single bounded *sql.DB with backpressure, per-tenant
// fairness, saturation metrics, session hygiene, and checkout leak detection.
type ManagedPool struct {
	key Key
	cfg Config
	db  *sql.DB

	globalSem chan struct{}

	tenantMu   sync.Mutex
	tenantSems map[string]*tenantSlot

	leaseMu sync.Mutex
	leases  map[uint64]*activeLease
	nextID  atomic.Uint64

	closed   atomic.Bool
	lastUsed atomic.Int64 // unix nanos from cfg.Clock

	acquireTotal       atomic.Int64
	acquireWaitCount   atomic.Int64
	acquireWaitNanos   atomic.Int64
	acquireTimeouts    atomic.Int64
	saturatedRejects   atomic.Int64
	tenantThrottled    atomic.Int64
	activeLeases       atomic.Int64
	currentWaiters     atomic.Int64
	suspectedLeaks     atomic.Int64
	sessionResets      atomic.Int64
	sessionResetErrors atomic.Int64
	dirtyConnsEvicted  atomic.Int64
	authzRejects       atomic.Int64
	roleSwitches       atomic.Int64
}

type tenantSlot struct {
	sem       chan struct{}
	refs      int
	active    atomic.Int64
	waiting   atomic.Int64
	throttled atomic.Int64
}

type activeLease struct {
	id         uint64
	tenant     string
	schema     string
	acquiredAt time.Time
	stack      string
	reported   bool
}

func newManagedPool(key Key, cfg Config) (*ManagedPool, error) {
	db, err := cfg.Open(key)
	if err != nil {
		return nil, err
	}
	if db == nil {
		return nil, errors.New("pool: Config.Open returned nil *sql.DB")
	}
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	if cfg.ConnMaxIdleTime > 0 {
		db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)
	}
	if cfg.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	}
	p := &ManagedPool{
		key:        key,
		cfg:        cfg,
		db:         db,
		globalSem:  make(chan struct{}, cfg.MaxOpenConns),
		tenantSems: make(map[string]*tenantSlot),
		leases:     make(map[uint64]*activeLease),
	}
	p.touch()
	return p, nil
}

// Key returns the pool's trust-boundary key.
func (p *ManagedPool) Key() Key { return p.key }

// DB returns the underlying bounded *sql.DB pool.
func (p *ManagedPool) DB() *sql.DB { return p.db }

func (p *ManagedPool) touch() {
	p.lastUsed.Store(p.cfg.Clock().UnixNano())
}

func (p *ManagedPool) isIdleFor(now time.Time, ttl time.Duration) bool {
	if p.activeLeases.Load() > 0 || p.currentWaiters.Load() > 0 {
		return false
	}
	last := time.Unix(0, p.lastUsed.Load())
	return now.Sub(last) >= ttl
}

// Lease represents an active fairness-gated, leak-tracked checkout on a ManagedPool.
// Callers MUST call Release when finished.
type Lease struct {
	pool   *ManagedPool
	id     uint64
	tenant string
	slot   *tenantSlot
	once   sync.Once
}

// DB returns the shared *sql.DB associated with this lease.
func (l *Lease) DB() *sql.DB { return l.pool.db }

// Release returns the tenant fairness slot and global pool slot, and records a
// leak report if the lease exceeded Config.LeakThreshold. Idempotent.
func (l *Lease) Release() {
	l.once.Do(func() {
		p := l.pool
		now := p.cfg.Clock()
		var report *LeakReport

		p.leaseMu.Lock()
		al, ok := p.leases[l.id]
		if ok {
			delete(p.leases, l.id)
			if p.cfg.LeakThreshold > 0 && !al.reported {
				if held := now.Sub(al.acquiredAt); held >= p.cfg.LeakThreshold {
					al.reported = true
					p.suspectedLeaks.Add(1)
					report = &LeakReport{
						Pool:       p.key,
						LeaseID:    al.id,
						Tenant:     al.tenant,
						Schema:     al.schema,
						AcquiredAt: al.acquiredAt,
						HeldFor:    held,
						Stack:      al.stack,
					}
				}
			}
		}
		p.leaseMu.Unlock()

		p.activeLeases.Add(-1)
		p.touch()
		<-p.globalSem
		if l.slot != nil {
			p.releaseTenantSlot(l.tenant, l.slot)
		}
		if report != nil && p.cfg.OnLeak != nil {
			p.cfg.OnLeak(*report)
		}
	})
}

// Acquire obtains a fairness-bounded, backpressure-checked, leak-tracked Lease.
// tenant identifies the fairness bucket (e.g., org ID or schema); empty disables
// per-tenant fairness for system/admin operations.
//
// If Config.TenantAuthorizer is configured, authorization is enforced fail-closed
// BEFORE acquiring any semaphore slot or touching the underlying *sql.DB.
func (p *ManagedPool) Acquire(ctx context.Context, tenant, schema string) (*Lease, error) {
	if p.closed.Load() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := authorizeAcquire(ctx, p.key, p.cfg, tenant, schema); err != nil {
		p.authzRejects.Add(1)
		return nil, err
	}
	return p.acquireAuthorized(ctx, tenant, schema)
}

func (p *ManagedPool) acquireAuthorized(ctx context.Context, tenant, schema string) (*Lease, error) {
	if p.closed.Load() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Bounded waiter queue: reject immediately if saturated.
	if w := p.currentWaiters.Add(1); int(w) > p.cfg.MaxWaiters {
		p.currentWaiters.Add(-1)
		p.saturatedRejects.Add(1)
		return nil, fmt.Errorf("%w: %d waiters (max %d) on %s", ErrPoolSaturated, w, p.cfg.MaxWaiters, p.key)
	}
	defer p.currentWaiters.Add(-1)

	waitCtx, cancel := p.acquireContext(ctx)
	defer cancel()

	waitStart := time.Now()
	waited := false

	// Step 1: Acquire per-tenant fairness slot BEFORE global slot so one noisy
	// tenant cannot consume all global slots and starve other tenants.
	var slot *tenantSlot
	if p.cfg.MaxConnsPerTenant > 0 && tenant != "" {
		slot = p.refTenantSlot(tenant)
		select {
		case slot.sem <- struct{}{}:
			slot.active.Add(1)
		default:
			waited = true
			p.tenantThrottled.Add(1)
			slot.throttled.Add(1)
			slot.waiting.Add(1)
			select {
			case slot.sem <- struct{}{}:
				slot.waiting.Add(-1)
				slot.active.Add(1)
			case <-waitCtx.Done():
				slot.waiting.Add(-1)
				p.recordAcquireWait(waitStart)
				p.unrefTenantSlot(tenant, slot)
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				p.acquireTimeouts.Add(1)
				return nil, fmt.Errorf("%w: tenant %q on %s", ErrTenantThrottled, tenant, p.key)
			}
		}
	}

	// Step 2: Acquire global pool slot.
	select {
	case p.globalSem <- struct{}{}:
	default:
		waited = true
		select {
		case p.globalSem <- struct{}{}:
		case <-waitCtx.Done():
			p.recordAcquireWait(waitStart)
			if slot != nil {
				p.releaseTenantSlot(tenant, slot)
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			p.acquireTimeouts.Add(1)
			return nil, fmt.Errorf("%w: waited %v on %s", ErrAcquireTimeout, p.cfg.AcquireTimeout, p.key)
		}
	}

	if waited {
		p.recordAcquireWait(waitStart)
	}

	if p.closed.Load() {
		<-p.globalSem
		if slot != nil {
			p.releaseTenantSlot(tenant, slot)
		}
		return nil, ErrClosed
	}

	id := p.nextID.Add(1)
	al := &activeLease{
		id:         id,
		tenant:     tenant,
		schema:     schema,
		acquiredAt: p.cfg.Clock(),
	}
	if p.cfg.CaptureLeakStack {
		al.stack = string(debug.Stack())
	}

	p.leaseMu.Lock()
	p.leases[id] = al
	p.leaseMu.Unlock()

	p.acquireTotal.Add(1)
	p.activeLeases.Add(1)
	p.touch()

	return &Lease{
		pool:   p,
		id:     id,
		tenant: tenant,
		slot:   slot,
	}, nil
}

func (p *ManagedPool) recordAcquireWait(start time.Time) {
	p.acquireWaitCount.Add(1)
	if d := time.Since(start); d > 0 {
		p.acquireWaitNanos.Add(d.Nanoseconds())
	}
}

// WithTenantTx runs fn inside a transaction strictly scoped to tenant/schema on
// a pinned connection from the shared pool.
//
// Isolation, authorization, and hygiene guarantees:
//  1. Fail-closed schema validation (QuoteSchema), tenant authorization
//     (TenantAuthorizer), role resolution (RoleResolver / RequireRole), and
//     role validation (QuoteRole) BEFORE touching any pool slot or DB connection.
//  2. Bounded per-tenant fairness, waiter backpressure, and leak tracking.
//  3. Optional transaction-local `SET LOCAL ROLE "<role>"` enforcing database-
//     level RBAC against cross-schema reads/writes (even explicit schema-
//     qualified queries like `SELECT * FROM other_tenant.secrets`), proving
//     `search_path` alone is never treated as the authorization boundary.
//  4. Transaction-local `SET LOCAL search_path = "<schema>", pg_temp`, placing
//     pg_temp last so temporary objects can never shadow tenant schema tables.
//  5. Full post-transaction session hygiene on the pinned *sql.Conn before
//     returning it to *sql.DB (`RESET ROLE` + `DISCARD ALL` + pgx statement-
//     cache reset), preventing roles, temp tables, session GUCs, listeners,
//     advisory locks, and prepared statements from leaking across tenants.
//  6. Fail-closed dirty connection eviction: if ctx is cancelled/timed out, fn
//     panics, rollback fails, role switch fails, or session reset fails, the
//     physical connection is poisoned via driver.ErrBadConn and closed instead
//     of reused.
func (p *ManagedPool) WithTenantTx(ctx context.Context, tenant, schema string, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	if fn == nil {
		return errors.New("pool: WithTenantTx requires non-nil callback")
	}
	quotedSchema, quotedRole, authzFailed, err := authorizeTenantTx(ctx, p.key, p.cfg, tenant, schema)
	if err != nil {
		if authzFailed {
			p.authzRejects.Add(1)
		}
		return err
	}
	return p.withTenantTxAuthorized(ctx, tenant, schema, quotedSchema, quotedRole, opts, fn)
}

func (p *ManagedPool) withTenantTxAuthorized(ctx context.Context, tenant, schema, quotedSchema, quotedRole string, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	fairTenant := tenant
	if fairTenant == "" {
		fairTenant = schema
	}
	lease, err := p.acquireAuthorized(ctx, fairTenant, schema)
	if err != nil {
		return err
	}
	defer lease.Release()

	// Retry once on pre-callback driver.ErrBadConn (e.g., stale idle socket
	// closed by the server) before any user SQL has executed.
	var (
		conn *sql.Conn
		tx   *sql.Tx
	)
	for attempt := range 2 {
		conn, err = p.db.Conn(ctx)
		if err != nil {
			return err
		}
		tx, err = conn.BeginTx(ctx, opts)
		if err != nil {
			p.evictDirtyConn(conn)
			if attempt == 0 && ctx.Err() == nil && errors.Is(err, driver.ErrBadConn) {
				continue
			}
			return err
		}
		if quotedRole != "" {
			if _, err = tx.ExecContext(ctx, "SET LOCAL ROLE "+quotedRole); err != nil {
				_ = tx.Rollback()
				p.evictDirtyConn(conn)
				if attempt == 0 && ctx.Err() == nil && errors.Is(err, driver.ErrBadConn) {
					continue
				}
				return fmt.Errorf("pool: set local role %s: %w", quotedRole, err)
			}
			p.roleSwitches.Add(1)
		}
		if _, err = tx.ExecContext(ctx, "SET LOCAL search_path = "+quotedSchema+", pg_temp"); err != nil {
			_ = tx.Rollback()
			p.evictDirtyConn(conn)
			if attempt == 0 && ctx.Err() == nil && errors.Is(err, driver.ErrBadConn) {
				continue
			}
			return fmt.Errorf("pool: set local search_path %s: %w", quotedSchema, err)
		}
		break
	}

	dirty := false
	committed := false
	panicked := true
	roleUsed := quotedRole != ""
	defer func() {
		if panicked || !committed {
			if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
				dirty = true
			}
		}
		if panicked || ctx.Err() != nil {
			dirty = true
		}
		if !dirty && (!p.cfg.DisableSessionReset || roleUsed) {
			cleanCtx, cancel := context.WithTimeout(context.Background(), p.cfg.SessionResetTimeout)
			resetErr := p.resetConnSession(cleanCtx, conn, roleUsed)
			cancel()
			if resetErr != nil {
				p.sessionResetErrors.Add(1)
				dirty = true
			} else {
				p.sessionResets.Add(1)
			}
		}
		if dirty {
			p.evictDirtyConn(conn)
			return
		}
		_ = conn.Close()
	}()

	if err := fn(ctx, tx); err != nil {
		panicked = false
		return err
	}
	if err := tx.Commit(); err != nil {
		panicked = false
		dirty = true
		return err
	}
	committed = true
	panicked = false
	return nil
}

// WithSchemaTx runs fn in a transaction scoped to schema via pre-acquire
// authorization, optional `SET LOCAL ROLE`, transaction-local
// `SET LOCAL search_path = "<validated_schema>", pg_temp`, and post-transaction
// session hygiene. Equivalent to WithTenantTx.
func (p *ManagedPool) WithSchemaTx(ctx context.Context, tenant, schema string, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	return p.WithTenantTx(ctx, tenant, schema, opts, fn)
}

func (p *ManagedPool) resetConnSession(ctx context.Context, conn *sql.Conn, resetRole bool) error {
	if p.cfg.DisableSessionReset {
		if resetRole {
			return resetPGRoleOnly(ctx, conn)
		}
		return nil
	}
	if p.cfg.SessionReset != nil {
		if resetRole {
			if err := resetPGRoleOnly(ctx, conn); err != nil {
				return err
			}
		}
		return p.cfg.SessionReset(ctx, conn)
	}
	return resetPGConnSessionWithRole(ctx, conn, resetRole)
}

func (p *ManagedPool) evictDirtyConn(conn *sql.Conn) {
	p.dirtyConnsEvicted.Add(1)
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

// CheckLeaks scans active leases for any exceeding Config.LeakThreshold.
func (p *ManagedPool) CheckLeaks() []LeakReport {
	if p.cfg.LeakThreshold <= 0 {
		return nil
	}
	now := p.cfg.Clock()
	var reports []LeakReport

	p.leaseMu.Lock()
	for _, al := range p.leases {
		held := now.Sub(al.acquiredAt)
		if held >= p.cfg.LeakThreshold {
			rep := LeakReport{
				Pool:       p.key,
				LeaseID:    al.id,
				Tenant:     al.tenant,
				Schema:     al.schema,
				AcquiredAt: al.acquiredAt,
				HeldFor:    held,
				Stack:      al.stack,
			}
			reports = append(reports, rep)
			if !al.reported {
				al.reported = true
				p.suspectedLeaks.Add(1)
			}
		}
	}
	p.leaseMu.Unlock()

	if p.cfg.OnLeak != nil {
		for _, rep := range reports {
			p.cfg.OnLeak(rep)
		}
	}
	return reports
}

// Metrics returns a point-in-time snapshot of this pool's statistics.
func (p *ManagedPool) Metrics() PoolMetrics {
	p.tenantMu.Lock()
	var activeTenants []TenantFairnessMetrics
	if len(p.tenantSems) > 0 {
		activeTenants = make([]TenantFairnessMetrics, 0, len(p.tenantSems))
		for tenant, slot := range p.tenantSems {
			activeTenants = append(activeTenants, TenantFairnessMetrics{
				Tenant:       tenant,
				ActiveLeases: slot.active.Load(),
				Waiting:      slot.waiting.Load(),
				Throttled:    slot.throttled.Load(),
				Limit:        p.cfg.MaxConnsPerTenant,
			})
		}
		sort.Slice(activeTenants, func(i, j int) bool {
			return activeTenants[i].Tenant < activeTenants[j].Tenant
		})
	}
	p.tenantMu.Unlock()

	return PoolMetrics{
		Key:                 p.key,
		DBStats:             p.db.Stats(),
		MaxOpenConns:        p.cfg.MaxOpenConns,
		MaxIdleConns:        p.cfg.MaxIdleConns,
		MaxWaiters:          p.cfg.MaxWaiters,
		MaxConnsPerTenant:   p.cfg.MaxConnsPerTenant,
		AcquireTotal:        p.acquireTotal.Load(),
		AcquireWaitCount:    p.acquireWaitCount.Load(),
		AcquireWaitDuration: time.Duration(p.acquireWaitNanos.Load()),
		AcquireTimeouts:     p.acquireTimeouts.Load(),
		SaturatedRejects:    p.saturatedRejects.Load(),
		TenantThrottled:     p.tenantThrottled.Load(),
		ActiveLeases:        p.activeLeases.Load(),
		CurrentWaiters:      p.currentWaiters.Load(),
		SuspectedLeaks:      p.suspectedLeaks.Load(),
		SessionResets:       p.sessionResets.Load(),
		SessionResetErrors:  p.sessionResetErrors.Load(),
		DirtyConnsEvicted:   p.dirtyConnsEvicted.Load(),
		AuthzRejects:        p.authzRejects.Load(),
		RoleSwitches:        p.roleSwitches.Load(),
		ActiveTenants:       activeTenants,
		LastUsed:            time.Unix(0, p.lastUsed.Load()),
	}
}

// Close closes the underlying *sql.DB pool. Idempotent.
func (p *ManagedPool) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	return p.db.Close()
}

func (p *ManagedPool) acquireContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.cfg.AcquireTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, p.cfg.AcquireTimeout)
}

func (p *ManagedPool) refTenantSlot(tenant string) *tenantSlot {
	p.tenantMu.Lock()
	defer p.tenantMu.Unlock()
	s := p.tenantSems[tenant]
	if s == nil {
		s = &tenantSlot{sem: make(chan struct{}, p.cfg.MaxConnsPerTenant)}
		p.tenantSems[tenant] = s
	}
	s.refs++
	return s
}

func (p *ManagedPool) unrefTenantSlot(tenant string, s *tenantSlot) {
	p.tenantMu.Lock()
	s.refs--
	if s.refs == 0 && p.tenantSems[tenant] == s {
		delete(p.tenantSems, tenant)
	}
	p.tenantMu.Unlock()
}

func (p *ManagedPool) releaseTenantSlot(tenant string, s *tenantSlot) {
	s.active.Add(-1)
	<-s.sem
	p.unrefTenantSlot(tenant, s)
}
