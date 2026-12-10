package pool

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxOpenConns    = 16
	defaultMaxIdleConns    = 8
	defaultConnMaxIdleTime = 2 * time.Minute
	defaultConnMaxLifetime = 30 * time.Minute
	defaultAcquireTimeout  = 10 * time.Second
	defaultIdlePoolTTL     = 10 * time.Minute
	defaultLeakThreshold   = 30 * time.Second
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

	// AcquireTimeout bounds how long Acquire/WithSchemaTx waits for a slot.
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
	if c.Clock == nil {
		c.Clock = time.Now
	}
	return c, nil
}

// LeakReport describes a lease held longer than Config.LeakThreshold.
type LeakReport struct {
	Pool       Key
	LeaseID    uint64
	Tenant     string
	Schema     string
	AcquiredAt time.Time
	HeldFor    time.Duration
	Stack      string
}

// PoolMetrics is a point-in-time snapshot of a ManagedPool's utilization,
// saturation, fairness throttling, and leak counters.
type PoolMetrics struct {
	Key              Key
	DBStats          sql.DBStats
	AcquireTotal     int64
	AcquireTimeouts  int64
	SaturatedRejects int64
	TenantThrottled  int64
	ActiveLeases     int64
	CurrentWaiters   int64
	SuspectedLeaks   int64
	LastUsed         time.Time
}

// RegistryMetrics aggregates metrics across every pool in a Registry.
type RegistryMetrics struct {
	PoolsOpen             int
	PoolsEvicted          int64
	TotalOpenConns        int
	TotalInUse            int
	TotalIdle             int
	TotalActiveLeases     int64
	TotalSuspectedLeaks   int64
	TotalSaturatedRejects int64
	TotalAcquireTimeouts  int64
	TotalTenantThrottled  int64
	Pools                 []PoolMetrics
}

// Registry manages a bounded set of shared *sql.DB pools keyed by Key.
type Registry struct {
	cfg Config

	mu      sync.RWMutex
	pools   map[Key]*ManagedPool
	pending map[Key]*dialState
	closed  bool

	evicted atomic.Int64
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

// WithSchemaTx runs fn inside a transaction on key's shared pool with
// transaction-local `SET LOCAL search_path = "<validated_schema>"`.
//
// PostgreSQL automatically reverts SET LOCAL on COMMIT, ROLLBACK, statement
// error, aborted transaction, context cancellation, or timeout, guaranteeing
// zero cross-tenant search_path leakage on pooled connections.
func (r *Registry) WithSchemaTx(ctx context.Context, key Key, tenant, schema string, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	p, err := r.Get(key)
	if err != nil {
		return err
	}
	return p.WithSchemaTx(ctx, tenant, schema, opts, fn)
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

// Metrics returns an aggregated snapshot across every pool in the registry.
func (r *Registry) Metrics() RegistryMetrics {
	r.mu.RLock()
	pools := make([]*ManagedPool, 0, len(r.pools))
	for _, p := range r.pools {
		pools = append(pools, p)
	}
	r.mu.RUnlock()

	out := RegistryMetrics{
		PoolsOpen:    len(pools),
		PoolsEvicted: r.evicted.Load(),
		Pools:        make([]PoolMetrics, 0, len(pools)),
	}
	for _, p := range pools {
		pm := p.Metrics()
		out.Pools = append(out.Pools, pm)
		out.TotalOpenConns += pm.DBStats.OpenConnections
		out.TotalInUse += pm.DBStats.InUse
		out.TotalIdle += pm.DBStats.Idle
		out.TotalActiveLeases += pm.ActiveLeases
		out.TotalSuspectedLeaks += pm.SuspectedLeaks
		out.TotalSaturatedRejects += pm.SaturatedRejects
		out.TotalAcquireTimeouts += pm.AcquireTimeouts
		out.TotalTenantThrottled += pm.TenantThrottled
	}
	return out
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
// fairness, saturation metrics, and checkout leak detection.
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

	acquireTotal     atomic.Int64
	acquireTimeouts  atomic.Int64
	saturatedRejects atomic.Int64
	tenantThrottled  atomic.Int64
	activeLeases     atomic.Int64
	currentWaiters   atomic.Int64
	suspectedLeaks   atomic.Int64
}

type tenantSlot struct {
	sem  chan struct{}
	refs int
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
func (p *ManagedPool) Acquire(ctx context.Context, tenant, schema string) (*Lease, error) {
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

	// Step 1: Acquire per-tenant fairness slot BEFORE global slot so one noisy
	// tenant cannot consume all global slots and starve other tenants.
	var slot *tenantSlot
	if p.cfg.MaxConnsPerTenant > 0 && tenant != "" {
		slot = p.refTenantSlot(tenant)
		select {
		case slot.sem <- struct{}{}:
		default:
			p.tenantThrottled.Add(1)
			select {
			case slot.sem <- struct{}{}:
			case <-waitCtx.Done():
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
	case <-waitCtx.Done():
		if slot != nil {
			p.releaseTenantSlot(tenant, slot)
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		p.acquireTimeouts.Add(1)
		return nil, fmt.Errorf("%w: waited %v on %s", ErrAcquireTimeout, p.cfg.AcquireTimeout, p.key)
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

// WithSchemaTx runs fn in a transaction scoped to schema via transaction-local
// `SET LOCAL search_path = "<validated_schema>"`.
//
// schema is validated fail-closed before acquiring any connection. On any
// error, abort, panic, context cancellation, or timeout, the transaction is
// rolled back and PostgreSQL automatically discards the transaction-local
// search_path before the connection is returned to the pool.
func (p *ManagedPool) WithSchemaTx(ctx context.Context, tenant, schema string, opts *sql.TxOptions, fn func(context.Context, *sql.Tx) error) error {
	quoted, err := QuoteSchema(schema)
	if err != nil {
		return err
	}
	fairTenant := tenant
	if fairTenant == "" {
		fairTenant = schema
	}
	lease, err := p.Acquire(ctx, fairTenant, schema)
	if err != nil {
		return err
	}
	defer lease.Release()

	tx, err := p.db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "SET LOCAL search_path = "+quoted); err != nil {
		return fmt.Errorf("pool: set local search_path %s: %w", quoted, err)
	}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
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
	return PoolMetrics{
		Key:              p.key,
		DBStats:          p.db.Stats(),
		AcquireTotal:     p.acquireTotal.Load(),
		AcquireTimeouts:  p.acquireTimeouts.Load(),
		SaturatedRejects: p.saturatedRejects.Load(),
		TenantThrottled:  p.tenantThrottled.Load(),
		ActiveLeases:     p.activeLeases.Load(),
		CurrentWaiters:   p.currentWaiters.Load(),
		SuspectedLeaks:   p.suspectedLeaks.Load(),
		LastUsed:         time.Unix(0, p.lastUsed.Load()),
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
	<-s.sem
	p.unrefTenantSlot(tenant, s)
}
