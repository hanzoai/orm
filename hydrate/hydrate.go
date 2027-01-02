package hydrate

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"
)

const DefaultKVTTL = 5 * time.Minute

var (
	ErrNilSQL       = errors.New("hydrate: sql store is nil")
	ErrNilDatastore = errors.New("hydrate: datastore is nil")
)

// VersionedBytes stores serialized record bytes paired with monotonic version
// and fence metadata for version-gated KV writes.
type VersionedBytes struct {
	Version uint64
	Fence   uint64
	Data    []byte
}

// Query describes a pushdown filter executed on SQL or Datastore.
type Query struct {
	Kind    string
	Org     string
	Filters map[string]any
	Since   time.Time
	Until   time.Time
	OrderBy string
	Desc    bool
	Limit   int
	Offset  int
}

// KV is the sub-millisecond versioned cache tier.
type KV interface {
	GetBatch(ctx context.Context, kind string, ids []string) (map[string]VersionedBytes, error)
	SetBatchVersioned(ctx context.Context, kind string, items map[string]VersionedBytes, ttl time.Duration) error
}

// SQL is the authoritative ACID relational tier (Consent, Grant, Entry, Run.state,
// and hot entity state).
type SQL interface {
	GetBatch(ctx context.Context, kind string, ids []string) (map[string]Record, error)
	Filter(ctx context.Context, q Query) ([]Record, error)
	GateConsent(ctx context.Context, org, channel, purpose string, actorIDs []string) (map[string]bool, error)
	Put(ctx context.Context, kind string, rec Record) (uint64, error)
}

// Datastore is the columnar analytical and event tier (hanzo.actors, hanzo.members,
// hanzo.events, hanzo.facts).
type Datastore interface {
	Query(ctx context.Context, q Query) ([]Record, error)
	GetBatch(ctx context.Context, kind string, ids []string) (map[string]Record, error)
	Append(ctx context.Context, kind string, recs []Record) error
}

// Codec encodes and decodes records for the KV tier.
type Codec interface {
	Encode(rec Record) ([]byte, error)
	Decode(data []byte) (Record, error)
}

// JSONCodec is the default stdlib JSON codec for KV payloads.
type JSONCodec struct{}

func (JSONCodec) Encode(rec Record) ([]byte, error) {
	return json.Marshal(rec)
}

func (JSONCodec) Decode(data []byte) (Record, error) {
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return Record{}, err
	}
	return rec, nil
}

// ReadOpts controls tier selection, projection, and caching for read plans.
type ReadOpts struct {
	StrongConsistency bool          // Bypass KV and read directly from SQL.
	IncludeTimeline   bool          // Merge secondary analytical fields from Datastore.
	DatastoreKind     string        // Optional Datastore kind (defaults to kind when IncludeTimeline is set).
	HydrateKind       string        // Optional entity kind to batch-hydrate after QueryAndGate.
	HydrateShape      Shape         // Shape used when HydrateKind is set (defaults to ShapeActor).
	HydrateBlobs      bool          // Lazily fetch BlobRefs from S3 via BlobCache when true.
	BlobFields        []string      // Optional projection restricting which BlobRefs keys are hydrated.
	BlobConcurrency   int           // Bounded parallel S3 fetch limit on cache misses.
	KVTTL             time.Duration // Override TTL for KV write-back on SQL misses.
	SkipKVWriteBack   bool          // Disable KV fill on SQL misses.
}

// WriteOpts controls KV write-through and Datastore sink behavior on Put.
type WriteOpts struct {
	KVTTL            time.Duration // Override TTL for versioned KV write-through.
	SkipKV           bool          // Skip KV write-through after SQL commit.
	DatastoreKind    string        // Optional Datastore sink kind (defaults to kind).
	SkipDatastore    bool          // Skip Datastore append after SQL commit.
	AsyncDatastore   bool          // Dispatch Datastore.Append asynchronously after SQL commit.
	OnDatastoreError func(error)   // Optional callback invoked if async Datastore.Append fails.
}

// PlannerConfig configures a 4-tier Planner.
type PlannerConfig struct {
	KV                 KV
	SQL                SQL
	Datastore          Datastore
	Blobs              Blobs
	BlobCache          *BlobCache
	Codec              Codec
	DefaultKVTTL       time.Duration
	DefaultBlobWorkers int
}

// Planner executes batched, pushdown, zero-N+1 read and write plans across
// KV, SQL, Datastore, and S3.
type Planner struct {
	kv                 KV
	sql                SQL
	ds                 Datastore
	blobs              Blobs
	blobCache          *BlobCache
	codec              Codec
	defaultKVTTL       time.Duration
	defaultBlobWorkers int
	asyncWG            sync.WaitGroup
}

// NewPlanner constructs a 4-tier Planner with sensible defaults.
func NewPlanner(cfg PlannerConfig) *Planner {
	codec := cfg.Codec
	if codec == nil {
		codec = JSONCodec{}
	}
	kvTTL := cfg.DefaultKVTTL
	if kvTTL <= 0 {
		kvTTL = DefaultKVTTL
	}
	workers := cfg.DefaultBlobWorkers
	if workers <= 0 {
		workers = defaultBlobConcurrency
	}
	blobCache := cfg.BlobCache
	if blobCache == nil && cfg.Blobs != nil {
		blobCache = NewBlobCache(DefaultBlobCacheMaxBytes)
	}
	return &Planner{
		kv:                 cfg.KV,
		sql:                cfg.SQL,
		ds:                 cfg.Datastore,
		blobs:              cfg.Blobs,
		blobCache:          blobCache,
		codec:              codec,
		defaultKVTTL:       kvTTL,
		defaultBlobWorkers: workers,
	}
}

// BlobCache returns the planner's immutable blob cache (may be nil).
func (p *Planner) BlobCache() *BlobCache {
	return p.blobCache
}

// WaitAsync blocks until all in-flight asynchronous Datastore appends finish.
func (p *Planner) WaitAsync() {
	p.asyncWG.Wait()
}

// Get hydrates a single record by ID without batch dedup/map overhead.
func (p *Planner) Get(ctx context.Context, kind string, shape Shape, id string, opts ReadOpts) (Record, bool, error) {
	if id == "" {
		return Record{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return Record{}, false, err
	}

	idArr := [1]string{id}
	bypassKV := opts.StrongConsistency || shape.RequiresDirectSQL()

	var (
		rec   Record
		found bool
	)
	if p.kv != nil && !bypassKV {
		kvHits, err := p.kv.GetBatch(ctx, kind, idArr[:])
		if err != nil {
			return Record{}, false, err
		}
		if vb, ok := kvHits[id]; ok && len(vb.Data) > 0 {
			if dec, decErr := p.codec.Decode(vb.Data); decErr == nil {
				if dec.ID == "" {
					dec.ID = id
				}
				if vb.Version > dec.Version {
					dec.Version = vb.Version
				}
				if vb.Fence > dec.Fence {
					dec.Fence = vb.Fence
				}
				dec.Tier = TierKV
				rec = dec
				found = true
			}
		}
	}

	if !found && p.sql != nil {
		sqlHits, err := p.sql.GetBatch(ctx, kind, idArr[:])
		if err != nil {
			return Record{}, false, err
		}
		if sqlRec, ok := sqlHits[id]; ok {
			if sqlRec.ID == "" {
				sqlRec.ID = id
			}
			sqlRec.Tier = TierSQL
			rec = sqlRec
			found = true
			if p.kv != nil && !opts.SkipKVWriteBack && !shape.RequiresDirectSQL() {
				kvRec := sqlRec
				kvRec.Blobs = nil
				if raw, encErr := p.codec.Encode(kvRec); encErr == nil {
					ttl := opts.KVTTL
					if ttl <= 0 {
						ttl = p.defaultKVTTL
					}
					_ = p.kv.SetBatchVersioned(ctx, kind, map[string]VersionedBytes{
						id: {Version: sqlRec.Version, Fence: sqlRec.Fence, Data: raw},
					}, ttl)
				}
			}
		}
	}

	if p.ds != nil && (opts.IncludeTimeline || opts.DatastoreKind != "") {
		dsKind := opts.DatastoreKind
		if dsKind == "" {
			dsKind = kind
		}
		dsHits, err := p.ds.GetBatch(ctx, dsKind, idArr[:])
		if err != nil {
			return Record{}, false, err
		}
		if dsRec, ok := dsHits[id]; ok {
			if dsRec.ID == "" {
				dsRec.ID = id
			}
			dsRec.Tier = TierDatastore
			if found {
				rec = MergeRecords(shape, rec, dsRec)
			} else if !shape.IsACID() || p.sql == nil {
				rec = dsRec
				found = true
			}
		}
	}

	if !found {
		return Record{}, false, nil
	}

	if opts.HydrateBlobs && len(rec.BlobRefs) > 0 {
		one := [1]Record{rec}
		if err := p.hydrateBlobs(ctx, one[:], opts.BlobFields, opts.BlobConcurrency); err != nil {
			return Record{}, false, err
		}
		rec = one[0]
	}
	return rec, true, nil
}

// GetBatch executes a 4-tier batched hydration DAG:
//  1. Deduplicate ids.
//  2. Read KV in 1 batch call (skipped when opts.StrongConsistency or shape.RequiresDirectSQL).
//  3. Read misses from SQL in 1 batch call and write back versioned KV entries.
//  4. Optionally enrich from Datastore in 1 batch call and merge via MergeRecords.
//  5. Optionally hydrate unique BlobRefs via BlobCache.FetchBatch in 1 deduped parallel step.
func (p *Planner) GetBatch(ctx context.Context, kind string, shape Shape, ids []string, opts ReadOpts) ([]Record, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	uniqueIDs := dedupeStrings(ids)
	if len(uniqueIDs) == 0 {
		return nil, nil
	}

	records := make(map[string]Record, len(uniqueIDs))
	bypassKV := opts.StrongConsistency || shape.RequiresDirectSQL()

	var sqlMisses []string
	if p.kv != nil && !bypassKV {
		kvHits, err := p.kv.GetBatch(ctx, kind, uniqueIDs)
		if err != nil {
			return nil, err
		}
		for _, id := range uniqueIDs {
			vb, ok := kvHits[id]
			if !ok || len(vb.Data) == 0 {
				sqlMisses = append(sqlMisses, id)
				continue
			}
			rec, decErr := p.codec.Decode(vb.Data)
			if decErr != nil {
				sqlMisses = append(sqlMisses, id)
				continue
			}
			if rec.ID == "" {
				rec.ID = id
			}
			if vb.Version > rec.Version {
				rec.Version = vb.Version
			}
			if vb.Fence > rec.Fence {
				rec.Fence = vb.Fence
			}
			rec.Tier = TierKV
			records[id] = rec
		}
	} else {
		sqlMisses = uniqueIDs
	}

	if len(sqlMisses) > 0 && p.sql != nil {
		sqlHits, err := p.sql.GetBatch(ctx, kind, sqlMisses)
		if err != nil {
			return nil, err
		}
		writeBack := p.kv != nil && !opts.SkipKVWriteBack && !shape.RequiresDirectSQL()
		var toCache map[string]VersionedBytes
		if writeBack && len(sqlHits) > 0 {
			toCache = make(map[string]VersionedBytes, len(sqlHits))
		}
		for id, rec := range sqlHits {
			if rec.ID == "" {
				rec.ID = id
			}
			rec.Tier = TierSQL
			records[id] = rec
			if toCache != nil {
				kvRec := rec
				kvRec.Blobs = nil
				if raw, encErr := p.codec.Encode(kvRec); encErr == nil {
					toCache[id] = VersionedBytes{
						Version: rec.Version,
						Fence:   rec.Fence,
						Data:    raw,
					}
				}
			}
		}
		if len(toCache) > 0 {
			ttl := opts.KVTTL
			if ttl <= 0 {
				ttl = p.defaultKVTTL
			}
			_ = p.kv.SetBatchVersioned(ctx, kind, toCache, ttl)
		}
	}

	if p.ds != nil && (opts.IncludeTimeline || opts.DatastoreKind != "") {
		dsKind := opts.DatastoreKind
		if dsKind == "" {
			dsKind = kind
		}
		dsHits, err := p.ds.GetBatch(ctx, dsKind, uniqueIDs)
		if err != nil {
			return nil, err
		}
		for id, dsRec := range dsHits {
			if dsRec.ID == "" {
				dsRec.ID = id
			}
			dsRec.Tier = TierDatastore
			if existing, ok := records[id]; ok {
				records[id] = MergeRecords(shape, existing, dsRec)
			} else if !shape.IsACID() || p.sql == nil {
				records[id] = dsRec
			}
		}
	}

	out := make([]Record, 0, len(records))
	for _, id := range uniqueIDs {
		if rec, ok := records[id]; ok {
			out = append(out, rec)
		}
	}

	if opts.HydrateBlobs && len(out) > 0 {
		if err := p.hydrateBlobs(ctx, out, opts.BlobFields, opts.BlobConcurrency); err != nil {
			return nil, err
		}
	}

	return out, nil
}

// QueryAndGate pushes an analytical scan down to Datastore, collects distinct
// actor IDs, executes a single batched ACID SQL.GateConsent check, drops every
// actor without active SQL consent, and optionally hydrates KV/SQL/S3 fields.
func (p *Planner) QueryAndGate(ctx context.Context, dsQuery Query, org, channel, purpose string, opts ReadOpts) ([]Record, error) {
	if p.ds == nil {
		return nil, ErrNilDatastore
	}
	if p.sql == nil {
		return nil, ErrNilSQL
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if org == "" {
		org = dsQuery.Org
	} else if dsQuery.Org == "" {
		dsQuery.Org = org
	}

	rows, err := p.ds.Query(ctx, dsQuery)
	if err != nil || len(rows) == 0 {
		return nil, err
	}

	actorIDs := make([]string, 0, len(rows))
	seen := make(map[string]struct{}, len(rows))
	rowActor := make([]string, len(rows))
	for i, rec := range rows {
		aid := extractActorID(rec)
		rowActor[i] = aid
		if aid == "" {
			continue
		}
		if _, dup := seen[aid]; !dup {
			seen[aid] = struct{}{}
			actorIDs = append(actorIDs, aid)
		}
	}
	if len(actorIDs) == 0 {
		return nil, nil
	}

	allowed, err := p.sql.GateConsent(ctx, org, channel, purpose, actorIDs)
	if err != nil {
		return nil, err
	}

	permitted := make([]Record, 0, len(rows))
	var (
		permittedActorIDs []string
		permittedSeen     map[string]struct{}
	)
	if opts.HydrateKind != "" {
		permittedActorIDs = make([]string, 0, len(actorIDs))
		permittedSeen = make(map[string]struct{}, len(actorIDs))
	}
	for i, rec := range rows {
		aid := rowActor[i]
		if !allowed[aid] {
			continue
		}
		if rec.Tier == TierNone {
			rec.Tier = TierDatastore
		}
		permitted = append(permitted, rec)
		if permittedSeen != nil {
			if _, dup := permittedSeen[aid]; !dup {
				permittedSeen[aid] = struct{}{}
				permittedActorIDs = append(permittedActorIDs, aid)
			}
		}
	}
	if len(permitted) == 0 {
		return nil, nil
	}

	if opts.HydrateKind != "" {
		hydrateShape := opts.HydrateShape
		if hydrateShape == ShapeEvent {
			hydrateShape = ShapeActor
		}
		hydrated, err := p.GetBatch(ctx, opts.HydrateKind, hydrateShape, permittedActorIDs, ReadOpts{
			StrongConsistency: opts.StrongConsistency,
			HydrateBlobs:      opts.HydrateBlobs,
			BlobFields:        opts.BlobFields,
			BlobConcurrency:   opts.BlobConcurrency,
			KVTTL:             opts.KVTTL,
			SkipKVWriteBack:   opts.SkipKVWriteBack,
		})
		if err != nil {
			return nil, err
		}
		byID := make(map[string]Record, len(hydrated))
		for _, h := range hydrated {
			byID[h.ID] = h
		}
		for i, rec := range permitted {
			aid := extractActorID(rec)
			if h, ok := byID[aid]; ok {
				merged := MergeRecords(hydrateShape, rec, h)
				merged.ID = rec.ID
				permitted[i] = merged
			}
		}
		if opts.HydrateBlobs {
			if err := p.hydrateBlobs(ctx, permitted, opts.BlobFields, opts.BlobConcurrency); err != nil {
				return nil, err
			}
		}
		return permitted, nil
	}

	if opts.HydrateBlobs {
		if err := p.hydrateBlobs(ctx, permitted, opts.BlobFields, opts.BlobConcurrency); err != nil {
			return nil, err
		}
	}

	return permitted, nil
}

// Put executes the safe 4-tier write order:
//  1. Write inline Blobs to content-addressed S3 first (populates BlobRefs, warms BlobCache).
//  2. Commit to authoritative ACID SQL, obtaining a monotonic version.
//  3. Write version-gated bytes to KV (never overwrites a newer version).
//  4. Append to Datastore synchronously or asynchronously per opts.
func (p *Planner) Put(ctx context.Context, kind string, rec Record, opts WriteOpts) (uint64, error) {
	if p.sql == nil {
		return 0, ErrNilSQL
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	outRec := rec.Clone()

	// Stage 1: Content-addressed S3 blobs before SQL commit (idempotent on retry).
	if len(outRec.Blobs) > 0 {
		if p.blobs == nil {
			return 0, ErrNilBlobStore
		}
		fields := make([]string, 0, len(outRec.Blobs))
		for field := range outRec.Blobs {
			fields = append(fields, field)
		}
		sort.Strings(fields)
		if outRec.BlobRefs == nil {
			outRec.BlobRefs = make(map[string]string, len(fields))
		}
		for _, field := range fields {
			payload := outRec.Blobs[field]
			hash, err := p.blobs.Put(ctx, payload)
			if err != nil {
				return 0, err
			}
			outRec.BlobRefs[field] = hash
			if p.blobCache != nil {
				p.blobCache.Put(hash, payload)
			}
		}
	}

	// Stage 2: Authoritative ACID SQL commit.
	outRec.Tier = TierSQL
	if outRec.UpdatedAt.IsZero() {
		outRec.UpdatedAt = time.Now().UTC()
	}
	sqlRec := outRec
	sqlRec.Blobs = nil

	ver, err := p.sql.Put(ctx, kind, sqlRec)
	if err != nil {
		return 0, err
	}
	outRec.Version = ver
	sqlRec.Version = ver

	// Stage 3: Version-gated KV write-through.
	if p.kv != nil && !opts.SkipKV {
		raw, encErr := p.codec.Encode(sqlRec)
		if encErr != nil {
			return ver, encErr
		}
		ttl := opts.KVTTL
		if ttl <= 0 {
			ttl = p.defaultKVTTL
		}
		items := map[string]VersionedBytes{
			outRec.ID: {
				Version: ver,
				Fence:   outRec.Fence,
				Data:    raw,
			},
		}
		if kvErr := p.kv.SetBatchVersioned(ctx, kind, items, ttl); kvErr != nil {
			return ver, kvErr
		}
	}

	// Stage 4: Columnar Datastore sink.
	if p.ds != nil && !opts.SkipDatastore {
		dsKind := opts.DatastoreKind
		if dsKind == "" {
			dsKind = kind
		}
		dsRec := sqlRec.Clone()
		dsRec.Tier = TierDatastore
		if opts.AsyncDatastore {
			asyncCtx := context.WithoutCancel(ctx)
			p.asyncWG.Add(1)
			go func() {
				defer p.asyncWG.Done()
				if dsErr := p.ds.Append(asyncCtx, dsKind, []Record{dsRec}); dsErr != nil && opts.OnDatastoreError != nil {
					opts.OnDatastoreError(dsErr)
				}
			}()
		} else {
			if dsErr := p.ds.Append(ctx, dsKind, []Record{dsRec}); dsErr != nil {
				return ver, dsErr
			}
		}
	}

	return ver, nil
}

func (p *Planner) hydrateBlobs(ctx context.Context, recs []Record, fields []string, concurrency int) error {
	var allow map[string]struct{}
	if len(fields) > 0 {
		allow = make(map[string]struct{}, len(fields))
		for _, f := range fields {
			allow[f] = struct{}{}
		}
	}

	var hashes []string
	var seen map[string]struct{}
	for i := range recs {
		if len(recs[i].BlobRefs) == 0 {
			continue
		}
		for field, hash := range recs[i].BlobRefs {
			if hash == "" {
				continue
			}
			if allow != nil {
				if _, ok := allow[field]; !ok {
					continue
				}
			}
			if _, already := recs[i].Blobs[field]; already {
				continue
			}
			if seen == nil {
				seen = make(map[string]struct{}, len(recs))
			}
			if _, dup := seen[hash]; !dup {
				seen[hash] = struct{}{}
				hashes = append(hashes, hash)
			}
		}
	}
	if len(hashes) == 0 {
		return nil
	}

	workers := concurrency
	if workers <= 0 {
		workers = p.defaultBlobWorkers
	}

	var (
		fetched map[string][]byte
		err     error
	)
	if p.blobCache != nil {
		fetched, err = p.blobCache.FetchBatch(ctx, p.blobs, hashes, workers)
	} else if p.blobs != nil {
		tmp := NewBlobCache(DefaultBlobCacheMaxBytes)
		fetched, err = tmp.FetchBatch(ctx, p.blobs, hashes, workers)
	} else {
		return ErrNilBlobStore
	}
	if err != nil {
		return err
	}

	for i := range recs {
		if len(recs[i].BlobRefs) == 0 {
			continue
		}
		for field, hash := range recs[i].BlobRefs {
			if hash == "" {
				continue
			}
			if allow != nil {
				if _, ok := allow[field]; !ok {
					continue
				}
			}
			if data, ok := fetched[hash]; ok {
				if recs[i].Blobs == nil {
					recs[i].Blobs = make(map[string][]byte, len(recs[i].BlobRefs))
				}
				recs[i].Blobs[field] = data
			}
		}
	}
	return nil
}

func extractActorID(rec Record) string {
	if rec.Fields != nil {
		if aid, ok := rec.Fields["actor_id"].(string); ok && aid != "" {
			return aid
		}
	}
	return rec.ID
}

func dedupeStrings(in []string) []string {
	if len(in) == 1 {
		if in[0] == "" {
			return nil
		}
		return in
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
