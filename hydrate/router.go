// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package hydrate

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
)

// TierObject aliases TierS3 for cold object/blob storage routing policies
// backed by Hanzo S3 via Blobs and BlobCache.
const TierObject Tier = TierS3

var (
	ErrUseBlobAPI      = errors.New("hydrate: object tier kind requires PutBlob/GetBlob")
	ErrUnsupportedTier = errors.New("hydrate: unsupported primary storage tier")
	ErrEmptyKind       = errors.New("hydrate: empty record kind")
)

// Policy configures the authoritative storage tier, optional hot KV cache,
// and optional S3 blob spill threshold for a record kind.
type Policy struct {
	Primary    Tier          // Authoritative write/query tier (TierSQL, TierDatastore, or TierObject).
	CacheKV    bool          // Enable hot KV read/write-through caching.
	KVTTL      time.Duration // Defaults to DefaultKVTTL when CacheKV is true.
	BlobCutoff int           // Optional byte threshold above which payloads spill to S3 Blobs (SHA-256 ref).
}

// RouterConfig configures a 4-tier storage Router across KV, SQL, Datastore,
// and content-addressed S3 Blobs.
type RouterConfig struct {
	KV           KV
	SQL          SQL
	Datastore    Datastore
	Blobs        Blobs
	BlobCache    *BlobCache
	Codec        Codec
	DefaultKVTTL time.Duration
	Policies     map[string]Policy
}

// Router dispatches reads, writes, queries, and immutable blob operations to
// the configured storage tier for each record kind.
type Router struct {
	kv           KV
	sql          SQL
	ds           Datastore
	blobs        Blobs
	blobCache    *BlobCache
	codec        Codec
	defaultKVTTL time.Duration

	mu       sync.RWMutex
	policies map[string]Policy
}

var (
	defaultDatastoreKinds = []string{
		"event", "events",
		"insight", "insights",
		"analytics",
		"audit",
		"metric", "metrics",
		"trace", "traces",
		"log", "logs",
	}
	defaultObjectKinds = []string{
		"blob", "blobs",
		"file", "files",
		"artifact", "artifacts",
		"archive", "archives",
	}
)

// NewRouter constructs a 4-tier storage Router with built-in defaults:
//   - event/insight/analytics/audit/metric/trace/log -> TierDatastore
//   - blob/file/artifact/archive -> TierObject (S3 Blobs + BlobCache)
//   - all other kinds -> TierSQL with hot KV caching enabled
func NewRouter(cfg RouterConfig) *Router {
	codec := cfg.Codec
	if codec == nil {
		codec = JSONCodec{}
	}
	kvTTL := cfg.DefaultKVTTL
	if kvTTL <= 0 {
		kvTTL = DefaultKVTTL
	}
	blobCache := cfg.BlobCache
	if blobCache == nil && cfg.Blobs != nil {
		blobCache = NewBlobCache(DefaultBlobCacheMaxBytes)
	}

	r := &Router{
		kv:           cfg.KV,
		sql:          cfg.SQL,
		ds:           cfg.Datastore,
		blobs:        cfg.Blobs,
		blobCache:    blobCache,
		codec:        codec,
		defaultKVTTL: kvTTL,
		policies:     make(map[string]Policy, len(defaultDatastoreKinds)+len(defaultObjectKinds)+len(cfg.Policies)),
	}

	for _, k := range defaultDatastoreKinds {
		r.policies[k] = Policy{Primary: TierDatastore, CacheKV: false}
	}
	for _, k := range defaultObjectKinds {
		r.policies[k] = Policy{Primary: TierObject, CacheKV: false}
	}
	for kind, pol := range cfg.Policies {
		r.SetPolicy(kind, pol)
	}
	return r
}

// BlobCache returns the router's immutable blob cache (may be nil).
func (r *Router) BlobCache() *BlobCache {
	return r.blobCache
}

// SetPolicy sets or overrides the storage routing policy for kind.
func (r *Router) SetPolicy(kind string, p Policy) {
	k := normalizeKind(kind)
	if k == "" {
		return
	}
	p = r.normalizePolicy(p)
	r.mu.Lock()
	r.policies[k] = p
	r.mu.Unlock()
}

// PolicyFor returns the effective storage routing policy for kind.
func (r *Router) PolicyFor(kind string) Policy {
	k := normalizeKind(kind)
	r.mu.RLock()
	p, ok := r.policies[k]
	r.mu.RUnlock()
	if ok {
		return p
	}
	return Policy{
		Primary: TierSQL,
		CacheKV: true,
		KVTTL:   r.defaultKVTTL,
	}
}

// Write routes rec to the primary storage tier configured for kind:
//   - TierSQL: commits to SQL and optionally writes through versioned bytes to KV.
//   - TierDatastore: appends to Datastore.
//   - TierObject: fails closed with ErrUseBlobAPI.
func (r *Router) Write(ctx context.Context, kind string, rec Record) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if strings.TrimSpace(kind) == "" {
		return 0, ErrEmptyKind
	}

	pol := r.PolicyFor(kind)
	switch pol.Primary {
	case TierSQL:
		if r.sql == nil {
			return 0, ErrNilSQL
		}
		outRec := rec.Clone()
		if err := r.spillBlobs(ctx, &outRec, pol.BlobCutoff); err != nil {
			return 0, err
		}
		outRec.Tier = TierSQL
		if outRec.UpdatedAt.IsZero() {
			outRec.UpdatedAt = time.Now().UTC()
		}
		sqlRec := outRec
		sqlRec.Blobs = nil

		ver, err := r.sql.Put(ctx, kind, sqlRec)
		if err != nil {
			return 0, err
		}
		sqlRec.Version = ver

		if pol.CacheKV && r.kv != nil && sqlRec.ID != "" {
			raw, encErr := r.codec.Encode(sqlRec)
			if encErr != nil {
				return ver, encErr
			}
			ttl := pol.KVTTL
			if ttl <= 0 {
				ttl = r.defaultKVTTL
			}
			items := map[string]VersionedBytes{
				sqlRec.ID: {
					Version: ver,
					Fence:   sqlRec.Fence,
					Data:    raw,
				},
			}
			if kvErr := r.kv.SetBatchVersioned(ctx, kind, items, ttl); kvErr != nil {
				return ver, kvErr
			}
		}
		return ver, nil

	case TierDatastore:
		if r.ds == nil {
			return 0, ErrNilDatastore
		}
		dsRec := rec.Clone()
		if err := r.spillBlobs(ctx, &dsRec, pol.BlobCutoff); err != nil {
			return 0, err
		}
		dsRec.Tier = TierDatastore
		if dsRec.UpdatedAt.IsZero() {
			dsRec.UpdatedAt = time.Now().UTC()
		}
		dsRec.Blobs = nil

		if err := r.ds.Append(ctx, kind, []Record{dsRec}); err != nil {
			return 0, err
		}
		return dsRec.Version, nil

	case TierObject:
		return 0, ErrUseBlobAPI

	default:
		return 0, ErrUnsupportedTier
	}
}

// Get fetches a single record by ID from the tier configured for kind.
// For TierSQL with CacheKV enabled, KV is checked first and backfilled on miss.
func (r *Router) Get(ctx context.Context, kind, id string) (Record, bool, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, false, err
	}
	if strings.TrimSpace(kind) == "" {
		return Record{}, false, ErrEmptyKind
	}
	if id == "" {
		return Record{}, false, nil
	}

	pol := r.PolicyFor(kind)
	switch pol.Primary {
	case TierSQL:
		if pol.CacheKV && r.kv != nil {
			hits, err := r.kv.GetBatch(ctx, kind, []string{id})
			if err != nil {
				return Record{}, false, err
			}
			if vb, ok := hits[id]; ok && len(vb.Data) > 0 {
				if rec, decErr := r.codec.Decode(vb.Data); decErr == nil {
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
					return rec, true, nil
				}
			}
		}
		if r.sql == nil {
			return Record{}, false, ErrNilSQL
		}
		hits, err := r.sql.GetBatch(ctx, kind, []string{id})
		if err != nil {
			return Record{}, false, err
		}
		rec, ok := hits[id]
		if !ok {
			return Record{}, false, nil
		}
		if rec.ID == "" {
			rec.ID = id
		}
		rec.Tier = TierSQL
		if pol.CacheKV && r.kv != nil {
			kvRec := rec
			kvRec.Blobs = nil
			if raw, encErr := r.codec.Encode(kvRec); encErr == nil {
				ttl := pol.KVTTL
				if ttl <= 0 {
					ttl = r.defaultKVTTL
				}
				_ = r.kv.SetBatchVersioned(ctx, kind, map[string]VersionedBytes{
					id: {Version: rec.Version, Fence: rec.Fence, Data: raw},
				}, ttl)
			}
		}
		return rec, true, nil

	case TierDatastore:
		if r.ds == nil {
			return Record{}, false, ErrNilDatastore
		}
		hits, err := r.ds.GetBatch(ctx, kind, []string{id})
		if err != nil {
			return Record{}, false, err
		}
		rec, ok := hits[id]
		if !ok {
			return Record{}, false, nil
		}
		if rec.ID == "" {
			rec.ID = id
		}
		rec.Tier = TierDatastore
		return rec, true, nil

	case TierObject:
		return Record{}, false, ErrUseBlobAPI

	default:
		return Record{}, false, ErrUnsupportedTier
	}
}

// Query routes a pushdown filter query to the primary tier configured for q.Kind:
//   - TierDatastore -> Datastore.Query
//   - TierSQL -> SQL.Filter
//   - TierObject -> ErrUseBlobAPI
func (r *Router) Query(ctx context.Context, q Query) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(q.Kind) == "" {
		return nil, ErrEmptyKind
	}

	pol := r.PolicyFor(q.Kind)
	switch pol.Primary {
	case TierDatastore:
		if r.ds == nil {
			return nil, ErrNilDatastore
		}
		rows, err := r.ds.Query(ctx, q)
		if err != nil {
			return nil, err
		}
		for i := range rows {
			if rows[i].Tier == TierNone {
				rows[i].Tier = TierDatastore
			}
		}
		return rows, nil

	case TierSQL:
		if r.sql == nil {
			return nil, ErrNilSQL
		}
		rows, err := r.sql.Filter(ctx, q)
		if err != nil {
			return nil, err
		}
		for i := range rows {
			if rows[i].Tier == TierNone {
				rows[i].Tier = TierSQL
			}
		}
		return rows, nil

	case TierObject:
		return nil, ErrUseBlobAPI

	default:
		return nil, ErrUnsupportedTier
	}
}

// PutBlob writes immutable bytes to S3 Blobs and warms BlobCache under the
// returned content-addressed SHA-256 hex digest.
func (r *Router) PutBlob(ctx context.Context, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if r.blobs == nil {
		return "", ErrNilBlobStore
	}
	if r.blobCache != nil {
		return r.blobCache.PutBytes(ctx, r.blobs, data)
	}
	return r.blobs.Put(ctx, data)
}

// GetBlob retrieves immutable bytes by SHA-256 hex digest through BlobCache
// (32-shard LRU + SHA-256 verification) backed by S3 Blobs.
func (r *Router) GetBlob(ctx context.Context, hash string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if hash == "" {
		return nil, ErrInvalidHash
	}
	if r.blobCache != nil {
		out, err := r.blobCache.FetchBatch(ctx, r.blobs, []string{hash}, 1)
		if err != nil {
			return nil, err
		}
		return out[hash], nil
	}
	if r.blobs == nil {
		return nil, ErrNilBlobStore
	}
	data, err := r.blobs.Get(ctx, hash)
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(HashBytes(data), hash) {
		return nil, ErrHashMismatch
	}
	return data, nil
}

func (r *Router) spillBlobs(ctx context.Context, rec *Record, cutoff int) error {
	if cutoff > 0 && len(rec.Fields) > 0 {
		keys := make([]string, 0, len(rec.Fields))
		for k := range rec.Fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			var payload []byte
			switch v := rec.Fields[k].(type) {
			case []byte:
				if len(v) > cutoff {
					payload = v
				}
			case string:
				if len(v) > cutoff {
					payload = []byte(v)
				}
			}
			if payload == nil {
				continue
			}
			hash, err := r.PutBlob(ctx, payload)
			if err != nil {
				return err
			}
			if rec.BlobRefs == nil {
				rec.BlobRefs = make(map[string]string)
			}
			rec.BlobRefs[k] = hash
			delete(rec.Fields, k)
		}
	}

	if len(rec.Blobs) > 0 {
		fields := make([]string, 0, len(rec.Blobs))
		for f := range rec.Blobs {
			fields = append(fields, f)
		}
		sort.Strings(fields)
		if rec.BlobRefs == nil {
			rec.BlobRefs = make(map[string]string, len(fields))
		}
		for _, f := range fields {
			hash, err := r.PutBlob(ctx, rec.Blobs[f])
			if err != nil {
				return err
			}
			rec.BlobRefs[f] = hash
		}
	}
	return nil
}

func (r *Router) normalizePolicy(p Policy) Policy {
	if p.Primary == TierNone {
		p.Primary = TierSQL
	}
	if p.CacheKV && p.KVTTL <= 0 {
		p.KVTTL = r.defaultKVTTL
	}
	return p
}

func normalizeKind(kind string) string {
	return strings.ToLower(strings.TrimSpace(kind))
}
