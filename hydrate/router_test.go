// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package hydrate_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/orm/hydrate"
)

var (
	_ hydrate.KV        = (*stubKV)(nil)
	_ hydrate.SQL       = (*stubSQL)(nil)
	_ hydrate.Datastore = (*stubDatastore)(nil)
	_ hydrate.Blobs     = (*stubBlobs)(nil)
)

type stubKV struct {
	mu       sync.RWMutex
	data     map[string]map[string]hydrate.VersionedBytes
	lastTTL  time.Duration
	getCalls atomic.Int64
	setCalls atomic.Int64
}

func newStubKV() *stubKV {
	return &stubKV{data: make(map[string]map[string]hydrate.VersionedBytes)}
}

func (k *stubKV) GetBatch(ctx context.Context, kind string, ids []string) (map[string]hydrate.VersionedBytes, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	k.getCalls.Add(1)
	k.mu.RLock()
	defer k.mu.RUnlock()

	bucket := k.data[kind]
	if len(bucket) == 0 {
		return nil, nil
	}
	out := make(map[string]hydrate.VersionedBytes, len(ids))
	for _, id := range ids {
		if vb, ok := bucket[id]; ok {
			out[id] = vb
		}
	}
	return out, nil
}

func (k *stubKV) SetBatchVersioned(ctx context.Context, kind string, items map[string]hydrate.VersionedBytes, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	k.setCalls.Add(1)
	k.mu.Lock()
	defer k.mu.Unlock()

	k.lastTTL = ttl
	bucket := k.data[kind]
	if bucket == nil {
		bucket = make(map[string]hydrate.VersionedBytes, len(items))
		k.data[kind] = bucket
	}
	for id, vb := range items {
		cp := make([]byte, len(vb.Data))
		copy(cp, vb.Data)
		vb.Data = cp
		bucket[id] = vb
	}
	return nil
}

type stubSQL struct {
	mu          sync.RWMutex
	rows        map[string]map[string]hydrate.Record
	versions    map[string]map[string]uint64
	getCalls    atomic.Int64
	filterCalls atomic.Int64
	putCalls    atomic.Int64
}

func newStubSQL() *stubSQL {
	return &stubSQL{
		rows:     make(map[string]map[string]hydrate.Record),
		versions: make(map[string]map[string]uint64),
	}
}

func (s *stubSQL) GetBatch(ctx context.Context, kind string, ids []string) (map[string]hydrate.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.getCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()

	bucket := s.rows[kind]
	out := make(map[string]hydrate.Record, len(ids))
	for _, id := range ids {
		if rec, ok := bucket[id]; ok {
			out[id] = rec.Clone()
		}
	}
	return out, nil
}

func (s *stubSQL) Filter(ctx context.Context, q hydrate.Query) ([]hydrate.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.filterCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []hydrate.Record
	for _, rec := range s.rows[q.Kind] {
		if q.Org != "" && rec.Org != q.Org {
			continue
		}
		out = append(out, rec.Clone())
	}
	return out, nil
}

func (s *stubSQL) GateConsent(_ context.Context, _, _, _ string, actorIDs []string) (map[string]bool, error) {
	out := make(map[string]bool, len(actorIDs))
	for _, id := range actorIDs {
		out[id] = true
	}
	return out, nil
}

func (s *stubSQL) Put(ctx context.Context, kind string, rec hydrate.Record) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.putCalls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.rows[kind] == nil {
		s.rows[kind] = make(map[string]hydrate.Record)
		s.versions[kind] = make(map[string]uint64)
	}
	ver := s.versions[kind][rec.ID] + 1
	s.versions[kind][rec.ID] = ver
	cp := rec.Clone()
	cp.Version = ver
	cp.Tier = hydrate.TierSQL
	s.rows[kind][rec.ID] = cp
	return ver, nil
}

type stubDatastore struct {
	mu          sync.RWMutex
	rows        map[string][]hydrate.Record
	byID        map[string]map[string]hydrate.Record
	queryCalls  atomic.Int64
	getCalls    atomic.Int64
	appendCalls atomic.Int64
}

func newStubDatastore() *stubDatastore {
	return &stubDatastore{
		rows: make(map[string][]hydrate.Record),
		byID: make(map[string]map[string]hydrate.Record),
	}
}

func (d *stubDatastore) Query(ctx context.Context, q hydrate.Query) ([]hydrate.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.queryCalls.Add(1)
	d.mu.RLock()
	defer d.mu.RUnlock()

	var out []hydrate.Record
	for _, rec := range d.rows[q.Kind] {
		if q.Org != "" && rec.Org != q.Org {
			continue
		}
		out = append(out, rec.Clone())
	}
	return out, nil
}

func (d *stubDatastore) GetBatch(ctx context.Context, kind string, ids []string) (map[string]hydrate.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.getCalls.Add(1)
	d.mu.RLock()
	defer d.mu.RUnlock()

	bucket := d.byID[kind]
	out := make(map[string]hydrate.Record, len(ids))
	for _, id := range ids {
		if rec, ok := bucket[id]; ok {
			out[id] = rec.Clone()
		}
	}
	return out, nil
}

func (d *stubDatastore) Append(ctx context.Context, kind string, recs []hydrate.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.appendCalls.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.byID[kind] == nil {
		d.byID[kind] = make(map[string]hydrate.Record, len(recs))
	}
	for _, rec := range recs {
		cp := rec.Clone()
		cp.Tier = hydrate.TierDatastore
		d.rows[kind] = append(d.rows[kind], cp)
		if cp.ID != "" {
			d.byID[kind][cp.ID] = cp
		}
	}
	return nil
}

type stubBlobs struct {
	mu       sync.RWMutex
	data     map[string][]byte
	corrupt  map[string][]byte
	getCalls atomic.Int64
	putCalls atomic.Int64
}

func newStubBlobs() *stubBlobs {
	return &stubBlobs{
		data:    make(map[string][]byte),
		corrupt: make(map[string][]byte),
	}
}

func (b *stubBlobs) seed(payload []byte) string {
	h := hydrate.HashBytes(payload)
	cp := make([]byte, len(payload))
	copy(cp, payload)
	b.mu.Lock()
	b.data[h] = cp
	b.mu.Unlock()
	return h
}

func (b *stubBlobs) setCorrupt(hash string, bad []byte) {
	cp := make([]byte, len(bad))
	copy(cp, bad)
	b.mu.Lock()
	b.corrupt[hash] = cp
	b.mu.Unlock()
}

func (b *stubBlobs) Get(ctx context.Context, hash string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.getCalls.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()

	if bad, ok := b.corrupt[hash]; ok {
		cp := make([]byte, len(bad))
		copy(cp, bad)
		return cp, nil
	}
	raw, ok := b.data[hash]
	if !ok {
		return nil, fmt.Errorf("blob not found: %s", hash)
	}
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return cp, nil
}

func (b *stubBlobs) Put(ctx context.Context, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	b.putCalls.Add(1)
	h := hydrate.HashBytes(data)
	cp := make([]byte, len(data))
	copy(cp, data)
	b.mu.Lock()
	b.data[h] = cp
	b.mu.Unlock()
	return h, nil
}

func TestRouterDefaultPolicies(t *testing.T) {
	kv := newStubKV()
	sqlStore := newStubSQL()
	ds := newStubDatastore()
	blobs := newStubBlobs()

	r := hydrate.NewRouter(hydrate.RouterConfig{
		KV:        kv,
		SQL:       sqlStore,
		Datastore: ds,
		Blobs:     blobs,
	})
	ctx := context.Background()

	// Analytics/telemetry kinds route to Datastore without KV caching.
	for _, kind := range []string{"event", "insight", "analytics", "audit", "metric", "trace", "log"} {
		pol := r.PolicyFor(kind)
		if pol.Primary != hydrate.TierDatastore || pol.CacheKV {
			t.Fatalf("PolicyFor(%q) = %+v, want TierDatastore with CacheKV=false", kind, pol)
		}
		if _, err := r.Write(ctx, kind, hydrate.Record{
			ID:     kind + "-1",
			Org:    "hanzo",
			Fields: map[string]any{"msg": "ok"},
		}); err != nil {
			t.Fatalf("Write(%q): %v", kind, err)
		}
		rows, err := r.Query(ctx, hydrate.Query{Kind: kind, Org: "hanzo"})
		if err != nil {
			t.Fatalf("Query(%q): %v", kind, err)
		}
		if len(rows) != 1 || rows[0].Tier != hydrate.TierDatastore {
			t.Fatalf("Query(%q) = %+v, want 1 TierDatastore row", kind, rows)
		}
	}
	if ds.appendCalls.Load() != 7 || ds.queryCalls.Load() != 7 {
		t.Fatalf("datastore calls append=%d query=%d, want 7/7", ds.appendCalls.Load(), ds.queryCalls.Load())
	}
	if sqlStore.putCalls.Load() != 0 || kv.setCalls.Load() != 0 {
		t.Fatalf("unexpected sql/kv writes for datastore kinds: sql=%d kv=%d", sqlStore.putCalls.Load(), kv.setCalls.Load())
	}

	// Object kinds route to TierObject and fail closed on structured Write/Query.
	for _, kind := range []string{"file", "blob", "artifact", "archive"} {
		pol := r.PolicyFor(kind)
		if pol.Primary != hydrate.TierObject || pol.CacheKV {
			t.Fatalf("PolicyFor(%q) = %+v, want TierObject with CacheKV=false", kind, pol)
		}
		if _, err := r.Write(ctx, kind, hydrate.Record{ID: "x"}); !errors.Is(err, hydrate.ErrUseBlobAPI) {
			t.Fatalf("Write(%q) err = %v, want ErrUseBlobAPI", kind, err)
		}
		if _, err := r.Query(ctx, hydrate.Query{Kind: kind}); !errors.Is(err, hydrate.ErrUseBlobAPI) {
			t.Fatalf("Query(%q) err = %v, want ErrUseBlobAPI", kind, err)
		}
	}

	// OLTP kinds route to SQL + versioned KV cache.
	for _, kind := range []string{"order", "user"} {
		pol := r.PolicyFor(kind)
		if pol.Primary != hydrate.TierSQL || !pol.CacheKV || pol.KVTTL != hydrate.DefaultKVTTL {
			t.Fatalf("PolicyFor(%q) = %+v, want TierSQL + CacheKV + DefaultKVTTL", kind, pol)
		}
		ver, err := r.Write(ctx, kind, hydrate.Record{
			ID:     kind + "-1",
			Org:    "hanzo",
			Fields: map[string]any{"status": "active"},
		})
		if err != nil {
			t.Fatalf("Write(%q): %v", kind, err)
		}
		if ver != 1 {
			t.Fatalf("Write(%q) ver = %d, want 1", kind, ver)
		}
		rows, err := r.Query(ctx, hydrate.Query{Kind: kind, Org: "hanzo"})
		if err != nil {
			t.Fatalf("Query(%q): %v", kind, err)
		}
		if len(rows) != 1 || rows[0].Tier != hydrate.TierSQL {
			t.Fatalf("Query(%q) = %+v, want 1 TierSQL row", kind, rows)
		}
		rec, ok, err := r.Get(ctx, kind, kind+"-1")
		if err != nil || !ok || rec.Tier != hydrate.TierKV {
			t.Fatalf("Get(%q) = (%+v, %v, %v), want KV cache hit", kind, rec, ok, err)
		}
	}
	if sqlStore.putCalls.Load() != 2 || sqlStore.filterCalls.Load() != 2 || kv.setCalls.Load() != 2 {
		t.Fatalf("sql/kv calls put=%d filter=%d kvSet=%d, want 2/2/2",
			sqlStore.putCalls.Load(), sqlStore.filterCalls.Load(), kv.setCalls.Load())
	}
}

func TestRouterCustomPolicyAndBlobSpill(t *testing.T) {
	kv := newStubKV()
	sqlStore := newStubSQL()
	ds := newStubDatastore()
	blobs := newStubBlobs()

	r := hydrate.NewRouter(hydrate.RouterConfig{
		KV:        kv,
		SQL:       sqlStore,
		Datastore: ds,
		Blobs:     blobs,
	})
	ctx := context.Background()

	// Override default "event" kind to route to SQL with custom TTL and blob spill cutoff.
	r.SetPolicy("event", hydrate.Policy{
		Primary:    hydrate.TierSQL,
		CacheKV:    true,
		KVTTL:      30 * time.Second,
		BlobCutoff: 16,
	})
	// Route a custom kind to Datastore.
	r.SetPolicy("telemetry_raw", hydrate.Policy{
		Primary: hydrate.TierDatastore,
		CacheKV: false,
	})

	large := []byte("this payload exceeds the sixteen byte blob spill threshold")
	ver, err := r.Write(ctx, "event", hydrate.Record{
		ID:  "evt-1",
		Org: "hanzo",
		Fields: map[string]any{
			"small":   "ok",
			"payload": large,
		},
	})
	if err != nil {
		t.Fatalf("Write overridden event: %v", err)
	}
	if ver != 1 || sqlStore.putCalls.Load() != 1 || ds.appendCalls.Load() != 0 {
		t.Fatalf("expected SQL write only, got ver=%d sqlPut=%d dsAppend=%d",
			ver, sqlStore.putCalls.Load(), ds.appendCalls.Load())
	}
	if blobs.putCalls.Load() != 1 {
		t.Fatalf("expected spilled blob put=1, got %d", blobs.putCalls.Load())
	}
	kv.mu.RLock()
	gotTTL := kv.lastTTL
	kv.mu.RUnlock()
	if gotTTL != 30*time.Second {
		t.Fatalf("kv TTL = %v, want 30s", gotTTL)
	}

	got, ok, err := r.Get(ctx, "event", "evt-1")
	if err != nil || !ok {
		t.Fatalf("Get overridden event: ok=%v err=%v", ok, err)
	}
	if _, stillInline := got.Fields["payload"]; stillInline {
		t.Fatal("expected large payload to spill out of Fields into BlobRefs")
	}
	ref := got.BlobRefs["payload"]
	if ref != hydrate.HashBytes(large) {
		t.Fatalf("BlobRefs[payload] = %q, want %q", ref, hydrate.HashBytes(large))
	}

	if _, err := r.Write(ctx, "telemetry_raw", hydrate.Record{ID: "t-1", Org: "hanzo"}); err != nil {
		t.Fatalf("Write custom datastore kind: %v", err)
	}
	if ds.appendCalls.Load() != 1 {
		t.Fatalf("expected datastore append=1, got %d", ds.appendCalls.Load())
	}
}

func TestRouterBlobCacheAndIntegrity(t *testing.T) {
	blobs := newStubBlobs()
	r := hydrate.NewRouter(hydrate.RouterConfig{
		Blobs: blobs,
	})
	ctx := context.Background()

	// Seed directly in S3 backend (cold cache) to verify miss -> cache fill -> second-read cache hit.
	payload := []byte("immutable cold archive object")
	hash := blobs.seed(payload)

	got1, err := r.GetBlob(ctx, hash)
	if err != nil {
		t.Fatalf("first GetBlob: %v", err)
	}
	if !bytes.Equal(got1, payload) {
		t.Fatalf("first GetBlob mismatch: %q != %q", got1, payload)
	}
	if blobs.getCalls.Load() != 1 {
		t.Fatalf("expected 1 backend Get on miss, got %d", blobs.getCalls.Load())
	}

	got2, err := r.GetBlob(ctx, hash)
	if err != nil {
		t.Fatalf("second GetBlob: %v", err)
	}
	if !bytes.Equal(got2, payload) {
		t.Fatalf("second GetBlob mismatch: %q != %q", got2, payload)
	}
	if blobs.getCalls.Load() != 1 {
		t.Fatalf("expected BlobCache hit on second GetBlob (backend gets=%d, want 1)", blobs.getCalls.Load())
	}
	if st := r.BlobCache().Stats(); st.Hits < 1 {
		t.Fatalf("expected BlobCache Hits >= 1, got %+v", st)
	}

	// PutBlob writes through to S3 and warms BlobCache so immediate GetBlob never hits S3.
	written := []byte("written via router PutBlob")
	putHash, err := r.PutBlob(ctx, written)
	if err != nil {
		t.Fatalf("PutBlob: %v", err)
	}
	if putHash != hydrate.HashBytes(written) {
		t.Fatalf("PutBlob hash = %q, want %q", putHash, hydrate.HashBytes(written))
	}
	got3, err := r.GetBlob(ctx, putHash)
	if err != nil || !bytes.Equal(got3, written) {
		t.Fatalf("GetBlob after PutBlob = (%q, %v), want %q", got3, err, written)
	}
	if blobs.getCalls.Load() != 1 {
		t.Fatalf("expected 0 extra backend Gets after PutBlob warmup, got %d", blobs.getCalls.Load())
	}

	// Corrupted backend payload must fail SHA-256 verification.
	corruptHash := hydrate.HashBytes([]byte("expected bytes"))
	blobs.setCorrupt(corruptHash, []byte("tampered bytes"))
	if _, err := r.GetBlob(ctx, corruptHash); !errors.Is(err, hydrate.ErrHashMismatch) {
		t.Fatalf("corrupt GetBlob err = %v, want ErrHashMismatch", err)
	}
}

func TestRouterNilBackendsFailClosed(t *testing.T) {
	r := hydrate.NewRouter(hydrate.RouterConfig{})
	ctx := context.Background()

	if _, err := r.Write(ctx, "order", hydrate.Record{ID: "o-1"}); !errors.Is(err, hydrate.ErrNilSQL) {
		t.Fatalf("Write SQL with nil backend = %v, want ErrNilSQL", err)
	}
	if _, err := r.Query(ctx, hydrate.Query{Kind: "order"}); !errors.Is(err, hydrate.ErrNilSQL) {
		t.Fatalf("Query SQL with nil backend = %v, want ErrNilSQL", err)
	}
	if _, _, err := r.Get(ctx, "order", "o-1"); !errors.Is(err, hydrate.ErrNilSQL) {
		t.Fatalf("Get SQL with nil backend = %v, want ErrNilSQL", err)
	}

	if _, err := r.Write(ctx, "event", hydrate.Record{ID: "e-1"}); !errors.Is(err, hydrate.ErrNilDatastore) {
		t.Fatalf("Write Datastore with nil backend = %v, want ErrNilDatastore", err)
	}
	if _, err := r.Query(ctx, hydrate.Query{Kind: "event"}); !errors.Is(err, hydrate.ErrNilDatastore) {
		t.Fatalf("Query Datastore with nil backend = %v, want ErrNilDatastore", err)
	}
	if _, _, err := r.Get(ctx, "event", "e-1"); !errors.Is(err, hydrate.ErrNilDatastore) {
		t.Fatalf("Get Datastore with nil backend = %v, want ErrNilDatastore", err)
	}

	if _, err := r.PutBlob(ctx, []byte("x")); !errors.Is(err, hydrate.ErrNilBlobStore) {
		t.Fatalf("PutBlob with nil backend = %v, want ErrNilBlobStore", err)
	}
	if _, err := r.GetBlob(ctx, hydrate.HashBytes([]byte("x"))); !errors.Is(err, hydrate.ErrNilBlobStore) {
		t.Fatalf("GetBlob with nil backend = %v, want ErrNilBlobStore", err)
	}
}
