package hydrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memKV struct {
	mu            sync.RWMutex
	data          map[string]map[string]VersionedBytes
	getCalls      atomic.Int64
	setCalls      atomic.Int64
	staleRejected atomic.Int64
}

func newMemKV() *memKV {
	return &memKV{
		data: make(map[string]map[string]VersionedBytes),
	}
}

func (k *memKV) seed(kind, id string, vb VersionedBytes) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.data[kind] == nil {
		k.data[kind] = make(map[string]VersionedBytes)
	}
	k.data[kind][id] = vb
}

func (k *memKV) getRaw(kind, id string) (VersionedBytes, bool) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	m := k.data[kind]
	if m == nil {
		return VersionedBytes{}, false
	}
	vb, ok := m[id]
	return vb, ok
}

func (k *memKV) GetBatch(ctx context.Context, kind string, ids []string) (map[string]VersionedBytes, error) {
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
	out := make(map[string]VersionedBytes, len(ids))
	for _, id := range ids {
		if vb, ok := bucket[id]; ok {
			out[id] = vb
		}
	}
	return out, nil
}

func (k *memKV) SetBatchVersioned(ctx context.Context, kind string, items map[string]VersionedBytes, _ time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	k.setCalls.Add(1)
	k.mu.Lock()
	defer k.mu.Unlock()

	bucket := k.data[kind]
	if bucket == nil {
		bucket = make(map[string]VersionedBytes, len(items))
		k.data[kind] = bucket
	}
	for id, vb := range items {
		if cur, ok := bucket[id]; ok {
			if vb.Fence < cur.Fence || (vb.Fence == cur.Fence && vb.Version < cur.Version) {
				k.staleRejected.Add(1)
				continue
			}
		}
		cp := make([]byte, len(vb.Data))
		copy(cp, vb.Data)
		vb.Data = cp
		bucket[id] = vb
	}
	return nil
}

type consentKey struct {
	org     string
	channel string
	purpose string
	actorID string
}

type memSQL struct {
	mu             sync.RWMutex
	rows           map[string]map[string]Record
	versions       map[string]map[string]uint64
	consent        map[consentKey]bool
	failNextPut    error
	getCalls       atomic.Int64
	lastGetIDCount atomic.Int64
	filterCalls    atomic.Int64
	gateCalls      atomic.Int64
	putCalls       atomic.Int64
}

func newMemSQL() *memSQL {
	return &memSQL{
		rows:     make(map[string]map[string]Record),
		versions: make(map[string]map[string]uint64),
		consent:  make(map[consentKey]bool),
	}
}

func (s *memSQL) seed(kind string, rec Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows[kind] == nil {
		s.rows[kind] = make(map[string]Record)
		s.versions[kind] = make(map[string]uint64)
	}
	cp := rec.Clone()
	cp.Tier = TierSQL
	if cp.Version == 0 {
		cp.Version = 1
	}
	s.rows[kind][cp.ID] = cp
	if cp.Version > s.versions[kind][cp.ID] {
		s.versions[kind][cp.ID] = cp.Version
	}
}

func (s *memSQL) setConsent(org, channel, purpose, actorID string, granted bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.consent[consentKey{
		org:     org,
		channel: channel,
		purpose: purpose,
		actorID: actorID,
	}] = granted
}

func (s *memSQL) versionOf(kind, id string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.versions[kind][id]
}

func (s *memSQL) GetBatch(ctx context.Context, kind string, ids []string) (map[string]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.getCalls.Add(1)
	s.lastGetIDCount.Store(int64(len(ids)))
	s.mu.RLock()
	defer s.mu.RUnlock()

	bucket := s.rows[kind]
	if len(bucket) == 0 {
		return nil, nil
	}
	out := make(map[string]Record, len(ids))
	for _, id := range ids {
		if rec, ok := bucket[id]; ok {
			out[id] = rec.Clone()
		}
	}
	return out, nil
}

func (s *memSQL) Filter(ctx context.Context, q Query) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.filterCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()

	bucket := s.rows[q.Kind]
	var out []Record
	for _, rec := range bucket {
		if matchesQuery(rec, q) {
			out = append(out, rec.Clone())
		}
	}
	return applyWindow(out, q.Offset, q.Limit), nil
}

func (s *memSQL) GateConsent(ctx context.Context, org, channel, purpose string, actorIDs []string) (map[string]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.gateCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]bool, len(actorIDs))
	for _, aid := range actorIDs {
		granted := s.consent[consentKey{
			org:     org,
			channel: channel,
			purpose: purpose,
			actorID: aid,
		}]
		out[aid] = granted
	}
	return out, nil
}

func (s *memSQL) Put(ctx context.Context, kind string, rec Record) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failNextPut != nil {
		err := s.failNextPut
		s.failNextPut = nil
		return 0, err
	}
	s.putCalls.Add(1)

	if s.rows[kind] == nil {
		s.rows[kind] = make(map[string]Record)
		s.versions[kind] = make(map[string]uint64)
	}
	nextVer := s.versions[kind][rec.ID] + 1
	s.versions[kind][rec.ID] = nextVer
	cp := rec.Clone()
	cp.Version = nextVer
	cp.Tier = TierSQL
	s.rows[kind][rec.ID] = cp
	return nextVer, nil
}

type memDatastore struct {
	mu          sync.RWMutex
	rows        map[string][]Record
	byID        map[string]map[string]Record
	queryCalls  atomic.Int64
	getCalls    atomic.Int64
	appendCalls atomic.Int64
}

func newMemDatastore() *memDatastore {
	return &memDatastore{
		rows: make(map[string][]Record),
		byID: make(map[string]map[string]Record),
	}
}

func (d *memDatastore) seed(kind string, recs ...Record) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.byID[kind] == nil {
		d.byID[kind] = make(map[string]Record, len(recs))
	}
	for _, r := range recs {
		cp := r.Clone()
		cp.Tier = TierDatastore
		d.rows[kind] = append(d.rows[kind], cp)
		if cp.ID != "" {
			d.byID[kind][cp.ID] = cp
		}
	}
}

func (d *memDatastore) Query(ctx context.Context, q Query) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.queryCalls.Add(1)
	d.mu.RLock()
	defer d.mu.RUnlock()

	src := d.rows[q.Kind]
	out := make([]Record, 0, len(src))
	for _, rec := range src {
		if matchesQuery(rec, q) {
			out = append(out, rec.Clone())
		}
	}
	return applyWindow(out, q.Offset, q.Limit), nil
}

func (d *memDatastore) GetBatch(ctx context.Context, kind string, ids []string) (map[string]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.getCalls.Add(1)
	d.mu.RLock()
	defer d.mu.RUnlock()

	bucket := d.byID[kind]
	if len(bucket) == 0 {
		return nil, nil
	}
	out := make(map[string]Record, len(ids))
	for _, id := range ids {
		if rec, ok := bucket[id]; ok {
			out[id] = rec.Clone()
		}
	}
	return out, nil
}

func (d *memDatastore) Append(ctx context.Context, kind string, recs []Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.appendCalls.Add(1)
	d.seed(kind, recs...)
	return nil
}

type memBlobs struct {
	mu          sync.RWMutex
	data        map[string][]byte
	corrupt     map[string][]byte
	failNextPut error
	onGet       func(hash string)
	getCalls    atomic.Int64
	putCalls    atomic.Int64
}

func newMemBlobs() *memBlobs {
	return &memBlobs{
		data:    make(map[string][]byte),
		corrupt: make(map[string][]byte),
	}
}

func (b *memBlobs) seed(payload []byte) string {
	h := HashBytes(payload)
	cp := make([]byte, len(payload))
	copy(cp, payload)
	b.mu.Lock()
	b.data[h] = cp
	b.mu.Unlock()
	return h
}

func (b *memBlobs) setCorrupt(hash string, bad []byte) {
	cp := make([]byte, len(bad))
	copy(cp, bad)
	b.mu.Lock()
	b.corrupt[hash] = cp
	b.mu.Unlock()
}

func (b *memBlobs) Get(ctx context.Context, hash string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.getCalls.Add(1)

	b.mu.RLock()
	hook := b.onGet
	b.mu.RUnlock()
	if hook != nil {
		hook(hash)
	}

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

func (b *memBlobs) Put(ctx context.Context, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failNextPut != nil {
		err := b.failNextPut
		b.failNextPut = nil
		return "", err
	}
	b.putCalls.Add(1)
	h := HashBytes(data)
	cp := make([]byte, len(data))
	copy(cp, data)
	b.data[h] = cp
	return h, nil
}

func matchesQuery(rec Record, q Query) bool {
	if q.Org != "" && rec.Org != q.Org {
		return false
	}
	if !q.Since.IsZero() && rec.UpdatedAt.Before(q.Since) {
		return false
	}
	if !q.Until.IsZero() && rec.UpdatedAt.After(q.Until) {
		return false
	}
	for k, want := range q.Filters {
		got, ok := rec.Fields[k]
		if !ok || got != want {
			return false
		}
	}
	return true
}

func applyWindow(in []Record, offset, limit int) []Record {
	if offset > 0 {
		if offset >= len(in) {
			return nil
		}
		in = in[offset:]
	}
	if limit > 0 && limit < len(in) {
		in = in[:limit]
	}
	return in
}

func TestGetBatch_ExactRoundTripCounts_100Rows(t *testing.T) {
	ctx := context.Background()
	kv := newMemKV()
	sqlStore := newMemSQL()
	ds := newMemDatastore()
	blobs := newMemBlobs()
	blobCache := NewBlobCache(4 << 20)
	codec := JSONCodec{}

	// 12 unique blobs shared across 100 rows; pre-warm 2 in BlobCache.
	hashes := make([]string, 12)
	payloads := make([][]byte, 12)
	for i := range hashes {
		payloads[i] = []byte(fmt.Sprintf("avatar-payload-%02d", i))
		hashes[i] = blobs.seed(payloads[i])
	}
	blobCache.Put(hashes[0], payloads[0])
	blobCache.Put(hashes[1], payloads[1])

	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ids := make([]string, 100)
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("actor-%03d", i)
		ids[i] = id
		rec := Record{
			ID:        id,
			Org:       "hanzo",
			Version:   uint64(i + 1),
			Fields:    map[string]any{"name": fmt.Sprintf("User %d", i)},
			BlobRefs:  map[string]string{"avatar": hashes[i%len(hashes)]},
			UpdatedAt: baseTime,
		}
		sqlStore.seed("actors", rec)
		if i < 40 {
			raw, err := codec.Encode(rec)
			if err != nil {
				t.Fatalf("encode seed: %v", err)
			}
			kv.seed("actors", id, VersionedBytes{Version: rec.Version, Data: raw})
		}
		ds.seed("hanzo.actors", Record{
			ID:        id,
			Org:       "hanzo",
			Version:   1,
			Fields:    map[string]any{"event_count": i * 10},
			UpdatedAt: baseTime.Add(-time.Minute),
		})
	}

	p := NewPlanner(PlannerConfig{
		KV:        kv,
		SQL:       sqlStore,
		Datastore: ds,
		Blobs:     blobs,
		BlobCache: blobCache,
	})

	// Include duplicate IDs to verify deduplication.
	reqIDs := append(append([]string(nil), ids...), "actor-000", "actor-050")
	got, err := p.GetBatch(ctx, "actors", ShapeActor, reqIDs, ReadOpts{
		DatastoreKind: "hanzo.actors",
		HydrateBlobs:  true,
	})
	if err != nil {
		t.Fatalf("GetBatch failed: %v", err)
	}
	if len(got) != 100 {
		t.Fatalf("expected 100 records, got %d", len(got))
	}

	if c := kv.getCalls.Load(); c != 1 {
		t.Fatalf("expected 1 KV.GetBatch call, got %d", c)
	}
	if c := sqlStore.getCalls.Load(); c != 1 {
		t.Fatalf("expected 1 SQL.GetBatch call, got %d", c)
	}
	if n := sqlStore.lastGetIDCount.Load(); n != 60 {
		t.Fatalf("expected SQL.GetBatch for 60 misses only, got %d", n)
	}
	if c := kv.setCalls.Load(); c != 1 {
		t.Fatalf("expected 1 KV.SetBatchVersioned write-back call, got %d", c)
	}
	if c := ds.getCalls.Load(); c != 1 {
		t.Fatalf("expected 1 Datastore.GetBatch call, got %d", c)
	}
	if c := blobs.getCalls.Load(); c != 10 {
		t.Fatalf("expected 10 S3 Get calls (12 unique - 2 warm), got %d", c)
	}

	for i, rec := range got {
		if rec.ID != ids[i] {
			t.Fatalf("order mismatch at %d: want %s, got %s", i, ids[i], rec.ID)
		}
		if rec.Fields["event_count"] != i*10 {
			t.Fatalf("missing Datastore enrichment on %s: %+v", rec.ID, rec.Fields)
		}
		wantBlob := payloads[i%len(payloads)]
		if !bytes.Equal(rec.Blobs["avatar"], wantBlob) {
			t.Fatalf("blob mismatch on %s", rec.ID)
		}
	}

	// Second call: 100% KV hit, 0 SQL calls, 0 S3 calls.
	got2, err := p.GetBatch(ctx, "actors", ShapeActor, ids, ReadOpts{
		DatastoreKind: "hanzo.actors",
		HydrateBlobs:  true,
	})
	if err != nil {
		t.Fatalf("second GetBatch failed: %v", err)
	}
	if len(got2) != 100 {
		t.Fatalf("expected 100 records on warm read, got %d", len(got2))
	}
	if c := sqlStore.getCalls.Load(); c != 1 {
		t.Fatalf("expected 0 additional SQL calls on warm read, total=%d", c)
	}
	if c := blobs.getCalls.Load(); c != 10 {
		t.Fatalf("expected 0 additional S3 calls on warm read, total=%d", c)
	}
}

func TestGetBatch_LazyBlobs_ZeroS3Calls(t *testing.T) {
	ctx := context.Background()
	sqlStore := newMemSQL()
	blobs := newMemBlobs()

	avatarHash := blobs.seed([]byte("avatar-bytes"))
	bannerHash := blobs.seed([]byte("banner-bytes"))

	ids := make([]string, 50)
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("u-%02d", i)
		ids[i] = id
		sqlStore.seed("actors", Record{
			ID:     id,
			Org:    "hanzo",
			Fields: map[string]any{"name": id},
			BlobRefs: map[string]string{
				"avatar": avatarHash,
				"banner": bannerHash,
			},
		})
	}

	p := NewPlanner(PlannerConfig{
		SQL:   sqlStore,
		Blobs: blobs,
	})

	// HydrateBlobs: false -> 0 S3 calls.
	got, err := p.GetBatch(ctx, "actors", ShapeActor, ids, ReadOpts{HydrateBlobs: false})
	if err != nil {
		t.Fatalf("GetBatch lazy failed: %v", err)
	}
	if len(got) != 50 {
		t.Fatalf("expected 50 rows, got %d", len(got))
	}
	if c := blobs.getCalls.Load(); c != 0 {
		t.Fatalf("expected 0 S3 calls when HydrateBlobs=false, got %d", c)
	}
	for _, r := range got {
		if len(r.Blobs) != 0 {
			t.Fatalf("expected empty Blobs map on %s", r.ID)
		}
		if r.BlobRefs["avatar"] != avatarHash {
			t.Fatalf("expected BlobRefs preserved on %s", r.ID)
		}
	}

	// Field projection: hydrate ONLY "avatar", leaving "banner" untouched in S3.
	gotProj, err := p.GetBatch(ctx, "actors", ShapeActor, ids, ReadOpts{
		HydrateBlobs: true,
		BlobFields:   []string{"avatar"},
	})
	if err != nil {
		t.Fatalf("GetBatch projected blobs failed: %v", err)
	}
	if c := blobs.getCalls.Load(); c != 1 {
		t.Fatalf("expected exactly 1 S3 call for projected avatar blob, got %d", c)
	}
	if _, hasBanner := gotProj[0].Blobs["banner"]; hasBanner {
		t.Fatalf("banner blob must not be hydrated when projected out")
	}
	if !bytes.Equal(gotProj[0].Blobs["avatar"], []byte("avatar-bytes")) {
		t.Fatalf("avatar blob mismatch")
	}
}

func TestGetBatch_ConsentBypassesKV(t *testing.T) {
	ctx := context.Background()
	kv := newMemKV()
	sqlStore := newMemSQL()
	codec := JSONCodec{}

	staleKV := Record{
		ID:      "consent-1",
		Org:     "hanzo",
		Version: 1,
		Fields:  map[string]any{"answer": "yes"},
	}
	raw, err := codec.Encode(staleKV)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	kv.seed("consent", "consent-1", VersionedBytes{Version: 1, Data: raw})

	sqlStore.seed("consent", Record{
		ID:      "consent-1",
		Org:     "hanzo",
		Version: 2,
		Fields:  map[string]any{"answer": "no"},
	})

	p := NewPlanner(PlannerConfig{KV: kv, SQL: sqlStore})

	// ShapeConsent must bypass KV even when StrongConsistency is false.
	got, err := p.GetBatch(ctx, "consent", ShapeConsent, []string{"consent-1"}, ReadOpts{})
	if err != nil {
		t.Fatalf("GetBatch consent failed: %v", err)
	}
	if kv.getCalls.Load() != 0 {
		t.Fatalf("expected ShapeConsent to bypass KV, got %d KV calls", kv.getCalls.Load())
	}
	if sqlStore.getCalls.Load() != 1 {
		t.Fatalf("expected 1 SQL call, got %d", sqlStore.getCalls.Load())
	}
	if len(got) != 1 || got[0].Fields["answer"] != "no" {
		t.Fatalf("expected authoritative SQL consent answer=no, got %+v", got)
	}
}

func TestQueryAndGate_DropsRevokedEvenWhenDatastoreStale(t *testing.T) {
	ctx := context.Background()
	kv := newMemKV()
	sqlStore := newMemSQL()
	ds := newMemDatastore()
	blobs := newMemBlobs()

	avatarHash := blobs.seed([]byte("shared-profile-img"))

	// Seed 1,000 members in stale Datastore list.
	for i := 0; i < 1000; i++ {
		aid := fmt.Sprintf("actor-%04d", i)
		ds.seed("hanzo.members", Record{
			ID:  fmt.Sprintf("mem-%04d", i),
			Org: "hanzo",
			Fields: map[string]any{
				"list_id":  "launch",
				"actor_id": aid,
				"tier":     "pro",
			},
		})
		sqlStore.seed("actors", Record{
			ID:       aid,
			Org:      "hanzo",
			Fields:   map[string]any{"email": aid + "@hanzo.ai"},
			BlobRefs: map[string]string{"avatar": avatarHash},
		})
		switch {
		case i < 750:
			sqlStore.setConsent("hanzo", "email", "marketing", aid, true)
		case i < 950:
			// Explicitly revoked in SQL while still present in Datastore!
			sqlStore.setConsent("hanzo", "email", "marketing", aid, false)
		default:
			// Absent in SQL -> fail-closed deny.
		}
	}

	p := NewPlanner(PlannerConfig{
		KV:        kv,
		SQL:       sqlStore,
		Datastore: ds,
		Blobs:     blobs,
	})

	q := Query{
		Kind:    "hanzo.members",
		Org:     "hanzo",
		Filters: map[string]any{"list_id": "launch"},
	}
	got, err := p.QueryAndGate(ctx, q, "hanzo", "email", "marketing", ReadOpts{
		HydrateKind:  "actors",
		HydrateShape: ShapeActor,
		HydrateBlobs: true,
	})
	if err != nil {
		t.Fatalf("QueryAndGate failed: %v", err)
	}
	if ds.queryCalls.Load() != 1 {
		t.Fatalf("expected 1 Datastore.Query call, got %d", ds.queryCalls.Load())
	}
	if sqlStore.gateCalls.Load() != 1 {
		t.Fatalf("expected 1 batched SQL.GateConsent call, got %d", sqlStore.gateCalls.Load())
	}
	if len(got) != 750 {
		t.Fatalf("expected exactly 750 consented actors, got %d", len(got))
	}
	if blobs.getCalls.Load() != 1 {
		t.Fatalf("expected 1 deduped S3 call across 750 actors, got %d", blobs.getCalls.Load())
	}

	for _, rec := range got {
		aid, _ := rec.Fields["actor_id"].(string)
		var idx int
		if _, scanErr := fmt.Sscanf(aid, "actor-%04d", &idx); scanErr != nil {
			t.Fatalf("unexpected actor_id %q", aid)
		}
		if idx >= 750 {
			t.Fatalf("revoked/unknown actor %s leaked past SQL consent gate", aid)
		}
		if rec.Fields["email"] != aid+"@hanzo.ai" {
			t.Fatalf("expected hydrated email on %s, got %+v", aid, rec.Fields)
		}
		if !bytes.Equal(rec.Blobs["avatar"], []byte("shared-profile-img")) {
			t.Fatalf("expected hydrated avatar blob on %s", aid)
		}
	}
}

func TestMergeRecords_ACIDOverrideAndShapeLaws(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	tFuture := t0.Add(24 * time.Hour)

	t.Run("ACID_SQLBeatsDatastoreWithFutureClock", func(t *testing.T) {
		acidShapes := []Shape{ShapeConsent, ShapeGrant, ShapeRun, ShapeEntry}
		for _, sh := range acidShapes {
			sqlRec := Record{
				ID:        "rec-1",
				Org:       "hanzo",
				Tier:      TierSQL,
				Fence:     1,
				Version:   2,
				UpdatedAt: t0,
				Fields:    map[string]any{"status": "revoked", "amount": int64(50)},
			}
			dsRec := Record{
				ID:        "rec-1",
				Org:       "hanzo",
				Tier:      TierDatastore,
				Fence:     99,
				Version:   999,
				UpdatedAt: tFuture,
				Fields:    map[string]any{"status": "active", "amount": int64(999), "ds_note": "stale"},
			}

			m1 := MergeRecords(sh, sqlRec, dsRec)
			m2 := MergeRecords(sh, dsRec, sqlRec)
			for label, m := range map[string]Record{"sql_base": m1, "ds_base": m2} {
				if m.Tier != TierSQL {
					t.Fatalf("%s/%s: expected TierSQL, got %s", sh, label, m.Tier)
				}
				if m.Fields["status"] != "revoked" {
					t.Fatalf("%s/%s: SQL status must override Datastore, got %v", sh, label, m.Fields["status"])
				}
				if m.Fields["ds_note"] != "stale" {
					t.Fatalf("%s/%s: expected non-conflicting analytical field preserved", sh, label)
				}
			}
		}
	})

	t.Run("Run_FenceBeatsVersion", func(t *testing.T) {
		olderFence := Record{
			ID:        "run-1",
			Tier:      TierSQL,
			Fence:     2,
			Version:   99,
			UpdatedAt: tFuture,
			Fields:    map[string]any{"state": "stale"},
		}
		newerFence := Record{
			ID:        "run-1",
			Tier:      TierSQL,
			Fence:     3,
			Version:   1,
			UpdatedAt: t0,
			Fields:    map[string]any{"state": "running"},
		}
		m := MergeRecords(ShapeRun, olderFence, newerFence)
		if m.Fence != 3 || m.Fields["state"] != "running" {
			t.Fatalf("expected Fence=3 to beat Version=99, got %+v", m)
		}
	})

	t.Run("BlobAndFact_CommutativeIdempotentUnion", func(t *testing.T) {
		a := Record{
			ID:       "fact-1",
			Tier:     TierDatastore,
			Fields:   map[string]any{"tags": []string{"beta", "alpha"}, "source": "a"},
			BlobRefs: map[string]string{"doc1": "h1"},
		}
		b := Record{
			ID:       "fact-1",
			Tier:     TierDatastore,
			Fields:   map[string]any{"tags": []string{"gamma", "alpha"}, "owner": "b"},
			BlobRefs: map[string]string{"doc2": "h2"},
		}
		ab := MergeRecords(ShapeFact, a, b)
		ba := MergeRecords(ShapeFact, b, a)
		tagsAB, _ := ab.Fields["tags"].([]string)
		tagsBA, _ := ba.Fields["tags"].([]string)
		if fmt.Sprint(tagsAB) != "[alpha beta gamma]" || fmt.Sprint(tagsBA) != "[alpha beta gamma]" {
			t.Fatalf("expected commutative sorted union, got ab=%v ba=%v", tagsAB, tagsBA)
		}
		if len(ab.BlobRefs) != 2 || ab.BlobRefs["doc1"] != "h1" || ab.BlobRefs["doc2"] != "h2" {
			t.Fatalf("expected lossless BlobRefs union, got %+v", ab.BlobRefs)
		}
		aa := MergeRecords(ShapeFact, ab, ab)
		if fmt.Sprint(aa.Fields["tags"]) != "[alpha beta gamma]" {
			t.Fatalf("expected idempotent union, got %v", aa.Fields["tags"])
		}
	})

	t.Run("Entry_AdditiveNoDoubleCount", func(t *testing.T) {
		e1 := Record{ID: "entry-1", Tier: TierSQL, Fields: map[string]any{"amount": int64(100)}}
		e2 := Record{ID: "entry-2", Tier: TierSQL, Fields: map[string]any{"amount": int64(50)}}

		same := MergeRecords(ShapeEntry, e1, e1)
		if same.Fields["amount"] != int64(100) {
			t.Fatalf("same entry ID double-counted: %v", same.Fields["amount"])
		}

		sum := MergeRecords(ShapeEntry, e1, e2)
		if sum.Fields["amount"] != int64(150) {
			t.Fatalf("expected deduped sum 150, got %v", sum.Fields["amount"])
		}

		replay := MergeRecords(ShapeEntry, sum, e1)
		if replay.Fields["amount"] != int64(150) {
			t.Fatalf("replayed entry-1 double-counted: %v", replay.Fields["amount"])
		}
	})

	t.Run("MergeBatches_OrderPreserved", func(t *testing.T) {
		primary := []Record{
			{ID: "a", Tier: TierSQL, Version: 2, Fields: map[string]any{"v": "sql-a"}},
			{ID: "b", Tier: TierSQL, Version: 2, Fields: map[string]any{"v": "sql-b"}},
		}
		overlay := map[string]Record{
			"b": {ID: "b", Tier: TierDatastore, Version: 1, Fields: map[string]any{"extra": 2}},
			"a": {ID: "a", Tier: TierDatastore, Version: 1, Fields: map[string]any{"extra": 1}},
		}
		out := MergeBatches(ShapeActor, primary, overlay)
		if len(out) != 2 || out[0].ID != "a" || out[1].ID != "b" {
			t.Fatalf("order not preserved: %+v", out)
		}
		if out[0].Fields["extra"] != 1 || out[1].Fields["extra"] != 2 {
			t.Fatalf("overlay not joined: %+v", out)
		}
	})
}

func TestBlobCache_VerifyHash_Singleflight_LRUEviction(t *testing.T) {
	ctx := context.Background()

	t.Run("SHA256RejectsCorruption", func(t *testing.T) {
		store := newMemBlobs()
		valid := []byte("authentic-content")
		h := store.seed(valid)
		store.setCorrupt(h, []byte("silently-corrupted"))

		cache := NewBlobCache(1 << 20)
		_, err := cache.FetchBatch(ctx, store, []string{h}, 4)
		if !errors.Is(err, ErrHashMismatch) {
			t.Fatalf("expected ErrHashMismatch, got %v", err)
		}
		if _, ok := cache.Get(h); ok {
			t.Fatalf("corrupted blob must never be cached")
		}
	})

	t.Run("Singleflight64GoroutinesOneS3Call", func(t *testing.T) {
		store := newMemBlobs()
		payload := []byte("hot-shared-asset-payload")
		h := store.seed(payload)

		inStore := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		store.onGet = func(string) {
			once.Do(func() {
				close(inStore)
				<-release
			})
		}

		cache := NewBlobCache(1 << 20)
		const workers = 64
		var ready sync.WaitGroup
		ready.Add(workers)
		var done sync.WaitGroup
		done.Add(workers)

		errs := make([]error, workers)
		results := make([][]byte, workers)

		// Launch leader first so store.Get is definitely in-flight before followers race in.
		go func() {
			defer done.Done()
			ready.Done()
			m, err := cache.FetchBatch(ctx, store, []string{h}, 1)
			errs[0] = err
			results[0] = m[h]
		}()

		<-inStore

		for i := 1; i < workers; i++ {
			idx := i
			go func() {
				defer done.Done()
				ready.Done()
				m, err := cache.FetchBatch(ctx, store, []string{h}, 1)
				errs[idx] = err
				results[idx] = m[h]
			}()
		}

		ready.Wait()
		// Wait briefly for followers to park on flight.done before releasing S3.
		deadline := time.Now().Add(2 * time.Second)
		for cache.Stats().Coalesced < workers-1 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		close(release)
		done.Wait()

		for i := 0; i < workers; i++ {
			if errs[i] != nil {
				t.Fatalf("worker %d failed: %v", i, errs[i])
			}
			if !bytes.Equal(results[i], payload) {
				t.Fatalf("worker %d payload mismatch", i)
			}
		}
		if gets := store.getCalls.Load(); gets != 1 {
			t.Fatalf("expected exactly 1 S3 Get across 64 concurrent callers, got %d", gets)
		}
	})

	t.Run("LRUEvictionRespectsMaxBytes", func(t *testing.T) {
		cache := NewBlobCache(100)
		b1 := bytes.Repeat([]byte("a"), 40)
		b2 := bytes.Repeat([]byte("b"), 40)
		b3 := bytes.Repeat([]byte("c"), 40)
		h1, h2, h3 := HashBytes(b1), HashBytes(b2), HashBytes(b3)

		cache.Put(h1, b1)
		cache.Put(h2, b2)
		if cache.UsedBytes() != 80 {
			t.Fatalf("expected 80 bytes used, got %d", cache.UsedBytes())
		}
		if _, ok := cache.Get(h1); !ok {
			t.Fatalf("expected h1 hit")
		}

		cache.Put(h3, b3)
		if used := cache.UsedBytes(); used > 100 {
			t.Fatalf("byte budget exceeded: used=%d max=100", used)
		}
		st := cache.Stats()
		if st.Evictions < 1 {
			t.Fatalf("expected at least 1 eviction, got %+v", st)
		}
		if _, ok := cache.Get(h3); !ok {
			t.Fatalf("expected newly inserted h3 to remain cached")
		}
	})
}

func TestPut_Safe4TierOrder(t *testing.T) {
	ctx := context.Background()

	t.Run("S3FailureAbortsBeforeSQL", func(t *testing.T) {
		kv := newMemKV()
		sqlStore := newMemSQL()
		ds := newMemDatastore()
		blobs := newMemBlobs()
		blobs.failNextPut = errors.New("s3 unavailable")

		p := NewPlanner(PlannerConfig{
			KV:        kv,
			SQL:       sqlStore,
			Datastore: ds,
			Blobs:     blobs,
		})

		_, err := p.Put(ctx, "actors", Record{
			ID:     "a-1",
			Org:    "hanzo",
			Fields: map[string]any{"name": "Ada"},
			Blobs:  map[string][]byte{"avatar": []byte("png-data")},
		}, WriteOpts{})
		if err == nil {
			t.Fatalf("expected S3 error to abort Put")
		}
		if sqlStore.putCalls.Load() != 0 {
			t.Fatalf("SQL must not commit when S3 fails, got %d SQL puts", sqlStore.putCalls.Load())
		}
		if kv.setCalls.Load() != 0 {
			t.Fatalf("KV must not be written when S3 fails")
		}
		if ds.appendCalls.Load() != 0 {
			t.Fatalf("Datastore must not be appended when S3 fails")
		}
	})

	t.Run("SuccessCommitsS3_SQL_KV_Datastore", func(t *testing.T) {
		kv := newMemKV()
		sqlStore := newMemSQL()
		ds := newMemDatastore()
		blobs := newMemBlobs()
		cache := NewBlobCache(1 << 20)

		p := NewPlanner(PlannerConfig{
			KV:        kv,
			SQL:       sqlStore,
			Datastore: ds,
			Blobs:     blobs,
			BlobCache: cache,
		})

		payload := []byte("profile-photo-bytes")
		ver, err := p.Put(ctx, "actors", Record{
			ID:     "a-2",
			Org:    "hanzo",
			Fields: map[string]any{"name": "Grace"},
			Blobs:  map[string][]byte{"avatar": payload},
		}, WriteOpts{})
		if err != nil {
			t.Fatalf("Put failed: %v", err)
		}
		if ver != 1 {
			t.Fatalf("expected version 1, got %d", ver)
		}
		if blobs.putCalls.Load() != 1 || sqlStore.putCalls.Load() != 1 || kv.setCalls.Load() != 1 || ds.appendCalls.Load() != 1 {
			t.Fatalf("unexpected tier counts: blobs=%d sql=%d kv=%d ds=%d",
				blobs.putCalls.Load(), sqlStore.putCalls.Load(), kv.setCalls.Load(), ds.appendCalls.Load())
		}

		// Subsequent read with HydrateBlobs hits KV + warm BlobCache with 0 SQL and 0 S3 Gets.
		rec, found, err := p.Get(ctx, "actors", ShapeActor, "a-2", ReadOpts{HydrateBlobs: true})
		if err != nil || !found {
			t.Fatalf("Get after Put failed: found=%v err=%v", found, err)
		}
		if sqlStore.getCalls.Load() != 0 {
			t.Fatalf("expected KV hit (0 SQL gets), got %d", sqlStore.getCalls.Load())
		}
		if blobs.getCalls.Load() != 0 {
			t.Fatalf("expected warm BlobCache hit (0 S3 gets), got %d", blobs.getCalls.Load())
		}
		if !bytes.Equal(rec.Blobs["avatar"], payload) {
			t.Fatalf("hydrated blob mismatch after Put")
		}
	})

	t.Run("Concurrent64WritersVersionedKVNoStaleResurrection", func(t *testing.T) {
		kv := newMemKV()
		sqlStore := newMemSQL()
		ds := newMemDatastore()

		p := NewPlanner(PlannerConfig{
			KV:        kv,
			SQL:       sqlStore,
			Datastore: ds,
		})

		const writers = 64
		var wg sync.WaitGroup
		wg.Add(writers)
		for i := 0; i < writers; i++ {
			idx := i
			go func() {
				defer wg.Done()
				_, err := p.Put(ctx, "actors", Record{
					ID:     "hot-record",
					Org:    "hanzo",
					Fields: map[string]any{"writer": idx},
				}, WriteOpts{SkipDatastore: true})
				if err != nil {
					t.Errorf("writer %d Put failed: %v", idx, err)
				}
			}()
		}
		wg.Wait()

		sqlVer := sqlStore.versionOf("actors", "hot-record")
		kvRaw, ok := kv.getRaw("actors", "hot-record")
		if !ok {
			t.Fatalf("expected KV entry for hot-record")
		}
		if sqlVer != writers {
			t.Fatalf("expected SQL version %d, got %d", writers, sqlVer)
		}
		if kvRaw.Version != sqlVer {
			t.Fatalf("stale KV resurrection detected: kv version=%d sql version=%d", kvRaw.Version, sqlVer)
		}
	})

	t.Run("AsyncDatastoreSink", func(t *testing.T) {
		sqlStore := newMemSQL()
		ds := newMemDatastore()
		p := NewPlanner(PlannerConfig{SQL: sqlStore, Datastore: ds})

		ver, err := p.Put(ctx, "events", Record{
			ID:     "ev-1",
			Org:    "hanzo",
			Fields: map[string]any{"kind": "signup"},
		}, WriteOpts{AsyncDatastore: true})
		if err != nil || ver != 1 {
			t.Fatalf("async Put failed: ver=%d err=%v", ver, err)
		}
		p.WaitAsync()
		if ds.appendCalls.Load() != 1 {
			t.Fatalf("expected 1 async Datastore append, got %d", ds.appendCalls.Load())
		}
	})
}
