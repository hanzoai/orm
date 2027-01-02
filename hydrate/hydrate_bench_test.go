package hydrate

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// alwaysMissKV simulates a cold KV tier while still measuring versioned write-back.
type alwaysMissKV struct {
	inner *memKV
}

func (k *alwaysMissKV) GetBatch(ctx context.Context, _ string, _ []string) (map[string]VersionedBytes, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	k.inner.getCalls.Add(1)
	return nil, nil
}

func (k *alwaysMissKV) SetBatchVersioned(ctx context.Context, kind string, items map[string]VersionedBytes, ttl time.Duration) error {
	return k.inner.SetBatchVersioned(ctx, kind, items, ttl)
}

func BenchmarkHydrate_PointRead_KVHit(b *testing.B) {
	ctx := context.Background()
	kv := newMemKV()
	sqlStore := newMemSQL()

	rec := Record{
		ID:        "actor-1",
		Org:       "hanzo",
		Version:   7,
		Fields:    map[string]any{"name": "Ada", "plan": "enterprise"},
		UpdatedAt: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	}
	raw, err := Encode(rec)
	if err != nil {
		b.Fatal(err)
	}
	kv.seed(kvPrefix+"actors", rec.ID, VersionedBytes{Version: rec.Version, Data: raw})
	sqlStore.seed("actors", rec)

	p := NewPlanner(PlannerConfig{KV: kv, SQL: sqlStore})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, ok, err := p.Get(ctx, "actors", ShapeActor, "actor-1", ReadOpts{})
		if err != nil || !ok || got.ID != "actor-1" {
			b.Fatalf("unexpected result: ok=%v err=%v", ok, err)
		}
	}
	b.ReportMetric(float64(len(raw)), "record_bytes")
}

func BenchmarkHydrate_PointRead_SQLMiss(b *testing.B) {
	ctx := context.Background()
	missKV := &alwaysMissKV{inner: newMemKV()}
	sqlStore := newMemSQL()

	sqlStore.seed("actors", Record{
		ID:        "actor-1",
		Org:       "hanzo",
		Version:   7,
		Fields:    map[string]any{"name": "Ada", "plan": "enterprise"},
		UpdatedAt: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	})

	p := NewPlanner(PlannerConfig{KV: missKV, SQL: sqlStore})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, ok, err := p.Get(ctx, "actors", ShapeActor, "actor-1", ReadOpts{})
		if err != nil || !ok || got.ID != "actor-1" {
			b.Fatalf("unexpected result: ok=%v err=%v", ok, err)
		}
	}
}

func setup100RowFixture(b *testing.B) (*memKV, *memSQL, *memDatastore, *memBlobs, []string) {
	b.Helper()
	kv := newMemKV()
	sqlStore := newMemSQL()
	ds := newMemDatastore()
	blobs := newMemBlobs()

	hashes := make([]string, 10)
	for i := range hashes {
		hashes[i] = blobs.seed([]byte(fmt.Sprintf("blob-payload-%02d-xxxxxxxxxxxxxxxx", i)))
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ids := make([]string, 100)
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("actor-%03d", i)
		ids[i] = id
		rec := Record{
			ID:        id,
			Org:       "hanzo",
			Version:   uint64(i + 1),
			Fields:    map[string]any{"name": id, "tier": "pro"},
			BlobRefs:  map[string]string{"avatar": hashes[i%len(hashes)]},
			UpdatedAt: now,
		}
		sqlStore.seed("actors", rec)
		if i < 50 {
			raw, err := Encode(rec)
			if err != nil {
				b.Fatal(err)
			}
			kv.seed(kvPrefix+"actors", id, VersionedBytes{Version: rec.Version, Data: raw})
		}
		ds.seed("hanzo.actors", Record{
			ID:        id,
			Org:       "hanzo",
			Version:   1,
			Fields:    map[string]any{"events": i * 3},
			UpdatedAt: now.Add(-time.Minute),
		})
	}
	return kv, sqlStore, ds, blobs, ids
}

func BenchmarkHydrate_100Rows_NaiveNPlus1(b *testing.B) {
	ctx := context.Background()
	kv, sqlStore, ds, blobs, ids := setup100RowFixture(b)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := make([]Record, 0, len(ids))
		for _, id := range ids {
			var rec Record
			kvHits, err := kv.GetBatch(ctx, kvPrefix+"actors", []string{id})
			if err != nil {
				b.Fatal(err)
			}
			if vb, ok := kvHits[id]; ok {
				rec, err = Decode(vb.Data)
				if err != nil {
					b.Fatal(err)
				}
				rec.Tier = TierKV
			} else {
				sqlHits, err := sqlStore.GetBatch(ctx, "actors", []string{id})
				if err != nil {
					b.Fatal(err)
				}
				rec = sqlHits[id]
			}
			dsHits, err := ds.GetBatch(ctx, "hanzo.actors", []string{id})
			if err != nil {
				b.Fatal(err)
			}
			if d, ok := dsHits[id]; ok {
				rec = MergeRecords(ShapeActor, rec, d)
			}
			if h := rec.BlobRefs["avatar"]; h != "" {
				data, err := blobs.Get(ctx, h)
				if err != nil {
					b.Fatal(err)
				}
				rec.Blobs = map[string][]byte{"avatar": data}
			}
			out = append(out, rec)
		}
		if len(out) != 100 {
			b.Fatalf("expected 100 rows, got %d", len(out))
		}
	}
	totalCalls := kv.getCalls.Load() + sqlStore.getCalls.Load() + ds.getCalls.Load() + blobs.getCalls.Load()
	b.ReportMetric(float64(totalCalls)/float64(b.N), "tier_calls/op")
}

func BenchmarkHydrate_100Rows_BatchedDAG(b *testing.B) {
	ctx := context.Background()
	kv, sqlStore, ds, blobs, ids := setup100RowFixture(b)
	p := NewPlanner(PlannerConfig{
		KV:        kv,
		SQL:       sqlStore,
		Datastore: ds,
		Blobs:     blobs,
		BlobCache: NewBlobCache(8 << 20),
	})

	opts := ReadOpts{
		DatastoreKind:   "hanzo.actors",
		HydrateBlobs:    true,
		SkipKVWriteBack: true,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := p.GetBatch(ctx, "actors", ShapeActor, ids, opts)
		if err != nil || len(out) != 100 {
			b.Fatalf("unexpected GetBatch result: len=%d err=%v", len(out), err)
		}
	}
	totalCalls := kv.getCalls.Load() + sqlStore.getCalls.Load() + ds.getCalls.Load() + blobs.getCalls.Load()
	b.ReportMetric(float64(totalCalls)/float64(b.N), "tier_calls/op")
}

func setup1000MembersFixture() (*memSQL, *memDatastore, Query) {
	sqlStore := newMemSQL()
	ds := newMemDatastore()

	for i := 0; i < 1000; i++ {
		aid := fmt.Sprintf("actor-%04d", i)
		ds.seed("hanzo.members", Record{
			ID:  fmt.Sprintf("m-%04d", i),
			Org: "hanzo",
			Fields: map[string]any{
				"list_id":  "weekly",
				"actor_id": aid,
			},
		})
		sqlStore.setConsent("hanzo", "email", "marketing", aid, i%4 != 0)
	}
	q := Query{
		Kind:    "hanzo.members",
		Org:     "hanzo",
		Filters: map[string]any{"list_id": "weekly"},
	}
	return sqlStore, ds, q
}

func BenchmarkQueryAndGate_1000Members_PerRow(b *testing.B) {
	ctx := context.Background()
	sqlStore, ds, q := setup1000MembersFixture()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := ds.Query(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		permitted := make([]Record, 0, len(rows))
		for _, r := range rows {
			aid := extractActorID(r)
			okMap, err := sqlStore.GateConsent(ctx, "hanzo", "email", "marketing", []string{aid})
			if err != nil {
				b.Fatal(err)
			}
			if okMap[aid] {
				permitted = append(permitted, r)
			}
		}
		if len(permitted) != 750 {
			b.Fatalf("expected 750 permitted, got %d", len(permitted))
		}
	}
	b.ReportMetric(float64(sqlStore.gateCalls.Load())/float64(b.N), "sql_gates/op")
}

func BenchmarkQueryAndGate_1000Members_BatchedSQL(b *testing.B) {
	ctx := context.Background()
	sqlStore, ds, q := setup1000MembersFixture()
	p := NewPlanner(PlannerConfig{
		SQL:       sqlStore,
		Datastore: ds,
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		permitted, err := p.QueryAndGate(ctx, q, "hanzo", "email", "marketing", ReadOpts{})
		if err != nil || len(permitted) != 750 {
			b.Fatalf("expected 750 permitted, got len=%d err=%v", len(permitted), err)
		}
	}
	b.ReportMetric(float64(sqlStore.gateCalls.Load())/float64(b.N), "sql_gates/op")
}

func BenchmarkPut_64Writers_VersionedKV(b *testing.B) {
	ctx := context.Background()
	kv := newMemKV()
	sqlStore := newMemSQL()
	ds := newMemDatastore()

	p := NewPlanner(PlannerConfig{
		KV:        kv,
		SQL:       sqlStore,
		Datastore: ds,
	})

	const writers = 64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var wg sync.WaitGroup
		wg.Add(writers)
		for w := 0; w < writers; w++ {
			writerID := w
			go func() {
				defer wg.Done()
				_, err := p.Put(ctx, "actors", Record{
					ID:     "contended-actor",
					Org:    "hanzo",
					Fields: map[string]any{"writer": writerID},
				}, WriteOpts{SkipDatastore: true})
				if err != nil {
					b.Errorf("Put failed: %v", err)
				}
			}()
		}
		wg.Wait()
	}
	b.StopTimer()

	sqlVer := sqlStore.versionOf("actors", "contended-actor")
	kvRaw, ok := kv.getRaw(kvPrefix+"actors", "contended-actor")
	if !ok || kvRaw.Version != sqlVer {
		b.Fatalf("versioned KV mismatch: kv=%d sql=%d", kvRaw.Version, sqlVer)
	}
	b.ReportMetric(float64(writers), "writes/op")
	b.ReportMetric(float64(kv.staleRejected.Load())/float64(b.N), "stale_rejected/op")
}

func BenchmarkBlobCache_FetchBatch_LRUHit_vs_DedupedMiss(b *testing.B) {
	ctx := context.Background()
	store := newMemBlobs()

	const uniqueCount = 16
	uniqueHashes := make([]string, uniqueCount)
	payloads := make([][]byte, uniqueCount)
	for i := 0; i < uniqueCount; i++ {
		payloads[i] = []byte(fmt.Sprintf("immutable-blob-body-%02d-0123456789abcdef0123456789abcdef", i))
		uniqueHashes[i] = store.seed(payloads[i])
	}

	// 100 batch references pointing to 16 unique content-addressed blobs.
	reqHashes := make([]string, 100)
	for i := range reqHashes {
		reqHashes[i] = uniqueHashes[i%uniqueCount]
	}

	b.Run("LRUHit", func(b *testing.B) {
		cache := NewBlobCache(8 << 20)
		for i, h := range uniqueHashes {
			cache.Put(h, payloads[i])
		}
		store.getCalls.Store(0)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := cache.FetchBatch(ctx, store, reqHashes, 8)
			if err != nil || len(got) != uniqueCount {
				b.Fatalf("unexpected FetchBatch result: len=%d err=%v", len(got), err)
			}
		}
		b.ReportMetric(float64(store.getCalls.Load())/float64(b.N), "s3_gets/op")
	})

	b.Run("DedupedMiss", func(b *testing.B) {
		// Budget of 1 byte forces every iteration to execute the full deduped
		// parallel S3 fetch + SHA-256 verification path without timer distortion.
		cache := NewBlobCacheWithConfig(BlobCacheConfig{
			MaxBytes:   1,
			VerifyHash: true,
		})
		store.getCalls.Store(0)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := cache.FetchBatch(ctx, store, reqHashes, 8)
			if err != nil || len(got) != uniqueCount {
				b.Fatalf("unexpected FetchBatch result: len=%d err=%v", len(got), err)
			}
		}
		b.ReportMetric(float64(store.getCalls.Load())/float64(b.N), "s3_gets/op")
	})
}
