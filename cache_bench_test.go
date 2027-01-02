package orm

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkMemoryCache_PointReadParallel(b *testing.B) {
	const keyCount = 4096
	c := NewMemoryCache(16384)
	ctx := context.Background()

	ids := make([]string, keyCount)
	payload := []byte(`{"id":"item","status":"active","price":4200}`)
	for i := 0; i < keyCount; i++ {
		id := strconv.Itoa(i)
		ids[i] = id
		_ = c.SetEntity(ctx, "product", id, payload, time.Hour)
	}

	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := int(workerSeq.Add(1) * 131)
		for pb.Next() {
			id := ids[idx&(keyCount-1)]
			idx++
			if _, ok, _ := c.GetEntity(ctx, "product", id); !ok {
				b.Fatalf("unexpected cache miss for %s", id)
			}
		}
	})
}

func BenchmarkMemoryCache_InvalidateWriteHeavy(b *testing.B) {
	const preload = 10000
	c := NewMemoryCache(20000)
	ctx := context.Background()
	payload := []byte(`{"id":"row","active":true}`)

	ids := make([]string, preload)
	for i := 0; i < preload; i++ {
		id := strconv.Itoa(i)
		ids[i] = id
		_ = c.SetEntity(ctx, "product", id, payload, time.Hour)
		_ = c.SetQuery(ctx, "product", id, payload, time.Hour)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := ids[i%preload]
		_ = c.InvalidateEntity(ctx, "product", id)
		_ = c.SetEntity(ctx, "product", id, payload, time.Hour)
		_ = c.InvalidateKind(ctx, "product")
	}
}

func BenchmarkMemoryCache_BatchGet100(b *testing.B) {
	const total = 1000
	const batchSize = 100
	c := NewMemoryCache(10000)
	ctx := context.Background()
	payload := []byte(`{"id":"item","sku":"SKU-100","qty":10}`)

	items := make(map[string][]byte, total)
	ids := make([]string, batchSize)
	for i := 0; i < total; i++ {
		id := strconv.Itoa(i)
		items[id] = payload
		if i < batchSize {
			ids[i] = id
		}
	}
	_ = c.SetEntities(ctx, "product", items, time.Hour)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := c.GetEntities(ctx, "product", ids)
		if err != nil || len(res) != batchSize {
			b.Fatalf("expected %d hits, got len=%d err=%v", batchSize, len(res), err)
		}
	}
}

func BenchmarkCoalescer_Stampede64(b *testing.B) {
	var g Coalescer
	var fetches atomic.Int64
	payload := []byte(`{"id":"hot-key","value":"coalesced"}`)

	b.SetParallelism(64)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			data, err := g.Do("stampede:hot-key", func() ([]byte, error) {
				fetches.Add(1)
				return payload, nil
			})
			if err != nil || len(data) == 0 {
				b.Fatalf("unexpected error=%v len=%d", err, len(data))
			}
		}
	})
	b.StopTimer()
	if b.N > 0 {
		b.ReportMetric(float64(fetches.Load())/float64(b.N), "fetches/op")
	}
}
