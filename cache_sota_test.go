package orm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryCache_EpochInvalidationO1(t *testing.T) {
	c := NewMemoryCache(1024)
	ctx := context.Background()

	if err := c.SetEntity(ctx, "product", "1", []byte("p1"), time.Minute); err != nil {
		t.Fatalf("SetEntity failed: %v", err)
	}
	if err := c.SetEntity(ctx, "product", "2", []byte("p2"), time.Minute); err != nil {
		t.Fatalf("SetEntity failed: %v", err)
	}
	if err := c.SetEntity(ctx, "order", "1", []byte("o1"), time.Minute); err != nil {
		t.Fatalf("SetEntity failed: %v", err)
	}

	for i := 0; i < 32; i++ {
		qh := fmt.Sprintf("q-%d", i)
		if err := c.SetQuery(ctx, "product", qh, []byte("prod-res"), time.Minute); err != nil {
			t.Fatalf("SetQuery product failed: %v", err)
		}
		if err := c.SetQuery(ctx, "order", qh, []byte("ord-res"), time.Minute); err != nil {
			t.Fatalf("SetQuery order failed: %v", err)
		}
	}

	// InvalidateKind must invalidate all product queries without touching product entities or order queries.
	if err := c.InvalidateKind(ctx, "product"); err != nil {
		t.Fatalf("InvalidateKind failed: %v", err)
	}

	for i := 0; i < 32; i++ {
		qh := fmt.Sprintf("q-%d", i)
		if _, ok, _ := c.GetQuery(ctx, "product", qh); ok {
			t.Fatalf("expected product query %s to miss after InvalidateKind", qh)
		}
		if data, ok, _ := c.GetQuery(ctx, "order", qh); !ok || string(data) != "ord-res" {
			t.Fatalf("expected order query %s to survive product invalidation", qh)
		}
	}
	if data, ok, _ := c.GetEntity(ctx, "product", "1"); !ok || string(data) != "p1" {
		t.Fatalf("expected product entity 1 to survive InvalidateKind")
	}

	// Re-cache under new epoch and verify InvalidateEntity drops that entity + product queries only.
	if err := c.SetQuery(ctx, "product", "q-new", []byte("fresh"), time.Minute); err != nil {
		t.Fatalf("SetQuery failed: %v", err)
	}
	if data, ok, _ := c.GetQuery(ctx, "product", "q-new"); !ok || string(data) != "fresh" {
		t.Fatalf("expected fresh query to hit")
	}

	if err := c.InvalidateEntity(ctx, "product", "1"); err != nil {
		t.Fatalf("InvalidateEntity failed: %v", err)
	}
	if _, ok, _ := c.GetEntity(ctx, "product", "1"); ok {
		t.Fatalf("expected product entity 1 to miss after InvalidateEntity")
	}
	if data, ok, _ := c.GetEntity(ctx, "product", "2"); !ok || string(data) != "p2" {
		t.Fatalf("expected product entity 2 to survive")
	}
	if _, ok, _ := c.GetQuery(ctx, "product", "q-new"); ok {
		t.Fatalf("expected product query q-new to miss after InvalidateEntity")
	}
	if data, ok, _ := c.GetQuery(ctx, "order", "q-0"); !ok || string(data) != "ord-res" {
		t.Fatalf("expected order query to remain cached")
	}
}

func TestMemoryCache_LRUEvictionOrder(t *testing.T) {
	ctx := context.Background()

	t.Run("small_global_lru", func(t *testing.T) {
		c := NewMemoryCache(4)
		for i := 0; i < 4; i++ {
			id := fmt.Sprintf("k-%d", i)
			if err := c.SetEntity(ctx, "item", id, []byte(id), time.Minute); err != nil {
				t.Fatalf("SetEntity failed: %v", err)
			}
		}

		// Touch k-0 so it becomes MRU; k-1 is now the LRU victim.
		if data, ok, _ := c.GetEntity(ctx, "item", "k-0"); !ok || string(data) != "k-0" {
			t.Fatalf("expected k-0 hit")
		}

		if err := c.SetEntity(ctx, "item", "k-4", []byte("k-4"), time.Minute); err != nil {
			t.Fatalf("SetEntity k-4 failed: %v", err)
		}

		if c.Len() != 4 {
			t.Fatalf("expected Len() == 4, got %d", c.Len())
		}
		if _, ok, _ := c.GetEntity(ctx, "item", "k-0"); !ok {
			t.Fatalf("expected hot key k-0 to survive LRU eviction")
		}
		if _, ok, _ := c.GetEntity(ctx, "item", "k-1"); ok {
			t.Fatalf("expected cold key k-1 to be evicted")
		}
		if _, ok, _ := c.GetEntity(ctx, "item", "k-4"); !ok {
			t.Fatalf("expected new key k-4 to be present")
		}
	})

	t.Run("per_shard_lru", func(t *testing.T) {
		// 128 total capacity => exact cap 2 per shard across 64 shards.
		c := NewMemoryCache(128)

		// Find 3 distinct IDs that hash to the same shard.
		targetShard := shardIndex(EntityCacheKey("", "lru", "seed"))
		var sameShard []string
		for i := 0; len(sameShard) < 3; i++ {
			id := strconv.Itoa(i)
			if shardIndex(EntityCacheKey("", "lru", id)) == targetShard {
				sameShard = append(sameShard, id)
			}
		}

		idA, idB, idC := sameShard[0], sameShard[1], sameShard[2]
		_ = c.SetEntity(ctx, "lru", idA, []byte("A"), time.Minute)
		_ = c.SetEntity(ctx, "lru", idB, []byte("B"), time.Minute)

		// Promote idA to MRU; idB becomes the shard's LRU tail.
		if data, ok, _ := c.GetEntity(ctx, "lru", idA); !ok || string(data) != "A" {
			t.Fatalf("expected idA hit")
		}

		// Inserting idC into the same shard must evict idB and keep idA + idC.
		_ = c.SetEntity(ctx, "lru", idC, []byte("C"), time.Minute)

		if _, ok, _ := c.GetEntity(ctx, "lru", idA); !ok {
			t.Fatalf("expected hot key idA to survive per-shard LRU eviction")
		}
		if _, ok, _ := c.GetEntity(ctx, "lru", idB); ok {
			t.Fatalf("expected cold key idB to be evicted from shard")
		}
		if _, ok, _ := c.GetEntity(ctx, "lru", idC); !ok {
			t.Fatalf("expected newly inserted idC to be present")
		}
	})
}

func TestMemoryCache_BatchParity(t *testing.T) {
	c := NewMemoryCache(4096)
	ctx := context.Background()

	// Empty batch checks.
	emptyRes, err := c.GetEntities(ctx, "product", nil)
	if err != nil || len(emptyRes) != 0 {
		t.Fatalf("expected empty batch result, got len=%d err=%v", len(emptyRes), err)
	}
	if err := c.SetEntities(ctx, "product", nil, time.Minute); err != nil {
		t.Fatalf("empty SetEntities failed: %v", err)
	}

	items := make(map[string][]byte, 200)
	for i := 0; i < 200; i++ {
		id := fmt.Sprintf("id-%03d", i)
		items[id] = []byte(fmt.Sprintf(`{"id":"%s"}`, id))
	}
	if err := c.SetEntities(ctx, "product", items, time.Minute); err != nil {
		t.Fatalf("SetEntities failed: %v", err)
	}
	if c.Len() != 200 {
		t.Fatalf("expected Len() == 200, got %d", c.Len())
	}

	queryIDs := make([]string, 0, 150)
	for i := 0; i < 100; i++ {
		queryIDs = append(queryIDs, fmt.Sprintf("id-%03d", i))
	}
	for i := 200; i < 250; i++ {
		queryIDs = append(queryIDs, fmt.Sprintf("id-%03d", i))
	}

	got, err := c.GetEntities(ctx, "product", queryIDs)
	if err != nil {
		t.Fatalf("GetEntities failed: %v", err)
	}
	if len(got) != 100 {
		t.Fatalf("expected 100 hits, got %d", len(got))
	}
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("id-%03d", i)
		if !bytes.Equal(got[id], items[id]) {
			t.Fatalf("batch parity mismatch for %s: got %q want %q", id, got[id], items[id])
		}
	}
	for i := 200; i < 250; i++ {
		id := fmt.Sprintf("id-%03d", i)
		if _, exists := got[id]; exists {
			t.Fatalf("unexpected hit for missing id %s", id)
		}
	}

	// Expired entries are omitted by GetEntities and removed from Len().
	if err := c.SetEntities(ctx, "temp", map[string][]byte{"t1": []byte("1"), "t2": []byte("2")}, time.Millisecond); err != nil {
		t.Fatalf("SetEntities temp failed: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	expGot, err := c.GetEntities(ctx, "temp", []string{"t1", "t2"})
	if err != nil {
		t.Fatalf("GetEntities temp failed: %v", err)
	}
	if len(expGot) != 0 {
		t.Fatalf("expected 0 hits after expiration, got %d", len(expGot))
	}
	if c.Len() != 200 {
		t.Fatalf("expected Len() back to 200 after lazy expiration, got %d", c.Len())
	}
}

func TestMemoryCache_SetEntityVersioned(t *testing.T) {
	c := NewMemoryCache(1024)
	ctx := context.Background()

	// Initial write at version 5 succeeds.
	ok, err := c.SetEntityVersioned(ctx, "account", "a1", 5, []byte("v5"), time.Minute)
	if err != nil || !ok {
		t.Fatalf("expected v5 write to succeed, got ok=%v err=%v", ok, err)
	}

	// Stale (v4) and equal (v5) writes must be rejected.
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", 4, []byte("v4"), time.Minute); err != nil || ok {
		t.Fatalf("expected stale v4 write to be rejected, got ok=%v err=%v", ok, err)
	}
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", 5, []byte("v5-dup"), time.Minute); err != nil || ok {
		t.Fatalf("expected equal v5 write to be rejected, got ok=%v err=%v", ok, err)
	}
	if data, hit, _ := c.GetEntity(ctx, "account", "a1"); !hit || string(data) != "v5" {
		t.Fatalf("expected v5 payload preserved, got hit=%v data=%q", hit, data)
	}

	// Newer version 6 succeeds.
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", 6, []byte("v6"), time.Minute); err != nil || !ok {
		t.Fatalf("expected v6 write to succeed, got ok=%v err=%v", ok, err)
	}
	if data, hit, _ := c.GetEntity(ctx, "account", "a1"); !hit || string(data) != "v6" {
		t.Fatalf("expected v6 payload, got hit=%v data=%q", hit, data)
	}

	// InvalidateEntity removes entry from Len() and preserves tombstone version 6.
	if err := c.InvalidateEntity(ctx, "account", "a1"); err != nil {
		t.Fatalf("InvalidateEntity failed: %v", err)
	}
	if c.Len() != 0 {
		t.Fatalf("expected Len() == 0 after invalidate, got %d", c.Len())
	}
	if _, hit, _ := c.GetEntity(ctx, "account", "a1"); hit {
		t.Fatalf("expected miss after invalidate")
	}

	// Stale slow reader with version <= 6 must NOT resurrect invalidated state.
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", 6, []byte("stale-v6"), time.Minute); err != nil || ok {
		t.Fatalf("expected stale v6 after invalidate to be rejected, got ok=%v err=%v", ok, err)
	}
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", 2, []byte("stale-v2"), time.Minute); err != nil || ok {
		t.Fatalf("expected stale v2 after invalidate to be rejected, got ok=%v err=%v", ok, err)
	}
	if _, hit, _ := c.GetEntity(ctx, "account", "a1"); hit {
		t.Fatalf("expected invalidated entry to remain absent")
	}

	// Newer version 7 succeeds after invalidation.
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", 7, []byte("v7"), time.Minute); err != nil || !ok {
		t.Fatalf("expected v7 write after invalidate to succeed, got ok=%v err=%v", ok, err)
	}
	if data, hit, _ := c.GetEntity(ctx, "account", "a1"); !hit || string(data) != "v7" {
		t.Fatalf("expected v7 payload, got hit=%v data=%q", hit, data)
	}

	// Verify high 64-bit unsigned versions above 2^53.
	highA := uint64(1)<<62 + 10
	highB := uint64(1)<<62 + 11
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", highB, []byte("highB"), time.Minute); err != nil || !ok {
		t.Fatalf("expected highB write to succeed")
	}
	if ok, err := c.SetEntityVersioned(ctx, "account", "a1", highA, []byte("highA"), time.Minute); err != nil || ok {
		t.Fatalf("expected highA < highB to be rejected")
	}
}

func TestCoalescer_Singleflight(t *testing.T) {
	var g Coalescer
	const callers = 64

	var calls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})

	var wg sync.WaitGroup
	results := make([][]byte, callers)
	errs := make([]error, callers)

	// Launch leader first so all 63 followers join the same in-flight call.
	wg.Add(1)
	go func() {
		defer wg.Done()
		results[0], errs[0] = g.Do("cold:product:1", func() ([]byte, error) {
			calls.Add(1)
			close(started)
			<-release
			return []byte("backend-payload"), nil
		})
	}()

	<-started

	var followersReady sync.WaitGroup
	for i := 1; i < callers; i++ {
		i := i
		wg.Add(1)
		followersReady.Add(1)
		go func() {
			defer wg.Done()
			followersReady.Done()
			results[i], errs[i] = g.Do("cold:product:1", func() ([]byte, error) {
				calls.Add(1)
				return []byte("should-not-run"), nil
			})
		}()
	}

	followersReady.Wait()
	// Give followers a brief window to enter Do and block on wg.Wait().
	time.Sleep(5 * time.Millisecond)
	close(release)
	wg.Wait()

	if gotCalls := calls.Load(); gotCalls != 1 {
		t.Fatalf("expected exactly 1 backend fetch across %d concurrent callers, got %d", callers, gotCalls)
	}
	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d got unexpected error: %v", i, errs[i])
		}
		if string(results[i]) != "backend-payload" {
			t.Fatalf("caller %d got %q, want %q", i, results[i], "backend-payload")
		}
	}

	// Next call after completion runs a fresh fetch.
	val, err := g.Do("cold:product:1", func() ([]byte, error) {
		calls.Add(1)
		return []byte("second-fetch"), nil
	})
	if err != nil || string(val) != "second-fetch" {
		t.Fatalf("expected second fetch result, got val=%q err=%v", val, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 total calls, got %d", calls.Load())
	}

	// Error propagation.
	wantErr := errors.New("backend failed")
	if _, err := g.Do("err-key", func() ([]byte, error) { return nil, wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("expected wantErr, got %v", err)
	}

	// Panic safety: leader panic cleans up map entry so subsequent calls succeed.
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Errorf("expected panic to propagate to leader")
			}
		}()
		_, _ = g.Do("panic-key", func() ([]byte, error) {
			panic("boom")
		})
	}()

	val, err = g.Do("panic-key", func() ([]byte, error) {
		return []byte("recovered"), nil
	})
	if err != nil || string(val) != "recovered" {
		t.Fatalf("expected post-panic recovery, got val=%q err=%v", val, err)
	}
}

func TestMemoryCache_ConcurrentStress64(t *testing.T) {
	const (
		goroutines = 64
		opsPerG    = 500
		maxSize    = 512
	)

	c := NewMemoryCache(maxSize)
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			kind := "kind-" + strconv.Itoa(g%4)
			for i := 0; i < opsPerG; i++ {
				id := strconv.Itoa((g*31 + i) % 128)
				payload := []byte(id)
				switch i % 8 {
				case 0:
					_ = c.SetEntity(ctx, kind, id, payload, time.Minute)
				case 1, 2:
					_, _, _ = c.GetEntity(ctx, kind, id)
				case 3:
					ver := uint64(i + 1)
					_, _ = c.SetEntityVersioned(ctx, "versioned", id, ver, payload, time.Minute)
				case 4:
					_, _ = c.GetEntities(ctx, kind, []string{id, strconv.Itoa((i + 1) % 128)})
				case 5:
					_ = c.SetEntities(ctx, kind, map[string][]byte{id: payload}, time.Minute)
				case 6:
					_ = c.SetQuery(ctx, kind, "q-"+strconv.Itoa(i%16), payload, time.Minute)
					_, _, _ = c.GetQuery(ctx, kind, "q-"+strconv.Itoa(i%16))
				case 7:
					if i%16 == 7 {
						_ = c.InvalidateKind(ctx, kind)
					} else {
						_ = c.InvalidateEntity(ctx, kind, id)
					}
				}
				_ = c.Len()
			}
		}()
	}
	wg.Wait()

	if n := c.Len(); n > maxSize {
		t.Fatalf("cache Len() %d exceeded maxSize %d", n, maxSize)
	}

	// Verify monotonic version invariant under 64 concurrent writers on a single key.
	c2 := NewMemoryCache(1024)
	var verWG sync.WaitGroup
	verWG.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer verWG.Done()
			for step := 1; step <= 100; step++ {
				ver := uint64(step*goroutines + g)
				_, _ = c2.SetEntityVersioned(ctx, "hot", "single", ver, []byte(strconv.FormatUint(ver, 10)), time.Minute)
			}
		}()
	}
	verWG.Wait()

	wantMax := uint64(100*goroutines + (goroutines - 1))
	data, ok, err := c2.GetEntity(ctx, "hot", "single")
	if err != nil || !ok {
		t.Fatalf("expected hot key present, ok=%v err=%v", ok, err)
	}
	if string(data) != strconv.FormatUint(wantMax, 10) {
		t.Fatalf("expected highest version %d to win under 64-writer contention, got %s", wantMax, data)
	}
}

func TestNoopCache_OptionalInterfaces(t *testing.T) {
	ctx := context.Background()
	var base CacheLayer = &NoopCache{}

	batch, ok := base.(BatchCacheLayer)
	if !ok {
		t.Fatal("expected NoopCache to implement BatchCacheLayer")
	}
	got, err := batch.GetEntities(ctx, "k", []string{"1", "2"})
	if err != nil || len(got) != 0 {
		t.Fatalf("expected empty batch result, got len=%d err=%v", len(got), err)
	}
	if err := batch.SetEntities(ctx, "k", map[string][]byte{"1": []byte("a")}, time.Minute); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ver, ok := base.(VersionedCacheLayer)
	if !ok {
		t.Fatal("expected NoopCache to implement VersionedCacheLayer")
	}
	applied, err := ver.SetEntityVersioned(ctx, "k", "1", 1, []byte("a"), time.Minute)
	if err != nil || applied {
		t.Fatalf("expected NoopCache SetEntityVersioned=(false, nil), got (%v, %v)", applied, err)
	}
}

func TestKVCache_KeyFormattingAndInterfaces(t *testing.T) {
	c := NewKVCacheFromClient(nil, "")
	if c.prefix != CacheKeyPrefix {
		t.Fatalf("expected default prefix %q, got %q", CacheKeyPrefix, c.prefix)
	}

	var layer CacheLayer = c
	if _, ok := layer.(BatchCacheLayer); !ok {
		t.Fatal("expected KVCache to implement BatchCacheLayer")
	}
	if _, ok := layer.(VersionedCacheLayer); !ok {
		t.Fatal("expected KVCache to implement VersionedCacheLayer")
	}

	if got := c.key("product", "42"); got != "orm:product:42" {
		t.Fatalf("unexpected entity key: %s", got)
	}
	if got := c.genKey("product"); got != "orm:product:gen" {
		t.Fatalf("unexpected gen key: %s", got)
	}
	if got := c.versionKey("product", "42"); got != "orm:product:42:v" {
		t.Fatalf("unexpected version key: %s", got)
	}
	if got := c.queryKey("product", 7, "abc123"); got != "orm:product:q:g7:abc123" {
		t.Fatalf("unexpected epoch query key: %s", got)
	}
}
