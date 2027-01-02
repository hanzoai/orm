package hydrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
)

const (
	blobShardCount           = 32
	blobShardMask            = blobShardCount - 1
	DefaultBlobCacheMaxBytes = 64 << 20 // 64 MiB
	defaultBlobConcurrency   = 16
)

var (
	ErrHashMismatch = errors.New("hydrate: blob sha256 mismatch")
	ErrInvalidHash  = errors.New("hydrate: empty blob hash")
	ErrNilBlobStore = errors.New("hydrate: blob store is nil")
)

// Blobs is the content-addressed immutable S3 object tier keyed by SHA-256 hex digest.
type Blobs interface {
	Get(ctx context.Context, hash string) ([]byte, error)
	Put(ctx context.Context, data []byte) (hash string, err error)
}

// HashBytes returns the canonical lowercase SHA-256 hex digest of data.
func HashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	var buf [64]byte
	hex.Encode(buf[:], sum[:])
	return string(buf[:])
}

func verifySHA256Hex(data []byte, want string) bool {
	if len(want) != 64 {
		return false
	}
	sum := sha256.Sum256(data)
	var buf [64]byte
	hex.Encode(buf[:], sum[:])
	for i := 0; i < 64; i++ {
		c := want[i]
		if c >= 'A' && c <= 'F' {
			c += 'a' - 'A'
		}
		if buf[i] != c {
			return false
		}
	}
	return true
}

// BlobCacheConfig configures a BlobCache instance.
type BlobCacheConfig struct {
	MaxBytes   int64 // Total byte budget across all 32 shards (default 64 MiB).
	VerifyHash bool  // Verify sha256(data) == hash on every S3 fetch.
}

// DefaultBlobCacheConfig returns the default BlobCache configuration with
// SHA-256 verification enabled and a 64 MiB byte budget.
func DefaultBlobCacheConfig() BlobCacheConfig {
	return BlobCacheConfig{
		MaxBytes:   DefaultBlobCacheMaxBytes,
		VerifyHash: true,
	}
}

// BlobCacheStats reports counters and occupancy for a BlobCache.
type BlobCacheStats struct {
	Hits      int64
	Misses    int64
	Evictions int64
	Coalesced int64
	UsedBytes int64
	MaxBytes  int64
	Entries   int64
}

type blobEntry struct {
	hash string
	data []byte
	size int64
	prev *blobEntry
	next *blobEntry
}

type blobFlight struct {
	done chan struct{}
	data []byte
	err  error
}

type blobShard struct {
	mu       sync.Mutex
	items    map[string]*blobEntry
	head     *blobEntry // most recently used
	tail     *blobEntry // least recently used
	used     int64
	hits     int64
	evicts   int64
	flightMu sync.Mutex
	flights  map[string]*blobFlight
	misses   int64
	coalesce int64
	_        [24]byte // padding to reduce false sharing across adjacent shards
}

// BlobCache is a 32-shard, lock-striped, byte-budgeted LRU cache for immutable
// content-addressed S3 blobs with built-in singleflight coalescing and SHA-256
// integrity verification.
type BlobCache struct {
	shards     [blobShardCount]blobShard
	maxBytes   int64
	verifyHash bool

	totalUsed  atomic.Int64
	entries    atomic.Int64
	evictClock atomic.Uint32
}

// NewBlobCache constructs a BlobCache with the given byte budget and SHA-256
// verification enabled by default.
func NewBlobCache(maxBytes int64) *BlobCache {
	return NewBlobCacheWithConfig(BlobCacheConfig{
		MaxBytes:   maxBytes,
		VerifyHash: true,
	})
}

// NewBlobCacheWithConfig constructs a BlobCache using explicit configuration.
func NewBlobCacheWithConfig(cfg BlobCacheConfig) *BlobCache {
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = DefaultBlobCacheMaxBytes
	}
	c := &BlobCache{
		maxBytes:   cfg.MaxBytes,
		verifyHash: cfg.VerifyHash,
	}
	for i := range c.shards {
		c.shards[i].items = make(map[string]*blobEntry)
		c.shards[i].flights = make(map[string]*blobFlight)
	}
	return c
}

// VerifyHash reports whether SHA-256 integrity checks are enabled on fetch.
func (c *BlobCache) VerifyHash() bool {
	return c.verifyHash
}

// UsedBytes returns the current cached payload byte count across all shards.
func (c *BlobCache) UsedBytes() int64 {
	return c.totalUsed.Load()
}

// Stats returns a snapshot of cache counters and occupancy.
func (c *BlobCache) Stats() BlobCacheStats {
	var st BlobCacheStats
	st.UsedBytes = c.totalUsed.Load()
	st.MaxBytes = c.maxBytes
	st.Entries = c.entries.Load()
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		st.Hits += s.hits
		st.Evictions += s.evicts
		s.mu.Unlock()
		s.flightMu.Lock()
		st.Misses += s.misses
		st.Coalesced += s.coalesce
		s.flightMu.Unlock()
	}
	return st
}

// Get returns immutable cached bytes for hash in O(1) without touching S3.
// Returned slices must be treated as read-only by callers.
func (c *BlobCache) Get(hash string) ([]byte, bool) {
	if hash == "" {
		return nil, false
	}
	return c.getHit(hash)
}

func (c *BlobCache) getHit(hash string) ([]byte, bool) {
	s := &c.shards[blobShardIndex(hash)]
	s.mu.Lock()
	e, ok := s.items[hash]
	if !ok {
		s.mu.Unlock()
		return nil, false
	}
	s.moveToFront(e)
	s.hits++
	data := e.data
	s.mu.Unlock()
	return data, true
}

// Put copies data and inserts it into the byte-budgeted LRU under hash.
func (c *BlobCache) Put(hash string, data []byte) {
	if hash == "" {
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	c.putNoCopy(hash, cp)
}

func (c *BlobCache) putNoCopy(hash string, data []byte) {
	size := int64(len(data))
	if size > c.maxBytes {
		return
	}

	idx := blobShardIndex(hash)
	s := &c.shards[idx]
	s.mu.Lock()
	if existing, ok := s.items[hash]; ok {
		delta := size - existing.size
		existing.data = data
		existing.size = size
		s.used += delta
		c.totalUsed.Add(delta)
		s.moveToFront(existing)
		s.mu.Unlock()
		if c.totalUsed.Load() > c.maxBytes {
			c.evictGlobal(hash)
		}
		return
	}

	e := &blobEntry{
		hash: hash,
		data: data,
		size: size,
	}
	s.items[hash] = e
	s.pushFront(e)
	s.used += size
	c.totalUsed.Add(size)
	c.entries.Add(1)

	for c.totalUsed.Load() > c.maxBytes && s.tail != nil && s.tail != e {
		evicted := s.popTail()
		delete(s.items, evicted.hash)
		s.used -= evicted.size
		s.evicts++
		c.totalUsed.Add(-evicted.size)
		c.entries.Add(-1)
	}
	s.mu.Unlock()

	if c.totalUsed.Load() > c.maxBytes {
		c.evictGlobal(hash)
	}
}

func (c *BlobCache) evictGlobal(protectHash string) {
	for passes := 0; passes < blobShardCount*2 && c.totalUsed.Load() > c.maxBytes; passes++ {
		idx := c.evictClock.Add(1) & blobShardMask
		s := &c.shards[idx]
		s.mu.Lock()
		for c.totalUsed.Load() > c.maxBytes && s.tail != nil {
			if s.tail.hash == protectHash && len(s.items) == 1 {
				break
			}
			victim := s.tail
			if victim.hash == protectHash {
				victim = victim.prev
				if victim == nil {
					break
				}
				s.unlink(victim)
			} else {
				s.popTail()
			}
			delete(s.items, victim.hash)
			s.used -= victim.size
			s.evicts++
			c.totalUsed.Add(-victim.size)
			c.entries.Add(-1)
		}
		s.mu.Unlock()
	}
}

// PutBytes writes data to store, warms the cache under the returned SHA-256 hash,
// and returns that hash.
func (c *BlobCache) PutBytes(ctx context.Context, store Blobs, data []byte) (string, error) {
	if store == nil {
		return "", ErrNilBlobStore
	}
	hash, err := store.Put(ctx, data)
	if err != nil {
		return "", err
	}
	c.Put(hash, data)
	return hash, nil
}

// FetchBatch deduplicates hashes, serves hits from the sharded LRU in O(1),
// fetches unique misses from store in bounded parallel goroutines with
// singleflight coalescing, verifies SHA-256 digests when enabled, and caches results.
func (c *BlobCache) FetchBatch(ctx context.Context, store Blobs, hashes []string, maxConcurrency int) (map[string][]byte, error) {
	if len(hashes) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(hashes) == 1 {
		h := hashes[0]
		if h == "" {
			return nil, ErrInvalidHash
		}
		if data, ok := c.getHit(h); ok {
			return map[string][]byte{h: data}, nil
		}
		if store == nil {
			return nil, ErrNilBlobStore
		}
		data, err := c.fetchOne(ctx, store, h)
		if err != nil {
			return nil, err
		}
		return map[string][]byte{h: data}, nil
	}

	out := make(map[string][]byte, len(hashes))
	var misses []string
	var missSet map[string]struct{}

	for _, h := range hashes {
		if h == "" {
			return nil, ErrInvalidHash
		}
		if _, exists := out[h]; exists {
			continue
		}
		if data, ok := c.getHit(h); ok {
			out[h] = data
			continue
		}
		if missSet == nil {
			missSet = make(map[string]struct{}, len(hashes))
		}
		if _, dup := missSet[h]; dup {
			continue
		}
		missSet[h] = struct{}{}
		misses = append(misses, h)
	}

	if len(misses) == 0 {
		return out, nil
	}
	if store == nil {
		return nil, ErrNilBlobStore
	}

	// Single miss: execute inline without spawning goroutines.
	if len(misses) == 1 {
		data, err := c.fetchOne(ctx, store, misses[0])
		if err != nil {
			return nil, err
		}
		out[misses[0]] = data
		return out, nil
	}

	if maxConcurrency <= 0 {
		maxConcurrency = defaultBlobConcurrency
	}
	workers := len(misses)
	if maxConcurrency < workers {
		workers = maxConcurrency
	}

	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make([][]byte, len(misses))
	errs := make([]error, len(misses))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)

	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if batchCtx.Err() != nil {
					return
				}
				i := int(next.Add(1) - 1)
				if i >= len(misses) {
					return
				}
				data, err := c.fetchOne(batchCtx, store, misses[i])
				if err != nil {
					errs[i] = err
					cancel()
					return
				}
				results[i] = data
			}
		}()
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for i, h := range misses {
		out[h] = results[i]
	}
	return out, nil
}

func (c *BlobCache) fetchOne(ctx context.Context, store Blobs, hash string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s := &c.shards[blobShardIndex(hash)]
	s.flightMu.Lock()
	if data, ok := c.getHit(hash); ok {
		s.flightMu.Unlock()
		return data, nil
	}
	if f, inFlight := s.flights[hash]; inFlight {
		s.coalesce++
		s.flightMu.Unlock()
		select {
		case <-f.done:
			return f.data, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	f := &blobFlight{done: make(chan struct{})}
	s.flights[hash] = f
	s.misses++
	s.flightMu.Unlock()

	var (
		data []byte
		err  error
	)
	defer func() {
		f.data = data
		f.err = err
		s.flightMu.Lock()
		delete(s.flights, hash)
		s.flightMu.Unlock()
		close(f.done)
	}()

	data, err = store.Get(context.WithoutCancel(ctx), hash)
	if err != nil {
		data = nil
		return nil, err
	}
	if c.verifyHash {
		if !verifySHA256Hex(data, hash) {
			data = nil
			err = ErrHashMismatch
			return nil, err
		}
	}
	c.putNoCopy(hash, data)
	return data, nil
}

func (s *blobShard) pushFront(e *blobEntry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	} else {
		s.tail = e
	}
	s.head = e
}

func (s *blobShard) moveToFront(e *blobEntry) {
	if s.head == e {
		return
	}
	s.unlink(e)
	s.pushFront(e)
}

func (s *blobShard) popTail() *blobEntry {
	e := s.tail
	if e == nil {
		return nil
	}
	s.unlink(e)
	return e
}

func (s *blobShard) unlink(e *blobEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func blobShardIndex(hash string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	var h uint32 = offset32
	for i := 0; i < len(hash); i++ {
		h ^= uint32(hash[i])
		h *= prime32
	}
	return h & blobShardMask
}
