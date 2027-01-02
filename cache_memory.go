package orm

import (
	"context"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	memoryCacheShards     = 64
	memoryCacheShardMask  = memoryCacheShards - 1
	defaultMemoryCacheMax = 10000

	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

// MemoryCache is a 64-shard lock-striped in-memory LRU cache layer with O(1) kind invalidation.
type MemoryCache struct {
	shards      [memoryCacheShards]cacheShard
	kindEpochs  sync.Map // kind string -> *atomic.Uint64
	maxSize     int
	size        atomic.Int64
	accessClock atomic.Uint64 // monotonic counter used only when maxSize < memoryCacheShards
}

type cacheShard struct {
	mu           sync.Mutex
	entries      map[string]*cacheEntry
	tombstones   map[string]uint64
	head         *cacheEntry // most recently used
	tail         *cacheEntry // least recently used
	maxSize      int
	tombstoneCap int
	_            [16]byte // cache-line padding to reduce false sharing
}

type cacheEntry struct {
	key        string
	data       []byte
	expiresAt  int64 // UnixNano
	version    uint64
	lastAccess uint64
	prev       *cacheEntry
	next       *cacheEntry
}

var (
	_ CacheLayer          = (*MemoryCache)(nil)
	_ BatchCacheLayer     = (*MemoryCache)(nil)
	_ VersionedCacheLayer = (*MemoryCache)(nil)
)

// NewMemoryCache creates a new sharded in-memory LRU cache with the given maximum number of entries.
func NewMemoryCache(maxSize int) *MemoryCache {
	if maxSize <= 0 {
		maxSize = defaultMemoryCacheMax
	}
	c := &MemoryCache{
		maxSize: maxSize,
	}

	if maxSize < memoryCacheShards {
		// Small caches allow per-shard headroom up to maxSize and enforce exact global LRU cap.
		for i := 0; i < memoryCacheShards; i++ {
			c.shards[i] = cacheShard{
				entries:      make(map[string]*cacheEntry, 1),
				maxSize:      maxSize,
				tombstoneCap: 64,
			}
		}
		return c
	}

	baseCap := maxSize / memoryCacheShards
	rem := maxSize % memoryCacheShards
	for i := 0; i < memoryCacheShards; i++ {
		capI := baseCap
		if i < rem {
			capI++
		}
		tCap := capI * 2
		if tCap < 64 {
			tCap = 64
		}
		c.shards[i] = cacheShard{
			entries:      make(map[string]*cacheEntry, capI),
			maxSize:      capI,
			tombstoneCap: tCap,
		}
	}
	return c
}

func fnvHashString(h uint64, s string) uint64 {
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= fnvPrime64
	}
	return h
}

func shardIndex(key string) uint64 {
	return fnvHashString(fnvOffset64, key) & memoryCacheShardMask
}

func shardIndexBytes(key []byte) uint64 {
	h := fnvOffset64
	for _, b := range key {
		h ^= uint64(b)
		h *= fnvPrime64
	}
	return h & memoryCacheShardMask
}

func appendEntityKey(buf []byte, kind, id string) []byte {
	buf = append(buf, CacheKeyPrefix...)
	buf = append(buf, ':')
	buf = append(buf, kind...)
	buf = append(buf, ':')
	buf = append(buf, id...)
	return buf
}

func appendEpochQueryKey(buf []byte, prefix, kind string, epoch uint64, queryHash string) []byte {
	buf = append(buf, prefix...)
	buf = append(buf, ':')
	buf = append(buf, kind...)
	buf = append(buf, ":q:g"...)
	buf = strconv.AppendUint(buf, epoch, 10)
	buf = append(buf, ':')
	buf = append(buf, queryHash...)
	return buf
}

func deadlineNano(now int64, ttl time.Duration) int64 {
	if ttl <= 0 {
		return now - 1
	}
	if int64(ttl) > math.MaxInt64-now {
		return math.MaxInt64
	}
	return now + int64(ttl)
}

func epochQueryKey(prefix, kind string, epoch uint64, queryHash string) string {
	var buf [24]byte
	eb := strconv.AppendUint(buf[:0], epoch, 10)
	return prefix + ":" + kind + ":q:g" + string(eb) + ":" + queryHash
}

func (c *MemoryCache) kindEpoch(kind string) *atomic.Uint64 {
	if v, ok := c.kindEpochs.Load(kind); ok {
		return v.(*atomic.Uint64)
	}
	g := &atomic.Uint64{}
	actual, _ := c.kindEpochs.LoadOrStore(kind, g)
	return actual.(*atomic.Uint64)
}

func (s *cacheShard) pushFrontLocked(e *cacheEntry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	} else {
		s.tail = e
	}
	s.head = e
}

func (s *cacheShard) moveToFrontLocked(e *cacheEntry) {
	if s.head == e {
		return
	}
	if e.prev != nil {
		e.prev.next = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	}
	s.head = e
}

func (s *cacheShard) removeLocked(e *cacheEntry) {
	delete(s.entries, e.key)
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

func (s *cacheShard) recordTombstoneLocked(key string, version uint64) {
	if version == 0 {
		return
	}
	if s.tombstones == nil {
		s.tombstones = make(map[string]uint64, 8)
	} else if len(s.tombstones) >= s.tombstoneCap {
		clear(s.tombstones)
	}
	if prev, ok := s.tombstones[key]; !ok || version > prev {
		s.tombstones[key] = version
	}
}

func (s *cacheShard) evictTailLocked() *cacheEntry {
	e := s.tail
	if e == nil {
		return nil
	}
	s.removeLocked(e)
	if e.version > 0 {
		s.recordTombstoneLocked(e.key, e.version)
	}
	return e
}

func (c *MemoryCache) evictGlobalOverflow() {
	for c.size.Load() > int64(c.maxSize) {
		victimShard := -1
		var oldest uint64 = math.MaxUint64
		for i := 0; i < memoryCacheShards; i++ {
			s := &c.shards[i]
			s.mu.Lock()
			if s.tail != nil && s.tail.lastAccess < oldest {
				oldest = s.tail.lastAccess
				victimShard = i
			}
			s.mu.Unlock()
		}
		if victimShard < 0 {
			return
		}
		s := &c.shards[victimShard]
		s.mu.Lock()
		if s.evictTailLocked() != nil {
			c.size.Add(-1)
		}
		s.mu.Unlock()
	}
}

func (c *MemoryCache) getBytes(key []byte) ([]byte, bool) {
	now := time.Now().UnixNano()
	s := &c.shards[shardIndexBytes(key)]
	s.mu.Lock()
	e, ok := s.entries[string(key)]
	if !ok {
		s.mu.Unlock()
		return nil, false
	}
	if now > e.expiresAt {
		s.removeLocked(e)
		if e.version > 0 {
			s.recordTombstoneLocked(e.key, e.version)
		}
		s.mu.Unlock()
		c.size.Add(-1)
		return nil, false
	}
	s.moveToFrontLocked(e)
	if c.maxSize < memoryCacheShards {
		e.lastAccess = c.accessClock.Add(1)
	}
	data := e.data
	s.mu.Unlock()
	return data, true
}

func (c *MemoryCache) setBytes(key []byte, data []byte, ttl time.Duration) {
	now := time.Now().UnixNano()
	exp := deadlineNano(now, ttl)
	trackClock := c.maxSize < memoryCacheShards

	s := &c.shards[shardIndexBytes(key)]
	s.mu.Lock()
	delta := c.upsertBytesLocked(s, key, data, exp, trackClock)
	s.mu.Unlock()

	if delta != 0 {
		c.size.Add(delta)
	}
	if trackClock && c.size.Load() > int64(c.maxSize) {
		c.evictGlobalOverflow()
	}
}

func (c *MemoryCache) upsertBytesLocked(s *cacheShard, key []byte, data []byte, exp int64, trackClock bool) int64 {
	if e, ok := s.entries[string(key)]; ok {
		e.data = data
		e.expiresAt = exp
		s.moveToFrontLocked(e)
		if trackClock {
			e.lastAccess = c.accessClock.Add(1)
		}
		return 0
	}

	k := string(key)
	var ver uint64
	if s.tombstones != nil {
		if tv, ok := s.tombstones[k]; ok {
			ver = tv
			delete(s.tombstones, k)
		}
	}

	var delta int64
	if !trackClock && len(s.entries) >= s.maxSize {
		if s.evictTailLocked() != nil {
			delta--
		}
	}

	e := &cacheEntry{
		key:       k,
		data:      data,
		expiresAt: exp,
		version:   ver,
	}
	if trackClock {
		e.lastAccess = c.accessClock.Add(1)
	}
	s.entries[k] = e
	s.pushFrontLocked(e)
	delta++
	return delta
}

func (c *MemoryCache) GetEntity(_ context.Context, kind, id string) ([]byte, bool, error) {
	var keyBuf [128]byte
	data, ok := c.getBytes(appendEntityKey(keyBuf[:0], kind, id))
	return data, ok, nil
}

func (c *MemoryCache) SetEntity(_ context.Context, kind, id string, data []byte, ttl time.Duration) error {
	var keyBuf [128]byte
	c.setBytes(appendEntityKey(keyBuf[:0], kind, id), data, ttl)
	return nil
}

// GetEntities retrieves multiple entities for a kind, grouping lookups by shard to minimize lock acquisitions.
func (c *MemoryCache) GetEntities(_ context.Context, kind string, ids []string) (map[string][]byte, error) {
	n := len(ids)
	if n == 0 {
		return map[string][]byte{}, nil
	}

	var heads [memoryCacheShards]int
	for i := range heads {
		heads[i] = -1
	}
	var nextStack [128]int
	var next []int
	if n <= len(nextStack) {
		next = nextStack[:n]
	} else {
		next = make([]int, n)
	}
	var touched [memoryCacheShards]uint8
	touchedCount := 0

	baseHash := fnvHashString(fnvOffset64, CacheKeyPrefix)
	baseHash = (baseHash ^ ':') * fnvPrime64
	baseHash = fnvHashString(baseHash, kind)
	baseHash = (baseHash ^ ':') * fnvPrime64

	for i, id := range ids {
		idx := fnvHashString(baseHash, id) & memoryCacheShardMask
		if heads[idx] == -1 {
			touched[touchedCount] = uint8(idx)
			touchedCount++
		}
		next[i] = heads[idx]
		heads[idx] = i
	}

	now := time.Now().UnixNano()
	result := make(map[string][]byte, n)
	trackClock := c.maxSize < memoryCacheShards
	var removed int64

	var keyBuf [128]byte
	prefix := append(keyBuf[:0], CacheKeyPrefix...)
	prefix = append(prefix, ':')
	prefix = append(prefix, kind...)
	prefix = append(prefix, ':')
	prefixLen := len(prefix)

	for t := 0; t < touchedCount; t++ {
		sIdx := touched[t]
		s := &c.shards[sIdx]
		s.mu.Lock()
		for i := heads[sIdx]; i != -1; i = next[i] {
			k := append(prefix[:prefixLen], ids[i]...)
			e, ok := s.entries[string(k)]
			if !ok {
				continue
			}
			if now > e.expiresAt {
				s.removeLocked(e)
				removed++
				if e.version > 0 {
					s.recordTombstoneLocked(e.key, e.version)
				}
				continue
			}
			s.moveToFrontLocked(e)
			if trackClock {
				e.lastAccess = c.accessClock.Add(1)
			}
			result[ids[i]] = e.data
		}
		s.mu.Unlock()
	}

	if removed > 0 {
		c.size.Add(-removed)
	}
	return result, nil
}

// SetEntities caches multiple entities for a kind, grouping writes by shard.
func (c *MemoryCache) SetEntities(_ context.Context, kind string, items map[string][]byte, ttl time.Duration) error {
	n := len(items)
	if n == 0 {
		return nil
	}

	var heads [memoryCacheShards]int
	for i := range heads {
		heads[i] = -1
	}
	var (
		nextStack [128]int
		idStack   [128]string
		valStack  [128][]byte
		next      []int
		ids       []string
		vals      [][]byte
	)
	if n <= len(nextStack) {
		next = nextStack[:n]
		ids = idStack[:n]
		vals = valStack[:n]
	} else {
		next = make([]int, n)
		ids = make([]string, n)
		vals = make([][]byte, n)
	}
	var touched [memoryCacheShards]uint8
	touchedCount := 0

	baseHash := fnvHashString(fnvOffset64, CacheKeyPrefix)
	baseHash = (baseHash ^ ':') * fnvPrime64
	baseHash = fnvHashString(baseHash, kind)
	baseHash = (baseHash ^ ':') * fnvPrime64

	i := 0
	for id, data := range items {
		ids[i] = id
		vals[i] = data
		idx := fnvHashString(baseHash, id) & memoryCacheShardMask
		if heads[idx] == -1 {
			touched[touchedCount] = uint8(idx)
			touchedCount++
		}
		next[i] = heads[idx]
		heads[idx] = i
		i++
	}

	now := time.Now().UnixNano()
	exp := deadlineNano(now, ttl)
	trackClock := c.maxSize < memoryCacheShards
	var delta int64

	var keyBuf [128]byte
	prefix := append(keyBuf[:0], CacheKeyPrefix...)
	prefix = append(prefix, ':')
	prefix = append(prefix, kind...)
	prefix = append(prefix, ':')
	prefixLen := len(prefix)

	for t := 0; t < touchedCount; t++ {
		sIdx := touched[t]
		s := &c.shards[sIdx]
		s.mu.Lock()
		for j := heads[sIdx]; j != -1; j = next[j] {
			k := append(prefix[:prefixLen], ids[j]...)
			delta += c.upsertBytesLocked(s, k, vals[j], exp, trackClock)
		}
		s.mu.Unlock()
	}

	if delta != 0 {
		c.size.Add(delta)
	}
	if trackClock && c.size.Load() > int64(c.maxSize) {
		c.evictGlobalOverflow()
	}
	return nil
}

// SetEntityVersioned writes data only if version is strictly greater than the stored or tombstoned version.
func (c *MemoryCache) SetEntityVersioned(_ context.Context, kind, id string, version uint64, data []byte, ttl time.Duration) (bool, error) {
	var keyBuf [128]byte
	key := appendEntityKey(keyBuf[:0], kind, id)
	now := time.Now().UnixNano()
	exp := deadlineNano(now, ttl)
	trackClock := c.maxSize < memoryCacheShards

	s := &c.shards[shardIndexBytes(key)]
	s.mu.Lock()

	if e, ok := s.entries[string(key)]; ok {
		if version <= e.version {
			s.mu.Unlock()
			return false, nil
		}
		e.data = data
		e.expiresAt = exp
		e.version = version
		s.moveToFrontLocked(e)
		if trackClock {
			e.lastAccess = c.accessClock.Add(1)
		}
		s.mu.Unlock()
		return true, nil
	}

	if s.tombstones != nil {
		if tv, ok := s.tombstones[string(key)]; ok {
			if version <= tv {
				s.mu.Unlock()
				return false, nil
			}
			delete(s.tombstones, string(key))
		}
	}

	var delta int64
	if !trackClock && len(s.entries) >= s.maxSize {
		if s.evictTailLocked() != nil {
			delta--
		}
	}

	k := string(key)
	e := &cacheEntry{
		key:       k,
		data:      data,
		expiresAt: exp,
		version:   version,
	}
	if trackClock {
		e.lastAccess = c.accessClock.Add(1)
	}
	s.entries[k] = e
	s.pushFrontLocked(e)
	delta++
	s.mu.Unlock()

	if delta != 0 {
		c.size.Add(delta)
	}
	if trackClock && c.size.Load() > int64(c.maxSize) {
		c.evictGlobalOverflow()
	}
	return true, nil
}

func (c *MemoryCache) InvalidateEntity(_ context.Context, kind, id string) error {
	var keyBuf [128]byte
	key := appendEntityKey(keyBuf[:0], kind, id)
	s := &c.shards[shardIndexBytes(key)]
	s.mu.Lock()
	if e, ok := s.entries[string(key)]; ok {
		s.removeLocked(e)
		if e.version > 0 {
			s.recordTombstoneLocked(e.key, e.version)
		}
		s.mu.Unlock()
		c.size.Add(-1)
	} else {
		s.mu.Unlock()
	}

	// O(1) kind query invalidation via atomic epoch increment.
	c.kindEpoch(kind).Add(1)
	return nil
}

func (c *MemoryCache) InvalidateKind(_ context.Context, kind string) error {
	// O(1) kind query invalidation via atomic epoch increment.
	c.kindEpoch(kind).Add(1)
	return nil
}

func (c *MemoryCache) GetQuery(_ context.Context, kind, queryHash string) ([]byte, bool, error) {
	epoch := c.kindEpoch(kind).Load()
	var keyBuf [128]byte
	data, ok := c.getBytes(appendEpochQueryKey(keyBuf[:0], CacheKeyPrefix, kind, epoch, queryHash))
	return data, ok, nil
}

func (c *MemoryCache) SetQuery(_ context.Context, kind, queryHash string, data []byte, ttl time.Duration) error {
	epoch := c.kindEpoch(kind).Load()
	var keyBuf [128]byte
	c.setBytes(appendEpochQueryKey(keyBuf[:0], CacheKeyPrefix, kind, epoch, queryHash), data, ttl)
	return nil
}

func (c *MemoryCache) Close() error {
	for i := 0; i < memoryCacheShards; i++ {
		s := &c.shards[i]
		s.mu.Lock()
		n := len(s.entries)
		s.entries = make(map[string]*cacheEntry)
		s.tombstones = nil
		s.head = nil
		s.tail = nil
		s.mu.Unlock()
		if n > 0 {
			c.size.Add(-int64(n))
		}
	}
	c.kindEpochs.Range(func(k, _ any) bool {
		c.kindEpochs.Delete(k)
		return true
	})
	return nil
}

// Len returns the number of live entries in the cache.
func (c *MemoryCache) Len() int {
	n := c.size.Load()
	if n < 0 {
		return 0
	}
	return int(n)
}
