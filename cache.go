package orm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// CacheLayer provides read-through/write-through caching for entities and queries.
type CacheLayer interface {
	// GetEntity returns a cached entity, or false if not found.
	GetEntity(ctx context.Context, kind, id string) ([]byte, bool, error)

	// SetEntity caches an entity.
	SetEntity(ctx context.Context, kind, id string, data []byte, ttl time.Duration) error

	// InvalidateEntity removes a cached entity and all queries for its kind.
	InvalidateEntity(ctx context.Context, kind, id string) error

	// InvalidateKind removes all cached queries for a kind.
	InvalidateKind(ctx context.Context, kind string) error

	// GetQuery returns cached query results, or false if not found.
	GetQuery(ctx context.Context, kind, queryHash string) ([]byte, bool, error)

	// SetQuery caches query results.
	SetQuery(ctx context.Context, kind, queryHash string, data []byte, ttl time.Duration) error

	// Close releases resources.
	Close() error
}

// BatchCacheLayer is an optional extension for multi-key batch entity operations.
type BatchCacheLayer interface {
	// GetEntities returns all cached entities found for the given ids.
	GetEntities(ctx context.Context, kind string, ids []string) (map[string][]byte, error)

	// SetEntities caches multiple entities for a kind with a shared TTL.
	SetEntities(ctx context.Context, kind string, items map[string][]byte, ttl time.Duration) error
}

// VersionedCacheLayer is an optional extension for monotonic compare-and-swap entity writes.
type VersionedCacheLayer interface {
	// SetEntityVersioned writes data only if version is strictly greater than the stored version.
	// It returns true if the write was applied and false if a newer or equal version already exists.
	SetEntityVersioned(ctx context.Context, kind, id string, version uint64, data []byte, ttl time.Duration) (bool, error)
}

var errCoalescedPanic = errors.New("orm: coalesced fetch panicked")

// Coalescer collapses concurrent in-flight fetches for the same key into a single call.
type Coalescer struct {
	mu    sync.Mutex
	calls map[string]*flightCall
}

type flightCall struct {
	wg  sync.WaitGroup
	val []byte
	err error
}

// Do executes fn at most once for concurrent callers sharing key and returns the shared result.
func (g *Coalescer) Do(key string, fn func() ([]byte, error)) ([]byte, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*flightCall)
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err
	}
	c := &flightCall{}
	c.wg.Add(1)
	g.calls[key] = c
	g.mu.Unlock()

	completed := false
	defer func() {
		if !completed {
			c.err = errCoalescedPanic
		}
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		c.wg.Done()
	}()

	c.val, c.err = fn()
	completed = true
	return c.val, c.err
}

// DefaultEntityTTL is the default TTL for cached entities.
const DefaultEntityTTL = 5 * time.Minute

// DefaultQueryTTL is the default TTL for cached query results.
const DefaultQueryTTL = 1 * time.Minute

// CacheKeyPrefix is prepended to all cache keys.
const CacheKeyPrefix = "orm"

// EntityCacheKey returns the cache key for an entity.
func EntityCacheKey(namespace, kind, id string) string {
	if namespace == "" {
		return CacheKeyPrefix + ":" + kind + ":" + id
	}
	return CacheKeyPrefix + ":" + namespace + ":" + kind + ":" + id
}

// QueryCacheKey returns the cache key for a query.
func QueryCacheKey(namespace, kind, queryHash string) string {
	if namespace == "" {
		return CacheKeyPrefix + ":" + kind + ":q:" + queryHash
	}
	return CacheKeyPrefix + ":" + namespace + ":" + kind + ":q:" + queryHash
}

// HashQuery produces a deterministic hash of a query for cache keying.
func HashQuery(queryStr string) string {
	h := sha256.Sum256([]byte(queryStr))
	var out [16]byte
	hex.Encode(out[:], h[:8])
	return string(out[:])
}

type cacheHolder struct {
	layer CacheLayer
}

// global cache layer (nil = caching disabled)
var globalCache atomic.Pointer[cacheHolder]

// SetCache sets the global cache layer.
func SetCache(cache CacheLayer) {
	if cache == nil {
		globalCache.Store(nil)
		return
	}
	globalCache.Store(&cacheHolder{layer: cache})
}

// GetCache returns the global cache layer (may be nil).
func GetCache() CacheLayer {
	h := globalCache.Load()
	if h == nil {
		return nil
	}
	return h.layer
}
