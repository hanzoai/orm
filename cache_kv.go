package orm

import (
	"context"
	"encoding/binary"
	"strings"
	"sync"
	"time"

	kv "hanzo.ai/kv"
)

const (
	defaultKVPoolSize      = 64
	defaultKVMinIdleConns  = 8
	defaultKVEpochCacheTTL = 250 * time.Millisecond
)

// kvVersionedSetScript atomically sets an entity payload and its 8-byte big-endian version
// only when the incoming version is strictly greater than the stored version.
// Comparing equal-length 8-byte big-endian strings preserves exact uint64 ordering in Lua 5.1.
var kvVersionedSetScript = kv.NewScript(`
local cur = redis.call('GET', KEYS[2])
if cur and #cur == 8 and ARGV[1] <= cur then
	return 0
end
local ttl = tonumber(ARGV[3])
if ttl > 0 then
	redis.call('SET', KEYS[1], ARGV[2], 'PX', ttl)
	redis.call('SET', KEYS[2], ARGV[1], 'PX', ttl)
else
	redis.call('SET', KEYS[1], ARGV[2])
	redis.call('SET', KEYS[2], ARGV[1])
end
return 1
`)

// KVCache is a Hanzo KV-backed cache layer using hanzo.ai/kv.
type KVCache struct {
	client        *kv.Client
	prefix        string
	epochCacheTTL time.Duration
	epochCache    sync.Map // kind string -> *kvEpochEntry
}

type kvEpochEntry struct {
	epoch     uint64
	expiresAt int64 // UnixNano
}

var (
	_ CacheLayer          = (*KVCache)(nil)
	_ BatchCacheLayer     = (*KVCache)(nil)
	_ VersionedCacheLayer = (*KVCache)(nil)
)

// KVCacheConfig configures the Hanzo KV cache backend. Addr may be either a
// host:port pair or a full KV URL (e.g. zap://kv.zt, zap://127.0.0.1:9999,
// kv://host:6379/0, kvs://host:6379/0).
type KVCacheConfig struct {
	Addr          string
	Password      string
	DB            int
	Prefix        string        // key prefix, default "orm"
	PoolSize      int           // connection pool size, default 64
	MinIdleConns  int           // minimum idle connections, default 8
	EpochCacheTTL time.Duration // local kind-epoch cache TTL, default 250ms
}

func kvOptionsFromConfig(cfg KVCacheConfig) (*kv.Options, error) {
	poolSize := cfg.PoolSize
	if poolSize <= 0 {
		poolSize = defaultKVPoolSize
	}
	minIdle := cfg.MinIdleConns
	if minIdle <= 0 {
		minIdle = defaultKVMinIdleConns
	}
	if minIdle > poolSize {
		minIdle = poolSize
	}

	addr := strings.TrimSpace(cfg.Addr)
	if strings.Contains(addr, "://") {
		opts, err := kv.ParseURL(addr)
		if err != nil {
			return nil, err
		}
		if cfg.Password != "" {
			opts.Password = cfg.Password
		}
		if cfg.DB != 0 {
			opts.DB = cfg.DB
		}
		if cfg.PoolSize > 0 {
			opts.PoolSize = cfg.PoolSize
		} else if opts.PoolSize <= 0 {
			opts.PoolSize = defaultKVPoolSize
		}
		if cfg.MinIdleConns > 0 {
			opts.MinIdleConns = cfg.MinIdleConns
		} else if opts.MinIdleConns <= 0 {
			opts.MinIdleConns = defaultKVMinIdleConns
		}
		if opts.MinIdleConns > opts.PoolSize {
			opts.MinIdleConns = opts.PoolSize
		}
		return opts, nil
	}

	return &kv.Options{
		Addr:         addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     poolSize,
		MinIdleConns: minIdle,
	}, nil
}

// NewKVCache creates a new Hanzo KV cache layer.
func NewKVCache(cfg KVCacheConfig) (*KVCache, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = CacheKeyPrefix
	}
	if cfg.EpochCacheTTL <= 0 {
		cfg.EpochCacheTTL = defaultKVEpochCacheTTL
	}

	opts, err := kvOptionsFromConfig(cfg)
	if err != nil {
		return nil, err
	}

	client := kv.NewClient(opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, err
	}

	return &KVCache{
		client:        client,
		prefix:        cfg.Prefix,
		epochCacheTTL: cfg.EpochCacheTTL,
	}, nil
}

// NewKVCacheFromClient creates a KVCache from an existing kv.Client.
func NewKVCacheFromClient(client *kv.Client, prefix string) *KVCache {
	if prefix == "" {
		prefix = CacheKeyPrefix
	}
	return &KVCache{
		client:        client,
		prefix:        prefix,
		epochCacheTTL: defaultKVEpochCacheTTL,
	}
}

func (c *KVCache) key(parts ...string) string {
	switch len(parts) {
	case 0:
		return c.prefix
	case 1:
		return c.prefix + ":" + parts[0]
	case 2:
		return c.prefix + ":" + parts[0] + ":" + parts[1]
	}
	n := len(c.prefix)
	for _, p := range parts {
		n += 1 + len(p)
	}
	var k strings.Builder
	k.Grow(n)
	k.WriteString(c.prefix)
	for _, p := range parts {
		k.WriteByte(':')
		k.WriteString(p)
	}
	return k.String()
}

func (c *KVCache) entityKey(kind, id string) string {
	return c.prefix + ":" + kind + ":" + id
}

func (c *KVCache) genKey(kind string) string {
	return c.prefix + ":" + kind + ":gen"
}

func (c *KVCache) versionKey(kind, id string) string {
	return c.prefix + ":" + kind + ":" + id + ":v"
}

func (c *KVCache) queryKey(kind string, epoch uint64, queryHash string) string {
	return epochQueryKey(c.prefix, kind, epoch, queryHash)
}

func (c *KVCache) kindEpoch(ctx context.Context, kind string) (uint64, error) {
	now := time.Now().UnixNano()
	if v, ok := c.epochCache.Load(kind); ok {
		entry := v.(*kvEpochEntry)
		if now <= entry.expiresAt {
			return entry.epoch, nil
		}
	}

	val, err := c.client.Get(ctx, c.genKey(kind)).Uint64()
	if err == kv.Nil {
		val = 0
		err = nil
	}
	if err != nil {
		return 0, err
	}

	if c.epochCacheTTL > 0 {
		c.epochCache.Store(kind, &kvEpochEntry{
			epoch:     val,
			expiresAt: deadlineNano(now, c.epochCacheTTL),
		})
	}
	return val, nil
}

func (c *KVCache) storeLocalEpoch(kind string, gen int64) {
	if c.epochCacheTTL > 0 && gen >= 0 {
		c.epochCache.Store(kind, &kvEpochEntry{
			epoch:     uint64(gen),
			expiresAt: deadlineNano(time.Now().UnixNano(), c.epochCacheTTL),
		})
		return
	}
	c.epochCache.Delete(kind)
}

func (c *KVCache) GetEntity(ctx context.Context, kind, id string) ([]byte, bool, error) {
	val, err := c.client.Get(ctx, c.entityKey(kind, id)).Bytes()
	if err == kv.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (c *KVCache) SetEntity(ctx context.Context, kind, id string, data []byte, ttl time.Duration) error {
	return c.client.Set(ctx, c.entityKey(kind, id), data, ttl).Err()
}

// GetEntities fetches multiple entities for a kind in a single MGET round-trip.
func (c *KVCache) GetEntities(ctx context.Context, kind string, ids []string) (map[string][]byte, error) {
	if len(ids) == 0 {
		return map[string][]byte{}, nil
	}
	base := c.prefix + ":" + kind + ":"
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = base + id
	}
	vals, err := c.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	result := make(map[string][]byte, len(ids))
	for i, v := range vals {
		if v == nil || i >= len(ids) {
			continue
		}
		switch raw := v.(type) {
		case string:
			result[ids[i]] = []byte(raw)
		case []byte:
			result[ids[i]] = raw
		}
	}
	return result, nil
}

// SetEntities writes multiple entities for a kind in a single pipelined round-trip.
func (c *KVCache) SetEntities(ctx context.Context, kind string, items map[string][]byte, ttl time.Duration) error {
	if len(items) == 0 {
		return nil
	}
	base := c.prefix + ":" + kind + ":"
	pipe := c.client.Pipeline()
	for id, data := range items {
		pipe.Set(ctx, base+id, data, ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// SetEntityVersioned atomically writes data via server-side Lua CAS only when version > stored version.
func (c *KVCache) SetEntityVersioned(ctx context.Context, kind, id string, version uint64, data []byte, ttl time.Duration) (bool, error) {
	var verBuf [8]byte
	binary.BigEndian.PutUint64(verBuf[:], version)

	ttlMs := ttl.Milliseconds()
	if ttl > 0 && ttlMs == 0 {
		ttlMs = 1
	}

	res, err := kvVersionedSetScript.Run(
		ctx,
		c.client,
		[]string{c.entityKey(kind, id), c.versionKey(kind, id)},
		string(verBuf[:]),
		data,
		ttlMs,
	).Int64()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

// InvalidateEntity deletes the entity key and bumps the kind epoch in a single pipelined round-trip.
func (c *KVCache) InvalidateEntity(ctx context.Context, kind, id string) error {
	pipe := c.client.Pipeline()
	pipe.Del(ctx, c.entityKey(kind, id))
	incrCmd := pipe.Incr(ctx, c.genKey(kind))
	if _, err := pipe.Exec(ctx); err != nil {
		c.epochCache.Delete(kind)
		return err
	}
	if gen, err := incrCmd.Int64(); err == nil {
		c.storeLocalEpoch(kind, gen)
	} else {
		c.epochCache.Delete(kind)
	}
	return nil
}

// InvalidateKind invalidates all cached queries for kind in O(1) via a single INCR command.
func (c *KVCache) InvalidateKind(ctx context.Context, kind string) error {
	gen, err := c.client.Incr(ctx, c.genKey(kind)).Int64()
	if err != nil {
		c.epochCache.Delete(kind)
		return err
	}
	c.storeLocalEpoch(kind, gen)
	return nil
}

func (c *KVCache) GetQuery(ctx context.Context, kind, queryHash string) ([]byte, bool, error) {
	epoch, err := c.kindEpoch(ctx, kind)
	if err != nil {
		return nil, false, err
	}
	val, err := c.client.Get(ctx, c.queryKey(kind, epoch, queryHash)).Bytes()
	if err == kv.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (c *KVCache) SetQuery(ctx context.Context, kind, queryHash string, data []byte, ttl time.Duration) error {
	epoch, err := c.kindEpoch(ctx, kind)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, c.queryKey(kind, epoch, queryHash), data, ttl).Err()
}

func (c *KVCache) Close() error {
	c.epochCache.Range(func(k, _ any) bool {
		c.epochCache.Delete(k)
		return true
	})
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}
