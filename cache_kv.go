package orm

import (
	"context"
	"strings"
	"time"

	kv "github.com/hanzokv/go/v9"
)

// KVCache is a Hanzo KV-backed cache layer using github.com/hanzokv/go/v9.
type KVCache struct {
	client *kv.Client
	prefix string
}

var _ CacheLayer = (*KVCache)(nil)

// KVCacheConfig configures the Hanzo KV cache backend. Addr may be either a
// host:port pair or a full KV URL (e.g. zap+pq://127.0.0.1:9182,
// zap+purepq://127.0.0.1:9182, kv://host:6379/0, kvs://host:6379/0).
type KVCacheConfig struct {
	Addr     string
	Password string
	DB       int
	Prefix   string // key prefix, default "orm"
	PoolSize int
}

func kvOptionsFromConfig(cfg KVCacheConfig) (*kv.Options, error) {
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
		} else if opts.PoolSize == 0 {
			opts.PoolSize = 10
		}
		return opts, nil
	}

	poolSize := cfg.PoolSize
	if poolSize == 0 {
		poolSize = 10
	}
	return &kv.Options{
		Addr:     addr,
		Password: cfg.Password,
		DB:       cfg.DB,
		PoolSize: poolSize,
	}, nil
}

// NewKVCache creates a new Hanzo KV cache layer.
func NewKVCache(cfg KVCacheConfig) (*KVCache, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = CacheKeyPrefix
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
		client: client,
		prefix: cfg.Prefix,
	}, nil
}

// NewKVCacheFromClient creates a KVCache from an existing kv.Client.
func NewKVCacheFromClient(client *kv.Client, prefix string) *KVCache {
	if prefix == "" {
		prefix = CacheKeyPrefix
	}
	return &KVCache{client: client, prefix: prefix}
}

func (c *KVCache) key(parts ...string) string {
	var k strings.Builder
	k.WriteString(c.prefix)
	for _, p := range parts {
		k.WriteString(":" + p)
	}
	return k.String()
}

func (c *KVCache) GetEntity(ctx context.Context, kind, id string) ([]byte, bool, error) {
	val, err := c.client.Get(ctx, c.key(kind, id)).Bytes()
	if err == kv.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (c *KVCache) SetEntity(ctx context.Context, kind, id string, data []byte, ttl time.Duration) error {
	return c.client.Set(ctx, c.key(kind, id), data, ttl).Err()
}

func (c *KVCache) InvalidateEntity(ctx context.Context, kind, id string) error {
	// Delete the entity
	c.client.Del(ctx, c.key(kind, id))
	// Invalidate all queries for this kind
	return c.InvalidateKind(ctx, kind)
}

func (c *KVCache) InvalidateKind(ctx context.Context, kind string) error {
	pattern := c.key(kind, "q", "*")
	iter := c.client.Scan(ctx, 0, pattern, 100).Iterator()
	var keys []string
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	if len(keys) > 0 {
		c.client.Del(ctx, keys...)
	}
	return iter.Err()
}

func (c *KVCache) GetQuery(ctx context.Context, kind, queryHash string) ([]byte, bool, error) {
	val, err := c.client.Get(ctx, c.key(kind, "q", queryHash)).Bytes()
	if err == kv.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (c *KVCache) SetQuery(ctx context.Context, kind, queryHash string, data []byte, ttl time.Duration) error {
	return c.client.Set(ctx, c.key(kind, "q", queryHash), data, ttl).Err()
}

func (c *KVCache) Close() error {
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}
