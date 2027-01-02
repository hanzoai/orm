package orm

import (
	"strings"
	"testing"
)

func TestKVOptionsFromConfig(t *testing.T) {
	t.Run("plain host port", func(t *testing.T) {
		opts, err := kvOptionsFromConfig(KVCacheConfig{
			Addr:     "127.0.0.1:6379",
			Password: "pw",
			DB:       2,
		})
		if err != nil {
			t.Fatalf("kvOptionsFromConfig(host:port): %v", err)
		}
		if opts.Addr != "127.0.0.1:6379" || opts.Password != "pw" || opts.DB != 2 || opts.PoolSize != defaultKVPoolSize {
			t.Fatalf("unexpected opts: %+v", opts)
		}
	})

	t.Run("kv URL parsed with defaults and overrides", func(t *testing.T) {
		opts, err := kvOptionsFromConfig(KVCacheConfig{
			Addr: "kv://:urlpw@kv.internal:6379/3?pool_size=20",
		})
		if err != nil {
			t.Fatalf("kvOptionsFromConfig(kv URL): %v", err)
		}
		if opts.Addr != "kv.internal:6379" || opts.Password != "urlpw" || opts.DB != 3 || opts.PoolSize != 20 {
			t.Fatalf("unexpected URL opts: %+v", opts)
		}

		overridden, err := kvOptionsFromConfig(KVCacheConfig{
			Addr:     "kv://:urlpw@kv.internal:6379/3",
			Password: "override",
			DB:       5,
			PoolSize: 32,
		})
		if err != nil {
			t.Fatalf("kvOptionsFromConfig(kv URL overrides): %v", err)
		}
		if overridden.Addr != "kv.internal:6379" || overridden.Password != "override" || overridden.DB != 5 || overridden.PoolSize != 32 {
			t.Fatalf("unexpected overridden opts: %+v", overridden)
		}
	})

	t.Run("malformed URL fails closed", func(t *testing.T) {
		if _, err := kvOptionsFromConfig(KVCacheConfig{Addr: "://not-a-url"}); err == nil {
			t.Fatal("expected error for malformed URL, got nil")
		}
	})

	t.Run("zap URL routed through kv.ParseURL", func(t *testing.T) {
		opts, err := kvOptionsFromConfig(KVCacheConfig{
			Addr:     "zap://127.0.0.1:9999/2",
			Password: "secret",
			PoolSize: 24,
		})
		if err == nil {
			if opts.Addr != "127.0.0.1:9999" || opts.DB != 2 || opts.Password != "secret" || opts.PoolSize != 24 {
				t.Fatalf("unexpected ZAP opts: %+v", opts)
			}
			return
		}
		if !strings.Contains(err.Error(), "invalid URL scheme") {
			t.Fatalf("unexpected error for zap URL: %v", err)
		}
	})
}
