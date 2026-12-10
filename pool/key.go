package pool

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// DefaultIsolationClass is the default isolation class used when none is specified.
const DefaultIsolationClass = "default"

// Key uniquely identifies a shared connection-pool trust boundary.
//
// Pools are NEVER shared across different endpoints, database roles,
// isolation classes (e.g., "default" vs "described" vs "admin" vs "readonly"),
// or credential/option digests.
type Key struct {
	// Endpoint is the normalized target host:port/database (never contains secrets).
	Endpoint string
	// Role is the database user/role name.
	Role string
	// IsolationClass separates incompatible pool classes (e.g. "default", "described", "admin", "locks").
	IsolationClass string
	// CredHash is a SHA-256 hex digest of the full canonical DSN/credentials and
	// connection parameters, ensuring distinct passwords, TLS modes, or runtime
	// parameters never share a pool.
	CredHash string
}

// Validate ensures the pool key has the required fields for safe isolation.
func (k Key) Validate() error {
	if strings.TrimSpace(k.Endpoint) == "" {
		return errors.New("pool: key requires non-empty Endpoint")
	}
	if strings.TrimSpace(k.IsolationClass) == "" {
		return errors.New("pool: key requires non-empty IsolationClass")
	}
	if strings.TrimSpace(k.CredHash) == "" {
		return errors.New("pool: key requires non-empty CredHash")
	}
	return nil
}

// String returns a redacted human-readable representation safe for logs and metrics.
func (k Key) String() string {
	short := k.CredHash
	if len(short) > 12 {
		short = short[:12]
	}
	return fmt.Sprintf("%s role=%s class=%s cred=%s", k.Endpoint, k.Role, k.IsolationClass, short)
}

// KeyFromDSN parses a PostgreSQL URL (postgres://, postgresql://, or
// postgresql+<dialect>://) or libpq key=value DSN into a redacted Key.
//
// Credentials and TLS/runtime query parameters are hashed into CredHash and
// never appear in Endpoint or String().
func KeyFromDSN(dsn, isolationClass string) (Key, error) {
	raw := strings.TrimSpace(dsn)
	if raw == "" {
		return Key{}, errors.New("pool: DSN is empty")
	}
	if strings.TrimSpace(isolationClass) == "" {
		isolationClass = DefaultIsolationClass
	}
	sum := sha256.Sum256([]byte(raw))
	credHash := hex.EncodeToString(sum[:])

	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return Key{}, fmt.Errorf("pool: invalid DSN URL: %w", err)
		}
		scheme, _, _ := strings.Cut(strings.ToLower(u.Scheme), "+")
		if scheme != "postgres" && scheme != "postgresql" {
			return Key{}, fmt.Errorf("pool: unsupported DSN scheme %q", u.Scheme)
		}
		host := u.Host
		if host == "" {
			host = u.Query().Get("host")
		}
		if host == "" {
			return Key{}, errors.New("pool: DSN missing host")
		}
		dbName := strings.TrimPrefix(u.Path, "/")
		role := ""
		if u.User != nil {
			role = u.User.Username()
		}
		if role == "" {
			role = u.Query().Get("user")
		}
		endpoint := host
		if dbName != "" {
			endpoint += "/" + dbName
		}
		return Key{
			Endpoint:       endpoint,
			Role:           role,
			IsolationClass: isolationClass,
			CredHash:       credHash,
		}, nil
	}

	// Libpq key=value DSN format (e.g., "host=/tmp/pg port=5432 user=app dbname=mydb sslmode=disable").
	kv := parseLibpqKV(raw)
	host := kv["host"]
	if host == "" {
		host = kv["hostaddr"]
	}
	if host == "" {
		return Key{}, errors.New("pool: libpq DSN missing host")
	}
	port := kv["port"]
	dbName := kv["dbname"]
	role := kv["user"]
	endpoint := host
	if port != "" {
		endpoint += ":" + port
	}
	if dbName != "" {
		endpoint += "/" + dbName
	}
	return Key{
		Endpoint:       endpoint,
		Role:           role,
		IsolationClass: isolationClass,
		CredHash:       credHash,
	}, nil
}

// parseLibpqKV parses space-separated key=value pairs (with optional single-quoted values).
func parseLibpqKV(s string) map[string]string {
	out := make(map[string]string)
	i := 0
	n := len(s)
	for i < n {
		for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
			i++
		}
		if i >= n {
			break
		}
		kStart := i
		for i < n && s[i] != '=' && s[i] != ' ' && s[i] != '\t' {
			i++
		}
		key := strings.ToLower(s[kStart:i])
		if i >= n || s[i] != '=' {
			for i < n && s[i] != ' ' && s[i] != '\t' {
				i++
			}
			continue
		}
		i++ // skip '='
		var val strings.Builder
		if i < n && s[i] == '\'' {
			i++ // skip opening quote
			for i < n {
				if s[i] == '\\' && i+1 < n {
					i++
					val.WriteByte(s[i])
					i++
					continue
				}
				if s[i] == '\'' {
					i++
					break
				}
				val.WriteByte(s[i])
				i++
			}
		} else {
			vStart := i
			for i < n && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' {
				i++
			}
			val.WriteString(s[vStart:i])
		}
		if key != "" {
			out[key] = val.String()
		}
	}
	return out
}
