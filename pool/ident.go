// Package pool provides a bounded, shared SQL connection-pool registry keyed by
// trust boundary (endpoint, role, isolation class, and credential digest).
//
// It eliminates per-tenant *sql.DB pool proliferation by multiplexing many
// tenants/schemas onto a single bounded *sql.DB per trust boundary, while
// enforcing:
//   - strict fail-closed schema/identifier validation and quoting against SQL injection,
//   - lazy physical connection establishment,
//   - bounded MaxOpenConns, MaxIdleConns, ConnMaxIdleTime, and ConnMaxLifetime,
//   - bounded wait queue backpressure and acquisition deadlines,
//   - per-tenant fairness caps to prevent noisy-neighbor starvation,
//   - pool saturation metrics, idle pool eviction, and checkout leak detection.
package pool

import (
	"errors"
	"fmt"
	"strings"
)

// MaxIdentLen is PostgreSQL's NAMEDATALEN - 1 identifier byte limit.
// Identifiers longer than 63 bytes are silently truncated by PostgreSQL, which
// could alias two distinct schema names onto one schema; we fail closed instead.
const MaxIdentLen = 63

// ErrInvalidIdentifier is returned when a schema or table identifier fails
// strict fail-closed validation.
var ErrInvalidIdentifier = errors.New("pool: invalid SQL identifier")

// ValidateIdent strictly validates a PostgreSQL identifier (table, column, or
// schema base grammar): non-empty, <= 63 ASCII bytes, matching
// ^[A-Za-z_][A-Za-z0-9_]*$.
//
// Any quoting characters, whitespace, semicolons, dots, comment tokens, NUL
// bytes, or non-ASCII characters are rejected fail-closed.
func ValidateIdent(ident string) error {
	if ident == "" {
		return fmt.Errorf("%w: empty identifier", ErrInvalidIdentifier)
	}
	if len(ident) > MaxIdentLen {
		return fmt.Errorf("%w: length %d exceeds max %d", ErrInvalidIdentifier, len(ident), MaxIdentLen)
	}
	for i := 0; i < len(ident); i++ {
		c := ident[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isLetter {
				return fmt.Errorf("%w: must start with ASCII letter or underscore", ErrInvalidIdentifier)
			}
			continue
		}
		if !isLetter && !isDigit {
			return fmt.Errorf("%w: contains disallowed byte 0x%02x", ErrInvalidIdentifier, c)
		}
	}
	return nil
}

// ValidateSchema validates a tenant schema identifier. In addition to
// ValidateIdent, it refuses PostgreSQL system schemas (pg_* and
// information_schema) so tenant traffic can never target catalog schemas.
func ValidateSchema(schema string) error {
	if err := ValidateIdent(schema); err != nil {
		return err
	}
	lower := strings.ToLower(schema)
	if strings.HasPrefix(lower, "pg_") || lower == "information_schema" {
		return fmt.Errorf("%w: reserved system schema %q", ErrInvalidIdentifier, schema)
	}
	return nil
}

// QuoteIdent validates ident and returns it wrapped in PostgreSQL double quotes.
func QuoteIdent(ident string) (string, error) {
	if err := ValidateIdent(ident); err != nil {
		return "", err
	}
	return `"` + ident + `"`, nil
}

// QuoteSchema validates schema (rejecting system schemas) and returns it
// wrapped in PostgreSQL double quotes.
func QuoteSchema(schema string) (string, error) {
	if err := ValidateSchema(schema); err != nil {
		return "", err
	}
	return `"` + schema + `"`, nil
}

// QualifyTable validates schema and table and returns "<schema>"."<table>".
func QualifyTable(schema, table string) (string, error) {
	qs, err := QuoteSchema(schema)
	if err != nil {
		return "", err
	}
	qt, err := QuoteIdent(table)
	if err != nil {
		return "", err
	}
	return qs + "." + qt, nil
}

// QualifyObject validates schema and a schema-scoped object name (table, view,
// sequence, index, or routine) and returns "<schema>"."<object>".
func QualifyObject(schema, object string) (string, error) {
	return QualifyTable(schema, object)
}

// QualifyColumn validates schema, table, and column and returns
// "<schema>"."<table>"."<column>" for explicit qualified SQL references.
func QualifyColumn(schema, table, column string) (string, error) {
	qt, err := QualifyTable(schema, table)
	if err != nil {
		return "", err
	}
	qc, err := QuoteIdent(column)
	if err != nil {
		return "", err
	}
	return qt + "." + qc, nil
}

