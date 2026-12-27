package db

import (
	"strconv"
	"strings"
	"sync/atomic"
	"unicode"
	"unicode/utf8"
)

var idCounter atomic.Uint64

// QueryFilter holds a filter condition.
type QueryFilter struct {
	Field string
	Op    string
	Value any
}

// QueryOrder holds an order directive.
type QueryOrder struct {
	Field string
	Desc  bool
}

// ParseFilterString parses "Field=" into field and operator.
// ParseFilterString splits "field op" — the Datastore spelling, where the operator
// rides on the end of the string and is separated from the field by a space.
//
// That space is not decoration and it must be cut. It used to survive into the
// field, so `Filter("model =", v)` looked for the property `"model "`, which no
// entity has: json_extract returned NULL, the predicate matched nothing, and the
// query answered ZERO ROWS with no error. Every filtered read in this package was
// empty, and empty is what an honest "no matches" looks like — so nothing reported
// it. Trim both ends; a caller who writes extra spaces means the field.
func ParseFilterString(s string) (field, op string) {
	s = strings.TrimSpace(s)
	// Longest first: ">=" must not be read as ">" with a stray "=" on the field.
	for _, opStr := range []string{">=", "<=", "!=", "=", ">", "<"} {
		if before, ok := strings.CutSuffix(s, opStr); ok {
			return strings.TrimSpace(before), opStr
		}
	}
	return s, "="
}

// NormalizeOp converts operators to SQL.
func NormalizeOp(op string) string {
	switch op {
	case "=", "==":
		return "="
	case "!=", "<>":
		return "!="
	case ">", ">=", "<", "<=":
		return op
	default:
		return "="
	}
}

// ToJSONFieldName converts a Go struct field name (PascalCase) to its JSON
// equivalent (camelCase) by lowercasing the first letter of each path segment.
// Handles nested paths like "Account.TransactionHash" → "account.transactionHash".
//
// It also drops every character a JSON field path cannot contain, because the
// result is interpolated into a SQL string literal — json_extract(data, '$.X')
// — where a quote ENDS the literal and the rest is executed. Callers pass this
// straight from a query string: commerce's generic REST list helper does
// .Order(c.Query("sort")) for every entity it serves. Without the filter,
// ?sort=x') UNION SELECT name FROM sqlite_master -- closed the literal and
// appended a working UNION.
//
// Filtering rather than rejecting keeps the signature and fails CLOSED: a name
// that had illegal characters becomes a field that does not exist, so a filter
// on it matches no rows and an ORDER BY on it sorts every row equally. A field
// path is identifier segments joined by dots and never needed anything else.
func ToJSONFieldName(field string) string {
	if field == "" {
		return field
	}

	// Fast path: check if field is already clean ASCII with lowercase segment starts (0 allocs).
	clean := true
	segStart := true
	for i := 0; i < len(field); i++ {
		c := field[i]
		if c == '.' {
			segStart = true
			continue
		}
		if c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') {
			segStart = false
			continue
		}
		if c >= 'A' && c <= 'Z' && !segStart {
			continue
		}
		clean = false
		break
	}
	if clean {
		return field
	}

	var b strings.Builder
	b.Grow(len(field))
	segStart = true
	for i := 0; i < len(field); i++ {
		c := field[i]
		if c == '.' {
			b.WriteByte('.')
			segStart = true
			continue
		}
		if c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') {
			b.WriteByte(c)
			segStart = false
		} else if c >= 'A' && c <= 'Z' {
			if segStart {
				b.WriteByte(c + ('a' - 'A'))
				segStart = false
			} else {
				b.WriteByte(c)
			}
		}
	}
	return b.String()
}

// LowercaseFirst lowercases the first character of a string.
func LowercaseFirst(s string) string {
	if s == "" {
		return s
	}
	c := s[0]
	if c < 0x80 {
		if c >= 'A' && c <= 'Z' {
			var b strings.Builder
			b.Grow(len(s))
			b.WriteByte(c + ('a' - 'A'))
			b.WriteString(s[1:])
			return b.String()
		}
		return s
	}
	r, size := utf8.DecodeRuneInString(s)
	lr := unicode.ToLower(r)
	if lr == r {
		return s
	}
	return string(lr) + s[size:]
}

// newStringID allocates the string ID of a key the store assigns itself: the
// wall-clock nanosecond with a process-local sequence appended, e.g.
// "17847909129933610000001". Keys come out roughly time-ordered, which is why
// it is a clock and not a UUID.
//
// It is unique WITHIN A PROCESS ONLY, and deliberately unexported so nothing
// outside this package can mistake it for a general ID generator. Two
// processes that read the same nanosecond and are at the same point in their
// own sequence produce the same value; the counter is per-process and wraps at
// 10000. Anything that must be unique across processes wants a UUID
// (uuid.NewString), not this. Callers that need a store-assigned key should go
// through NewIncompleteKey or AllocateIDs.
func newStringID() string {
	seq := idCounter.Add(1) % 10000
	var buf [32]byte
	b := strconv.AppendInt(buf[:0], timeNow().UnixNano(), 10)
	b = append(b,
		byte('0'+seq/1000),
		byte('0'+(seq/100)%10),
		byte('0'+(seq/10)%10),
		byte('0'+seq%10),
	)
	return string(b)
}

// DecodeCursor parses a cursor string.
func DecodeCursor(s string) (Cursor, error) {
	return &SimpleCursor{ID: s}, nil
}

// SimpleCursor is a basic cursor implementation.
type SimpleCursor struct {
	ID     string
	Offset int
}

func (c *SimpleCursor) String() string {
	return c.ID
}
