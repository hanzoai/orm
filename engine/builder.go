package engine

import (
	"strconv"
	"strings"
	"sync"
)

// condition represents a WHERE clause fragment.
type condition struct {
	query string
	args  []any
	or    bool // true = OR, false = AND
}

// orderClause represents an ORDER BY clause fragment.
type orderClause struct {
	col  string
	desc bool
}

// joinClause represents a JOIN clause.
type joinClause struct {
	joinType string
	table    string
	cond     string
	args     []any
}

// Cond is the interface for building complex conditions.
type Cond interface {
	WriteTo(w *Builder) error
}

// Builder assembles SQL queries with proper parameter binding.
type Builder struct {
	buf    strings.Builder
	args   []any
	driver string // "postgres", "sqlite", "mysql"
	pcount int    // parameter counter for $1, $2 etc.
}

var builderPool = sync.Pool{
	New: func() any {
		return &Builder{args: make([]any, 0, 8)}
	},
}

func acquireBuilder(driver string) *Builder {
	b := builderPool.Get().(*Builder)
	b.driver = driver
	b.pcount = 0
	b.buf.Reset()
	b.args = b.args[:0]
	return b
}

func releaseBuilder(b *Builder) {
	clear(b.args)
	if cap(b.args) > 64 {
		b.args = make([]any, 0, 8)
	} else {
		b.args = b.args[:0]
	}
	b.pcount = 0
	if b.buf.Cap() > 4096 {
		b.buf = strings.Builder{}
	} else {
		b.buf.Reset()
	}
	builderPool.Put(b)
}

// NewBuilder creates a builder for the given driver.
func NewBuilder(driver string) *Builder {
	return &Builder{driver: driver}
}

// WriteString appends raw SQL text.
func (b *Builder) WriteString(s string) {
	b.buf.WriteString(s)
}

// Append appends a single byte.
func (b *Builder) Append(c byte) {
	b.buf.WriteByte(c)
}

// WriteArg appends a placeholder and records the argument.
func (b *Builder) WriteArg(arg any) {
	b.pcount++
	if b.driver == "postgres" {
		b.buf.WriteByte('$')
		var tmp [20]byte
		b.buf.Write(strconv.AppendInt(tmp[:0], int64(b.pcount), 10))
	} else {
		b.buf.WriteByte('?')
	}
	b.args = append(b.args, arg)
}

// String returns the assembled SQL.
func (b *Builder) String() string {
	return b.buf.String()
}

// Args returns the collected arguments.
func (b *Builder) Args() []any {
	return b.args
}

// Reset clears the builder for reuse.
func (b *Builder) Reset() {
	b.buf.Reset()
	b.args = b.args[:0]
	b.pcount = 0
}

// buildConditions assembles WHERE conditions into SQL.
func buildConditions(b *Builder, conds []condition) {
	for i, c := range conds {
		if i > 0 {
			if c.or {
				b.WriteString(" OR ")
			} else {
				b.WriteString(" AND ")
			}
		}
		// Replace ? placeholders with driver-specific ones directly into b.buf
		if b.driver == "postgres" {
			writeReplacePlaceholders(&b.buf, c.query, &b.pcount)
		} else {
			b.WriteString(c.query)
		}
		b.args = append(b.args, c.args...)
	}
}

// writeReplacePlaceholders writes query to dst, replacing ? with $N.
func writeReplacePlaceholders(dst *strings.Builder, query string, counter *int) {
	var tmp [20]byte
	for {
		idx := strings.IndexByte(query, '?')
		if idx < 0 {
			dst.WriteString(query)
			return
		}
		dst.WriteString(query[:idx])
		*counter++
		dst.WriteByte('$')
		dst.Write(strconv.AppendInt(tmp[:0], int64(*counter), 10))
		query = query[idx+1:]
	}
}

// replacePlaceholders converts ? to $N for PostgreSQL.
func replacePlaceholders(query string, counter *int) string {
	if strings.IndexByte(query, '?') < 0 {
		return query
	}
	var result strings.Builder
	result.Grow(len(query) + 8)
	writeReplacePlaceholders(&result, query, counter)
	return result.String()
}

// buildIn generates an IN clause: "col IN (?, ?, ?)"
func buildIn(col string, args []any) condition {
	if len(args) == 0 {
		return condition{query: "1=0"} // empty IN always false
	}

	// Flatten: if a single slice argument was passed, expand it
	expanded := flattenArgs(args)
	if len(expanded) == 0 {
		return condition{query: "1=0"}
	}

	var b strings.Builder
	b.Grow(len(col) + 6 + len(expanded)*3)
	b.WriteString(col)
	b.WriteString(" IN (")
	for i := range expanded {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('?')
	}
	b.WriteByte(')')

	return condition{
		query: b.String(),
		args:  expanded,
	}
}

// buildNotIn generates a NOT IN clause.
func buildNotIn(col string, args []any) condition {
	if len(args) == 0 {
		return condition{query: "1=1"} // empty NOT IN always true
	}

	expanded := flattenArgs(args)
	if len(expanded) == 0 {
		return condition{query: "1=1"}
	}

	var b strings.Builder
	b.Grow(len(col) + 10 + len(expanded)*3)
	b.WriteString(col)
	b.WriteString(" NOT IN (")
	for i := range expanded {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('?')
	}
	b.WriteByte(')')

	return condition{
		query: b.String(),
		args:  expanded,
	}
}

// buildBetween generates a BETWEEN clause.
func buildBetween(col string, low, high any) condition {
	return condition{
		query: col + " BETWEEN ? AND ?",
		args:  []any{low, high},
	}
}

// buildLike generates a LIKE clause.
func buildLike(col string, pattern string) condition {
	return condition{
		query: col + " LIKE ?",
		args:  []any{pattern},
	}
}

// buildIsNull generates an IS NULL clause.
func buildIsNull(col string) condition {
	return condition{query: col + " IS NULL"}
}

// buildIsNotNull generates an IS NOT NULL clause.
func buildIsNotNull(col string) condition {
	return condition{query: col + " IS NOT NULL"}
}

// Expr creates a raw SQL expression condition.
func Expr(sql string, args ...any) condition {
	return condition{query: sql, args: args}
}

// In creates an IN condition for use with Session.Where().
func In(col string, args ...any) condition {
	return buildIn(col, args)
}

// NotIn creates a NOT IN condition.
func NotIn(col string, args ...any) condition {
	return buildNotIn(col, args)
}

// Between creates a BETWEEN condition.
func Between(col string, low, high any) condition {
	return buildBetween(col, low, high)
}

// Like creates a LIKE condition.
func Like(col string, pattern string) condition {
	return buildLike(col, pattern)
}

// IsNull creates an IS NULL condition.
func IsNull(col string) condition {
	return buildIsNull(col)
}

// IsNotNull creates an IS NOT NULL condition.
func IsNotNull(col string) condition {
	return buildIsNotNull(col)
}

// Eq creates an equality condition: col = value.
func Eq(col string, value any) condition {
	return condition{
		query: col + " = ?",
		args:  []any{value},
	}
}

// Neq creates a not-equal condition: col != value.
func Neq(col string, value any) condition {
	return condition{
		query: col + " != ?",
		args:  []any{value},
	}
}

// Gt creates a greater-than condition: col > value.
func Gt(col string, value any) condition {
	return condition{
		query: col + " > ?",
		args:  []any{value},
	}
}

// Gte creates a greater-than-or-equal condition: col >= value.
func Gte(col string, value any) condition {
	return condition{
		query: col + " >= ?",
		args:  []any{value},
	}
}

// Lt creates a less-than condition: col < value.
func Lt(col string, value any) condition {
	return condition{
		query: col + " < ?",
		args:  []any{value},
	}
}

// Lte creates a less-than-or-equal condition: col <= value.
func Lte(col string, value any) condition {
	return condition{
		query: col + " <= ?",
		args:  []any{value},
	}
}

// flattenArgs expands a single slice argument into individual elements.
func flattenArgs(args []any) []any {
	if len(args) == 1 {
		v := args[0]
		switch val := v.(type) {
		case []int:
			out := make([]any, len(val))
			for i, x := range val {
				out[i] = x
			}
			return out
		case []int64:
			out := make([]any, len(val))
			for i, x := range val {
				out[i] = x
			}
			return out
		case []string:
			out := make([]any, len(val))
			for i, x := range val {
				out[i] = x
			}
			return out
		case []any:
			return val
		}
	}
	return args
}
