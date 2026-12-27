package tenant

import (
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"hanzo.ai/orm/query"
)

// Cond is a condition on rows. The set is closed — only the constructors in
// this package make one — because a condition is SQL, and SQL a caller wrote
// could name another org's rows.
type Cond interface {
	writeSQL(dst *strings.Builder, b *build) error
}

// Ref names a column as a value: the other side of a join's ON, or the outer
// row a subquery is correlated with.
type Ref string

// Precomputed parameter names and placeholders avoid heap allocations on the hot path.
var (
	paramNames  [64]string
	paramMarks  [64]string
	likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
)

func init() {
	for i := range paramNames {
		s := "p" + strconv.Itoa(i)
		paramNames[i] = s
		paramMarks[i] = "{:" + s + "}"
	}
}

// build is one statement being rendered: the store, the org it acts for ("" on
// the platform, where nothing is constrained), and its bound values.
type build struct {
	st     *store
	org    string
	params query.Params
}

func newBuild(st *store, org string) *build {
	return &build{st: st, org: org, params: make(query.Params, 8)}
}

// writeBind binds v and writes its placeholder directly into dst.
func (b *build) writeBind(dst *strings.Builder, v any) {
	n := len(b.params)
	if n < len(paramNames) {
		b.params[paramNames[n]] = value(v)
		dst.WriteString(paramMarks[n])
		return
	}
	name := "p" + strconv.Itoa(n)
	b.params[name] = value(v)
	dst.WriteString("{:")
	dst.WriteString(name)
	dst.WriteByte('}')
}

// writeScoped writes the tenant constraint on alias into dst, reporting whether
// anything was written (false on the platform scope).
func (b *build) writeScoped(dst *strings.Builder, alias string) bool {
	if b.org == "" {
		return false
	}
	b.params["org"] = b.org
	b.st.writeQuote(dst, alias)
	dst.WriteByte('.')
	b.st.writeQuote(dst, Column)
	dst.WriteString(" = {:org}")
	return true
}

// value converts v to what a driver binds: composite values — a slice other
// than []byte, a map, a struct that is not a time and has no Valuer — are
// stored as JSON text, which is also what the scanner decodes them from.
func value(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case string, int, int64, int32, int16, int8, uint, uint64, uint32, uint16, uint8, float64, float32, bool, []byte, time.Time:
		return x
	case *string:
		if x == nil {
			return nil
		}
		return *x
	case *int64:
		if x == nil {
			return nil
		}
		return *x
	case *int:
		if x == nil {
			return nil
		}
		return *x
	case *float64:
		if x == nil {
			return nil
		}
		return *x
	case *bool:
		if x == nil {
			return nil
		}
		return *x
	case driver.Valuer:
		return x
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return rv.Interface()
		}
	case reflect.Map, reflect.Array, reflect.Struct:
	default:
		return rv.Interface()
	}
	raw, err := json.Marshal(rv.Interface())
	if err != nil {
		return v // the driver reports what it cannot bind
	}
	return string(raw)
}

type compare struct {
	col, op string
	v       any
}

func (c compare) writeSQL(dst *strings.Builder, b *build) error {
	if err := ref(c.col); err != nil {
		return fmt.Errorf("tenant: column: %w", err)
	}
	switch v := c.v.(type) {
	case nil:
		return fmt.Errorf("tenant: %s %s nil: compare to nil with Null or NotNull", c.col, c.op)
	case Ref:
		if err := ref(string(v)); err != nil {
			return fmt.Errorf("tenant: column: %w", err)
		}
		b.st.writeCol(dst, c.col)
		dst.WriteByte(' ')
		dst.WriteString(c.op)
		dst.WriteByte(' ')
		b.st.writeCol(dst, string(v))
		return nil
	}
	b.st.writeCol(dst, c.col)
	dst.WriteByte(' ')
	dst.WriteString(c.op)
	dst.WriteByte(' ')
	b.writeBind(dst, c.v)
	return nil
}

// Eq is col = v. v is a value, or a [Ref] to another column.
func Eq(col string, v any) Cond { return compare{col, "=", v} }

// Ne is col <> v.
func Ne(col string, v any) Cond { return compare{col, "<>", v} }

// Lt is col < v.
func Lt(col string, v any) Cond { return compare{col, "<", v} }

// Le is col <= v.
func Le(col string, v any) Cond { return compare{col, "<=", v} }

// Gt is col > v.
func Gt(col string, v any) Cond { return compare{col, ">", v} }

// Ge is col >= v.
func Ge(col string, v any) Cond { return compare{col, ">=", v} }

type in struct {
	col string
	not bool
	vs  []any
}

func (c in) writeSQL(dst *strings.Builder, b *build) error {
	if err := ref(c.col); err != nil {
		return fmt.Errorf("tenant: column: %w", err)
	}
	if len(c.vs) == 0 {
		if c.not {
			dst.WriteString("1=1")
		} else {
			dst.WriteString("1=0")
		}
		return nil
	}
	b.st.writeCol(dst, c.col)
	if c.not {
		dst.WriteString(" NOT IN (")
	} else {
		dst.WriteString(" IN (")
	}
	for i, v := range c.vs {
		if v == nil {
			return fmt.Errorf("tenant: %s IN (… nil …): nil is not a value", c.col)
		}
		if i > 0 {
			dst.WriteString(", ")
		}
		b.writeBind(dst, v)
	}
	dst.WriteByte(')')
	return nil
}

// In is col IN (vs…); with no values it holds for no row.
func In[V any](col string, vs ...V) Cond { return in{col, false, anys(vs)} }

// NotIn is col NOT IN (vs…); with no values it holds for every row.
func NotIn[V any](col string, vs ...V) Cond { return in{col, true, anys(vs)} }

func anys[V any](vs []V) []any {
	out := make([]any, len(vs))
	for i, v := range vs {
		out[i] = v
	}
	return out
}

type like struct{ col, pattern string }

func (c like) writeSQL(dst *strings.Builder, b *build) error {
	if err := ref(c.col); err != nil {
		return fmt.Errorf("tenant: column: %w", err)
	}
	b.st.writeCol(dst, c.col)
	dst.WriteByte(' ')
	dst.WriteString(b.st.dialect.Like())
	dst.WriteByte(' ')
	b.writeBind(dst, c.pattern)
	dst.WriteString(` ESCAPE '\'`)
	return nil
}

// Like matches col against pattern without regard to case, on both backends.
// % and _ are wildcards and \ escapes one; [Escape] makes text match itself.
func Like(col, pattern string) Cond { return like{col, pattern} }

// Escape makes s match only itself inside a [Like] pattern.
func Escape(s string) string {
	return likeEscaper.Replace(s)
}

type null struct {
	col string
	not bool
}

func (c null) writeSQL(dst *strings.Builder, b *build) error {
	if err := ref(c.col); err != nil {
		return fmt.Errorf("tenant: column: %w", err)
	}
	b.st.writeCol(dst, c.col)
	if c.not {
		dst.WriteString(" IS NOT NULL")
	} else {
		dst.WriteString(" IS NULL")
	}
	return nil
}

// Null is col IS NULL.
func Null(col string) Cond { return null{col, false} }

// NotNull is col IS NOT NULL.
func NotNull(col string) Cond { return null{col, true} }

type junction struct {
	op string
	cs []Cond
}

func (c junction) writeSQL(dst *strings.Builder, b *build) error {
	if len(c.cs) == 0 {
		return fmt.Errorf("tenant: %s of nothing", c.op)
	}
	for i, x := range c.cs {
		if x == nil {
			return fmt.Errorf("tenant: nil condition in %s", c.op)
		}
		if i > 0 {
			dst.WriteByte(' ')
			dst.WriteString(c.op)
			dst.WriteByte(' ')
		}
		dst.WriteByte('(')
		if err := x.writeSQL(dst, b); err != nil {
			return err
		}
		dst.WriteByte(')')
	}
	return nil
}

// And holds when every c holds.
func And(cs ...Cond) Cond { return junction{"AND", cs} }

// Or holds when any c holds.
func Or(cs ...Cond) Cond { return junction{"OR", cs} }

type not struct{ c Cond }

func (c not) writeSQL(dst *strings.Builder, b *build) error {
	if c.c == nil {
		return errors.New("tenant: Not(nil)")
	}
	dst.WriteString("NOT (")
	if err := c.c.writeSQL(dst, b); err != nil {
		return err
	}
	dst.WriteByte(')')
	return nil
}

// Not holds when c does not.
func Not(c Cond) Cond { return not{c} }

type always struct{}

func (always) writeSQL(dst *strings.Builder, _ *build) error {
	dst.WriteString("1=1")
	return nil
}

// Always holds for every row. An update or delete needs a condition, so one
// meant for every row of the org says so with this.
var Always Cond = always{}

type sub struct {
	col, from, of string // col IN (SELECT of FROM from …); exists when col == ""
	where         Cond
}

func (c sub) writeSQL(dst *strings.Builder, b *build) error {
	src, err := b.st.parseSource(c.from)
	if err != nil {
		return err
	}
	if c.col == "" {
		dst.WriteString("EXISTS (SELECT 1 FROM ")
	} else {
		if err := ref(c.col); err != nil {
			return fmt.Errorf("tenant: column: %w", err)
		}
		if err := ref(c.of); err != nil {
			return fmt.Errorf("tenant: column: %w", err)
		}
		b.st.writeCol(dst, c.col)
		dst.WriteString(" IN (SELECT ")
		b.st.writeCol(dst, c.of)
		dst.WriteString(" FROM ")
	}
	b.st.writeFrom(dst, src)
	if c.where != nil || b.org != "" {
		dst.WriteString(" WHERE ")
		wrote := false
		if c.where != nil {
			dst.WriteByte('(')
			if err := c.where.writeSQL(dst, b); err != nil {
				return err
			}
			dst.WriteByte(')')
			wrote = true
		}
		if b.org != "" {
			if wrote {
				dst.WriteString(" AND ")
			}
			dst.WriteByte('(')
			b.writeScoped(dst, src.alias)
			dst.WriteByte(')')
		}
	}
	dst.WriteByte(')')
	return nil
}

// InSelect is col IN (SELECT of FROM from WHERE where). The subquery reads
// from under the same tenant constraint as the statement around it. where may
// be nil.
func InSelect(col, from, of string, where Cond) Cond { return sub{col, from, of, where} }

// Exists is EXISTS (SELECT 1 FROM from WHERE where), under the same tenant
// constraint as the statement around it. where may name the outer row with a
// [Ref].
func Exists(from string, where Cond) Cond { return sub{"", from, "", where} }
