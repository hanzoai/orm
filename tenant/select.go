package tenant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"hanzo.ai/orm/query"
)

// Query reads rows into T, a struct whose fields map to columns by their `db`
// tag (or the snake_case of their name). A Query is a value: every method
// returns a new one and leaves its receiver as it was.
type Query[T any] struct {
	d      *DB
	src    source
	cols   []string
	joins  []join
	where  []Cond
	group  []string
	order  []string
	limit  int
	offset int
	err    error
}

type join struct {
	left bool
	src  source
	on   Cond
}

// Select starts a read of table — "table", "table alias" or "table AS alias" —
// into T. cols is the projection: columns ("id", "m.role"), aggregates
// ("COUNT(*)", "SUM(amount)", "MAX(m.at)"), each optionally "AS name"; with
// none, the columns T's fields map to.
func (d *DB) Select[T any](table string, cols ...string) *Query[T] {
	q := &Query[T]{d: d, cols: cols, limit: -1}
	q.src, q.err = d.st.parseSource(table)
	if q.err == nil && len(cols) == 0 {
		q.cols, q.err = columnsOf(reflect.TypeFor[T]())
	}
	return q
}

func (q *Query[T]) with(f func(*Query[T])) *Query[T] {
	c := *q
	c.cols = slices.Clip(c.cols)
	c.joins = slices.Clip(c.joins)
	c.where = slices.Clip(c.where)
	c.group = slices.Clip(c.group)
	c.order = slices.Clip(c.order)
	if c.err == nil {
		f(&c)
	}
	return &c
}

// Where adds a condition. Conditions conjoin: a later Where narrows the read
// and can never widen it. A nil c adds nothing.
func (q *Query[T]) Where(c Cond) *Query[T] {
	return q.with(func(q *Query[T]) {
		if c != nil {
			q.where = append(q.where, c)
		}
	})
}

// Join adds an inner join of table ("table alias") on the condition on.
func (q *Query[T]) Join(table string, on Cond) *Query[T] {
	return q.join(false, table, on)
}

// LeftJoin adds a left join. The tenant constraint on the joined table goes
// in its ON, so the join yields the org's own rows or nulls, never another
// org's.
func (q *Query[T]) LeftJoin(table string, on Cond) *Query[T] {
	return q.join(true, table, on)
}

func (q *Query[T]) join(left bool, table string, on Cond) *Query[T] {
	return q.with(func(q *Query[T]) {
		src, err := q.d.st.parseSource(table)
		switch {
		case err != nil:
			q.err = err
		case on == nil:
			q.err = fmt.Errorf("tenant: join %s with no condition", table)
		default:
			q.joins = append(q.joins, join{left, src, on})
		}
	})
}

// OrderBy orders by each "column" or "column DESC" in turn.
func (q *Query[T]) OrderBy(cols ...string) *Query[T] {
	return q.with(func(q *Query[T]) { q.order = append(q.order, cols...) })
}

// GroupBy groups by the given columns.
func (q *Query[T]) GroupBy(cols ...string) *Query[T] {
	return q.with(func(q *Query[T]) { q.group = append(q.group, cols...) })
}

// Limit reads at most n rows.
func (q *Query[T]) Limit(n int) *Query[T] {
	return q.with(func(q *Query[T]) {
		if n < 0 {
			q.err = fmt.Errorf("tenant: limit %d", n)
		}
		q.limit = n
	})
}

// Offset skips the first n rows.
func (q *Query[T]) Offset(n int) *Query[T] {
	return q.with(func(q *Query[T]) {
		if n < 0 {
			q.err = fmt.Errorf("tenant: offset %d", n)
		}
		q.offset = n
	})
}

// All reads every row.
func (q *Query[T]) All(ctx context.Context) ([]T, error) {
	var out []T
	err := q.read(ctx, false, func(x *query.Tx, text string, params query.Params) error {
		return x.NewQuery(text).Bind(params).WithContext(ctx).All(&out)
	})
	return out, err
}

// One reads the first row, or reports sql.ErrNoRows when there is none.
func (q *Query[T]) One(ctx context.Context) (T, error) {
	var out T
	one := q
	if q.limit < 0 {
		one = q.Limit(1)
	}
	err := one.read(ctx, false, func(x *query.Tx, text string, params query.Params) error {
		return x.NewQuery(text).Bind(params).WithContext(ctx).One(&out)
	})
	return out, err
}

// First reads the first row and whether there was one.
func (q *Query[T]) First(ctx context.Context) (T, bool, error) {
	out, err := q.One(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	return out, err == nil, err
}

// Count counts the rows the query reads.
func (q *Query[T]) Count(ctx context.Context) (int64, error) {
	var n int64
	err := q.read(ctx, true, func(x *query.Tx, text string, params query.Params) error {
		return x.NewQuery(text).Bind(params).WithContext(ctx).Row(&n)
	})
	return n, err
}

// Exists reports whether the query reads any row.
func (q *Query[T]) Exists(ctx context.Context) (bool, error) {
	n, err := q.Limit(1).Count(ctx)
	return n > 0, err
}

func (q *Query[T]) read(ctx context.Context, count bool, fn func(x *query.Tx, text string, params query.Params) error) error {
	if q.err != nil {
		return q.err
	}
	return q.d.run(ctx, true, func(x *query.Tx, org string) error {
		b := newBuild(q.d.st, org)
		text, err := q.render(b, count)
		if err != nil {
			return err
		}
		return fn(x, text, b.params)
	})
}

// render writes the statement. count wraps it to count its rows.
func (q *Query[T]) render(b *build, count bool) (string, error) {
	st := b.st
	var s strings.Builder
	s.Grow(128)
	if count {
		s.WriteString("SELECT COUNT(*) FROM (SELECT 1")
	} else {
		s.WriteString("SELECT ")
		for i, c := range q.cols {
			if i > 0 {
				s.WriteString(", ")
			}
			if err := st.writeItem(&s, c); err != nil {
				return "", err
			}
		}
	}
	s.WriteString(" FROM ")
	st.writeFrom(&s, q.src)
	for _, j := range q.joins {
		if j.left {
			s.WriteString(" LEFT JOIN ")
		} else {
			s.WriteString(" JOIN ")
		}
		st.writeFrom(&s, j.src)
		s.WriteString(" ON (")
		if err := j.on.writeSQL(&s, b); err != nil {
			return "", err
		}
		s.WriteByte(')')
		if b.org != "" {
			s.WriteString(" AND (")
			b.writeScoped(&s, j.src.alias)
			s.WriteByte(')')
		}
	}
	if len(q.where) > 0 || b.org != "" {
		s.WriteString(" WHERE ")
		wrote := false
		for _, c := range q.where {
			if wrote {
				s.WriteString(" AND ")
			}
			s.WriteByte('(')
			if err := c.writeSQL(&s, b); err != nil {
				return "", err
			}
			s.WriteByte(')')
			wrote = true
		}
		if b.org != "" {
			if wrote {
				s.WriteString(" AND ")
			}
			s.WriteByte('(')
			b.writeScoped(&s, q.src.alias)
			s.WriteByte(')')
		}
	}
	if len(q.group) > 0 {
		s.WriteString(" GROUP BY ")
		for i, g := range q.group {
			if err := ref(g); err != nil {
				return "", fmt.Errorf("tenant: group by: %w", err)
			}
			if i > 0 {
				s.WriteString(", ")
			}
			st.writeCol(&s, g)
		}
	}
	if !count && len(q.order) > 0 {
		s.WriteString(" ORDER BY ")
		for i, o := range q.order {
			if i > 0 {
				s.WriteString(", ")
			}
			if err := st.writeOrderItem(&s, o); err != nil {
				return "", err
			}
		}
	}
	var numBuf [20]byte
	if q.limit >= 0 {
		s.WriteString(" LIMIT ")
		s.Write(strconv.AppendInt(numBuf[:0], int64(q.limit), 10))
	}
	if q.offset > 0 {
		if q.limit < 0 && !st.pg {
			s.WriteString(" LIMIT -1") // SQLite has no OFFSET without a LIMIT
		}
		s.WriteString(" OFFSET ")
		s.Write(strconv.AppendInt(numBuf[:0], int64(q.offset), 10))
	}
	if count {
		s.WriteString(") AS n")
	}
	return s.String(), nil
}

var aggregates = map[string]bool{"COUNT": true, "SUM": true, "MIN": true, "MAX": true, "AVG": true}

// findAS finds the last case-insensitive " AS " in s without allocating an uppercased copy.
func findAS(s string) int {
	for i := len(s) - 4; i >= 0; i-- {
		if s[i] == ' ' && (s[i+1] == 'A' || s[i+1] == 'a') && (s[i+2] == 'S' || s[i+2] == 's') && s[i+3] == ' ' {
			return i
		}
	}
	return -1
}

// writeItem renders one projection item directly into dst: a column or an
// aggregate of one, with an optional "AS name".
func (st *store) writeItem(dst *strings.Builder, s string) error {
	expr, alias := strings.TrimSpace(s), ""
	if i := findAS(expr); i >= 0 {
		expr, alias = strings.TrimSpace(expr[:i]), strings.TrimSpace(expr[i+4:])
		if err := ident(alias); err != nil {
			return fmt.Errorf("tenant: column %q: %w", s, err)
		}
	}
	if open := strings.IndexByte(expr, '('); open >= 0 {
		fn := strings.ToUpper(strings.TrimSpace(expr[:open]))
		if !aggregates[fn] || !strings.HasSuffix(expr, ")") {
			return fmt.Errorf("tenant: column %q: only COUNT, SUM, MIN, MAX and AVG of a column", s)
		}
		arg := strings.TrimSpace(expr[open+1 : len(expr)-1])
		distinct := ""
		if f := strings.Fields(arg); len(f) == 2 && strings.EqualFold(f[0], "distinct") {
			distinct, arg = "DISTINCT ", f[1]
		}
		switch {
		case arg == "*" && fn == "COUNT" && distinct == "":
			dst.WriteString("COUNT(*)")
		case ref(arg) == nil:
			dst.WriteString(fn)
			dst.WriteByte('(')
			dst.WriteString(distinct)
			st.writeCol(dst, arg)
			dst.WriteByte(')')
		default:
			return fmt.Errorf("tenant: column %q: an aggregate takes one column", s)
		}
	} else {
		if err := ref(expr); err != nil {
			return fmt.Errorf("tenant: column %q: %w", s, err)
		}
		st.writeCol(dst, expr)
	}
	if alias != "" {
		dst.WriteString(" AS ")
		st.writeQuote(dst, alias)
	}
	return nil
}

// writeOrderItem renders "column" or "column ASC|DESC" directly into dst.
func (st *store) writeOrderItem(dst *strings.Builder, s string) error {
	s = strings.TrimSpace(s)
	if s == "" {
		return fmt.Errorf("tenant: order by %q", s)
	}
	col, dir, hasDir := cutOrder(s)
	if err := ref(col); err != nil {
		return fmt.Errorf("tenant: order by: %w", err)
	}
	if !hasDir {
		st.writeCol(dst, col)
		return nil
	}
	switch {
	case strings.EqualFold(dir, "ASC"):
		st.writeCol(dst, col)
		dst.WriteString(" ASC")
	case strings.EqualFold(dir, "DESC"):
		st.writeCol(dst, col)
		dst.WriteString(" DESC")
	default:
		return fmt.Errorf("tenant: order by %q: ASC or DESC", s)
	}
	return nil
}

// cutOrder splits a trimmed order expression into column and optional direction,
// rejecting more than 2 tokens cleanly without allocating a slice.
func cutOrder(s string) (col, dir string, hasDir bool) {
	i := strings.IndexAny(s, " \t\n\r")
	if i < 0 {
		return s, "", false
	}
	col = s[:i]
	rest := strings.TrimSpace(s[i:])
	if rest == "" {
		return col, "", false
	}
	if strings.IndexAny(rest, " \t\n\r") >= 0 {
		// More than 2 tokens -> return invalid dir so caller errors
		return col, rest, true
	}
	return col, rest, true
}
