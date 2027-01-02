package tier

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"hanzo.ai/orm/db"
)

// both queries a held kind in SQL and in the datastore. A record that is in
// both while it moves is returned and counted once, as SQL has it.
type both struct {
	s             *Store
	kind          string
	sql, events   db.Query
	order         string // field, with a leading - for descending
	limit, offset int
	err           error
}

func (s *Store) both(kind string) db.Query {
	return &both{s: s, kind: kind, sql: s.DB.Query(kind), events: s.events.Query(kind)}
}

func (q *both) apply(f func(db.Query) db.Query) *both {
	n := *q
	n.sql, n.events = f(q.sql), f(q.events)
	return &n
}

func (q *both) Filter(filter string, value any) db.Query {
	return q.apply(func(i db.Query) db.Query { return i.Filter(filter, value) })
}

func (q *both) FilterField(field, op string, value any) db.Query {
	return q.apply(func(i db.Query) db.Query { return i.FilterField(field, op, value) })
}

func (q *both) Order(field string) db.Query {
	n := q.apply(func(i db.Query) db.Query { return i.Order(field) })
	n.order = field
	return n
}

func (q *both) OrderDesc(field string) db.Query { return q.Order("-" + field) }
func (q *both) Limit(limit int) db.Query        { n := *q; n.limit = limit; return &n }
func (q *both) Offset(offset int) db.Query      { n := *q; n.offset = offset; return &n }

// After walks in key order.
func (q *both) After(id string) db.Query {
	n := q.apply(func(i db.Query) db.Query {
		if w, ok := i.(db.Walker); ok {
			return w.After(id)
		}
		return i
	})
	n.order = "id"
	return n
}

func (q *both) refuse(what string) db.Query {
	n := *q
	n.err = errors.New("tier: " + what + " is not supported over sql and the datastore")
	return &n
}

func (q *both) Project(...string) db.Query { return q.refuse("Project") }
func (q *both) Distinct() db.Query         { return q.refuse("Distinct") }
func (q *both) Ancestor(db.Key) db.Query   { return q.refuse("Ancestor") }
func (q *both) Start(db.Cursor) db.Query   { return q.refuse("Start") }
func (q *both) End(db.Cursor) db.Query     { return q.refuse("End") }
func (q *both) Run(context.Context) db.Iterator {
	return failed{errors.New("tier: iterate a held kind with After")}
}

type failed struct{ err error }

func (f failed) Next(any) (db.Key, error)   { return nil, f.err }
func (f failed) Cursor() (db.Cursor, error) { return nil, f.err }

type row struct {
	key db.Key
	doc json.RawMessage
}

func (q *both) GetAll(ctx context.Context, dst any) ([]db.Key, error) {
	if q.err != nil {
		return nil, q.err
	}
	limit := q.limit
	if limit <= 0 {
		limit = db.MaxGetAll
	}
	var rows []row
	seen := map[string]bool{}
	// The first n of the union are among the first n of each side.
	for _, side := range []db.Query{q.sql, q.events} {
		var docs []json.RawMessage
		keys, err := side.Limit(q.offset+limit).GetAll(ctx, &docs)
		if err != nil {
			return nil, err
		}
		for i, k := range keys {
			if !seen[k.Encode()] {
				seen[k.Encode()] = true
				rows = append(rows, row{k, docs[i]})
			}
		}
	}
	if q.order != "" {
		field, desc := strings.TrimPrefix(q.order, "-"), strings.HasPrefix(q.order, "-")
		slices.SortStableFunc(rows, func(a, b row) int {
			var c int
			if field == "id" {
				c = strings.Compare(a.key.Encode(), b.key.Encode())
			} else {
				c = compare(value(a.doc, field), value(b.doc, field))
			}
			if desc {
				return -c
			}
			return c
		})
	}
	rows = rows[min(q.offset, len(rows)):]
	rows = rows[:min(limit, len(rows))]
	keys := make([]db.Key, len(rows))
	docs := make([]json.RawMessage, len(rows))
	for i, r := range rows {
		keys[i], docs[i] = r.key, r.doc
	}
	if dst == nil || len(rows) == 0 {
		return keys, nil
	}
	all, err := json.Marshal(docs)
	if err != nil {
		return nil, err
	}
	return keys, json.Unmarshal(all, dst)
}

// value is a field of a document, by its path.
func value(doc []byte, field string) any {
	var v any
	if json.Unmarshal(doc, &v) != nil {
		return nil
	}
	for _, name := range strings.Split(db.ToJSONFieldName(field), ".") {
		m, _ := v.(map[string]any)
		v = m[name]
	}
	return v
}

func compare(a, b any) int {
	x, xok := a.(float64)
	y, yok := b.(float64)
	if xok && yok {
		return cmp.Compare(x, y)
	}
	s, _ := a.(string)
	t, _ := b.(string)
	return strings.Compare(s, t)
}

func (q *both) First(ctx context.Context, dst any) (db.Key, error) {
	var docs []json.RawMessage
	keys, err := q.Limit(1).GetAll(ctx, &docs)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, db.ErrNoSuchEntity
	}
	if dst != nil {
		err = json.Unmarshal(docs[0], dst)
	}
	return keys[0], err
}

func (q *both) Keys(ctx context.Context) ([]db.Key, error) { return q.GetAll(ctx, nil) }

// twice is the documents that match in SQL and are also in the datastore. Only
// records past the hold can be in both.
func (q *both) twice(ctx context.Context) ([]json.RawMessage, error) {
	field, before := q.s.cutoff(q.kind)
	var out []json.RawMessage
	last := ""
	for {
		w, ok := q.sql.FilterField(field, "<", before).(db.Walker)
		if !ok {
			return nil, errors.New("tier: sql cannot be walked in key order")
		}
		var docs []json.RawMessage
		keys, err := w.After(last).Limit(batch).GetAll(ctx, &docs)
		if err != nil || len(keys) == 0 {
			return out, err
		}
		there := make([]db.Key, len(keys))
		for i, k := range keys {
			there[i] = q.s.events.NewKey(q.kind, k.Encode(), 0, nil)
		}
		var found []json.RawMessage
		if err := q.s.events.GetMulti(ctx, there, &found); err != nil {
			return nil, err
		}
		for i := range found {
			if len(found[i]) > 0 && string(found[i]) != "null" {
				out = append(out, docs[i])
			}
		}
		last = keys[len(keys)-1].Encode()
	}
}

func (q *both) Count(ctx context.Context) (int, error) {
	if q.err != nil {
		return 0, q.err
	}
	dup, err := q.twice(ctx)
	if err != nil {
		return 0, err
	}
	a, err := q.sql.Count(ctx)
	if err != nil {
		return 0, err
	}
	b, err := q.events.Count(ctx)
	return a + b - len(dup), err
}

func (q *both) Sum(ctx context.Context, field string) (float64, error) {
	if q.err != nil {
		return 0, q.err
	}
	dup, err := q.twice(ctx)
	if err != nil {
		return 0, err
	}
	a, err := q.sql.Sum(ctx, field)
	if err != nil {
		return 0, err
	}
	b, err := q.events.Sum(ctx, field)
	for _, doc := range dup {
		n, _ := value(doc, field).(float64)
		b -= n
	}
	return a + b, err
}

func (q *both) Avg(ctx context.Context, field string) (float64, int, error) {
	total, err := q.Sum(ctx, field)
	if err != nil {
		return 0, 0, err
	}
	n, err := q.Count(ctx)
	if err != nil || n == 0 {
		return 0, n, err
	}
	return total / float64(n), n, nil
}
