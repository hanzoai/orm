package tier

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"hanzo.ai/orm/db"
)

// query is a query over a kind that may be archived. Filters see short rows, so
// they name kept fields only; the records a read returns are brought back first.
type query struct {
	q    db.Query
	kind string
	wake func(context.Context, db.Key) error
	err  error
}

func (q *query) with(next db.Query, field string) db.Query {
	n := *q
	n.q = next
	if field != "" && !kept(q.kind, field) && n.err == nil {
		n.err = fmt.Errorf("%w: %s.%s", ErrArchived, q.kind, field)
	}
	return &n
}

func (q *query) Filter(filter string, value any) db.Query {
	field, _ := db.ParseFilterString(filter)
	return q.with(q.q.Filter(filter, value), field)
}

func (q *query) FilterField(field, op string, value any) db.Query {
	return q.with(q.q.FilterField(field, op, value), field)
}

func (q *query) Order(field string) db.Query {
	return q.with(q.q.Order(field), strings.TrimPrefix(field, "-"))
}

func (q *query) OrderDesc(field string) db.Query { return q.with(q.q.OrderDesc(field), field) }
func (q *query) Limit(n int) db.Query            { return q.with(q.q.Limit(n), "") }
func (q *query) Offset(n int) db.Query           { return q.with(q.q.Offset(n), "") }
func (q *query) Project(f ...string) db.Query    { return q.with(q.q.Project(f...), "") }
func (q *query) Distinct() db.Query              { return q.with(q.q.Distinct(), "") }
func (q *query) Ancestor(k db.Key) db.Query      { return q.with(q.q.Ancestor(k), "") }
func (q *query) Start(c db.Cursor) db.Query      { return q.with(q.q.Start(c), "") }
func (q *query) End(c db.Cursor) db.Query        { return q.with(q.q.End(c), "") }

// After walks in key order, where the database can.
func (q *query) After(id string) db.Query {
	w, ok := q.q.(db.Walker)
	if !ok {
		n := *q
		n.err = fmt.Errorf("tier: %s cannot be walked in key order", q.kind)
		return &n
	}
	return q.with(w.After(id), "")
}

// restore brings back every record this query returns.
func (q *query) restore(ctx context.Context) error {
	if q.err != nil {
		return q.err
	}
	var raws []json.RawMessage
	keys, err := q.q.GetAll(ctx, &raws)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := q.wake(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

func (q *query) GetAll(ctx context.Context, dst any) ([]db.Key, error) {
	if q.err != nil {
		return nil, q.err
	}
	if dst != nil {
		if err := q.restore(ctx); err != nil {
			return nil, err
		}
	}
	return q.q.GetAll(ctx, dst)
}

func (q *query) First(ctx context.Context, dst any) (db.Key, error) {
	one := q.Limit(1).(*query)
	if err := one.restore(ctx); err != nil {
		return nil, err
	}
	return q.q.First(ctx, dst)
}

// Run has no way to report a failed restore, so it returns nil on one, as a
// database without iterators does.
func (q *query) Run(ctx context.Context) db.Iterator {
	if q.restore(ctx) != nil {
		return nil
	}
	return q.q.Run(ctx)
}

func (q *query) Count(ctx context.Context) (int, error) {
	if q.err != nil {
		return 0, q.err
	}
	return q.q.Count(ctx)
}

func (q *query) Sum(ctx context.Context, field string) (float64, error) {
	if s := q.with(q.q, field).(*query); s.err != nil {
		return 0, s.err
	}
	return q.q.Sum(ctx, field)
}

func (q *query) Avg(ctx context.Context, field string) (float64, int, error) {
	if s := q.with(q.q, field).(*query); s.err != nil {
		return 0, 0, s.err
	}
	return q.q.Avg(ctx, field)
}

func (q *query) Keys(ctx context.Context) ([]db.Key, error) {
	if q.err != nil {
		return nil, q.err
	}
	return q.q.Keys(ctx)
}
