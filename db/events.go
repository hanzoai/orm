package db

// Events is the DB of the kinds whose home is the datastore: a table that is
// only appended to. A record read is the last one written under its id. There
// are no transactions and no deletes.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
)

const eventsDDL = `CREATE TABLE IF NOT EXISTS _events (kind LowCardinality(String), id String, data String,
	at DateTime64(3) DEFAULT now64(3)) ENGINE = ReplacingMergeTree(at) ORDER BY (kind, id)`

var errAppendOnly = errors.New("db: events are only added")

var eventPath = regexp.MustCompile(`^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)*$`)

type events struct {
	ds    Datastore
	ready atomic.Bool
}

// NewEvents returns the DB of events kept in ds.
func NewEvents(ds Datastore) DB { return &events{ds: ds} }

func (e *events) table(ctx context.Context) error {
	if e.ready.Load() {
		return nil
	}
	err := e.ds.Exec(ctx, eventsDDL)
	e.ready.Store(err == nil)
	return err
}

func (e *events) Put(ctx context.Context, key Key, src any) (Key, error) {
	if key == nil || key.Incomplete() {
		return nil, ErrInvalidKey
	}
	data, err := json.Marshal(src)
	if err != nil {
		return nil, err
	}
	if err := e.table(ctx); err != nil {
		return nil, err
	}
	return key, e.ds.Exec(ctx, `INSERT INTO _events (kind, id, data) VALUES (?, ?, ?)`, key.Kind(), key.Encode(), string(data))
}

// CreateIfAbsent looks, then adds. Two writers of one id can both create it.
func (e *events) CreateIfAbsent(ctx context.Context, key Key, src any) (bool, error) {
	if key == nil || key.Incomplete() {
		return false, ErrInvalidKey
	}
	var have json.RawMessage
	if err := e.Get(ctx, key, &have); !errors.Is(err, ErrNoSuchEntity) {
		return false, err
	}
	_, err := e.Put(ctx, key, src)
	return err == nil, err
}

func (e *events) Get(ctx context.Context, key Key, dst any) error {
	if err := e.table(ctx); err != nil {
		return err
	}
	rows, err := e.ds.Query(ctx, `SELECT data FROM _events WHERE kind = ? AND id = ? ORDER BY at DESC LIMIT 1`, key.Kind(), key.Encode())
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return ErrNoSuchEntity
	}
	return json.Unmarshal([]byte(fmt.Sprint(rows[0]["data"])), dst)
}

func (e *events) GetMulti(ctx context.Context, keys []Key, dst any) error {
	found := make(map[string][]byte, len(keys))
	for _, k := range keys {
		var raw json.RawMessage
		if err := e.Get(ctx, k, &raw); err == nil {
			found[k.Encode()] = raw
		} else if !errors.Is(err, ErrNoSuchEntity) {
			return err
		}
	}
	return placeEntities(keys, found, dst)
}

func (e *events) PutMulti(ctx context.Context, keys []Key, src any) ([]Key, error) {
	v := reflect.ValueOf(src)
	if v.Kind() != reflect.Slice || v.Len() != len(keys) {
		return nil, errors.New("db: keys and src must have same length")
	}
	for i, k := range keys {
		if _, err := e.Put(ctx, k, v.Index(i).Interface()); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

func (e *events) Delete(context.Context, Key) error        { return errAppendOnly }
func (e *events) DeleteMulti(context.Context, []Key) error { return errAppendOnly }
func (e *events) Close() error                             { return e.ds.Close() }

func (e *events) Query(kind string) Query { return &eventQuery{e: e, kind: kind} }

func (e *events) VectorSearch(context.Context, *VectorSearchOptions) ([]VectorResult, error) {
	return nil, errors.New("db: events have no vectors")
}

func (e *events) PutVector(context.Context, string, string, []float32, map[string]any) error {
	return errors.New("db: events have no vectors")
}

func (e *events) NewKey(kind, stringID string, intID int64, parent Key) Key {
	if stringID == "" && intID != 0 {
		stringID = strconv.FormatInt(intID, 10)
	}
	return &sqlKey{kind: kind, stringID: stringID, intID: intID, parent: parent}
}

func (e *events) NewIncompleteKey(kind string, parent Key) Key {
	return e.NewKey(kind, newStringID(), 0, parent)
}

func (e *events) AllocateIDs(kind string, parent Key, n int) ([]Key, error) {
	keys := make([]Key, n)
	for i := range keys {
		keys[i] = e.NewIncompleteKey(kind, parent)
	}
	return keys, nil
}

func (e *events) RunInTransaction(context.Context, func(Transaction) error, *TransactionOptions) error {
	return errors.New("db: events have no transactions")
}

type eventQuery struct {
	e             *events
	kind          string
	where         []string
	args          []any
	order         string
	after         bool
	limit, offset int
	err           error
}

// field is the expression of one field of the document, read as value is.
func eventField(name string, value any) (string, error) {
	name = ToJSONFieldName(name)
	if !eventPath.MatchString(name) {
		return "", fmt.Errorf("db: invalid field %q", name)
	}
	kind := "String"
	switch reflect.ValueOf(value).Kind() {
	case reflect.Bool:
		kind = "Bool"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		kind = "Float"
	}
	return "JSONExtract" + kind + "(data, '" + strings.ReplaceAll(name, ".", "', '") + "')", nil
}

func (q *eventQuery) FilterField(name, op string, value any) Query {
	n := *q
	expr, err := eventField(name, value)
	op = NormalizeOp(op)
	switch {
	case err != nil:
		n.err = err
	case value == nil || op != "=" && op != "!=" && op != "<" && op != "<=" && op != ">" && op != ">=":
		n.err = fmt.Errorf("db: events cannot filter %q with %q", name, op)
	default:
		n.where = append(append([]string{}, q.where...), expr+" "+op+" ?")
		n.args = append(append([]any{}, q.args...), value)
	}
	return &n
}

func (q *eventQuery) Filter(filter string, value any) Query {
	name, op := ParseFilterString(filter)
	return q.FilterField(name, op, value)
}

func (q *eventQuery) Order(name string) Query {
	n := *q
	dir := " ASC"
	if strings.HasPrefix(name, "-") {
		dir, name = " DESC", name[1:]
	}
	number, err := eventField(name, 0)
	text, _ := eventField(name, "")
	n.order, n.err = number+dir+", "+text+dir, errors.Join(q.err, err)
	return &n
}

func (q *eventQuery) OrderDesc(name string) Query { return q.Order("-" + name) }
func (q *eventQuery) Limit(limit int) Query       { n := *q; n.limit = limit; return &n }
func (q *eventQuery) Offset(offset int) Query     { n := *q; n.offset = offset; return &n }
func (q *eventQuery) Project(...string) Query     { return q }
func (q *eventQuery) Distinct() Query             { return q }
func (q *eventQuery) Ancestor(Key) Query          { return q }
func (q *eventQuery) Start(Cursor) Query          { return q }
func (q *eventQuery) End(Cursor) Query            { return q }

// After walks in key order.
func (q *eventQuery) After(id string) Query {
	n := *q
	n.after, n.order = true, "id ASC"
	n.where = append(append([]string{}, q.where...), "id > ?")
	n.args = append(append([]any{}, q.args...), id)
	return &n
}

// rows runs sel over the last version of each record that passes the filters.
func (q *eventQuery) rows(ctx context.Context, sel, tail string) ([]map[string]any, error) {
	if q.err != nil {
		return nil, q.err
	}
	if err := q.e.table(ctx); err != nil {
		return nil, err
	}
	stmt := `SELECT ` + sel + ` FROM (SELECT id, argMax(data, at) AS data FROM _events WHERE kind = ? GROUP BY id)`
	if len(q.where) > 0 {
		stmt += " WHERE " + strings.Join(q.where, " AND ")
	}
	return q.e.ds.Query(ctx, stmt+tail, append([]any{q.kind}, q.args...)...)
}

func (q *eventQuery) GetAll(ctx context.Context, dst any) ([]Key, error) {
	tail := ""
	if q.order != "" {
		tail = " ORDER BY " + q.order
	}
	limit := q.limit
	if limit <= 0 {
		limit = MaxGetAll
	}
	rows, err := q.rows(ctx, "id, data", fmt.Sprintf("%s LIMIT %d OFFSET %d", tail, limit, max(q.offset, 0)))
	if err != nil {
		return nil, err
	}
	keys := make([]Key, len(rows))
	docs := make([]json.RawMessage, len(rows))
	for i, row := range rows {
		keys[i] = &sqlKey{kind: q.kind, stringID: fmt.Sprint(row["id"])}
		docs[i] = json.RawMessage(fmt.Sprint(row["data"]))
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

func (q *eventQuery) First(ctx context.Context, dst any) (Key, error) {
	var docs []json.RawMessage
	keys, err := q.Limit(1).GetAll(ctx, &docs)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, ErrNoSuchEntity
	}
	if dst != nil {
		err = json.Unmarshal(docs[0], dst)
	}
	return keys[0], err
}

func (q *eventQuery) number(ctx context.Context, sel string) (float64, error) {
	rows, err := q.rows(ctx, sel+" AS n", "")
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	return strconv.ParseFloat(fmt.Sprint(rows[0]["n"]), 64)
}

func (q *eventQuery) Count(ctx context.Context) (int, error) {
	n, err := q.number(ctx, "count()")
	return int(n), err
}

func (q *eventQuery) Sum(ctx context.Context, name string) (float64, error) {
	expr, err := eventField(name, 0)
	if err != nil {
		return 0, err
	}
	return q.number(ctx, "sum("+expr+")")
}

func (q *eventQuery) Avg(ctx context.Context, name string) (float64, int, error) {
	total, err := q.Sum(ctx, name)
	if err != nil {
		return 0, 0, err
	}
	n, err := q.Count(ctx)
	if err != nil || n == 0 {
		return 0, n, err
	}
	return total / float64(n), n, nil
}

func (q *eventQuery) Keys(ctx context.Context) ([]Key, error) { return q.GetAll(ctx, nil) }
func (q *eventQuery) Run(context.Context) Iterator            { return nil }
