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
	"time"
)

// Sorted by organization first and partitioned by the month of the record's own
// time, so a storage policy can keep old months on S3. written picks the last
// version of an id.
const eventsDDL = `CREATE TABLE IF NOT EXISTS _events (org String, kind LowCardinality(String), id String,
	at DateTime64(3), data String, written DateTime64(3) DEFAULT now64(3),
	INDEX by_id id TYPE bloom_filter GRANULARITY 4)
	ENGINE = ReplacingMergeTree(written) PARTITION BY toYYYYMM(at) ORDER BY (org, kind, at, id)`

// The server gathers single inserts into one part and answers when it is
// written.
const insertEvents = `INSERT INTO _events (org, kind, id, at, data) SETTINGS async_insert=1, wait_for_async_insert=1 VALUES `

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

// row is the values of one record's insert.
func (e *events) row(key Key, src any) ([]any, error) {
	if key == nil || key.Incomplete() {
		return nil, ErrInvalidKey
	}
	data, err := json.Marshal(src)
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("db: an event must be an object: %w", err)
	}
	spec := SpecOf(key.Kind())
	org, _ := doc[spec.OrgField()].(string)
	at := time.Now()
	if text, ok := doc[spec.TimeField()].(string); ok {
		if t, err := time.Parse(time.RFC3339, text); err == nil {
			at = t
		}
	}
	return []any{org, key.Kind(), key.Encode(), at.UTC(), string(data)}, nil
}

func (e *events) insert(ctx context.Context, n int, args []any) error {
	if err := e.table(ctx); err != nil {
		return err
	}
	values := strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?, ?), ", n), ", ")
	return e.ds.Exec(ctx, insertEvents+values, args...)
}

func (e *events) Put(ctx context.Context, key Key, src any) (Key, error) {
	args, err := e.row(key, src)
	if err != nil {
		return nil, err
	}
	return key, e.insert(ctx, 1, args)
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
	rows, err := e.ds.Query(ctx, `SELECT data FROM _events WHERE kind = ? AND id = ? ORDER BY written DESC LIMIT 1`, key.Kind(), key.Encode())
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return ErrNoSuchEntity
	}
	return json.Unmarshal([]byte(fmt.Sprint(rows[0]["data"])), dst)
}

// GetMulti reads keys of one kind in one query.
func (e *events) GetMulti(ctx context.Context, keys []Key, dst any) error {
	if len(keys) == 0 {
		return nil
	}
	if err := e.table(ctx); err != nil {
		return err
	}
	args := []any{keys[0].Kind()}
	for _, k := range keys {
		args = append(args, k.Encode())
	}
	marks := strings.TrimSuffix(strings.Repeat("?, ", len(keys)), ", ")
	rows, err := e.ds.Query(ctx, `SELECT id, argMax(data, written) AS data FROM _events WHERE kind = ? AND id IN (`+marks+`) GROUP BY id`, args...)
	if err != nil {
		return err
	}
	found := make(map[string][]byte, len(rows))
	for _, row := range rows {
		found[fmt.Sprint(row["id"])] = []byte(fmt.Sprint(row["data"]))
	}
	return placeEntities(keys, found, dst)
}

// PutMulti adds records in one insert.
func (e *events) PutMulti(ctx context.Context, keys []Key, src any) ([]Key, error) {
	v := reflect.ValueOf(src)
	if v.Kind() != reflect.Slice || v.Len() != len(keys) {
		return nil, errors.New("db: keys and src must have same length")
	}
	if len(keys) == 0 {
		return keys, nil
	}
	var args []any
	for i, k := range keys {
		row, err := e.row(k, v.Index(i).Interface())
		if err != nil {
			return nil, err
		}
		args = append(args, row...)
	}
	return keys, e.insert(ctx, len(keys), args)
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
	org           *string // read first, as the table is sorted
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
		if org, ok := value.(string); ok && op == "=" && ToJSONFieldName(name) == SpecOf(q.kind).OrgField() {
			n.org = &org
		}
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
func (q *eventQuery) refuse(what string) Query {
	n := *q
	n.err = errors.New("db: events do not support " + what)
	return &n
}

func (q *eventQuery) Project(...string) Query { return q.refuse("Project") }
func (q *eventQuery) Distinct() Query         { return q.refuse("Distinct") }
func (q *eventQuery) Ancestor(Key) Query      { return q.refuse("Ancestor") }
func (q *eventQuery) Start(Cursor) Query      { return q.refuse("Start") }
func (q *eventQuery) End(Cursor) Query        { return q.refuse("End") }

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
	inner, args := `kind = ?`, []any{q.kind}
	if q.org != nil {
		inner, args = `org = ? AND kind = ?`, []any{*q.org, q.kind}
	}
	stmt := `SELECT ` + sel + ` FROM (SELECT id, argMax(data, written) AS data FROM _events WHERE ` + inner + ` GROUP BY id)`
	if len(q.where) > 0 {
		stmt += " WHERE " + strings.Join(q.where, " AND ")
	}
	return q.e.ds.Query(ctx, stmt+tail, append(args, q.args...)...)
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
func (q *eventQuery) Run(context.Context) Iterator {
	return failedIterator{errors.New("db: iterate events with After")}
}

type failedIterator struct{ err error }

func (f failedIterator) Next(any) (Key, error)   { return nil, f.err }
func (f failedIterator) Cursor() (Cursor, error) { return nil, f.err }
