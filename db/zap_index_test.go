package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/valyala/fasthttp"
	"hanzo.ai/orm/pgtest"
	zaphttp "zap-proto.io/http"
)

// sqlListener answers hanzo/sql's four calls from a real PostgreSQL, one
// transaction per connection as the listener keeps it, and remembers the
// statements it was sent.
type sqlListener struct {
	db   *sql.DB
	mu   sync.Mutex
	txs  map[string]*sql.Tx
	seen []string
}

type runs interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (l *sqlListener) handle(c *fasthttp.RequestCtx) {
	var req struct {
		SQL  string `json:"sql"`
		Args []any  `json:"args"`
	}
	_ = json.Unmarshal(c.PostBody(), &req)
	conn := c.RemoteAddr().String()
	l.mu.Lock()
	tx := l.txs[conn]
	if req.SQL != "" {
		l.seen = append(l.seen, req.SQL)
	}
	l.mu.Unlock()
	var on runs = l.db
	if tx != nil {
		on = tx
	}

	var out any = map[string]any{}
	var err error
	switch op := strings.TrimPrefix(string(c.Path()), "/"); {
	case tx == nil && (op == "commit" || op == "rollback"): // the connection that began it is gone
		err = errors.New("no transaction on this connection")
	case op == "begin":
		tx, err = l.db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelSerializable})
		l.set(conn, tx)
	case op == "commit":
		err = tx.Commit()
		l.set(conn, nil)
	case op == "rollback":
		err = tx.Rollback()
		l.set(conn, nil)
	case op == "exec":
		_, err = on.ExecContext(context.Background(), req.SQL, req.Args...)
	case op == "query":
		out, err = rowsOf(on, req.SQL, req.Args)
	default:
		err = fmt.Errorf("no such call: %s", op)
	}
	if err != nil {
		var pe *pgconn.PgError
		state := ""
		if errors.As(err, &pe) {
			state = pe.Code
		}
		c.SetStatusCode(500)
		out = map[string]any{"error": err.Error(), "sqlstate": state}
	}
	b, _ := json.Marshal(out)
	c.SetBody(b)
}

func (l *sqlListener) set(conn string, tx *sql.Tx) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if tx == nil {
		delete(l.txs, conn)
		return
	}
	l.txs[conn] = tx
}

// ddl is how many statements that would lock the table have arrived.
func (l *sqlListener) ddl() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range l.seen {
		if strings.HasPrefix(s, "CREATE INDEX") {
			n++
		}
	}
	return n
}

func rowsOf(on runs, stmt string, args []any) ([]map[string]any, error) {
	rows, err := on.QueryContext(context.Background(), stmt, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	out := []map[string]any{}
	for rows.Next() {
		vals, ptrs := make([]any, len(cols)), make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := map[string]any{}
		for i, c := range cols {
			row[c] = vals[i]
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// zapOnPostgres is a ZapDB whose server is a PostgreSQL schema of this test's own,
// a second handle to it (a second process), the listener between them, and a plain
// connection to the same schema.
func zapOnPostgres(t *testing.T, schema string, timeout time.Duration) (first, second *ZapDB, l *sqlListener, conn *sql.DB) {
	t.Helper()
	if pg == nil {
		t.Skip("no PostgreSQL: " + pgWhy)
	}
	if err := pg.Exec("postgres", "DROP SCHEMA IF EXISTS "+schema+" CASCADE; CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	conn, err := sql.Open("pgx", pg.DSN(pgtest.Super, "postgres")+" search_path="+schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Exec(`CREATE TABLE _entities (id text NOT NULL, kind text NOT NULL, data jsonb NOT NULL,
		deleted boolean NOT NULL DEFAULT false, PRIMARY KEY (kind, id))`); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l = &sqlListener{db: conn, txs: map[string]*sql.Tx{}}
	srv := &zaphttp.Server{Handler: l.handle}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = ln.Close() })
	open := func() *ZapDB {
		z, err := NewZapDB(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL, Collection: "_entities", QueryTimeout: timeout})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = z.Close() })
		return z
	}
	return open(), open(), l, conn
}

func indexes(t *testing.T, conn *sql.DB) (n int) {
	t.Helper()
	if err := conn.QueryRow(`SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname LIKE 'idx\_%'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// writer opens a transaction that has written to the table and not ended: what an
// index has to wait for.
func writer(t *testing.T, conn *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := conn.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.Exec(`INSERT INTO _entities (id, kind, data) VALUES ('open', 'users', '{}')`); err != nil {
		t.Fatal(err)
	}
	return tx
}

// A process that starts on a table in use finds the indexes an earlier one made and
// asks for no lock: it does not wait for the open writer, and nobody waits for it.
func TestZapIndexThatExistsTakesNoLock(t *testing.T) {
	first, second, l, conn := zapOnPostgres(t, "zap_index_exists", 5*time.Second)
	paths := []string{"Email", "owner", "account.id", strings.Repeat("long", 20)}
	if err := first.Index("users", paths); err != nil {
		t.Fatal(err)
	}
	if got := indexes(t, conn); got != len(paths) || l.ddl() != len(paths) {
		t.Fatalf("made %d indexes with %d statements, want %d", got, l.ddl(), len(paths))
	}

	writer(t, conn)
	start := time.Now()
	if err := second.Index("users", paths); err != nil {
		t.Fatalf("index behind an open writer: %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("waited %s for an index that exists", took)
	}
	if l.ddl() != len(paths) {
		t.Fatalf("%d statements that lock the table, want none", l.ddl()-len(paths))
	}
	for _, p := range paths {
		if !second.indexedPath("users", p) {
			t.Fatalf("%s is not known to be indexed", p)
		}
	}
}

// An index that is missing waits for its lock no longer than its limit, leaves the
// queue when it gives up, and is made by the next call.
func TestZapIndexGivesUpItsPlaceInTheQueue(t *testing.T) {
	z, _, _, conn := zapOnPostgres(t, "zap_index_wait", 1*time.Second)
	open := writer(t, conn)

	err := z.Index("users", []string{"email"})
	if err == nil {
		t.Fatal("an index was made under an open writer")
	}
	if z.indexedPath("users", "email") {
		t.Fatal("a failed index is remembered as made")
	}
	// The server has let go too: another writer is not behind the index.
	deadline := time.Now().Add(3 * time.Second)
	for waiting := 1; waiting > 0; time.Sleep(20 * time.Millisecond) {
		if err := conn.QueryRow(`SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = '_entities'::regclass`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("the index is still waiting on the server after its caller gave up")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := conn.ExecContext(ctx, `INSERT INTO _entities (id, kind, data) VALUES ('next', 'users', '{}')`); err != nil {
		t.Fatalf("a writer after the index gave up: %v", err)
	}

	if err := open.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := z.Index("users", []string{"email"}); err != nil {
		t.Fatalf("index once the table is free: %v", err)
	}
	if indexes(t, conn) != 1 {
		t.Fatal("no index")
	}
}

// An index of the same name in another schema is not this collection's.
func TestZapIndexLooksInItsOwnSchema(t *testing.T) {
	a, _, _, _ := zapOnPostgres(t, "zap_index_a", 5*time.Second)
	b, _, _, conn := zapOnPostgres(t, "zap_index_b", 5*time.Second)
	for _, z := range []*ZapDB{a, b} {
		if err := z.Index("users", []string{"email"}); err != nil {
			t.Fatal(err)
		}
	}
	if indexes(t, conn) != 1 {
		t.Fatal("the second schema took the first one's index for its own")
	}
}
