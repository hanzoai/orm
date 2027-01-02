package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	// Canonical Hanzo SQLite driver. Registers the "sqlite" database/sql name
	// under BOTH build configs — modernc (pure Go, !cgo: keeps CGO_ENABLED=0
	// static builds for IAM/ATS/BD/TA/AML/KMS) and mattn+SQLCipher (cgo). This
	// MUST route through hanzoai/sqlite, never modernc directly: a cgo consumer
	// that also links hanzoai/sqlite (e.g. commerce, for SQLCipher) otherwise
	// registers "sqlite" twice (orm→modernc + hanzoai/sqlite→mattn) and panics
	// at init ("sql: Register called twice for driver sqlite").
	//
	// Imported NAMED for PragmaDSN: it encodes the pragma set in the ACTIVE
	// backend's DSN syntax. The old bare mattn-form `_busy_timeout=` string was
	// SILENTLY IGNORED by modernc (the !cgo backend all CGO=0 auth services run)
	// → busy_timeout=0 + journal_mode=DELETE → immediate SQLITE_BUSY under
	// concurrent writers. PragmaDSN applies busy_timeout+WAL on both backends.
	"hanzo.ai/sqlite"
)

// SQLiteDBConfig holds configuration for a SQLite database.
type SQLiteDBConfig struct {
	Path               string
	Config             SQLiteConfig
	EnableVectorSearch bool
	VectorDimensions   int
	Namespace          string
	// Events makes this file the datastore of a developer's machine: it takes
	// the kinds whose home is the datastore.
	Events bool
}

// SQLiteDB implements the DB interface using SQLite.
type SQLiteDB struct {
	config   *SQLiteDBConfig
	readDB   *sql.DB
	writeDB  *sql.DB
	writeMu  sync.Mutex
	closed   bool
	borrowed bool // conn is caller-owned (AdaptSQLDB): Close must not close it
	mu       sync.RWMutex

	// indexMu serializes Index; indexed is kind → JSON paths that have an index,
	// replaced whole on every change so statements read it without a lock.
	indexMu sync.Mutex
	indexed atomic.Pointer[map[string]map[string]bool]
}

// AdaptSQLDB layers the ORM's typed-record model (the `_entities` table) over an
// already-open *sql.DB the CALLER owns. Use it when a store's database is opened
// elsewhere — cloud's per-org store, for instance, is opened through one seam
// (cek-encrypted SQLite with single-writer WAL pragmas, or a PostgreSQL schema in
// hanzo-sql) and handed to subsystems as a *sql.DB. AdaptSQLDB lets the ORM manage
// records IN that database without owning it: the caller keeps the connection's
// pragmas, encryption, durability, pool and Close; the ORM only ensures its schema
// and marshals records.
//
// The engine is read off the connection's driver, never configured: a pgx pool is
// PostgreSQL (PostgresDB), anything else is SQLite (SQLiteDB). The two keep the same
// records in the same table with the same semantics, so a caller does not branch.
// Close on the returned DB is a no-op — the connection belongs to the caller, who
// closes it.
func AdaptSQLDB(conn *sql.DB) (DB, error) {
	if conn == nil {
		return nil, errors.New("db: AdaptSQLDB requires a non-nil *sql.DB")
	}
	if onPostgres(conn) {
		return adaptPostgres(conn)
	}
	return adaptSQLite(conn)
}

// adaptSQLite is AdaptSQLDB over SQLite.
//
// The one connection serves both reads and writes (the caller's pool, typically
// MaxOpenConns(1) for a serialized single writer), serialized by writeMu exactly as
// NewSQLiteDB serializes against its dedicated write connection. initSchema runs so
// `_entities` exists; any table the caller created is untouched.
func adaptSQLite(conn *sql.DB) (*SQLiteDB, error) {
	db := &SQLiteDB{
		config:   &SQLiteDBConfig{},
		readDB:   conn,
		writeDB:  conn,
		borrowed: true,
	}
	db.indexed.Store(&map[string]map[string]bool{})
	if err := db.initSchema(); err != nil {
		return nil, fmt.Errorf("db: AdaptSQLDB init schema: %w", err)
	}
	return db, nil
}

// Pools are the store's connections, for tables a caller keeps in the same file:
// reads use the first, writes the second.
func (db *SQLiteDB) Pools() (read, write *sql.DB) { return db.readDB, db.writeDB }

// NewSQLiteDB creates a new SQLite database connection.
// memoryStores numbers the ":memory:" stores of this process, one database each.
var memoryStores atomic.Int64

func NewSQLiteDB(cfg *SQLiteDBConfig) (*SQLiteDB, error) {
	if cfg == nil {
		return nil, errors.New("db: SQLiteDBConfig is required")
	}

	dir := filepath.Dir(cfg.Path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("db: failed to create directory %s: %w", dir, err)
	}

	dsn := sqlite.PragmaDSN(cfg.Path, configPragmas(cfg.Config))
	if cfg.Path == ":memory:" {
		// The reads and the writes go through two pools, and every connection to
		// ":memory:" is a database of its own: the writer would build the schema in
		// one and a read would find no table in the next. One named, shared-cache
		// memory database is the same database on every connection, and the name is
		// this store's alone.
		dsn = sqlite.PragmaDSN(fmt.Sprintf("orm-memory-%d", memoryStores.Add(1)), configPragmas(cfg.Config)) +
			"&mode=memory&cache=shared"
	}

	readDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("db: failed to open read connection: %w", err)
	}
	readDB.SetMaxOpenConns(cfg.Config.MaxOpenConns)
	readDB.SetMaxIdleConns(cfg.Config.MaxIdleConns)

	writeDB, err := sql.Open("sqlite", immediateTx(dsn))
	if err != nil {
		readDB.Close()
		return nil, fmt.Errorf("db: failed to open write connection: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)

	db := &SQLiteDB{
		config:  cfg,
		readDB:  readDB,
		writeDB: writeDB,
	}
	db.indexed.Store(&map[string]map[string]bool{})

	if err := db.initSchema(); err != nil {
		db.Close()
		return nil, fmt.Errorf("db: failed to initialize schema: %w", err)
	}

	if cfg.EnableVectorSearch {
		if err := db.initVectorSearch(); err != nil {
			fmt.Printf("Warning: sqlite-vec not available: %v\n", err)
		}
	}

	return db, nil
}

// immediateTx makes every transaction on the returned DSN begin with
// BEGIN IMMEDIATE instead of BEGIN.
//
// It is applied to the WRITE pool only, and it is what makes a read-modify-write
// correct when a second PROCESS holds the same file open — the shape every
// rolling upgrade of a PVC-backed service passes through, and the shape
// `writeMu` cannot cover because a mutex ends at the process boundary.
//
// Under a deferred BEGIN a writer takes a SHARED lock and upgrades on its first
// write. Two processes therefore both enter a transaction, both READ the same
// row, and whichever writes second does so from a snapshot taken before the
// first one committed — a lost update, silently, with both transactions
// reporting success. That is the failure `internal/users/lockout.go` in
// hanzoai/iam counts on not happening when it reads a lockout counter, adds
// one, and writes it back.
//
// BEGIN IMMEDIATE takes the RESERVED lock at BEGIN. The second writer blocks
// there (up to busy_timeout) and does not read until the first has committed,
// so its read-modify-write sees the committed value. Serialization moves from
// "whoever writes first" to "whoever begins first", which is the property a
// transaction is supposed to have.
//
// `_txlock` is a raw DSN parameter, not a pragma, so it cannot ride in
// configPragmas: modernc reads it as `_txlock=` (sqlite.go, beginMode) and
// mattn reads it as `_txlock=`, while PragmaDSN would render a pragma as
// `_pragma=txlock(immediate)` on the pure-Go backend — a name SQLite has no
// pragma for, silently inert. Both backends spell this one the same way, which
// is why it is appended to the built DSN rather than declared beside the
// pragmas.
//
// The read pool keeps the deferred default: a reader that took the reserved
// lock would serialize reads behind writes for no gain.
func immediateTx(dsn string) string {
	if strings.Contains(dsn, "?") {
		return dsn + "&_txlock=immediate"
	}
	return dsn + "?_txlock=immediate"
}

// configPragmas maps SQLiteConfig to the canonical pragma set, applying config
// overrides where set and safe defaults otherwise. busy_timeout + WAL are ALWAYS
// present so concurrent readers/writers block (not error) on a busy database. The
// returned list is encoded by sqlite.PragmaDSN in the active backend's DSN syntax
// (modernc `_pragma=name(value)` / mattn `_name=value`) — the previous bare
// mattn-only string was dropped by modernc, opening the DB with busy_timeout=0 +
// journal_mode=DELETE → SQLITE_BUSY ("database is locked") under load.
func configPragmas(cfg SQLiteConfig) []sqlite.Pragma {
	busy := cfg.BusyTimeout
	if busy <= 0 {
		busy = 10000
	}
	journal := cfg.JournalMode
	if journal == "" {
		journal = "WAL"
	}
	sync := cfg.Synchronous
	if sync == "" {
		sync = "NORMAL"
	}
	cache := cfg.CacheSize
	if cache == 0 {
		cache = -32000
	}
	return []sqlite.Pragma{
		{Name: "busy_timeout", Value: strconv.Itoa(busy)},
		{Name: "journal_mode", Value: journal},
		{Name: "journal_size_limit", Value: "200000000"},
		{Name: "synchronous", Value: sync},
		{Name: "foreign_keys", Value: "ON"},
		{Name: "temp_store", Value: "MEMORY"},
		{Name: "cache_size", Value: strconv.Itoa(cache)},
	}
}

func (db *SQLiteDB) initSchema() error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	_, err := db.writeDB.Exec(`
		CREATE TABLE IF NOT EXISTS _metadata (
			key TEXT PRIMARY KEY,
			value TEXT,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		)
	`)
	if err != nil {
		return err
	}

	_, err = db.writeDB.Exec(`
		CREATE TABLE IF NOT EXISTS _entities (
			id TEXT PRIMARY KEY,
			kind TEXT NOT NULL,
			parent_id TEXT,
			data JSON NOT NULL,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			deleted INTEGER DEFAULT 0
		)
	`)
	if err != nil {
		return err
	}

	// No index on `deleted`: nearly every row is 0, so a statement that reached for
	// it walked every live row of every kind, and with no statistics the planner
	// preferred it to idx_entities_kind. Tombstones are only ever touched by id.
	_, err = db.writeDB.Exec(`
		CREATE INDEX IF NOT EXISTS idx_entities_kind ON _entities(kind);
		CREATE INDEX IF NOT EXISTS idx_entities_parent ON _entities(parent_id);
		DROP INDEX IF EXISTS idx_entities_deleted;
	`)
	return err
}

func (db *SQLiteDB) initVectorSearch() error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	_, err := db.writeDB.Exec(`SELECT load_extension('vec0')`)
	if err != nil {
		paths := []string{"vec0", "/usr/local/lib/sqlite-vec/vec0", "/usr/lib/sqlite-vec/vec0"}
		var loadErr error
		for _, path := range paths {
			_, loadErr = db.writeDB.Exec(fmt.Sprintf(`SELECT load_extension('%s')`, path))
			if loadErr == nil {
				break
			}
		}
		if loadErr != nil {
			return fmt.Errorf("failed to load sqlite-vec: %w", loadErr)
		}
	}

	dims := db.config.VectorDimensions
	if dims == 0 {
		dims = 1536
	}

	_, err = db.writeDB.Exec(fmt.Sprintf(`
		CREATE VIRTUAL TABLE IF NOT EXISTS _vectors USING vec0(
			id TEXT PRIMARY KEY,
			kind TEXT,
			embedding FLOAT[%d],
			metadata JSON
		)
	`, dims))
	if err != nil {
		return fmt.Errorf("failed to create vectors table: %w", err)
	}

	return nil
}

func (db *SQLiteDB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return nil
	}
	db.closed = true

	// A borrowed connection (AdaptSQLDB) is the caller's — readDB and writeDB are
	// the same handle they opened, so closing here would close their file out from
	// under them (and double-close it). The caller closes what the caller opened.
	if db.borrowed {
		return nil
	}

	var errs []error
	if err := db.readDB.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := db.writeDB.Close(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

func (db *SQLiteDB) Get(ctx context.Context, key Key, dst any) error {
	if key == nil {
		return ErrInvalidKey
	}

	row := db.readDB.QueryRowContext(ctx,
		`SELECT data FROM _entities WHERE id = ? AND kind = ? AND deleted = 0`,
		key.Encode(), key.Kind())

	var data []byte
	if err := row.Scan(&data); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNoSuchEntity
		}
		return err
	}

	return json.Unmarshal(data, dst)
}

func (db *SQLiteDB) Put(ctx context.Context, key Key, src any) (Key, error) {
	if key == nil {
		return nil, ErrInvalidKey
	}
	if err := db.writable(key.Kind()); err != nil {
		return nil, err
	}

	data, err := json.Marshal(src)
	if err != nil {
		return nil, fmt.Errorf("db: failed to marshal entity: %w", err)
	}

	var parentID *string
	if p := key.Parent(); p != nil {
		id := p.Encode()
		parentID = &id
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	_, err = db.writeDB.ExecContext(ctx, putSQL, key.Encode(), key.Kind(), parentID, data)

	if err != nil {
		return nil, err
	}
	return key, nil
}

// putSQL writes an entity at its key: a fresh id inserts, an id already held takes
// the new data. ONE statement for the three writers that perform a put — Put,
// PutMulti and the transaction's Put — because it was three copies, and the rule
// below was missing from all three.
//
// A PUT MAKES ITS ROW LIVE. Delete leaves a tombstone (deleted = 1) rather than
// removing the row, and an upsert that replaced only `data` left that tombstone
// standing: the write reported success and every reader — all of which ask for
// deleted = 0 — saw nothing. An identity that had once been deleted could then be
// written again and again and never come back, which for a credential means a key
// that is minted, handed to its holder, and authenticates nobody.
//
// Clearing the flag is the resurrection createIfAbsentSQL already performs, under
// the same kind guard: the id column is a bare primary key, so a row of another
// kind can hold this id, and reviving that row would publish one kind's tombstone
// as another kind's entity. Same kind, live; other kind, the tombstone stands.
const putSQL = `
	INSERT INTO _entities (id, kind, parent_id, data, updated_at)
	VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
	ON CONFLICT(id) DO UPDATE SET
		data = excluded.data,
		updated_at = CURRENT_TIMESTAMP,
		deleted = CASE WHEN _entities.kind = excluded.kind THEN 0 ELSE _entities.deleted END`

// createIfAbsentSQL is the first-writer-wins conditional insert for _entities.
// A fresh id inserts; a conflicting id updates only when the existing row is a
// SAME-KIND soft-deleted row (resurrection), otherwise the DO UPDATE ... WHERE
// guard leaves it untouched. The guard requires kind = excluded.kind so a
// soft-deleted row of another kind is never resurrected under a new kind (no
// type confusion), and kind is deliberately absent from the SET so an existing
// row's kind is immutable. RETURNING emits the id iff a row was written, which
// is the created signal — read by createIfAbsentRow. RETURNING is used rather
// than RowsAffected so the created signal is driver-independent.
const createIfAbsentSQL = `
	INSERT INTO _entities (id, kind, parent_id, data, created_at, updated_at, deleted)
	VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 0)
	ON CONFLICT(id) DO UPDATE SET
		parent_id = excluded.parent_id,
		data = excluded.data,
		created_at = CURRENT_TIMESTAMP,
		updated_at = CURRENT_TIMESTAMP,
		deleted = 0
	WHERE _entities.deleted = 1 AND _entities.kind = excluded.kind
	RETURNING id`

// rowQuerier is the read surface shared by *sql.DB and *sql.Tx, used to
// disambiguate a CreateIfAbsent that wrote no row.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// checkKindMatch resolves a CreateIfAbsent that wrote no row. Existence is
// (kind, id) but the id column is a bare primary key, so an id can be squatted
// by a row of a different kind that Get (which filters by kind) cannot see.
// Reporting created=false there would strand the caller, so checkKindMatch reads
// the squatting row's kind under the caller's write lock / transaction and
// returns ErrKindMismatch when it differs. A same-kind live row is a legitimate
// created=false (nil). A row that vanished under a concurrent delete is also nil.
func checkKindMatch(ctx context.Context, q rowQuerier, id, kind string) error {
	var existing string
	switch err := q.QueryRowContext(ctx, `SELECT kind FROM _entities WHERE id = $1`, id).Scan(&existing); {
	case errors.Is(err, sql.ErrNoRows):
		return nil
	case err != nil:
		return err
	case existing != kind:
		return fmt.Errorf("%w: id %q is held by kind %q, not %q", ErrKindMismatch, id, existing, kind)
	default:
		return nil
	}
}

// createIfAbsentRow maps the RETURNING row-scan to the created signal: a scanned
// id means the row was inserted or resurrected (created); sql.ErrNoRows means a
// live row already held the key (not created).
func createIfAbsentRow(row *sql.Row) (bool, error) {
	var id string
	switch err := row.Scan(&id); {
	case err == nil:
		return true, nil
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	default:
		return false, err
	}
}

// createIfAbsentArgs marshals src and derives the positional args for
// createIfAbsentSQL, shared by the DB and transaction paths. It returns the
// encoded id alongside the args so callers can disambiguate a non-create.
//
// The Incomplete() guard is not enough on its own: sqlKey.Incomplete()
// reports the stored flag, which is false for NewKey(kind, "", 0, nil) — an
// empty stringID whose Encode() is the empty string. Left unguarded, every
// empty-id create across all kinds would collide on the single id="" row. The
// empty check closes that; Encode() after a false Incomplete() is non-mutating
// in the empty case (it only allocates an id when the incomplete flag is set).
func createIfAbsentArgs(key Key, src any) (string, []any, error) {
	if key == nil || key.Incomplete() {
		return "", nil, ErrInvalidKey
	}
	id := key.Encode()
	if id == "" {
		return "", nil, ErrInvalidKey
	}
	data, err := json.Marshal(src)
	if err != nil {
		return "", nil, fmt.Errorf("db: failed to marshal entity: %w", err)
	}
	var parentID *string
	if p := key.Parent(); p != nil {
		pid := p.Encode()
		parentID = &pid
	}
	return id, []any{id, key.Kind(), parentID, data}, nil
}

func (db *SQLiteDB) CreateIfAbsent(ctx context.Context, key Key, src any) (bool, error) {
	id, args, err := createIfAbsentArgs(key, src)
	if err != nil {
		return false, err
	}
	if err := db.writable(key.Kind()); err != nil {
		return false, err
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	created, err := createIfAbsentRow(db.writeDB.QueryRowContext(ctx, createIfAbsentSQL, args...))
	if err != nil || created {
		return created, err
	}
	// No row written under the write lock: a same-kind live row (created=false)
	// or a different-kind row squatting the id — surface the latter loudly.
	return false, checkKindMatch(ctx, db.writeDB, id, key.Kind())
}

func (db *SQLiteDB) Delete(ctx context.Context, key Key) error {
	if key == nil {
		return ErrInvalidKey
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	_, err := db.writeDB.ExecContext(ctx, `
		UPDATE _entities SET deleted = 1, updated_at = CURRENT_TIMESTAMP
		WHERE id = ? AND kind = ?
	`, key.Encode(), key.Kind())
	return err
}

func (db *SQLiteDB) writable(kind string) error {
	if db.config.Events {
		return nil
	}
	return Writable(kind)
}

// Purge removes the row.
func (db *SQLiteDB) Purge(ctx context.Context, key Key) error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	_, err := db.writeDB.ExecContext(ctx, `DELETE FROM _entities WHERE id = ? AND kind = ?`, key.Encode(), key.Kind())
	return err
}

func (db *SQLiteDB) GetMulti(ctx context.Context, keys []Key, dst any) error {
	if len(keys) == 0 {
		return nil
	}

	var b strings.Builder
	b.Grow(72 + len(keys)*7)
	b.WriteString("SELECT id, data FROM _entities WHERE (id, kind) IN (")
	args := make([]any, len(keys)*2)
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString("(?, ?)")
		args[i*2] = k.Encode()
		args[i*2+1] = k.Kind()
	}
	b.WriteString(") AND deleted = 0")

	rows, err := db.readDB.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	results := make(map[string][]byte, len(keys))
	for rows.Next() {
		var id string
		var data []byte
		if err := rows.Scan(&id, &data); err != nil {
			return err
		}
		results[id] = data
	}

	return placeEntities(keys, results, dst)
}

func (db *SQLiteDB) PutMulti(ctx context.Context, keys []Key, src any) ([]Key, error) {
	if len(keys) == 0 {
		return keys, nil
	}

	srcVal := reflect.ValueOf(src)
	if srcVal.Kind() != reflect.Slice {
		return nil, errors.New("db: src must be a slice")
	}
	if srcVal.Len() != len(keys) {
		return nil, errors.New("db: keys and src must have same length")
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, putSQL)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()

	for i, key := range keys {
		if err := db.writable(key.Kind()); err != nil {
			return nil, err
		}
		data, err := json.Marshal(srcVal.Index(i).Interface())
		if err != nil {
			return nil, err
		}

		var parentID *string
		if p := key.Parent(); p != nil {
			id := p.Encode()
			parentID = &id
		}

		_, err = stmt.ExecContext(ctx, key.Encode(), key.Kind(), parentID, data)
		if err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return keys, nil
}

func (db *SQLiteDB) DeleteMulti(ctx context.Context, keys []Key) error {
	if len(keys) == 0 {
		return nil
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
		UPDATE _entities SET deleted = 1, updated_at = CURRENT_TIMESTAMP
		WHERE id = ? AND kind = ?
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, key := range keys {
		_, err = stmt.ExecContext(ctx, key.Encode(), key.Kind())
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (db *SQLiteDB) Query(kind string) Query {
	return &sqliteQuery{
		db:   db,
		kind: kind,
	}
}

func (db *SQLiteDB) VectorSearch(ctx context.Context, opts *VectorSearchOptions) ([]VectorResult, error) {
	if opts == nil || len(opts.Vector) == 0 {
		return nil, errors.New("db: VectorSearchOptions with Vector is required")
	}

	vectorJSON, err := json.Marshal(opts.Vector)
	if err != nil {
		return nil, err
	}

	limit := opts.Limit
	if limit == 0 {
		limit = 10
	}

	query := `SELECT id, distance, metadata FROM _vectors WHERE embedding MATCH ?`
	args := []any{string(vectorJSON)}

	if opts.Kind != "" {
		query += " AND kind = ?"
		args = append(args, opts.Kind)
	}

	query += fmt.Sprintf(" ORDER BY distance LIMIT %d", limit)

	rows, err := db.readDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []VectorResult
	for rows.Next() {
		var r VectorResult
		var distance float32
		var metadataJSON []byte

		if err := rows.Scan(&r.ID, &distance, &metadataJSON); err != nil {
			return nil, err
		}

		r.Score = 1 / (1 + distance)

		if opts.MinScore > 0 && r.Score < opts.MinScore {
			continue
		}

		if len(metadataJSON) > 0 {
			json.Unmarshal(metadataJSON, &r.Metadata)
		}
		results = append(results, r)
	}

	return results, rows.Err()
}

func (db *SQLiteDB) PutVector(ctx context.Context, kind string, id string, vector []float32, metadata map[string]any) error {
	vectorJSON, err := json.Marshal(vector)
	if err != nil {
		return err
	}

	var metadataJSON []byte
	if metadata != nil {
		metadataJSON, err = json.Marshal(metadata)
		if err != nil {
			return err
		}
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	_, err = db.writeDB.ExecContext(ctx, `
		INSERT OR REPLACE INTO _vectors (id, kind, embedding, metadata)
		VALUES (?, ?, ?, ?)
	`, id, kind, string(vectorJSON), metadataJSON)

	return err
}

func (db *SQLiteDB) NewKey(kind string, stringID string, intID int64, parent Key) Key {
	return &sqlKey{
		kind:      kind,
		stringID:  stringID,
		intID:     intID,
		parent:    parent,
		namespace: db.config.Namespace,
	}
}

func (db *SQLiteDB) NewIncompleteKey(kind string, parent Key) Key {
	return &sqlKey{
		kind:       kind,
		parent:     parent,
		namespace:  db.config.Namespace,
		incomplete: true,
	}
}

func (db *SQLiteDB) AllocateIDs(kind string, parent Key, n int) ([]Key, error) {
	keys := make([]Key, n)
	for i := range n {
		keys[i] = &sqlKey{
			kind:      kind,
			stringID:  newStringID(),
			parent:    parent,
			namespace: db.config.Namespace,
		}
	}
	return keys, nil
}

func (db *SQLiteDB) RunInTransaction(ctx context.Context, fn func(tx Transaction) error, opts *TransactionOptions) error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	sqlTx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer sqlTx.Rollback()

	tx := &sqliteTransaction{db: db, tx: sqlTx}

	if err := fn(tx); err != nil {
		return err
	}

	return sqlTx.Commit()
}

// sqlKey implements the Key interface.
type sqlKey struct {
	kind       string
	stringID   string
	intID      int64
	parent     Key
	namespace  string
	incomplete bool
}

func (k *sqlKey) Kind() string      { return k.kind }
func (k *sqlKey) StringID() string  { return k.stringID }
func (k *sqlKey) IntID() int64      { return k.intID }
func (k *sqlKey) Parent() Key       { return k.parent }
func (k *sqlKey) Namespace() string { return k.namespace }
func (k *sqlKey) Incomplete() bool  { return k.incomplete }

func (k *sqlKey) Encode() string {
	if k.stringID != "" {
		return k.stringID
	}
	if k.intID != 0 {
		return strconv.FormatInt(k.intID, 10)
	}
	if k.incomplete {
		k.stringID = newStringID()
		k.incomplete = false
	}
	return k.stringID
}

func (k *sqlKey) Equal(other Key) bool {
	if other == nil {
		return false
	}
	return k.Kind() == other.Kind() && k.Encode() == other.Encode()
}

// sqliteQuery implements Query for SQLite.
type sqliteQuery struct {
	db   *SQLiteDB
	tx   *sql.Tx
	kind string

	filters     []QueryFilter
	orders      []QueryOrder
	projections []string
	ancestor    Key
	limit       int
	offset      int
	distinct    bool
	startCursor *SimpleCursor
	endCursor   *SimpleCursor
	// after is set by After: the walk is in key order, from after the id held.
	after *string
}

func (q *sqliteQuery) Filter(filterStr string, value any) Query {
	field, op := ParseFilterString(filterStr)
	return q.FilterField(field, op, value)
}

func (q *sqliteQuery) FilterField(fieldPath string, op string, value any) Query {
	newQ := q.clone()
	newQ.filters = append(newQ.filters, QueryFilter{
		Field: fieldPath, Op: NormalizeOp(op), Value: value,
	})
	return newQ
}

func (q *sqliteQuery) Order(fieldPath string) Query {
	newQ := q.clone()
	if after, ok := strings.CutPrefix(fieldPath, "-"); ok {
		newQ.orders = append(newQ.orders, QueryOrder{
			Field: after, Desc: true,
		})
	} else {
		newQ.orders = append(newQ.orders, QueryOrder{Field: fieldPath})
	}
	return newQ
}

func (q *sqliteQuery) OrderDesc(fieldPath string) Query {
	newQ := q.clone()
	newQ.orders = append(newQ.orders, QueryOrder{Field: fieldPath, Desc: true})
	return newQ
}

func (q *sqliteQuery) After(id string) Query {
	newQ := q.clone()
	newQ.after = &id
	return newQ
}

func (q *sqliteQuery) Limit(limit int) Query {
	newQ := q.clone()
	newQ.limit = limit
	return newQ
}

func (q *sqliteQuery) Offset(offset int) Query {
	newQ := q.clone()
	newQ.offset = offset
	return newQ
}

func (q *sqliteQuery) Project(fieldNames ...string) Query {
	newQ := q.clone()
	newQ.projections = append(newQ.projections, fieldNames...)
	return newQ
}

func (q *sqliteQuery) Distinct() Query {
	newQ := q.clone()
	newQ.distinct = true
	return newQ
}

func (q *sqliteQuery) Ancestor(ancestor Key) Query {
	newQ := q.clone()
	newQ.ancestor = ancestor
	return newQ
}

func (q *sqliteQuery) Start(cursor Cursor) Query {
	newQ := q.clone()
	if c, ok := cursor.(*SimpleCursor); ok {
		newQ.startCursor = c
	}
	return newQ
}

func (q *sqliteQuery) End(cursor Cursor) Query {
	newQ := q.clone()
	if c, ok := cursor.(*SimpleCursor); ok {
		newQ.endCursor = c
	}
	return newQ
}

func (q *sqliteQuery) GetAll(ctx context.Context, dst any) ([]Key, error) {
	if q.limit <= 0 {
		q.limit = MaxGetAll
	}
	query, args := q.buildSQL()

	var rows *sql.Rows
	var err error
	if q.tx != nil {
		rows, err = q.tx.QueryContext(ctx, query, args...)
	} else {
		rows, err = q.db.readDB.QueryContext(ctx, query, args...)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return readEntities(rows, q.kind, q.db.config.Namespace, dst)
}

func (q *sqliteQuery) First(ctx context.Context, dst any) (Key, error) {
	limitedQ := q.Limit(1).(*sqliteQuery)
	query, args := limitedQ.buildSQL()

	var row *sql.Row
	if q.tx != nil {
		row = q.tx.QueryRowContext(ctx, query, args...)
	} else {
		row = q.db.readDB.QueryRowContext(ctx, query, args...)
	}

	var id string
	var data []byte
	if err := row.Scan(&id, &data); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNoSuchEntity
		}
		return nil, err
	}

	if err := json.Unmarshal(data, dst); err != nil {
		return nil, err
	}

	return &sqlKey{
		kind: q.kind, stringID: id, namespace: q.db.config.Namespace,
	}, nil
}

func (q *sqliteQuery) Count(ctx context.Context) (int, error) {
	where, args, _ := q.buildWhere()
	query := `SELECT COUNT(*) FROM ` + q.from() + ` WHERE ` + where

	var row *sql.Row
	if q.tx != nil {
		row = q.tx.QueryRowContext(ctx, query, args...)
	} else {
		row = q.db.readDB.QueryRowContext(ctx, query, args...)
	}

	var count int
	err := row.Scan(&count)
	return count, err
}

// Sum totals one numeric field over the selected rows. Non-numeric and absent
// values contribute nothing: json_extract yields NULL, and SUM skips NULLs.
func (q *sqliteQuery) Sum(ctx context.Context, field string) (float64, error) {
	total, _, err := q.reduce(ctx, field)
	return total, err
}

// Avg is the mean of that field, with the count it was taken over so a caller can
// tell an average of nothing from an average that happens to be zero.
func (q *sqliteQuery) Avg(ctx context.Context, field string) (float64, int, error) {
	total, n, err := q.reduce(ctx, field)
	if err != nil || n == 0 {
		return 0, n, err
	}
	return total / float64(n), n, nil
}

// reduce is the one statement both aggregates read, so they can never disagree
// about which rows counted. It counts the rows that CONTRIBUTED — those whose
// field is a number — not the rows the filter matched, which is what makes Avg
// the mean of the values present rather than of the rows scanned.
func (q *sqliteQuery) reduce(ctx context.Context, field string) (float64, int, error) {
	where, args, _ := q.buildWhere()
	expr := jsonExpr(ToJSONFieldName(field))
	query := fmt.Sprintf(
		`SELECT COALESCE(SUM(CAST(%s AS REAL)), 0), COUNT(%s) FROM %s WHERE %s`,
		expr, expr, q.from(), where)

	var row *sql.Row
	if q.tx != nil {
		row = q.tx.QueryRowContext(ctx, query, args...)
	} else {
		row = q.db.readDB.QueryRowContext(ctx, query, args...)
	}
	var total float64
	var n int
	if err := row.Scan(&total, &n); err != nil {
		return 0, 0, err
	}
	return total, n, nil
}

func (q *sqliteQuery) Keys(ctx context.Context) ([]Key, error) {
	where, args, driven := q.buildWhere()
	query := `SELECT id FROM ` + q.from() + ` WHERE ` + where
	query += q.buildOrderBy(driven)
	query += q.buildLimitOffset()

	var rows *sql.Rows
	var err error
	if q.tx != nil {
		rows, err = q.tx.QueryContext(ctx, query, args...)
	} else {
		rows, err = q.db.readDB.QueryContext(ctx, query, args...)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var keys []Key
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		keys = append(keys, &sqlKey{
			kind: q.kind, stringID: id, namespace: q.db.config.Namespace,
		})
	}
	return keys, rows.Err()
}

func (q *sqliteQuery) Run(ctx context.Context) Iterator {
	query, args := q.buildSQL()

	var rows *sql.Rows
	var err error
	if q.tx != nil {
		rows, err = q.tx.QueryContext(ctx, query, args...)
	} else {
		rows, err = q.db.readDB.QueryContext(ctx, query, args...)
	}

	return &sqlIterator{
		rows: rows, err: err, kind: q.kind, namespace: q.db.config.Namespace,
	}
}

func (q *sqliteQuery) buildSQL() (string, []any) {
	var normBuf [8]string
	normFields := q.normalizeFilterFields(normBuf[:0])
	indexed := q.db.indexedPaths(q.kind)
	drive := drivingFilterNorm(q.filters, normFields, indexed)

	var b strings.Builder
	b.Grow(160)
	b.WriteString("SELECT ")
	if q.distinct {
		b.WriteString("DISTINCT ")
	}
	b.WriteString("id, data FROM ")
	q.writeFrom(&b, normFields, drive)
	b.WriteString(" WHERE ")
	args := q.writeWhere(&b, normFields, indexed, drive)
	q.writeOrderBy(&b, drive >= 0)
	q.writeLimitOffset(&b)

	return b.String(), args
}

func (q *sqliteQuery) normalizeFilterFields(buf []string) []string {
	if len(q.filters) == 0 {
		return nil
	}
	if cap(buf) >= len(q.filters) {
		buf = buf[:len(q.filters)]
	} else {
		buf = make([]string, len(q.filters))
	}
	for i, f := range q.filters {
		buf[i] = ToJSONFieldName(f.Field)
	}
	return buf
}

// buildWhere is the WHERE clause of every statement over q, its arguments, and
// whether one of q's filters drives an index (sqlite_index.go). It starts with the
// kind as a literal so the kind's partial indexes apply; an indexed filter that does
// not drive is written +expr, which still filters but cannot be chosen as the index.
func (q *sqliteQuery) buildWhere() (string, []any, bool) {
	var normBuf [8]string
	normFields := q.normalizeFilterFields(normBuf[:0])
	indexed := q.db.indexedPaths(q.kind)
	drive := drivingFilterNorm(q.filters, normFields, indexed)

	var b strings.Builder
	b.Grow(96)
	args := q.writeWhere(&b, normFields, indexed, drive)
	return b.String(), args, drive >= 0
}

func (q *sqliteQuery) writeWhere(b *strings.Builder, normFields []string, indexed map[string]bool, drive int) []any {
	writeKindClause(b, q.kind)

	argCap := len(q.filters)
	if q.ancestor != nil {
		argCap++
	}
	if q.after != nil && *q.after != "" {
		argCap++
	}
	if q.startCursor != nil {
		argCap++
	}
	if q.endCursor != nil {
		argCap++
	}
	var args []any
	if argCap > 0 {
		args = make([]any, 0, argCap)
	}

	if q.ancestor != nil {
		b.WriteString(" AND parent_id = ?")
		args = append(args, q.ancestor.Encode())
	}

	for i, f := range q.filters {
		b.WriteString(" AND ")
		fieldName := normFields[i]
		if zeroEquality(f) {
			b.WriteString("COALESCE(")
			writeJSONExpr(b, fieldName)
			b.WriteString(", 0) = ?")
			args = append(args, 0)
			continue
		}
		demote := indexed[fieldName] && i != drive
		if f.Value == nil {
			writeAbsence(b, fieldName, f.Op, demote)
			continue
		}
		if demote {
			b.WriteByte('+')
		}
		writeJSONExpr(b, fieldName)
		b.WriteByte(' ')
		b.WriteString(f.Op)
		b.WriteString(" ?")
		args = append(args, f.Value)
	}

	if q.after != nil && *q.after != "" {
		b.WriteString(" AND id > ?")
		args = append(args, *q.after)
	}
	if q.startCursor != nil {
		b.WriteString(" AND id >= ?")
		args = append(args, q.startCursor.ID)
	}
	if q.endCursor != nil {
		b.WriteString(" AND id < ?")
		args = append(args, q.endCursor.ID)
	}

	return args
}

func writeAbsence(b *strings.Builder, fieldName, op string, demote bool) {
	switch op {
	case "=", "==":
		if demote {
			b.WriteByte('+')
		}
		writeJSONExpr(b, fieldName)
		b.WriteString(" IS NULL")
	case "!=", "<>":
		if demote {
			b.WriteByte('+')
		}
		writeJSONExpr(b, fieldName)
		b.WriteString(" IS NOT NULL")
	default:
		b.WriteString("1 = 0")
	}
}

// absence is the condition a filter with a nil value states: "=" holds where the
// document has no value at path (the field is missing or null), "!=" where it has
// one. A range over nothing holds nowhere. It is written for both engines, whose
// JSON paths differ and whose IS NULL is the same.
func absence(path, op string) string {
	switch op {
	case "=", "==":
		return path + " IS NULL"
	case "!=", "<>":
		return path + " IS NOT NULL"
	default:
		return "1 = 0"
	}
}

func (q *sqliteQuery) writeFrom(b *strings.Builder, normFields []string, drive int) {
	if q.after == nil && drive >= 0 {
		if f := q.filters[drive]; f.Value == nil && f.Op == "=" {
			b.WriteString("_entities INDEXED BY ")
			b.WriteByte('"')
			b.WriteString(indexPrefix)
			b.WriteString(q.kind)
			b.WriteByte('_')
			b.WriteString(normFields[drive])
			b.WriteByte('"')
			return
		}
	}
	b.WriteString("_entities")
}

// from is the table a statement over q reads, naming the index when a nil
// equality drives it. SQLite answers IS NULL from an expression index, but with no
// statistics it estimates the kind index as cheaper and reads the whole kind; the
// one query that asks which records still lack a field is exactly the one that
// must not.
func (q *sqliteQuery) from() string {
	if q.after != nil {
		return "_entities" // a key-order walk reads the table by its key
	}
	indexed := q.db.indexedPaths(q.kind)
	if d := drivingFilter(q.filters, indexed); d >= 0 {
		if f := q.filters[d]; f.Value == nil && f.Op == "=" {
			return "_entities INDEXED BY " + quoteIdent(indexPrefix+q.kind+"_"+ToJSONFieldName(f.Field))
		}
	}
	return "_entities"
}

func (q *sqliteQuery) writeOrderBy(b *strings.Builder, driven bool) {
	if q.after != nil {
		b.WriteString(" ORDER BY id ASC")
		return
	}
	if len(q.orders) == 0 {
		return
	}
	b.WriteString(" ORDER BY ")
	for i, o := range q.orders {
		if i > 0 {
			b.WriteString(", ")
		}
		if driven {
			b.WriteByte('+')
		}
		writeJSONExpr(b, ToJSONFieldName(o.Field))
		if o.Desc {
			b.WriteString(" DESC")
		} else {
			b.WriteString(" ASC")
		}
	}
}

// buildOrderBy orders by each field. When a filter drives an index the order terms
// are written +expr, so the planner sorts what that index found instead of walking
// another index in order and filtering as it goes; with no driving filter an index
// on the first order field may serve the order itself.
func (q *sqliteQuery) buildOrderBy(driven bool) string {
	var b strings.Builder
	q.writeOrderBy(&b, driven)
	return b.String()
}

func (q *sqliteQuery) writeLimitOffset(b *strings.Builder) {
	var tmp [20]byte
	if q.limit > 0 {
		b.WriteString(" LIMIT ")
		b.Write(strconv.AppendInt(tmp[:0], int64(q.limit), 10))
	}
	if q.offset > 0 {
		b.WriteString(" OFFSET ")
		b.Write(strconv.AppendInt(tmp[:0], int64(q.offset), 10))
	}
}

func (q *sqliteQuery) buildLimitOffset() string {
	if q.limit <= 0 && q.offset <= 0 {
		return ""
	}
	var b strings.Builder
	q.writeLimitOffset(&b)
	return b.String()
}

func (q *sqliteQuery) clone() *sqliteQuery {
	newQ := *q
	newQ.filters = append([]QueryFilter{}, q.filters...)
	newQ.orders = append([]QueryOrder{}, q.orders...)
	newQ.projections = append([]string{}, q.projections...)
	return &newQ
}

// sqlIterator implements Iterator.
type sqlIterator struct {
	rows      *sql.Rows
	err       error
	kind      string
	namespace string
	offset    int
}

func (it *sqlIterator) Next(dst any) (Key, error) {
	if it.err != nil {
		return nil, it.err
	}
	if it.rows == nil {
		return nil, errors.New("db: iterator exhausted")
	}
	if !it.rows.Next() {
		if err := it.rows.Err(); err != nil {
			return nil, err
		}
		return nil, errors.New("db: no more results")
	}

	var id string
	var data []byte
	if err := it.rows.Scan(&id, &data); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return nil, err
	}

	it.offset++

	// If the stored ID is a pure positive integer, restore it as an integer key
	// (integer keys are stored as their decimal string representation in SQLite).
	// This ensures downstream hashid encoding works correctly.
	if intID, err := strconv.ParseInt(id, 10, 64); err == nil && intID > 0 {
		return &sqlKey{
			kind: it.kind, intID: intID, namespace: it.namespace,
		}, nil
	}
	return &sqlKey{
		kind: it.kind, stringID: id, namespace: it.namespace,
	}, nil
}

func (it *sqlIterator) Cursor() (Cursor, error) {
	if it.rows == nil {
		return nil, errors.New("db: iterator not initialized")
	}
	return &SimpleCursor{
		ID: fmt.Sprintf("%d", it.offset), Offset: it.offset,
	}, nil
}

// sqliteTransaction implements Transaction.
type sqliteTransaction struct {
	db *SQLiteDB
	tx *sql.Tx
}

func (t *sqliteTransaction) Get(key Key, dst any) error {
	row := t.tx.QueryRow(
		`SELECT data FROM _entities WHERE id = ? AND kind = ? AND deleted = 0`,
		key.Encode(), key.Kind())

	var data []byte
	if err := row.Scan(&data); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNoSuchEntity
		}
		return err
	}
	return json.Unmarshal(data, dst)
}

// GetForUpdate is Get under SQLite. SQLite does not support FOR UPDATE in the
// same way Postgres does — the SQLite driver already serializes all writers
// via db.writeMu (see SQLiteDB.RunInTransaction), so a simple Get under an
// active write-tx is effectively row-exclusive. Concurrent txs on the same
// *SQLiteDB cannot overlap at all.
// Purge removes the row.
func (t *sqliteTransaction) Purge(key Key) error {
	_, err := t.tx.Exec(`DELETE FROM _entities WHERE id = ? AND kind = ?`, key.Encode(), key.Kind())
	return err
}

func (t *sqliteTransaction) GetForUpdate(key Key, dst any) error {
	return t.Get(key, dst)
}

func (t *sqliteTransaction) Put(key Key, src any) (Key, error) {
	if err := t.db.writable(key.Kind()); err != nil {
		return nil, err
	}
	data, err := json.Marshal(src)
	if err != nil {
		return nil, err
	}

	var parentID *string
	if p := key.Parent(); p != nil {
		id := p.Encode()
		parentID = &id
	}

	_, err = t.tx.Exec(putSQL, key.Encode(), key.Kind(), parentID, data)

	return key, err
}

func (t *sqliteTransaction) CreateIfAbsent(key Key, src any) (bool, error) {
	id, args, err := createIfAbsentArgs(key, src)
	if err != nil {
		return false, err
	}
	if err := t.db.writable(key.Kind()); err != nil {
		return false, err
	}
	created, err := createIfAbsentRow(t.tx.QueryRow(createIfAbsentSQL, args...))
	if err != nil || created {
		return created, err
	}
	return false, checkKindMatch(context.Background(), t.tx, id, key.Kind())
}

func (t *sqliteTransaction) Delete(key Key) error {
	_, err := t.tx.Exec(`
		UPDATE _entities SET deleted = 1, updated_at = CURRENT_TIMESTAMP
		WHERE id = ? AND kind = ?
	`, key.Encode(), key.Kind())
	return err
}

func (t *sqliteTransaction) Query(kind string) Query {
	return &sqliteQuery{db: t.db, kind: kind, tx: t.tx}
}
