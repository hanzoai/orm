package hydrate

// The four stores on one machine: SQL and Datastore are tables in the service's
// SQLite file, KV is the process's memory cache, and blobs are files in a folder
// beside it. Records are stored as Encode writes them.

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"hanzo.ai/orm"
	"hanzo.ai/orm/db"
)

const localSchema = `
CREATE TABLE IF NOT EXISTS _records (
	kind TEXT NOT NULL, id TEXT NOT NULL, version INTEGER NOT NULL, data BLOB NOT NULL,
	PRIMARY KEY (kind, id));
CREATE TABLE IF NOT EXISTS _facts (
	seq INTEGER PRIMARY KEY, kind TEXT NOT NULL, id TEXT NOT NULL, data BLOB NOT NULL);
CREATE INDEX IF NOT EXISTS _facts_id ON _facts (kind, id);`

// consentKind holds consent: fields actor_id, channel, purpose and granted.
const consentKind = "consent"

func openLocal(path string) (*Planner, error) {
	store, err := db.NewSQLiteDB(&db.SQLiteDBConfig{Path: path, Config: db.SQLiteConfig{MaxOpenConns: 8, MaxIdleConns: 4}})
	if err != nil {
		return nil, err
	}
	read, write := store.Pools()
	dir := strings.TrimSuffix(path, filepath.Ext(path)) + ".blobs"
	if _, err = write.Exec(localSchema); err == nil {
		err = os.MkdirAll(dir, 0o700)
	}
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("hydrate: open %s: %w", path, err)
	}
	cache := orm.NewMemoryCache(0)
	p := NewPlanner(PlannerConfig{
		KV:        localKV{cache},
		SQL:       localSQL{read, write},
		Datastore: localFacts{read, write},
		Blobs:     localBlobs(dir),
	})
	p.close = func() error { return errors.Join(cache.Close(), store.Close()) }
	return p, nil
}

type localKV struct{ cache *orm.MemoryCache }

func (k localKV) GetBatch(ctx context.Context, kind string, ids []string) (map[string]VersionedBytes, error) {
	found, err := k.cache.GetEntities(ctx, kind, ids)
	out := make(map[string]VersionedBytes, len(found))
	for id, data := range found {
		out[id] = VersionedBytes{Data: data} // the record carries its version
	}
	return out, err
}

func (k localKV) SetBatchVersioned(ctx context.Context, kind string, items map[string]VersionedBytes, ttl time.Duration) error {
	for id, v := range items {
		if _, err := k.cache.SetEntityVersioned(ctx, kind, id, v.Version, v.Data, ttl); err != nil {
			return err
		}
	}
	return nil
}

// records reads the encoded records a statement selects.
func records(ctx context.Context, conn *sql.DB, query string, args ...any) ([]Record, error) {
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		rec, err := Decode(data)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

type localSQL struct{ read, write *sql.DB }

func (s localSQL) GetBatch(ctx context.Context, kind string, ids []string) (map[string]Record, error) {
	out := make(map[string]Record, len(ids))
	for _, id := range ids {
		recs, err := records(ctx, s.read, `SELECT data FROM _records WHERE kind = ? AND id = ?`, kind, id)
		if err != nil {
			return nil, err
		}
		if len(recs) == 1 {
			out[id] = recs[0]
		}
	}
	return out, nil
}

func (s localSQL) Filter(ctx context.Context, q Query) ([]Record, error) {
	recs, err := records(ctx, s.read, `SELECT data FROM _records WHERE kind = ? ORDER BY id`, q.Kind)
	if err != nil {
		return nil, err
	}
	return selectRecords(recs, q), nil
}

// GateConsent allows an actor that has a consent record for the channel and
// purpose and none that withholds it.
func (s localSQL) GateConsent(ctx context.Context, org, channel, purpose string, actorIDs []string) (map[string]bool, error) {
	recs, err := s.Filter(ctx, Query{Kind: consentKind, Org: org, Filters: map[string]any{"channel": channel, "purpose": purpose}})
	if err != nil {
		return nil, err
	}
	granted := make(map[string]bool)
	for _, rec := range recs {
		actor, _ := rec.Fields["actor_id"].(string)
		seen, ok := granted[actor]
		yes, _ := rec.Fields["granted"].(bool)
		granted[actor] = yes && (seen || !ok)
	}
	out := make(map[string]bool, len(actorIDs))
	for _, id := range actorIDs {
		if granted[id] {
			out[id] = true
		}
	}
	return out, nil
}

func (s localSQL) Put(ctx context.Context, kind string, rec Record) (uint64, error) {
	if err := db.Writable(kind); err != nil {
		return 0, err
	}
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var last uint64
	err = tx.QueryRowContext(ctx, `SELECT version FROM _records WHERE kind = ? AND id = ?`, kind, rec.ID).Scan(&last)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	rec.Version = last + 1
	data, err := Encode(rec)
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO _records (kind, id, version, data) VALUES (?, ?, ?, ?)
		ON CONFLICT (kind, id) DO UPDATE SET version = excluded.version, data = excluded.data`,
		kind, rec.ID, rec.Version, data); err != nil {
		return 0, err
	}
	return rec.Version, tx.Commit()
}

type localFacts struct{ read, write *sql.DB }

func (f localFacts) Query(ctx context.Context, q Query) ([]Record, error) {
	recs, err := records(ctx, f.read, `SELECT data FROM _facts WHERE kind = ? ORDER BY seq`, q.Kind)
	if err != nil {
		return nil, err
	}
	return selectRecords(recs, q), nil
}

// GetBatch returns the last record appended under each id.
func (f localFacts) GetBatch(ctx context.Context, kind string, ids []string) (map[string]Record, error) {
	out := make(map[string]Record, len(ids))
	for _, id := range ids {
		recs, err := records(ctx, f.read, `SELECT data FROM _facts WHERE kind = ? AND id = ? ORDER BY seq DESC LIMIT 1`, kind, id)
		if err != nil {
			return nil, err
		}
		if len(recs) == 1 {
			out[id] = recs[0]
		}
	}
	return out, nil
}

func (f localFacts) Append(ctx context.Context, kind string, recs []Record) error {
	tx, err := f.write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, rec := range recs {
		data, err := Encode(rec)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO _facts (kind, id, data) VALUES (?, ?, ?)`, kind, rec.ID, data); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// selectRecords applies q to recs. Filters compare as text, as the SQL server
// compares a field.
func selectRecords(recs []Record, q Query) []Record {
	recs = slices.DeleteFunc(recs, func(r Record) bool {
		if q.Org != "" && r.Org != q.Org ||
			!q.Since.IsZero() && r.UpdatedAt.Before(q.Since) ||
			!q.Until.IsZero() && r.UpdatedAt.After(q.Until) {
			return true
		}
		for name, want := range q.Filters {
			got, ok := r.Fields[name]
			if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
				return true
			}
		}
		return false
	})
	if q.OrderBy != "" {
		slices.SortStableFunc(recs, func(a, b Record) int {
			var c int
			switch q.OrderBy {
			case "id":
				c = strings.Compare(a.ID, b.ID)
			case "updated_at":
				c = a.UpdatedAt.Compare(b.UpdatedAt)
			default:
				x, y := a.Fields[q.OrderBy], b.Fields[q.OrderBy]
				m, mok := asInt64(x)
				n, nok := asInt64(y)
				if mok && nok {
					c = cmp.Compare(m, n)
				} else {
					c = strings.Compare(fmt.Sprint(x), fmt.Sprint(y))
				}
			}
			if q.Desc {
				return -c
			}
			return c
		})
	}
	recs = recs[min(max(q.Offset, 0), len(recs)):]
	if q.Limit > 0 {
		recs = recs[:min(q.Limit, len(recs))]
	}
	return recs
}

// localBlobs is a folder with one file per blob, named by its hash.
type localBlobs string

// path refuses anything but a hash, so a name cannot leave the folder.
func (dir localBlobs) path(hash string) (string, error) {
	if b, err := hex.DecodeString(hash); err != nil || len(b) != 32 || hash != strings.ToLower(hash) {
		return "", ErrInvalidHash
	}
	return filepath.Join(string(dir), hash), nil
}

func (dir localBlobs) Get(_ context.Context, hash string) ([]byte, error) {
	path, err := dir.path(hash)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

// Put writes to a temporary name, syncs, then renames, so a file under a hash is
// always whole.
func (dir localBlobs) Put(_ context.Context, data []byte) (string, error) {
	hash := HashBytes(data)
	path, err := dir.path(hash)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		return hash, err
	}
	tmp, err := os.CreateTemp(string(dir), "tmp-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err = errors.Join(err, tmp.Sync(), tmp.Close()); err != nil {
		return "", err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return "", err
	}
	folder, err := os.Open(string(dir))
	if err != nil {
		return "", err
	}
	defer folder.Close()
	return hash, folder.Sync()
}
