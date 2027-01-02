// Package tier keeps in SQL only the records that are in use. An idle record of
// a kind declared with orm.WithArchive moves to a sealed file of many records,
// leaving a short row: its indexed fields, its organization, the file and a
// checksum. A read brings it back.
//
// A Store is a db.DB. A program that reads the same kinds without one sees the
// short rows, so every program using a store must open it through a Store.
package tier

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"hanzo.ai/orm/db"
)

var (
	// ErrArchived is a filter, order or sum on a field an archived record does
	// not keep in SQL. Tag the field orm:"index".
	ErrArchived = errors.New("tier: the field is not kept for archived records")
	// ErrCorrupt is an archive file that does not hold what its row says.
	ErrCorrupt = errors.New("tier: archive does not match its checksum")
)

const (
	markField  = "_tier"
	usePrefix  = "_use:"  // when a record was last read
	gonePrefix = "_gone:" // a deleted organization
)

// mark is what a short row says of the record it stands for.
type mark struct {
	File string `json:"file"`
	Sum  string `json:"sum"`
	Org  string `json:"org"`
}

// Store is a db.DB whose idle records may be in the archive.
type Store struct {
	db.DB
	files Files
	key   Key
	now   func() time.Time

	mu    sync.Mutex
	used  map[string]int64  // row id of a use stamp → the day it was written
	name  string            // the last file opened
	cache map[string][]byte // its records
}

// New returns a Store over d, filing archives in files, sealed with the key of
// each organization.
func New(ctx context.Context, d db.DB, files Files, key Key) (*Store, error) {
	if d == nil || files == nil || key == nil {
		return nil, errors.New("tier: a database, files and a key are all required")
	}
	s := &Store{DB: d, files: files, key: key, now: time.Now, used: map[string]int64{}}
	// Reads are measured from the first time a Store is opened; nothing moves
	// before they have been measured for MinIdle.
	_, err := d.CreateIfAbsent(ctx, s.since(), stamp{At: s.now().Unix()})
	return s, err
}

type stamp struct {
	At int64 `json:"at"`
}

func (s *Store) since() db.Key { return s.NewKey("_use", usePrefix+"since", 0, nil) }

func (s *Store) useKey(kind, id string) db.Key {
	return s.NewKey("_use", usePrefix+kind+":"+id, 0, nil)
}

func (s *Store) goneKey(org string) db.Key {
	return s.NewKey("_gone", gonePrefix+digest([]byte(org)), 0, nil)
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func archived(kind string) bool { return db.SpecOf(kind).Org != "" }

// markOf is the mark of a short row, or nil for a record.
func markOf(raw []byte) *mark {
	if !strings.Contains(string(raw), `"`+markField+`"`) {
		return nil
	}
	var row struct {
		Tier *mark `json:"_tier"`
	}
	if json.Unmarshal(raw, &row) != nil {
		return nil
	}
	return row.Tier
}

type getter func(key db.Key, dst any) error

// touch records a read, at most once a day for a record in this process, and
// reports whether it wrote.
func (s *Store) touch(key db.Key, put func(db.Key, any) error) (bool, error) {
	use := s.useKey(key.Kind(), key.Encode())
	day := s.now().Unix() / 86400
	s.mu.Lock()
	seen := s.used[use.Encode()] == day
	s.mu.Unlock()
	if seen {
		return false, nil
	}
	if err := put(use, stamp{At: s.now().Unix()}); err != nil {
		return false, err
	}
	s.mu.Lock()
	s.used[use.Encode()] = day
	s.mu.Unlock()
	return true, nil
}

// wake notes a read of key and brings its record back if it is archived.
func (s *Store) wake(ctx context.Context, key db.Key) error {
	var raw json.RawMessage
	if err := s.DB.Get(ctx, key, &raw); err != nil {
		return err
	}
	wrote, err := s.touch(key, func(k db.Key, v any) error { _, err := s.DB.Put(ctx, k, v); return err })
	if err != nil {
		return err
	}
	// A move may have taken the row before the read was noted, so look again.
	if wrote {
		if err := s.DB.Get(ctx, key, &raw); err != nil {
			return err
		}
	}
	if markOf(raw) == nil {
		return nil
	}
	return s.DB.RunInTransaction(ctx, func(tx db.Transaction) error {
		return s.restore(ctx, tx, key)
	}, nil)
}

// restore puts the record of a short row back, in tx. A row someone else has
// restored or written meanwhile is left as it is.
func (s *Store) restore(ctx context.Context, tx db.Transaction, key db.Key) error {
	var raw json.RawMessage
	if err := tx.GetForUpdate(key, &raw); err != nil {
		return err
	}
	m := markOf(raw)
	if m == nil {
		return nil
	}
	records, err := s.open(ctx, m.Org, key.Kind(), m.File)
	if err != nil {
		return err
	}
	doc, ok := records[key.Encode()]
	if !ok || digest(doc) != m.Sum {
		return fmt.Errorf("%w: %s %s", ErrCorrupt, key.Kind(), key.Encode())
	}
	_, err = tx.Put(key, json.RawMessage(doc))
	return err
}

// Get reads a record, bringing it back first if it is archived.
func (s *Store) Get(ctx context.Context, key db.Key, dst any) error {
	if key != nil && archived(key.Kind()) {
		if err := s.wake(ctx, key); err != nil {
			return err
		}
	}
	return s.DB.Get(ctx, key, dst)
}

// GetMulti is Get for several keys.
func (s *Store) GetMulti(ctx context.Context, keys []db.Key, dst any) error {
	for _, key := range keys {
		if key != nil && archived(key.Kind()) {
			if err := s.wake(ctx, key); err != nil && !errors.Is(err, db.ErrNoSuchEntity) {
				return err
			}
		}
	}
	return s.DB.GetMulti(ctx, keys, dst)
}

// Index passes index creation to a database that has it.
func (s *Store) Index(kind string, paths []string) error {
	if ix, ok := s.DB.(interface{ Index(string, []string) error }); ok {
		return ix.Index(kind, paths)
	}
	return nil
}

// Query reads a kind. Records a read returns are brought back first.
func (s *Store) Query(kind string) db.Query {
	q := s.DB.Query(kind)
	if !archived(kind) {
		return q
	}
	return &query{q: q, kind: kind, wake: s.wake}
}

// RunInTransaction runs fn in a transaction that brings back what it reads.
func (s *Store) RunInTransaction(ctx context.Context, fn func(db.Transaction) error, opts *db.TransactionOptions) error {
	return s.DB.RunInTransaction(ctx, func(tx db.Transaction) error {
		return fn(&transaction{Transaction: tx, s: s, ctx: ctx})
	}, opts)
}

type transaction struct {
	db.Transaction
	s   *Store
	ctx context.Context
}

func (t *transaction) wake(ctx context.Context, key db.Key) error {
	if err := t.s.restore(ctx, t.Transaction, key); err != nil {
		return err
	}
	_, err := t.s.touch(key, func(k db.Key, v any) error { _, err := t.Transaction.Put(k, v); return err })
	return err
}

func (t *transaction) Get(key db.Key, dst any) error {
	if key != nil && archived(key.Kind()) {
		if err := t.wake(t.ctx, key); err != nil {
			return err
		}
	}
	return t.Transaction.Get(key, dst)
}

func (t *transaction) GetForUpdate(key db.Key, dst any) error {
	if key != nil && archived(key.Kind()) {
		if err := t.wake(t.ctx, key); err != nil {
			return err
		}
	}
	return t.Transaction.GetForUpdate(key, dst)
}

func (t *transaction) Query(kind string) db.Query {
	q := t.Transaction.Query(kind)
	if !archived(kind) {
		return q
	}
	return &query{q: q, kind: kind, wake: t.wake}
}

// kept reports whether a short row still holds field.
func kept(kind, field string) bool {
	spec := db.SpecOf(kind)
	field = db.ToJSONFieldName(field)
	switch field {
	case "id", "createdAt", "updatedAt", "deleted", spec.Org:
		return true
	}
	return slices.Contains(spec.Keep, field)
}
