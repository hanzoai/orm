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
	"reflect"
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

// Stores are what lies behind the SQL database.
type Stores struct {
	Events db.DB // holds the kinds whose home is the datastore
	Files  Files // holds archive files
	Key    Key   // seals them
}

// Store is a db.DB that takes each kind to its home. orm opens one by itself.
type Store struct {
	db.DB
	events db.DB
	files  Files
	key    Key
	now    func() time.Time

	lead func(context.Context) bool // set in the mover

	mu    sync.Mutex
	used  map[string]int64  // row id of a use stamp → the day it was written
	name  string            // the last file opened
	cache map[string][]byte // its records
	fast  time.Duration     // recent read and write time
	slow  time.Duration     // the same over a long run
	times *Store            // whose request times the mover yields to
}

// New returns a Store over d.
func New(d db.DB, s Stores) *Store {
	return &Store{DB: d, events: s.Events, files: s.Files, key: s.Key, now: time.Now, used: map[string]int64{}}
}

// Close closes the database and the event store.
func (s *Store) Close() error {
	if s.events != nil {
		return errors.Join(s.DB.Close(), s.events.Close())
	}
	return s.DB.Close()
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

// Get reads a record from its kind's home, bringing it back first if it is
// archived.
func (s *Store) Get(ctx context.Context, key db.Key, dst any) error {
	if key != nil && event(key.Kind()) {
		d, err := s.datastore(key.Kind())
		if err != nil {
			return err
		}
		return d.Get(ctx, key, dst)
	}
	defer s.observe(time.Now())
	if key != nil && archived(key.Kind()) {
		if err := s.wake(ctx, key); err != nil {
			return err
		}
	}
	err := s.DB.Get(ctx, key, dst)
	if errors.Is(err, db.ErrNoSuchEntity) && key != nil && held(key.Kind()) && s.events != nil {
		return s.events.Get(ctx, key, dst)
	}
	return err
}

// GetMulti is Get for several keys.
func (s *Store) GetMulti(ctx context.Context, keys []db.Key, dst any) error {
	if len(keys) > 0 && keys[0] != nil && event(keys[0].Kind()) {
		d, err := s.datastore(keys[0].Kind())
		if err != nil {
			return err
		}
		return d.GetMulti(ctx, keys, dst)
	}
	for _, key := range keys {
		if key != nil && archived(key.Kind()) {
			if err := s.wake(ctx, key); err != nil && !errors.Is(err, db.ErrNoSuchEntity) {
				return err
			}
		}
	}
	if len(keys) > 0 && keys[0] != nil && held(keys[0].Kind()) && s.events != nil {
		// Each key is in one home or the other.
		v := reflect.ValueOf(dst)
		if v.Kind() != reflect.Pointer || v.Elem().Kind() != reflect.Slice {
			return errors.New("tier: dst must be a pointer to a slice")
		}
		out := reflect.MakeSlice(v.Elem().Type(), len(keys), len(keys))
		for i, key := range keys {
			at := out.Index(i).Addr().Interface()
			if out.Index(i).Kind() == reflect.Pointer {
				out.Index(i).Set(reflect.New(out.Index(i).Type().Elem()))
				at = out.Index(i).Interface()
			}
			if err := s.Get(ctx, key, at); errors.Is(err, db.ErrNoSuchEntity) {
				out.Index(i).SetZero()
			} else if err != nil {
				return err
			}
		}
		v.Elem().Set(out)
		return nil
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
	if event(kind) && s.events != nil {
		return s.events.Query(kind)
	}
	if held(kind) && s.events != nil {
		return s.both(kind)
	}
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

// A kind written straight to the datastore cannot be written in a transaction:
// a rollback would not undo it.
func (t *transaction) Put(key db.Key, src any) (db.Key, error) {
	if key != nil && event(key.Kind()) {
		return nil, errInTx
	}
	return t.Transaction.Put(key, src)
}

func (t *transaction) CreateIfAbsent(key db.Key, src any) (bool, error) {
	if key != nil && event(key.Kind()) {
		return false, errInTx
	}
	return t.Transaction.CreateIfAbsent(key, src)
}

func (t *transaction) Delete(key db.Key) error {
	if key != nil && event(key.Kind()) {
		return errInTx
	}
	return t.Transaction.Delete(key)
}

// Purge removes the row.
func (t *transaction) Purge(key db.Key) error { return purge(t.Transaction, key) }

func (t *transaction) Get(key db.Key, dst any) error {
	if key != nil && event(key.Kind()) {
		return t.s.Get(t.ctx, key, dst)
	}
	if key != nil && archived(key.Kind()) {
		if err := t.wake(t.ctx, key); err != nil {
			return err
		}
	}
	return t.Transaction.Get(key, dst)
}

func (t *transaction) GetForUpdate(key db.Key, dst any) error {
	if key != nil && event(key.Kind()) {
		return t.s.Get(t.ctx, key, dst)
	}
	if key != nil && archived(key.Kind()) {
		if err := t.wake(t.ctx, key); err != nil {
			return err
		}
	}
	return t.Transaction.GetForUpdate(key, dst)
}

func (t *transaction) Query(kind string) db.Query {
	if event(kind) && t.s.events != nil {
		return t.s.events.Query(kind)
	}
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

// event reports a kind written straight to the datastore.
func event(kind string) bool {
	s := db.SpecOf(kind)
	return s.Home == db.HomeDatastore && s.Hold == 0
}

var errInTx = fmt.Errorf("%w: declare a hold to write it in a transaction", db.ErrHome)

// datastore is the event store, or the refusal of a kind that has none.
func (s *Store) datastore(kind string) (db.DB, error) {
	if s.events == nil {
		return nil, fmt.Errorf("%w: %q, and no datastore is set", db.ErrHome, kind)
	}
	return s.events, nil
}

// Put writes a record to its kind's home.
func (s *Store) Put(ctx context.Context, key db.Key, src any) (db.Key, error) {
	if key != nil && event(key.Kind()) {
		d, err := s.datastore(key.Kind())
		if err != nil {
			return nil, err
		}
		return d.Put(ctx, key, src)
	}
	defer s.observe(time.Now())
	return s.DB.Put(ctx, key, src)
}

// CreateIfAbsent is Put for a record that must not exist.
func (s *Store) CreateIfAbsent(ctx context.Context, key db.Key, src any) (bool, error) {
	if key != nil && event(key.Kind()) {
		d, err := s.datastore(key.Kind())
		if err != nil {
			return false, err
		}
		return d.CreateIfAbsent(ctx, key, src)
	}
	if key != nil && held(key.Kind()) && s.events != nil {
		var have json.RawMessage
		if err := s.events.Get(ctx, key, &have); !errors.Is(err, db.ErrNoSuchEntity) {
			return false, err
		}
	}
	return s.DB.CreateIfAbsent(ctx, key, src)
}

// Delete deletes a record in its kind's home.
func (s *Store) Delete(ctx context.Context, key db.Key) error {
	if key != nil && event(key.Kind()) {
		d, err := s.datastore(key.Kind())
		if err != nil {
			return err
		}
		return d.Delete(ctx, key)
	}
	if key != nil && held(key.Kind()) && s.events != nil {
		var have json.RawMessage
		if err := s.events.Get(ctx, key, &have); err == nil {
			return fmt.Errorf("%w: %s has left sql and is only added to", db.ErrHome, key.Kind())
		} else if !errors.Is(err, db.ErrNoSuchEntity) {
			return err
		}
	}
	return s.DB.Delete(ctx, key)
}
