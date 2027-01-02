package orm

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"

	ormdb "hanzo.ai/orm/db"
	"hanzo.ai/orm/tier"
)

// Stores are the homes beside SQL: where events and archive files go, and the
// key that seals them.
type Stores = tier.Stores

var stores atomic.Pointer[Stores]

// SetStores sets the homes every DB opened afterwards uses. A service calls it
// once, before it opens its database; Get, Put and Query need no change.
func SetStores(s Stores) { stores.Store(&s) }

func configured() Stores {
	if s := stores.Load(); s != nil {
		return *s
	}
	return Stores{}
}

// local fills in the stores of a developer's machine beside the SQLite file at
// path: events in a second file, archives in a folder.
func local(path string) (Stores, error) {
	s := configured()
	if path == "" || path == ":memory:" {
		return s, nil
	}
	base := strings.TrimSuffix(path, filepath.Ext(path))
	if s.Events == nil && ormdb.Events() {
		d, err := ormdb.NewSQLiteDB(&ormdb.SQLiteDBConfig{Path: base + ".events.db", Events: true})
		if err != nil {
			return s, err
		}
		s.Events = d
	}
	if s.Files == nil && s.Key != nil {
		s.Files = tier.Dir(base + ".archive")
	}
	return s, nil
}

// adapt wraps d, taking each kind to its home when any kind declares one.
func adapt(d ormdb.DB, s Stores) DB {
	if ormdb.Declared() {
		d = tier.New(d, s)
	}
	return &dbAdapter{db: d}
}

// Maintain runs the mover of db until ctx ends, on the server lead reports as
// holding the lease: it deletes what is over and archives what is idle.
func Maintain(ctx context.Context, db DB, lead func(context.Context) bool) error {
	a, ok := db.(*dbAdapter)
	if !ok {
		return errors.New("orm: Maintain needs a database opened by orm")
	}
	s, ok := a.db.(*tier.Store)
	if !ok {
		return errors.New("orm: no kind declares a home or a rule")
	}
	return s.Serve(ctx, lead)
}

// Report is what the mover of db would do now. It changes no record.
func Report(ctx context.Context, db DB) (string, error) {
	a, ok := db.(*dbAdapter)
	if !ok {
		return "", errors.New("orm: Report needs a database opened by orm")
	}
	s, ok := a.db.(*tier.Store)
	if !ok {
		return "", errors.New("orm: no kind declares a home or a rule")
	}
	return s.Report(ctx)
}
