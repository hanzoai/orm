package db

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// Home is the one store that holds a kind's records. A cache is never a home.
type Home uint8

const (
	HomeSQL       Home = iota // live records
	HomeDatastore             // events and history
	HomeS3                    // files and archives
)

// ErrHome is a write to SQL of a kind whose home is another store.
var ErrHome = errors.New("db: the kind's home is not sql")

// Spec is where a kind lives. A kind with an Org field may move to the archive
// when idle; one without never does. Keep lists the fields an archived record
// still answers queries by. Dead, when set, says a record is over and may be deleted.
type Spec struct {
	Home Home
	Org  string
	Keep []string
	Dead func(data []byte, now time.Time) bool
}

// Purger is a database that can remove a record for good, where Delete leaves a
// tombstone.
type Purger interface {
	Purge(ctx context.Context, key Key) error
}

var (
	specsMu sync.RWMutex
	specs   = map[string]Spec{}
)

// Declare records the spec of a kind. A kind not declared lives in SQL and
// never moves.
func Declare(kind string, s Spec) {
	specsMu.Lock()
	defer specsMu.Unlock()
	specs[kind] = s
}

// SpecOf is the spec of a kind.
func SpecOf(kind string) Spec {
	specsMu.RLock()
	defer specsMu.RUnlock()
	return specs[kind]
}

// Archivable is the kinds that may move to the archive, sorted.
func Archivable() []string {
	specsMu.RLock()
	defer specsMu.RUnlock()
	kinds := slices.Sorted(maps.Keys(specs))
	return slices.DeleteFunc(kinds, func(k string) bool { return specs[k].Org == "" || specs[k].Home != HomeSQL })
}

// Writable reports whether SQL may hold kind.
func Writable(kind string) error {
	if SpecOf(kind).Home != HomeSQL {
		return fmt.Errorf("%w: %q", ErrHome, kind)
	}
	return nil
}

// Declared reports whether any kind has a spec that changes where it lives or
// how long.
func Declared() bool {
	specsMu.RLock()
	defer specsMu.RUnlock()
	for _, s := range specs {
		if s.Home != HomeSQL || s.Org != "" || s.Dead != nil {
			return true
		}
	}
	return false
}

// Expiring is the kinds with a rule for when a record is over, sorted.
func Expiring() []string {
	specsMu.RLock()
	defer specsMu.RUnlock()
	kinds := slices.Sorted(maps.Keys(specs))
	return slices.DeleteFunc(kinds, func(k string) bool { return specs[k].Dead == nil })
}

// Events reports whether any kind's home is the datastore.
func Events() bool {
	specsMu.RLock()
	defer specsMu.RUnlock()
	for _, s := range specs {
		if s.Home == HomeDatastore {
			return true
		}
	}
	return false
}
