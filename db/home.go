package db

import (
	"cmp"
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
// still answers queries by.
//
// A datastore kind with a Hold is written to SQL and moved after it; one
// without is written to the datastore. OrgColumn and TimeColumn name the fields
// the datastore sorts by.
//
// Dead says a record is over and may be deleted. Only records whose Since field
// is older than MinAge are asked.
type Spec struct {
	Home       Home
	Org        string
	Keep       []string
	Hold       time.Duration
	OrgColumn  string
	TimeColumn string
	Dead       func(data []byte, now time.Time) bool
	Since      string
	MinAge     time.Duration
}

// OrgField is the field holding a record's organization, "org" if not named.
func (s Spec) OrgField() string { return cmp.Or(s.OrgColumn, "org") }

// TimeField is the field holding when a record happened, "createdAt" if not
// named.
func (s Spec) TimeField() string { return cmp.Or(s.TimeColumn, "createdAt") }

// TxPurger is a transaction that can remove a record for good.
type TxPurger interface {
	Purge(key Key) error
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
	if s := SpecOf(kind); s.Home != HomeSQL && (s.Home != HomeDatastore || s.Hold == 0) {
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

// Held is the datastore kinds that stay in SQL for a time, sorted.
func Held() []string {
	specsMu.RLock()
	defer specsMu.RUnlock()
	kinds := slices.Sorted(maps.Keys(specs))
	return slices.DeleteFunc(kinds, func(k string) bool { return specs[k].Home != HomeDatastore || specs[k].Hold == 0 })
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
