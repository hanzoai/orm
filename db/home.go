package db

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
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
type Spec struct {
	Home Home
	Org  string
	Keep []string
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
