package hydrate

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrAddress is an address that names no store.
	ErrAddress = errors.New("hydrate: address is neither a file path nor zap://")
	// ErrNoCluster is a zap:// address: this module has no cluster stores, so a
	// program that runs on the cluster passes its stores to NewPlanner.
	ErrNoCluster = errors.New("hydrate: no cluster stores for zap addresses")
)

// Open returns a Planner over the stores at addr. A file path is a service's
// SQLite file, such as data/iam.db. Close the Planner when done.
func Open(addr string) (*Planner, error) {
	switch {
	case strings.HasPrefix(addr, "zap://"):
		return nil, fmt.Errorf("%w: %s", ErrNoCluster, addr)
	case addr == "" || addr == ":memory:" || strings.Contains(addr, "://"):
		return nil, fmt.Errorf("%w: %q", ErrAddress, addr)
	}
	return openLocal(addr)
}
