package db

import "testing"

// A fork of pgx is pgx: a pool built from one is PostgreSQL, wherever the module
// is served from.
func TestPgxStdlib(t *testing.T) {
	for pkg, want := range map[string]bool{
		"github.com/jackc/pgx/v5/stdlib":   true,
		"github.com/hanzoai/pgx/v5/stdlib": true,
		"hanzo.ai/pgx/v5/stdlib":           true,
		"github.com/jackc/pgx/v5":          false,
		"hanzo.ai/sqlite":                  false,
		"github.com/lib/pq":                false,
		"":                                 false,
	} {
		if got := pgxStdlib(pkg); got != want {
			t.Errorf("pgxStdlib(%q) = %v, want %v", pkg, got, want)
		}
	}
}
