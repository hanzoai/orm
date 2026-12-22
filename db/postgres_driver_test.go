package db

import "testing"

func TestPGXDriverIdentity(t *testing.T) {
	for _, tt := range []struct {
		pkg  string
		name string
		want bool
	}{
		{"github.com/hanzoai/pgx/v5/stdlib", "Driver", true},
		{"github.com/jackc/pgx/v5/stdlib", "Driver", true},
		{"github.com/hanzoai/pgx/v5/stdlib", "Other", false},
		{"github.com/jackc/pgx/v5/stdlib", "Other", false},
		{"example.org/pgx/v5/stdlib", "Driver", false},
		{"github.com/hanzoai/pgx/v5/stdlib/extra", "Driver", false},
		{"modernc.org/sqlite", "Driver", false},
		{"", "Driver", false},
	} {
		if got := pgxDriver(tt.pkg, tt.name); got != tt.want {
			t.Errorf("pgxDriver(%q, %q) = %t, want %t", tt.pkg, tt.name, got, tt.want)
		}
	}
}
