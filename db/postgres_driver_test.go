package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
)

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

type dialectConnector bool

func (d dialectConnector) PostgreSQLDriver() bool { return bool(d) }
func (d dialectConnector) Driver() driver.Driver  { return d }
func (dialectConnector) Open(string) (driver.Conn, error) {
	panic("dialect detection opened a connection")
}
func (dialectConnector) Connect(context.Context) (driver.Conn, error) {
	panic("dialect detection dialed the broker")
}

func TestBrokerDriverReportsDialectWithoutDialing(t *testing.T) {
	for _, want := range []bool{true, false} {
		raw := sql.OpenDB(dialectConnector(want))
		got := onPostgres(raw)
		if err := raw.Close(); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("onPostgres = %t, want %t", got, want)
		}
	}
}
