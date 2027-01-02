// Command drain moves one event kind out of a SQL database into the datastore.
// It reports and changes nothing unless -apply is given.
//
//	drain -sql data/iam.db -kind audit_logs
//	drain -sql zap://sql.zt -kind audit_logs -apply
//
// The datastore is the one DATASTORE_ADDR names; -to names a local file instead.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"hanzo.ai/orm/datastore"
	"hanzo.ai/orm/db"
	"hanzo.ai/orm/tier"
)

func main() {
	from := flag.String("sql", "", "SQLite file, or zap:// address of hanzo/sql")
	to := flag.String("to", "", "local event file, in place of the datastore")
	kind := flag.String("kind", "", "kind to move")
	apply := flag.Bool("apply", false, "copy, then delete from sql")
	flag.Parse()
	if err := run(context.Background(), *from, *to, *kind, *apply); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, from, to, kind string, apply bool) error {
	if from == "" || kind == "" {
		return fmt.Errorf("drain: -sql and -kind are required")
	}
	// Naming a kind here is what declares it an event.
	db.Declare(kind, db.Spec{Home: db.HomeDatastore})

	var (
		source db.DB
		err    error
	)
	if strings.Contains(from, "://") {
		source, err = db.NewZapDB(&db.ZapConfig{Addr: from, Backend: db.ZapSQL})
	} else if _, err = os.Stat(from); err == nil {
		source, err = db.NewSQLiteDB(&db.SQLiteDBConfig{Path: from})
	}
	if err != nil {
		return err
	}
	defer source.Close()

	var events db.DB
	if to != "" {
		events, err = db.NewSQLiteDB(&db.SQLiteDBConfig{Path: to, Events: true})
		if err != nil {
			return err
		}
	} else {
		conn := datastore.Open(datastore.Env())
		if err := conn.Wait(ctx); err != nil {
			return err
		}
		events = db.NewEvents(conn)
	}
	defer events.Close()

	report, err := tier.Drain(ctx, source, events, kind, apply)
	fmt.Print(report)
	return err
}
