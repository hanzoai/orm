package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"

	"hanzo.ai/orm/pgtest"
	"hanzo.ai/orm/pool"
)

func TestAdaptSQLDBSchemaSharedPoolIsolation(t *testing.T) {
	if pg == nil {
		t.Skipf("PostgreSQL not reached: %s", pgWhy)
	}
	dbName := fmt.Sprintf("orm_shared_%d", pg.Major)
	_ = pg.Exec("postgres", `DROP DATABASE IF EXISTS `+dbName+` WITH (FORCE)`)
	if err := pg.Exec("postgres", `CREATE DATABASE `+dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.Exec("postgres", `DROP DATABASE IF EXISTS `+dbName+` WITH (FORCE)`)
	})

	const numSchemas = 12
	var setup []string
	for i := range numSchemas {
		setup = append(setup, fmt.Sprintf(`CREATE SCHEMA s_orm_%02d`, i))
	}
	if err := pg.Exec(dbName, setup...); err != nil {
		t.Fatal(err)
	}

	shared, err := sql.Open("pgx", pg.DSN(pgtest.Super, dbName))
	if err != nil {
		t.Fatal(err)
	}
	shared.SetMaxOpenConns(4)
	shared.SetMaxIdleConns(2)
	defer func() { _ = shared.Close() }()

	// SQL injection attempt must fail closed.
	if _, err := AdaptSQLDBSchema(shared, `s_orm_00; DROP SCHEMA s_orm_01 CASCADE;--`); !errors.Is(err, pool.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for malicious schema, got %v", err)
	}

	type doc struct {
		Owner string `json:"owner"`
		Value int    `json:"value"`
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numSchemas*2)
	for i := range numSchemas {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			schema := fmt.Sprintf("s_orm_%02d", idx)
			store, err := AdaptSQLDBSchema(shared, schema)
			if err != nil {
				errCh <- fmt.Errorf("adapt %s: %w", schema, err)
				return
			}
			defer func() { _ = store.Close() }() // must NOT close shared pool

			ctx := context.Background()
			k := store.NewKey("item", "same-id", 0, nil)
			if _, err := store.Put(ctx, k, &doc{Owner: schema, Value: idx}); err != nil {
				errCh <- fmt.Errorf("put %s: %w", schema, err)
				return
			}
			// Aborted tx must not corrupt schema isolation.
			_ = store.RunInTransaction(ctx, func(tx Transaction) error {
				_, _ = tx.Put(store.NewKey("item", "rolled-back", 0, nil), &doc{Owner: schema, Value: 999})
				return errors.New("abort tx")
			}, nil)

			var got doc
			if err := store.Get(ctx, k, &got); err != nil {
				errCh <- fmt.Errorf("get %s: %w", schema, err)
				return
			}
			if got.Owner != schema || got.Value != idx {
				errCh <- fmt.Errorf("CROSS-TENANT LEAK in %s: got %+v", schema, got)
				return
			}
			if err := store.Get(ctx, store.NewKey("item", "rolled-back", 0, nil), &got); !errors.Is(err, ErrNoSuchEntity) {
				errCh <- fmt.Errorf("aborted tx row visible in %s: %v", schema, err)
				return
			}
			cnt, err := store.Query("item").Count(ctx)
			if err != nil || cnt != 1 {
				errCh <- fmt.Errorf("count in %s = %d (err=%v), want 1", schema, cnt, err)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Shared pool stayed strictly bounded and open after all store.Close() calls.
	st := shared.Stats()
	if st.OpenConnections > 4 || st.Idle > 2 {
		t.Fatalf("shared pool exceeded bounds: %+v", st)
	}
	if err := shared.Ping(); err != nil {
		t.Fatalf("shared pool was closed by tenant store Close: %v", err)
	}
}
