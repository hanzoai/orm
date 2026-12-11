package pool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
)

// resetPGConnSession performs full PostgreSQL session hygiene on a pinned
// *sql.Conn before it is returned to the shared *sql.DB pool.
//
// For pgx/v5/stdlib connections (detected structurally without importing pgx so
// package pool remains zero-dependency stdlib), it:
//  1. Verifies the connection is open and idle (TxStatus == 'I'), otherwise
//     returns driver.ErrBadConn so database/sql discards the physical socket.
//  2. Executes `DISCARD ALL` via pgconn's Simple Query Protocol (single round
//     trip, bypassing pgx's prepared statement cache), clearing temporary tables
//     (DISCARD TEMP), session GUCs/search_path/role (RESET ALL), listeners
//     (UNLISTEN *), session advisory locks, sequences, cached plans, and server
//     prepared statements.
//  3. Calls pgx.Conn.DeallocateAll to also wipe pgx's client-side prepared
//     statement and description caches so subsequent tenants cannot hit stale
//     or deleted statement handles.
//
// For non-pgx drivers (e.g., lib/pq or mock database/sql drivers), it executes
// `DISCARD ALL` directly on the pinned *sql.Conn.
func resetPGConnSession(ctx context.Context, conn *sql.Conn) error {
	return resetPGConnSessionWithRole(ctx, conn, false)
}

func resetPGConnSessionWithRole(ctx context.Context, conn *sql.Conn, resetRole bool) error {
	var handled bool
	rawErr := conn.Raw(func(driverConn any) error {
		if driverConn == nil {
			return nil
		}
		stmts := []string{"DISCARD ALL"}
		if resetRole {
			// Execute RESET ROLE and DISCARD ALL as separate simple-query
			// statements; PostgreSQL wraps semicolon-separated multi-statement
			// strings in an implicit transaction block, which rejects DISCARD ALL.
			stmts = []string{"RESET ROLE", "DISCARD ALL"}
		}
		ok, err := resetPGXDriverConn(ctx, driverConn, stmts, true)
		handled = ok
		return err
	})
	if handled {
		return rawErr
	}
	if rawErr != nil {
		return rawErr
	}
	if resetRole {
		if _, err := conn.ExecContext(ctx, "RESET ROLE"); err != nil {
			return fmt.Errorf("pool: reset role: %w", err)
		}
	}
	if _, err := conn.ExecContext(ctx, "DISCARD ALL"); err != nil {
		return fmt.Errorf("pool: discard session state: %w", err)
	}
	return nil
}

// resetPGRoleOnly executes `RESET ROLE` on the pinned connection (used when
// role switching was active and either DisableSessionReset is true or a custom
// SessionReset hook is configured).
func resetPGRoleOnly(ctx context.Context, conn *sql.Conn) error {
	var handled bool
	rawErr := conn.Raw(func(driverConn any) error {
		if driverConn == nil {
			return nil
		}
		ok, err := resetPGXDriverConn(ctx, driverConn, []string{"RESET ROLE"}, false)
		handled = ok
		return err
	})
	if handled {
		return rawErr
	}
	if rawErr != nil {
		return rawErr
	}
	if _, err := conn.ExecContext(ctx, "RESET ROLE"); err != nil {
		return fmt.Errorf("pool: reset role: %w", err)
	}
	return nil
}

// resetPGXDriverConn detects a *pgx/v5/stdlib.Conn via reflection/interfaces
// without adding a compile-time dependency on pgx. Returns (true, err) when
// driverConn is a pgx stdlib connection.
func resetPGXDriverConn(ctx context.Context, driverConn any, sqlStmts []string, deallocate bool) (bool, error) {
	dcVal := reflect.ValueOf(driverConn)
	if !dcVal.IsValid() {
		return false, nil
	}
	connMethod := dcVal.MethodByName("Conn")
	if !connMethod.IsValid() || connMethod.Type().NumIn() != 0 || connMethod.Type().NumOut() != 1 {
		return false, nil
	}
	pgxConnVal := connMethod.Call(nil)[0]
	if !pgxConnVal.IsValid() || (pgxConnVal.Kind() == reflect.Pointer && pgxConnVal.IsNil()) {
		return false, nil
	}
	pgxConn := pgxConnVal.Interface()

	type pgxCleaner interface {
		IsClosed() bool
		DeallocateAll(context.Context) error
	}
	cleaner, ok := pgxConn.(pgxCleaner)
	if !ok {
		return false, nil
	}
	pgConnMethod := pgxConnVal.MethodByName("PgConn")
	if !pgConnMethod.IsValid() || pgConnMethod.Type().NumIn() != 0 || pgConnMethod.Type().NumOut() != 1 {
		return false, nil
	}
	pgConnVal := pgConnMethod.Call(nil)[0]
	if !pgConnVal.IsValid() || (pgConnVal.Kind() == reflect.Pointer && pgConnVal.IsNil()) {
		return true, driver.ErrBadConn
	}
	txStatusMethod := pgConnVal.MethodByName("TxStatus")
	execMethod := pgConnVal.MethodByName("Exec")
	if !txStatusMethod.IsValid() || !execMethod.IsValid() {
		return false, nil
	}

	if cleaner.IsClosed() {
		return true, driver.ErrBadConn
	}
	statusOut := txStatusMethod.Call(nil)
	if len(statusOut) == 1 && statusOut[0].Kind() == reflect.Uint8 && byte(statusOut[0].Uint()) != 'I' {
		// Connection is still inside a transaction ('T') or failed tx ('E');
		// never return it to the shared pool.
		return true, driver.ErrBadConn
	}

	// Execute each session cleanup statement via pgconn's Simple Query Protocol
	// so it never registers or queries pgx's extended-protocol statement cache.
	for _, sqlStmt := range sqlStmts {
		mrrOut := execMethod.Call([]reflect.Value{reflect.ValueOf(ctx), reflect.ValueOf(sqlStmt)})
		if len(mrrOut) == 1 && mrrOut[0].IsValid() {
			readAll := mrrOut[0].MethodByName("ReadAll")
			if readAll.IsValid() {
				res := readAll.Call(nil)
				if len(res) == 2 && !res[1].IsNil() {
					if err, ok := res[1].Interface().(error); ok && err != nil {
						return true, fmt.Errorf("pool: pgx %s: %w", sqlStmt, err)
					}
				}
			}
		}
	}

	if deallocate {
		// Clear pgx's Go-side preparedStatements, statementCache, and descriptionCache.
		if err := cleaner.DeallocateAll(ctx); err != nil {
			return true, fmt.Errorf("pool: pgx deallocate all: %w", err)
		}
	}
	return true, nil
}
