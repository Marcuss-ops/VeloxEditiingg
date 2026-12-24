package store

import (
	"context"
	"database/sql"
)

// withImmediateTx runs fn inside a single BEGIN IMMEDIATE transaction on a
// dedicated connection. The transaction commits only when fn returns nil;
// any error or panic path rolls back. All admin recovery paths use this helper
// so rollback handling cannot be forgotten per call site (ARCH-07).
func withImmediateTx(ctx context.Context, db *sql.DB, fn func(*sql.Conn) error) error {
	if db == nil {
		return wrapDBInfrastructure("tx database", sql.ErrConnDone)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return wrapDBInfrastructure("tx connection", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return wrapDBInfrastructure("tx begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()
	if err := fn(conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return wrapDBInfrastructure("tx commit", err)
	}
	committed = true
	return nil
}
