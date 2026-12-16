package driver

import (
	"context"
	"database/sql"
	"errors"
)

// OpenPool creates or opens a SQL catalog and takes its writer lease immediately.
// The caller owns the pool. Use OpenMemory for a private, volatile database.
func OpenPool(path string) (*sql.DB, error) {
	if path == ":memory:" {
		return OpenMemory(), nil
	}
	connector, err := (Driver{}).OpenConnector(path)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(connector), nil
}

// WithTx commits if fn returns nil and rolls back on error or panic. The
// callback must use tx for every operation and leave Commit and Rollback to
// WithTx. A nil opts selects the driver's default isolation.
func WithTx(ctx context.Context, db *sql.DB, opts *sql.TxOptions, fn func(*sql.Tx) error) (err error) {
	if db == nil || fn == nil || ctx == nil {
		return errors.New("vibedb: WithTx requires a context, database and callback")
	}
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() {
		if rollback := tx.Rollback(); rollback != nil && !errors.Is(rollback, sql.ErrTxDone) {
			err = errors.Join(err, rollback)
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
