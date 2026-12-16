// Package vibedb opens embedded SQL databases. Both constructors return
// standard database/sql pools. Use sql/driver for typed sessions and cursors,
// documents for keyed collections, and graph for graph algorithms.
package vibedb

import (
	"context"
	"database/sql"
	"errors"

	"github.com/thesyncim/vibedb/sql/driver"
)

// Open creates or opens a SQL catalog and takes its writer lease immediately.
// The caller owns the pool. Use OpenMemory for a private, volatile database.
func Open(path string) (*sql.DB, error) {
	if path == ":memory:" {
		return OpenMemory(), nil
	}
	connector, err := (driver.Driver{}).OpenConnector(path)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(connector), nil
}

// OpenMemory returns an independent, in-process database. Its tables survive
// connection recycling and disappear on Close. One connection serializes
// access. Close rows before the next operation and use tx within a transaction.
func OpenMemory() *sql.DB { return driver.OpenMemory() }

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

// Session executes one operation at a time. Reuse prepared statements and
// a Cursor for repeated reads. These are the driver's types, without wrappers.
type Session = driver.Session
type Cursor = driver.Cursor
type TxOptions = driver.TxOptions
type Prepared = driver.Prepared

// NewMemorySession creates an isolated in-process session with no file I/O.
func NewMemorySession() *Session { return driver.NewMemorySession() }

// OpenSession opens a private session and transfers the catalog lease to it.
// Closing the session releases the lease. Use Open for concurrent callers.
func OpenSession(ctx context.Context, path string) (*Session, error) {
	if ctx == nil {
		return nil, errors.New("vibedb: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == ":memory:" {
		return NewMemorySession(), nil
	}
	db, err := driver.Open(path)
	if err != nil {
		return nil, err
	}
	s, err := db.NewSession(ctx)
	if closeErr := db.Close(); closeErr != nil {
		if s != nil {
			closeErr = errors.Join(closeErr, s.Close())
		}
		return nil, errors.Join(err, closeErr)
	}
	return s, err
}
