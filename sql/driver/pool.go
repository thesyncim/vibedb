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

// WithPrepared runs fn with a native statement on one checked-out VibeDB
// connection. Prepare once and use Prepared.Exec or Prepared.QueryInto in
// the loop. Each execution autocommits independently, including when a later
// call fails. Use WithTx when the whole batch must commit together.
//
// The connection must be idle. Like sql.Conn.Raw, this holds its lock until
// fn returns. Use only the supplied statement during fn. Do not copy or
// retain it, its cursors or borrowed values. Both the statement and any open
// cursor are closed before returning the connection to the caller.
func WithPrepared(ctx context.Context, db *sql.Conn, text string, fn func(*Prepared) error) error {
	if ctx == nil || db == nil || fn == nil {
		return errors.New("vibedb: WithPrepared requires a context, connection and callback")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return db.Raw(func(raw any) (err error) {
		c, ok := raw.(*conn)
		if !ok {
			return errors.New("vibedb: expected a VibeDB connection")
		}
		if c.inActiveTx() {
			return ErrTransactionActive
		}
		if c.open {
			return ErrCursorOpen
		}
		s := Session{conn: c, state: SessionIdle}
		p, err := s.Prepare(ctx, text)
		if err != nil {
			return err
		}
		defer func() {
			// The pool owns c. Detach the borrowed session after retiring the
			// plan and any pending rows, even during callback panic unwinding.
			closeErr := p.Close()
			s.conn = nil
			if closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}()
		return fn(p)
	})
}
