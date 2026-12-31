// Package vibedb runs SQL in memory, in a local catalog or over a connection.
//
// Start with [OpenMemory] for an isolated database, [Open] for a durable
// catalog or [OpenRemote] for a connection you have already authenticated.
// A function that takes [DB] can use any of these sessions.
//
// Use each session from one goroutine at a time. For repeated reads, prepare
// the statement once and pass a reusable [Cursor] to Prepared.QueryInto.
// Read each cell before advancing and close the cursor before the next call.
// [WithTx] commits when the callback succeeds and attempts rollback on error.
//
// For a database/sql pool, see [github.com/thesyncim/vibedb/sql/driver].
package vibedb

import (
	"context"
	"errors"
	"reflect"

	"github.com/thesyncim/vibedb/sql/driver"
)

// DB is the common application API implemented by an embedded Session and
// gateway.SQLSession. Use concrete sessions directly when switching is unnecessary.
type DB interface {
	Exec(context.Context, string, ...any) (Result, error)
	Query(context.Context, string, ...any) (*Cursor, error)
	QueryInto(context.Context, string, []any, *Cursor) error
	Prepare(context.Context, string) (*Prepared, error)
	PrepareInsert(context.Context, string, ...string) (*Prepared, error)
	Begin(context.Context, TxOptions) error
	Commit(context.Context) error
	Rollback(context.Context) error
	Savepoint(context.Context, string) error
	ReleaseSavepoint(context.Context, string) error
	RollbackTo(context.Context, string) error
	State() SessionState
	Tables(context.Context) ([]TableInfo, error)
	// Jobs lists active and recently completed database jobs.
	Jobs(context.Context) ([]JobInfo, error)
	// CancelJob requests cancellation before a job can publish changes.
	CancelJob(context.Context, uint64) (bool, error)
	Close() error
}

var _ DB = (*Session)(nil)

// Session executes one operation at a time. Reuse prepared statements and
// a Cursor for repeated reads. These are the driver's types, without wrappers.
type Session = driver.Session
type Cursor = driver.Cursor
type TxOptions = driver.TxOptions
type Prepared = driver.Prepared

type SessionState = driver.SessionState
type TableInfo = driver.TableInfo
type JobInfo = driver.JobInfo
type Result = driver.Result
type IsolationLevel = driver.IsolationLevel

const (
	IsolationDefault        = driver.IsolationDefault
	IsolationReadCommitted  = driver.IsolationReadCommitted
	IsolationRepeatableRead = driver.IsolationRepeatableRead
	IsolationSerializable   = driver.IsolationSerializable
)

// OpenMemory creates an isolated in-process session with no file I/O.
func OpenMemory() *Session { return driver.NewMemorySession() }

// Open opens a SQL catalog and acquires its writer lease. Use ":memory:"
// for a private volatile database. Close the session after use.
func Open(path string) (*Session, error) { return OpenContext(context.Background(), path) }

// OpenContext opens a private session and transfers the catalog lease to it.
// Closing the session releases the lease. Use driver.OpenPool for concurrent callers.
func OpenContext(ctx context.Context, path string) (*Session, error) {
	if ctx == nil {
		return nil, errors.New("vibedb: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == ":memory:" {
		return OpenMemory(), nil
	}
	db, err := driver.OpenContext(ctx, path)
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

func isNilDB[S DB](s S) bool {
	if any(s) == nil {
		return true
	}
	v := reflect.ValueOf(s)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Map, reflect.Chan, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// WithTx commits on success and rolls back on error, cancellation or panic.
// The callback owns neither the transaction boundary nor the session.
func WithTx[S DB](ctx context.Context, s S, opts TxOptions, fn func(S) error) (err error) {
	if ctx == nil || isNilDB(s) || fn == nil {
		return errors.New("vibedb: WithTx requires a context, session and callback")
	}
	if err = s.Begin(ctx, opts); err != nil {
		return err
	}
	defer func() {
		if state := s.State(); state == driver.SessionInTransaction || state == driver.SessionFailedTransaction {
			if rollback := s.Rollback(ctx); rollback != nil {
				err = errors.Join(err, rollback)
			}
		}
	}()
	if err = fn(s); err != nil {
		return err
	}
	return s.Commit(ctx)
}
