package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// Database owns one SQL catalog and its exclusive durable writer lease.
//
// Close prevents new sessions immediately. Existing sessions remain usable and
// keep the catalog alive until their own Close calls; the last owner performs
// the durability fences and releases every table handle. This is the same
// reference-counted ownership primitive database/sql uses through Connector.
type Database struct {
	connector *dbConnector
}

// Open opens the durable SQL catalog at path.
func Open(path string) (*Database, error) {
	return OpenContext(context.Background(), path)
}

// OpenContext lets a caller cancel a wait for a retiring table descriptor.
// Acquiring the catalog lease itself remains nonblocking.
func OpenContext(ctx context.Context, path string) (*Database, error) {
	if ctx == nil {
		return nil, errors.New("vibedb: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	connector, err := openConnectorContext(ctx, path)
	if err != nil {
		return nil, err
	}
	return &Database{connector: connector}, nil
}

// NewSession creates one single-consumer SQL session.
//
// A Session owns one query executor, at most one live Cursor, and at most one
// transaction. It is intentionally not safe for concurrent use: protocol and
// database adapters obtain concurrency by opening independent sessions.
func (d *Database) NewSession(ctx context.Context) (*Session, error) {
	if d == nil || d.connector == nil {
		return nil, ErrDatabaseClosed
	}
	connection, err := d.connector.Connect(ctx)
	if err != nil {
		if errors.Is(err, sqldriver.ErrBadConn) {
			return nil, ErrDatabaseClosed
		}
		return nil, err
	}
	return &Session{
		conn:  connection.(*conn),
		state: SessionIdle,
	}, nil
}

// StoreOps returns the DriverStoreOps view of the database backing d.
func (d *Database) StoreOps() (DriverStoreOps, bool) {
	if d == nil || d.connector == nil || d.connector.db == nil {
		return nil, false
	}
	return driverStoreOps{databaseHost: databaseHost{d: d.connector.db}}, true
}

// ConnectorHost returns the ConnectorHost view of d's owning connector.
func (d *Database) ConnectorHost() ConnectorHost {
	if d == nil || d.connector == nil {
		return nil
	}
	return d.connector.connectorHost()
}

// DatabaseFromStoreOps wraps a DriverStoreOps handle in a *Database owner.
func DatabaseFromStoreOps(ops DriverStoreOps) *Database {
	ds, ok := ops.(driverStoreOps)
	if !ok || ds.d == nil {
		return nil
	}
	return &Database{connector: &dbConnector{db: ds.d}}
}

// Close retires the database owner. It is idempotent.
//
// Sessions already handed out keep the catalog alive; their Close methods are
// therefore part of Database's explicit ownership boundary.
func (d *Database) Close() error {
	if d == nil || d.connector == nil {
		return nil
	}
	return d.connector.Close()
}

// SessionState is the transaction/lifecycle state a protocol adapter reports
// to its client.
type SessionState uint8

const (
	// SessionIdle has no active transaction.
	SessionIdle SessionState = iota
	// SessionInTransaction has an active, usable snapshot transaction.
	SessionInTransaction
	// SessionFailedTransaction has an active transaction that rejected a
	// prepare or execution. A successful RollbackTo recovers it to
	// SessionInTransaction; Rollback remains the unconditional terminal escape.
	// Commit first rolls back deterministically and then returns
	// ErrTransactionFailed, allowing a wire adapter to map that outcome to its
	// protocol's failed-COMMIT behavior.
	SessionFailedTransaction
	// SessionClosed is terminal.
	SessionClosed
)

func (s SessionState) String() string {
	switch s {
	case SessionIdle:
		return "idle"
	case SessionInTransaction:
		return "in transaction"
	case SessionFailedTransaction:
		return "failed transaction"
	case SessionClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// IsolationLevel selects when a transaction refreshes its committed read cut
// and which read dependencies COMMIT validates.
type IsolationLevel uint8

const (
	// IsolationDefault uses Read Committed, matching database/sql and pgwire.
	IsolationDefault IsolationLevel = iota
	// IsolationReadCommitted captures one coherent cut at each data statement.
	IsolationReadCommitted
	// IsolationRepeatableRead retains the coherent cut captured by BEGIN.
	IsolationRepeatableRead
	// IsolationSerializable retains the BEGIN cut and rejects a publishing
	// commit when one of its exact or relation-coarse read dependencies changed.
	IsolationSerializable

	// IsolationSnapshot is an alias for the fixed-cut Repeatable Read mode.
	IsolationSnapshot = IsolationRepeatableRead
)

// TxOptions is the transaction policy for the current SQL runtime.
// ReadOnly prevents every DML and DDL execution.
type TxOptions struct {
	ReadOnly  bool
	Isolation IsolationLevel
	// MaxWriteKeys and MaxWriteBytes are the transaction's operator write
	// limits (vibedb.max_transaction_write_keys and _bytes); zero is
	// unlimited. Backends that stage writes enforce them with 53400.
	MaxWriteKeys  int64
	MaxWriteBytes int64
}

// Session is one typed SQL execution session.
type Session struct {
	// Native sessions never expose a driver.Tx handle, so one transaction
	// shell can serve successive BEGINs without reviving a stale handle.
	nativeTx     *tx
	beginCtx     cooperativeContext
	conn         *conn
	state        SessionState
	prepared     []*Prepared
	current      *Cursor
	lastRead     *Prepared
	lastSQL      []byte
	readCancel   *readCancel
	writeScratch *mutationScratch
}

// State reports the session's transaction/lifecycle state.
func (s *Session) State() SessionState {
	if s == nil || s.conn == nil || s.state == SessionClosed {
		return SessionClosed
	}
	return s.state
}

// MarkFailed moves an active transaction into SessionFailedTransaction.
//
// Protocol adapters call this for errors that occur outside runtime execution,
// such as malformed Bind messages. It is a no-op while idle, already failed, or
// closed.
func (s *Session) MarkFailed() {
	if s != nil && s.state == SessionInTransaction {
		s.state = SessionFailedTransaction
	}
}

// SetCancelFlag installs the reusable cooperative cancellation signal used by
// this session's query executor. Install it before an execution and do not
// replace it while another goroutine is using the Session. A live Cursor must
// be closed first because its result still borrows the same executor.
func (s *Session) SetCancelFlag(flag *query.CancelFlag) error {
	if err := s.live(); err != nil {
		return err
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	if s.state == SessionFailedTransaction {
		return ErrTransactionFailed
	}
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	s.conn.exec.Options.Cancel = flag
	return nil
}

// SetResultLimits configures the maximum materialized rows and bytes for one
// query result. Zero selects the query package default and -1 disables the
// corresponding limit. Configure a session before preparing or executing
// statements.
func (s *Session) SetResultLimits(rows int, bytes int64) error {
	if err := s.live(); err != nil {
		return err
	}
	if rows < -1 || bytes < -1 {
		return errors.New("vibedb: result limits must be -1, zero, or positive")
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	s.conn.exec.Options.ResultRows = rows
	s.conn.exec.Options.ResultBytes = bytes
	return nil
}

// SetTempFileLimit bounds the live temporary files one statement's sorts and
// groupings may hold, in bytes; -1 is unlimited and zero selects the query
// package default. It is PostgreSQL's temp_file_limit, and like a SET it
// applies from the next statement.
func (s *Session) SetTempFileLimit(bytes int64) error {
	if err := s.live(); err != nil {
		return err
	}
	if bytes < -1 {
		return errors.New("vibedb: temp file limit must be -1, zero, or positive")
	}
	s.conn.exec.Options.SpillBytes = bytes
	return nil
}

// SetIntermediateLimit configures the statement-wide byte allowance shared by
// relation-valued subplans, including derived tables, predicate subqueries,
// and CTE materializations. It also bounds the workspace for a session graph
// traversal. Zero selects the query package default and -1 disables the limit.
// Configure a session before preparing or executing statements.
func (s *Session) SetIntermediateLimit(bytes int64) error {
	if err := s.live(); err != nil {
		return err
	}
	if bytes < -1 {
		return errors.New("vibedb: intermediate limit must be -1, zero, or positive")
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	s.conn.exec.Options.IntermediateBytes = bytes
	return nil
}

// SetMemoryLimit configures the query executor's in-memory work allowance.
// Zero selects the query package default. A positive limit must be at least
// 64 KiB, the minimum workspace from which both heap and durable execution can
// make progress. Configure a session while it is idle and has no live Cursor;
// a rejected call leaves the previous limit unchanged.
func (s *Session) SetMemoryLimit(bytes int64) error {
	if err := s.live(); err != nil {
		return err
	}
	if bytes != 0 && bytes < driverMinimumQueryMemory {
		return errors.New("vibedb: memory limit must be zero or at least 64 KiB")
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	s.conn.exec.Options.MemoryBytes = bytes
	return nil
}

// Prepare parses and lowers one statement exactly once.
//
// An error while a transaction is active moves the session to
// SessionFailedTransaction, matching PostgreSQL's failed-transaction rule.
func (s *Session) Prepare(ctx context.Context, text string) (*Prepared, error) {
	return s.prepare(ctx, text, false, nil)
}

// PrepareWithParameterTypes is Prepare with optional analysis-time SQL input
// types for positional placeholders. It is used by protocol adapters whose
// Parse message can declare parameter OIDs before statement analysis. Nil is
// exactly equivalent to Prepare and keeps the ordinary path allocation-free.
func (s *Session) PrepareWithParameterTypes(
	ctx context.Context,
	text string,
	parameterTypes []ParamType,
) (*Prepared, error) {
	return s.prepare(ctx, text, false, parameterTypes)
}

// PreparePartialAggregate parses one grouped SELECT and lowers its shard-local
// partial fragment. Final ORDER BY and LIMIT stages are removed from the owned
// AST before lowering so a coordinator can combine every partial group without
// reparsing or rewriting authored SQL text.
func (s *Session) PreparePartialAggregate(ctx context.Context, text string) (*Prepared, error) {
	return s.prepare(ctx, text, true, nil)
}

// PreparePartialAggregateWithParameterTypes is PreparePartialAggregate with
// the same optional analysis-time placeholder types accepted by
// PrepareWithParameterTypes.
func (s *Session) PreparePartialAggregateWithParameterTypes(
	ctx context.Context,
	text string,
	parameterTypes []ParamType,
) (*Prepared, error) {
	return s.prepare(ctx, text, true, parameterTypes)
}

func (s *Session) prepare(
	ctx context.Context,
	text string,
	partialAggregate bool,
	parameterTypes []ParamType,
) (*Prepared, error) {
	if err := s.ready(ctx); err != nil {
		return nil, s.fail(err)
	}
	// Capture the published layout generation before parsing so a reuse
	// stamp can prove the lowered plan was built entirely within one
	// generation. A transaction's generation is the one it began with, and
	// none once it changes the schema.
	layoutBefore := s.conn.pinnedLayoutToken()
	statement, err := s.conn.prepareContextMode(ctx, text, partialAggregate, parameterTypes)
	if err != nil {
		return nil, s.fail(err)
	}
	prepared := &Prepared{session: s, statement: statement}
	prepared.pinLayout(layoutBefore)
	s.addPrepared(prepared)
	return prepared, nil
}

// pinnedLayoutToken reports the database's currently published layout
// generation, or nil when the connection cannot pin one: a transaction
// observes its begin layout instead of the published generation.
func (conn *conn) pinnedLayoutToken() *catalogLayoutIdentity {
	if conn == nil || conn.db == nil {
		return nil
	}
	if tx := conn.tx; tx != nil {
		if tx.ddl != nil {
			return nil
		}
		return tx.layoutEpoch.identityToken()
	}
	return conn.db.layoutEpoch.Load().identityToken()
}

// Begin starts a transaction at the requested isolation level. Read Committed
// refreshes one coherent generation-leased cut per physical statement;
// Repeatable Read and Serializable retain the cut captured here. Nested
// transactions are rejected.
func (s *Session) Begin(ctx context.Context, options TxOptions) error {
	if s != nil && s.conn != nil {
		if flag := s.conn.exec.Options.Cancel; flag != nil {
			s.beginCtx = cooperativeContext{ctx, flag}
			defer func() { s.beginCtx = cooperativeContext{} }()
			ctx = &s.beginCtx
		}
	}
	if err := s.ready(ctx); err != nil {
		return s.fail(err)
	}
	if s.state != SessionIdle || s.conn.tx != nil {
		return ErrTransactionActive
	}
	isolation, err := driverIsolationLevel(options.Isolation)
	if err != nil {
		return err
	}
	if s.conn.db == nil {
		return s.beginTempOnly(options)
	}
	if s.nativeTx == nil {
		s.nativeTx = new(tx)
	}
	if _, err := s.conn.beginDriverTx(ctx, sqldriver.TxOptions{
		ReadOnly: options.ReadOnly, Isolation: isolation,
	}, s.nativeTx); err != nil {
		s.nativeTx = nil
		return s.operationError(err)
	}
	s.state = SessionInTransaction
	return nil
}

// SetTransactionReadOnly changes the open transaction's access mode in place,
// keeping its work, as SET TRANSACTION READ ONLY does after a query. Once
// read-only, every later write fails with ErrReadOnlyTransaction. Read-write
// can only be restored to a transaction that began read-write.
func (s *Session) SetTransactionReadOnly(readOnly bool) error {
	if s == nil || s.conn == nil || s.state != SessionInTransaction {
		return ErrNoTransaction
	}
	if t := s.conn.tx; t != nil {
		if !readOnly && t.readOnly {
			return fmt.Errorf("%w: a transaction that began read-only cannot become read-write",
				ErrReadOnlyTransaction)
		}
		t.accessReadOnly = readOnly
		return nil
	}
	if s.conn.temps == nil || !s.conn.temps.inTx {
		return ErrNoTransaction
	}
	s.conn.temps.txReadOnly = readOnly
	return nil
}

// BeginPinnedRead begins a read-only Repeatable Read transaction for one
// prepared SELECT, leasing snapshots only for the statement's executable
// closure instead of every table in the database. The isolation guarantee
// matches Begin with a read-only Repeatable Read: a single statement
// observes exactly one coherent cut. A nil or unscoped statement falls back
// to full materialization.
func (s *Session) BeginPinnedRead(ctx context.Context, p *Prepared) error {
	if s != nil && s.conn != nil {
		ctx = withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
	}
	if err := s.ready(ctx); err != nil {
		return s.fail(err)
	}
	if s.state != SessionIdle || s.conn.tx != nil {
		return ErrTransactionActive
	}
	if s.conn.db == nil {
		return s.beginTempOnly(TxOptions{ReadOnly: true})
	}
	var scope *stmt
	if p != nil {
		scope = p.statement
	}
	if s.nativeTx == nil {
		s.nativeTx = new(tx)
	}
	if err := s.conn.beginPinnedReadTx(ctx, scope, s.nativeTx); err != nil {
		s.nativeTx = nil
		return s.operationError(err)
	}
	s.state = SessionInTransaction
	return nil
}

// Commit publishes the current transaction and returns to SessionIdle.
//
// Commit on SessionFailedTransaction always rolls back first, then returns
// ErrTransactionFailed. A PostgreSQL adapter can therefore emit the protocol's
// ROLLBACK outcome without guessing whether any staged work survived.
func (s *Session) Commit(ctx context.Context) error {
	if err := s.live(); err != nil {
		return err
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	if s.conn.db == nil {
		if s.state == SessionInTransaction {
			if err := contextCheckpoint(ctx); err != nil {
				s.state = SessionFailedTransaction
				return err
			}
		}
		return s.commitTempOnly()
	}
	if s.state == SessionFailedTransaction {
		var rollbackErr error
		if s.conn.tx != nil {
			rollbackErr = s.conn.tx.Rollback()
		}
		s.state = SessionIdle
		if rollbackErr != nil {
			return errors.Join(ErrTransactionFailed, rollbackErr)
		}
		return ErrTransactionFailed
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return ErrNoTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.state = SessionFailedTransaction
		return err
	}
	err := s.conn.tx.Commit()
	s.state = SessionIdle
	if err != nil {
		return s.operationError(err)
	}
	return nil
}

func (s *Session) savepointOp(ctx context.Context, name string, tempOp func(string) error, txOp func(*tx, string) error) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.conn.db == nil {
		return tempOp(name)
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return ErrNoTransaction
	}
	return s.fail(txOp(s.conn.tx, name))
}

// Savepoint records a named overlay mark in the active transaction.
//
// Valid only in SessionInTransaction. A failed transaction returns
// ErrTransactionFailed so a wire adapter can map the outcome to SQLSTATE 25P02.
func (s *Session) Savepoint(ctx context.Context, name string) error {
	return s.savepointOp(ctx, name, s.savepointTempOnly, (*tx).savepoint)
}

// ReleaseSavepoint erases savepoint marks LIFO through name.
//
// Valid only in SessionInTransaction. A failed transaction returns
// ErrTransactionFailed (SQLSTATE 25P02 at the wire layer).
func (s *Session) ReleaseSavepoint(ctx context.Context, name string) error {
	return s.savepointOp(ctx, name, s.releaseSavepointTempOnly, (*tx).releaseSavepoint)
}

// RollbackTo rewinds the transaction overlay to the named savepoint without
// ending the transaction.
//
// Valid in SessionInTransaction and SessionFailedTransaction. Success from the
// failed state recovers the session to SessionInTransaction without ending the
// transaction. Rollback remains the unconditional terminal alternative.
func (s *Session) RollbackTo(ctx context.Context, name string) error {
	if err := s.live(); err != nil {
		return err
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	if s.state != SessionInTransaction && s.state != SessionFailedTransaction {
		return ErrNoTransaction
	}
	if s.conn.db == nil {
		return s.rollbackToTempOnly(name)
	}
	if s.conn.tx == nil {
		return ErrNoTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		if s.state == SessionInTransaction {
			s.state = SessionFailedTransaction
		}
		return err
	}
	if err := s.conn.tx.rollbackToSavepoint(name); err != nil {
		if s.state == SessionInTransaction {
			s.state = SessionFailedTransaction
		}
		return err
	}
	s.state = SessionInTransaction
	return nil
}

// Rollback discards the current transaction and returns to SessionIdle.
//
// Cleanup is unconditional even when ctx is already canceled: Rollback is the
// terminal operation a failed transaction must always retain, while RollbackTo
// is its non-terminal recovery path. Leaving snapshot leases behind would turn
// cancellation into an ownership leak.
func (s *Session) Rollback(ctx context.Context) error {
	_ = ctx
	if err := s.live(); err != nil {
		return err
	}
	var cursorErr error
	if s.current != nil {
		cursorErr = s.current.Close()
	}
	if s.state != SessionInTransaction && s.state != SessionFailedTransaction {
		return errors.Join(ErrNoTransaction, cursorErr)
	}
	if s.conn.db == nil {
		return errors.Join(cursorErr, s.rollbackTempOnly())
	}
	if s.conn.tx == nil {
		s.state = SessionIdle
		return errors.Join(ErrNoTransaction, cursorErr)
	}
	rollbackErr := s.conn.tx.Rollback()
	s.state = SessionIdle
	return errors.Join(cursorErr, rollbackErr)
}

// Close releases every Prepared statement, the live Cursor, a transaction
// snapshot, the query executor's retained storage, and this session's database
// ownership reference. It is idempotent.
func (s *Session) Close() error {
	if s == nil || s.state == SessionClosed {
		return nil
	}
	var errs []error
	if s.current != nil {
		if err := s.current.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	s.lastRead, s.lastSQL = nil, nil
	if m := s.writeScratch; m != nil && m.prepared.statement != nil {
		if err := m.prepared.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	s.writeScratch = nil
	for len(s.prepared) > 0 {
		prepared := s.prepared[len(s.prepared)-1]
		if err := prepared.Close(); err != nil {
			errs = append(errs, err)
			// Defensive guard in case Close fails to detach.
			s.removePrepared(prepared)
		}
	}
	if s.conn != nil {
		memory := s.conn.memory
		if err := s.conn.Close(); err != nil {
			errs = append(errs, err)
		}
		if memory != nil {
			if err := memory.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	s.conn = nil
	s.prepared = nil
	s.current = nil
	s.state = SessionClosed
	return errors.Join(errs...)
}

func (s *Session) live() error {
	if s == nil || s.state == SessionClosed || s.conn == nil {
		return ErrSessionClosed
	}
	return nil
}

func (s *Session) liveDatabase() error {
	if err := s.live(); err != nil {
		return err
	}
	if s.conn.db != nil && s.conn.db.closedAtomic.Load() {
		return ErrDatabaseClosed
	}
	return nil
}

func (s *Session) ready(ctx context.Context) error {
	if err := s.liveDatabase(); err != nil {
		return err
	}
	if s.state == SessionFailedTransaction {
		return ErrTransactionFailed
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	return contextCheckpoint(ctx)
}

func (s *Session) fail(err error) error {
	if err != nil && s != nil && s.state == SessionInTransaction {
		s.state = SessionFailedTransaction
	}
	if err != nil {
		return s.operationError(err)
	}
	return nil
}

// A promotion fence can retire the table between ready and execution.
// Translate only a bare closure, preserving any compound commit failures.
func (s *Session) operationError(err error) error {
	if err == durable.ErrClosed && s != nil && s.conn != nil && s.conn.db != nil && s.conn.db.closedAtomic.Load() {
		return ErrDatabaseClosed
	}
	return err
}

var (
	// ErrDatabaseClosed reports use of a retired Database owner.
	ErrDatabaseClosed = errors.New("vibedb: SQL database is closed")
	// ErrSessionClosed reports use of a closed Session.
	ErrSessionClosed = errors.New("vibedb: SQL session is closed")
	// ErrPreparedClosed reports use of a closed Prepared statement.
	ErrPreparedClosed = errors.New("vibedb: SQL prepared statement is closed")
	// ErrNoTransaction reports COMMIT or ROLLBACK without BEGIN.
	ErrNoTransaction = errors.New("vibedb: SQL session has no transaction")
	// ErrTransactionActive reports BEGIN or an idle-only session operation while
	// a transaction is already active.
	ErrTransactionActive = errors.New("vibedb: SQL session already has an active transaction")
	// ErrTransactionFailed reports an operation refused by a failed transaction.
	// RollbackTo can recover that transaction; Rollback remains the terminal
	// escape.
	ErrTransactionFailed = errors.New("vibedb: SQL transaction is failed; roll it back")
	// ErrCursorOpen reports an operation that cannot replace the session's
	// current typed result and snapshot lease.
	ErrCursorOpen = errors.New("vibedb: SQL session has an open cursor")
)

// Exec runs one statement without rows. Prepare once and use Prepared.Exec
// in a loop to reuse the compiled statement and argument storage.
func (s *Session) Exec(ctx context.Context, text string, args ...any) (Result, error) {
	if s != nil && (s.state == SessionIdle || s.state == SessionInTransaction) && len(text) <= 2048 && mutationPrefix(text) {
		if err := s.ready(ctx); err != nil {
			return Result{}, s.fail(err)
		}
		if c := s.conn; c.db == nil || c.db.routines == nil || c.db.routines.Count() == 0 {
			return s.execMutation(ctx, text, args)
		}
	}
	p, err := s.Prepare(ctx, text)
	if err != nil {
		return Result{}, err
	}
	result, err := p.execLocal(ctx, args)
	if closeErr := p.Close(); closeErr != nil {
		return result, errors.Join(err, closeErr)
	}
	return result, err
}

// Query executes SQL and returns a new cursor owned by the caller. Close it
// before the next operation. QueryInto lets the caller reuse cursor storage.
func (s *Session) Query(ctx context.Context, text string, args ...any) (*Cursor, error) {
	cur := new(Cursor)
	if err := s.QueryInto(ctx, text, args, cur); err != nil {
		return nil, err
	}
	return cur, nil
}

// QueryInto executes SQL into caller-owned cursor storage. The argument slice
// is consumed synchronously. Keep pointed-to values alive and unchanged through
// Close, which ends all row and cell borrows and permits reusing dst. A session
// remembers one short direct SELECT outside transactions. Use Prepare when
// alternating statements or controlling plan lifetime.
func (s *Session) QueryInto(ctx context.Context, text string, args []any, dst *Cursor) error {
	if err := s.ready(ctx); err != nil {
		return s.fail(err)
	}
	p, err := s.readForCall(ctx, text)
	if err != nil {
		return err
	}
	// readForCall only creates local plans. Calling the concrete path keeps
	// the variadic slice from Query off the heap across the backend boundary.
	err = p.queryInto(ctx, args, nil, nil, dst)
	if err != nil {
		if s.lastRead == p {
			s.lastRead, s.lastSQL = nil, nil
		}
		if closeErr := p.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		return err
	}
	dst.ownsPrepared = s.lastRead != p
	return nil
}
