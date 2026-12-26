package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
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
	prepared     map[*Prepared]struct{}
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
	layoutBefore := pinnedLayoutToken(s.conn)
	statement, err := s.conn.prepareContextMode(ctx, text, partialAggregate, parameterTypes)
	if err != nil {
		return nil, s.fail(err)
	}
	prepared := &Prepared{session: s, statement: statement}
	prepared.pinLayout(layoutBefore)
	if s.prepared == nil {
		s.prepared = make(map[*Prepared]struct{})
	}
	s.prepared[prepared] = struct{}{}
	return prepared, nil
}

// pinnedLayoutToken reports the database's currently published layout
// generation, or nil when the connection cannot pin one: a transaction
// observes its begin layout instead of the published generation.
func pinnedLayoutToken(conn *conn) *catalogLayoutIdentity {
	if conn == nil || conn.db == nil {
		return nil
	}
	if tx := conn.tx; tx != nil {
		if tx.ddl != nil {
			return nil
		}
		return layoutIdentityToken(tx.layoutEpoch)
	}
	return layoutIdentityToken(conn.db.layoutEpoch.Load())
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

// Savepoint records a named overlay mark in the active transaction.
//
// Valid only in SessionInTransaction. A failed transaction returns
// ErrTransactionFailed so a wire adapter can map the outcome to SQLSTATE 25P02.
func (s *Session) Savepoint(ctx context.Context, name string) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.conn.db == nil {
		return s.savepointTempOnly(name)
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return ErrNoTransaction
	}
	return s.fail(s.conn.tx.savepoint(name))
}

// ReleaseSavepoint erases savepoint marks LIFO through name.
//
// Valid only in SessionInTransaction. A failed transaction returns
// ErrTransactionFailed (SQLSTATE 25P02 at the wire layer).
func (s *Session) ReleaseSavepoint(ctx context.Context, name string) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.conn.db == nil {
		return s.releaseSavepointTempOnly(name)
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return ErrNoTransaction
	}
	return s.fail(s.conn.tx.releaseSavepoint(name))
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
	for prepared := range s.prepared {
		if err := prepared.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.conn != nil {
		if err := s.conn.Close(); err != nil {
			errs = append(errs, err)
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

// ParamKind identifies how one placeholder is decoded before binding.
//
// Scalar parameters take JSON scalar/SQL literal values. Document parameters
// are the right side of whole-document INSERT or UPDATE and take string,
// []byte, *string, or *[]byte containing complete JSON, including arrays and
// objects. Pointer forms let protocol adapters bind stable slots without
// boxing variable-width values.
type ParamKind uint8

const (
	// ParamInvalid reports an out-of-range parameter index.
	ParamInvalid ParamKind = iota
	// ParamScalar is a predicate, flat INSERT field, LIMIT, or OFFSET value.
	ParamScalar
	// ParamDocument is a complete stored JSON document.
	ParamDocument
)

func (k ParamKind) String() string {
	switch k {
	case ParamScalar:
		return "scalar"
	case ParamDocument:
		return "document"
	default:
		return "invalid"
	}
}

// ParamType is a placeholder's SQL type after statement analysis.
//
// Most placeholders remain ParamTypeUnspecified because the document store is
// schemaless. A SQL construct that chooses an exact input type, such as a
// typed VALUES column, records it here so protocol adapters can advertise and
// decode the parameter without guessing from its bytes.
type ParamType uint8

const (
	// ParamTypeUnspecified means statement analysis did not constrain the
	// placeholder to one SQL input type.
	ParamTypeUnspecified ParamType = iota
	// ParamTypeBool is PostgreSQL's boolean input domain.
	ParamTypeBool
	// ParamTypeText is PostgreSQL's text input domain.
	ParamTypeText
	// ParamTypeVarchar is PostgreSQL's character varying input domain.
	ParamTypeVarchar
	// ParamTypeName is PostgreSQL's fixed 64-byte name input domain.
	ParamTypeName
	// ParamTypeBPChar is PostgreSQL's blank-padded character input domain.
	ParamTypeBPChar
	// ParamTypeInt2, ParamTypeInt4 and ParamTypeInt8 are PostgreSQL's smallint,
	// integer and bigint input domains.
	ParamTypeInt2
	ParamTypeInt4
	ParamTypeInt8
	// ParamTypeOther is a concrete client-declared PostgreSQL input domain the
	// bounded analyzer does not otherwise model. It is distinct from unknown so
	// incompatible typed operations fail during analysis instead of Bind.
	ParamTypeOther
	// ParamTypeInvalid reports an out-of-range parameter index.
	ParamTypeInvalid
)

// A ParamType is the [query.ParameterType] of the same value.
var _ = [1]struct{}{}[ParamType(query.ParameterTypeInvalid)-ParamTypeInvalid]

// Text reports whether t is one of the character types.
func (t ParamType) Text() bool {
	return t >= ParamTypeText && t <= ParamTypeBPChar
}

// Unlike reports whether t is a declared type that is neither boolean nor a
// character type.
func (t ParamType) Unlike() bool {
	return t >= ParamTypeInt2 && t <= ParamTypeOther
}

func (t ParamType) String() string {
	switch t {
	case ParamTypeUnspecified:
		return "unspecified"
	case ParamTypeBool:
		return "boolean"
	case ParamTypeText:
		return "text"
	case ParamTypeVarchar:
		return "character varying"
	case ParamTypeName:
		return "name"
	case ParamTypeBPChar:
		return "character"
	case ParamTypeInt2, ParamTypeInt4, ParamTypeInt8:
		return query.ParameterType(t).String()
	case ParamTypeOther:
		return "other"
	default:
		return "invalid"
	}
}

// Prepared owns one parsed AST and its reusable lowered statement.
type Prepared struct {
	backend   *backendPlan
	session   *Session
	statement *stmt
	// layout is the catalog/layout generation the statement was lowered
	// against, or nil when the preparation is not provably reusable (made
	// after its transaction changed the schema, or straddling a DDL publish).
	layout    *catalogLayoutIdentity
	tempEpoch uint64
	closed    bool
}

// pinLayout stamps the preparation reusable only when the published layout
// generation is unchanged since the capture taken before parsing. A DDL
// publish anywhere inside the preparation leaves the stamp empty, so the
// statement is never reused across a generation boundary.
func (p *Prepared) pinLayout(before *catalogLayoutIdentity) {
	if p == nil || before == nil || p.session == nil || p.session.conn == nil {
		return
	}
	if p.statement != nil && (p.statement.tempOp || p.statement.hasTempDep) {
		return
	}
	if pinnedLayoutToken(p.session.conn) == before {
		p.layout = before
		p.tempEpoch = p.session.conn.tempEpoch()
	}
}

// Tree is the parsed statement, which the caller must not change.
func (p *Prepared) Tree() *sqlast.Statement {
	if p == nil || p.statement == nil {
		return nil
	}
	return p.statement.tree
}

// ReusableForParse reports whether the preparation may serve a repeated
// parse of the same statement text: the session is usable and the
// catalog/layout generation the plan was lowered against still governs.
// It structurally satisfies the unnamed-parse reuse contract without
// importing the protocol package: backends query it through an optional
// interface, so preparations from backends without generation tracking keep
// the ordinary close-and-prepare behavior.
func (p *Prepared) ReusableForParse() bool {
	if p == nil || p.session == nil || p.session.live() != nil ||
		p.session.state == SessionFailedTransaction {
		return false
	}
	return p.LayoutCurrent() && !(p.statement.tree != nil && p.statement.tree.ClockBound)
}

// LayoutCurrent reports whether the catalog/layout generation the statement
// was lowered against still governs execution: the published generation when
// autocommitting, or the transaction's begin generation inside a transaction
// that has not changed the schema.
// A reused statement must pass this check on every use; DDL anywhere in
// between fails it and forces a fresh preparation.
func (p *Prepared) LayoutCurrent() bool {
	if p == nil || p.closed || p.statement == nil || p.layout == nil ||
		p.session == nil || p.session.conn == nil || p.session.conn.db == nil {
		return false
	}
	conn := p.session.conn
	if conn.tempEpoch() != p.tempEpoch {
		return false
	}
	return pinnedLayoutToken(conn) == p.layout
}

// Kind reports the parsed statement kind. Call it before Close; sql.Kind has no
// invalid value, so a closed Prepared cannot represent meaningful metadata.
func (p *Prepared) Kind() sqlast.Kind {
	if p != nil && p.backend != nil {
		return p.backend.Kind()
	}
	if p == nil || p.statement == nil || p.statement.tree == nil {
		return sqlast.KindSelect
	}
	if p.statement.explain {
		return sqlast.KindSelect
	}
	return p.statement.tree.Kind
}

// ReturnsRows reports whether this statement must be executed through Query.
// It is true for SELECT, EXPLAIN, data-modifying CTE queries, and for a
// mutation with a RETURNING projection.
func (p *Prepared) ReturnsRows() bool {
	if p != nil && p.backend != nil {
		return p.backend.ReturnsRows()
	}
	return p != nil && p.statement != nil && (p.statement.query != nil || p.statement.explain || p.statement.mutationCTE || p.statement.outputProcedure() != nil || p.statement.portal != nil && !p.statement.portal.IsClose)
}

// NumParams reports the statement's placeholder count.
func (p *Prepared) NumParams() int {
	if p != nil && p.backend != nil {
		return p.backend.NumParams()
	}
	if p == nil || p.statement == nil {
		return 0
	}
	return p.statement.NumInput()
}

// ParamKind reports the role of zero-based placeholder index.
//
// It performs one bounded slice lookup and allocates nothing.
func (p *Prepared) ParamKind(index int) ParamKind {
	if p != nil && p.backend != nil {
		return p.backend.ParamKind(index)
	}
	if p == nil || p.statement == nil {
		return ParamInvalid
	}
	kinds := p.statement.paramKinds
	if len(p.statement.paramOrder) > 0 {
		kinds = p.statement.inputParamKinds
	}
	if index < 0 || index >= len(kinds) {
		return ParamInvalid
	}
	return kinds[index]
}

// ParamType reports the SQL input type inferred for a zero-based placeholder.
// Unrelated scalar parameters remain unspecified. The lookup is bounded and
// allocation-free.
func (p *Prepared) ParamType(index int) ParamType {
	if p != nil && p.backend != nil {
		return p.backend.ParamType(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return ParamTypeInvalid
	}
	types := p.statement.paramTypes
	if len(p.statement.paramOrder) > 0 {
		types = p.statement.inputParamTypes
	}
	if index >= len(types) {
		return ParamTypeUnspecified
	}
	return types[index]
}

// ParamTypePosition reports the zero-based authored byte offset at which a
// placeholder acquired its analyzed SQL type. It returns -1 when the type was
// not inferred from a positioned SQL context or the index is out of range.
func (p *Prepared) ParamTypePosition(index int) int {
	if p != nil && p.backend != nil {
		return p.backend.ParamTypePosition(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return -1
	}
	positions := p.statement.paramTypePositions
	if len(p.statement.paramOrder) > 0 {
		positions = p.statement.inputParamTypePositions
	}
	if index >= len(positions) || positions[index] == 0 {
		return -1
	}
	return positions[index] - 1
}

// ParamTypeTargetDefault reports whether ParamType was chosen only by
// PostgreSQL's final unresolved target-list coercion. Protocol adapters use the
// provenance when repeated numbered parameters map to several runtime
// occurrences; execution does not consult it.
func (p *Prepared) ParamTypeTargetDefault(index int) bool {
	if p != nil && p.backend != nil {
		return p.backend.ParamTypeTargetDefault(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return false
	}
	defaults := p.statement.paramTypeTargetDefaults
	if len(p.statement.paramOrder) > 0 {
		defaults = p.statement.inputParamTypeTargetDefaults
	}
	return index < len(defaults) && defaults[index]
}

// ParamPosition reports the zero-based authored byte offset of a document
// placeholder. Scalar and out-of-range parameters return -1. The SQL text may
// contain multi-byte UTF-8; protocol adapters convert this byte offset to their
// own character-position convention.
func (p *Prepared) ParamPosition(index int) int {
	if p != nil && p.backend != nil {
		return p.backend.ParamPosition(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return -1
	}
	positions := p.statement.paramPositions
	if len(p.statement.paramOrder) > 0 {
		positions = p.statement.inputParamPositions
	}
	if index >= len(positions) || positions[index] == 0 {
		return -1
	}
	return positions[index] - 1
}

// Columns returns immutable borrowed output names for a SELECT. It returns nil
// for statements that do not return rows and after Close.
func (p *Prepared) Columns() []string {
	if p != nil && p.backend != nil {
		return p.backend.Columns()
	}
	if p == nil || p.statement == nil {
		return nil
	}
	if p.statement.explain {
		return []string{"QUERY PLAN"}
	}
	if p.statement.mutationCTE {
		return p.statement.mutCTECols
	}
	if cmd := p.statement.portal; cmd != nil && !cmd.IsClose {
		cols, _ := cmd.Columns(&p.statement.conn.portals)
		return cols
	}
	if proc := p.statement.outputProcedure(); proc != nil {
		return proc.OutputColumns()
	}
	if p.statement.query == nil {
		return nil
	}
	return p.statement.query.Columns()
}

// AppendSchema appends the typed SELECT output schema to dst.
func (p *Prepared) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p != nil && p.backend != nil {
		return p.backend.AppendSchema(dst)
	}
	if p == nil || p.statement == nil {
		return dst
	}
	if p.statement.explain {
		return append(dst, query.OutputColumn{
			Header: "QUERY PLAN", Ordinal: 0, Type: query.TypeString, Representation: query.OutputSQLText,
		})
	}
	if p.statement.mutationCTE {
		return append(dst, p.statement.mutCTESchema...)
	}
	if proc := p.statement.outputProcedure(); proc != nil {
		return proc.AppendOutputSchema(dst)
	}
	if cmd := p.statement.portal; cmd != nil && !cmd.IsClose {
		return append(dst, cmd.Schema(&p.statement.conn.portals)...)
	}
	if p.statement.query == nil {
		return dst
	}
	start := len(dst)
	dst = p.statement.query.AppendSchema(dst)
	if p.statement.virtualCatalog {
		applyVirtualCatalogOutputSchema(p.statement, dst[start:])
	}
	return dst
}

// Query executes a SELECT and returns a typed cursor over query.Cell values.
//
// Values and variable-width payloads borrow the session executor and current
// snapshot. Their lifetime ends at Cursor.Close, even if an implementation's
// retained high-water storage has not yet been overwritten.
func (p *Prepared) Query(ctx context.Context, values []any) (*Cursor, error) {
	cursor := new(Cursor)
	if err := p.QueryInto(ctx, values, cursor); err != nil {
		return nil, err
	}
	return cursor, nil
}

// QueryInto executes a SELECT into caller-owned cursor storage.
//
// The destination must be non-nil and either its zero value or a cursor whose
// Close method has completed. After statement and executor warmup this avoids
// the one handle allocation made by Query, which is the intended entry point
// for a protocol portal that embeds its cursor. QueryInto never changes dst on
// failure.
func (p *Prepared) QueryInto(
	ctx context.Context,
	values []any,
	dst *Cursor,
) error {
	if p != nil && p.backend != nil {
		return p.queryBackend(ctx, values, dst)
	}
	return p.queryInto(ctx, values, nil, nil, dst)
}

// QueryColumnsInto is QueryInto for a caller that takes stored columns: rows
// of a plain projection inside a transaction go to sink, and it reports true
// with dst unchanged. Any other SELECT opens dst. After an error the sink may
// hold some of the rows.
func (p *Prepared) QueryColumnsInto(
	ctx context.Context,
	values []any,
	sink query.ColumnSink,
	dst *Cursor,
) (streamed bool, err error) {
	if sink == nil || p == nil || p.backend != nil || p.session == nil || p.session.conn == nil {
		return false, p.QueryInto(ctx, values, dst)
	}
	c := p.session.conn
	c.columns, c.streamed = sink, false
	defer func() { c.columns, c.streamed = nil, false }()
	err = p.queryInto(ctx, values, nil, nil, dst)
	return err == nil && c.streamed, err
}

// QueryCandidateKeysInto executes the original SELECT over an exact set of
// native primary storage keys. It is the distributed-index handoff: candidate
// keys replace only the physical table scan, while the prepared predicate,
// projection, aggregation, order, and limit remain authoritative. Keys borrow
// caller storage until this method returns; an empty set is rejected so nil
// retains one unambiguous meaning at the internal execution boundary.
func (p *Prepared) QueryCandidateKeysInto(
	ctx context.Context,
	values []any,
	primaryPaths [][]byte,
	keys [][]byte,
	dst *Cursor,
) error {
	if len(primaryPaths) == 0 || len(keys) == 0 {
		return p.fail(errors.New("vibedb: candidate-key query requires at least one key"))
	}
	return p.queryInto(ctx, values, primaryPaths, keys, dst)
}

// bindValues expands positional references once for every native producer.
// A paged producer borrows the bindings until Close.
func (p *Prepared) bindValues(values []any) ([]any, error) {
	s := p.statement
	if err := s.checkArgumentCount(len(values)); err != nil {
		return nil, err
	}
	return p.session.conn.runtimeValuesOrdered(s.paramKinds, s.paramOrder, s.NumInput(), values)
}

// preparedCall owns the cancellation scope of one synchronous execution.
// A deferred finish restores the connection even if a visitor panics.
type preparedCall struct {
	args  []any
	scope *contextCancelScope
	conn  *conn
}

func (p *Prepared) beginCall(ctx context.Context, values []any, capture bool) (preparedCall, error) {
	if err := p.session.ready(ctx); err != nil {
		return preparedCall{}, err
	}
	c := p.session.conn
	if capture && (p.session.state != SessionIdle || c.tx != nil) {
		return preparedCall{}, ErrTransactionActive
	}
	args, err := p.bindValues(values)
	if err != nil {
		return preparedCall{}, err
	}
	scope, err := c.beginContextCancellation(ctx)
	if err != nil {
		clear(args)
		return preparedCall{}, err
	}
	if !capture {
		c.argsRawValidated = true
	}
	return preparedCall{args: args, scope: scope, conn: c}, nil
}

func (op *preparedCall) finish(err error) error {
	if op.conn == nil {
		return err
	}
	op.conn.argsRawValidated = false
	op.conn = nil
	return op.scope.finish(err)
}

func (p *Prepared) queryInto(
	ctx context.Context,
	values []any,
	primaryPaths [][]byte,
	keys [][]byte,
	dst *Cursor,
) error {
	if err := p.usable(); err != nil {
		return p.fail(err)
	}
	if !p.ReturnsRows() {
		return p.fail(fmt.Errorf(
			"vibedb: %s returns no rows; use Exec", p.Kind()))
	}
	if dst == nil {
		return p.fail(errors.New(
			"vibedb: QueryInto requires a non-nil cursor destination"))
	}
	if !dst.closed && dst.rows != nil {
		return p.fail(ErrCursorOpen)
	}
	op, err := p.beginCall(ctx, values, false)
	if err != nil {
		return p.fail(err)
	}
	defer op.finish(nil)
	args := op.args
	// Large literals can grow the compiler arena well beyond the SQL
	// text. Charge expanded parameters (including repeated $n references)
	// before queryRows clears them. The cursor will close an evicted plan.
	if p.session.lastRead == p {
		budget := 16 << 10
		for _, arg := range args {
			budget -= runtimeArgumentBytes(arg)
			if budget < 0 {
				p.session.lastRead, p.session.lastSQL = nil, nil
				break
			}
		}
	}
	if len(primaryPaths) == 0 && len(keys) == 0 && p.session.conn.columns == nil {
		if r, ok, qErr := p.statement.tryExecVRS1Query(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishFastRows(&op, dst, r, true)
		}
		if r, ok, qErr := p.statement.tryExecVRS1JoinQuery(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishFastJoinRows(&op, dst, r)
		}
		if r, ok, qErr := p.statement.tryExecPGFTSCount(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishFastRows(&op, dst, r, false)
		}
		if r, ok, qErr := p.statement.tryExecComplexRouterQuery(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishComplexRouterRows(&op, dst, r)
		}
	}
	rowset, err := p.statement.queryRowsCandidates(ctx, args, primaryPaths, keys, nil)
	err = op.finish(err)
	if err != nil {
		return p.fail(err)
	}
	if p.session.conn.streamed {
		return nil
	}
	*dst = Cursor{session: p.session, prepared: p, rows: rowset}
	p.session.current = dst
	return nil
}

type fastQueryResult struct {
	res     query.Result
	cols    []query.ResultColumn
	cells   []query.Cell
	rawBuf  []byte
	textBuf []byte
}

var fastQueryResultPool = sync.Pool{
	New: func() any { return new(fastQueryResult) },
}

func (fr *fastQueryResult) reset(headers []string, numRows int) {
	numCols := len(headers)
	fr.rawBuf = fr.rawBuf[:0]
	fr.textBuf = fr.textBuf[:0]
	if cap(fr.cols) < numCols {
		fr.cols = make([]query.ResultColumn, numCols)
	} else {
		fr.cols = fr.cols[:numCols]
	}
	totalCells := numCols * numRows
	if totalCells == 0 {
		fr.cells = fr.cells[:0]
		for i := range numCols {
			fr.cols[i] = query.ResultColumn{Header: headers[i]}
		}
	} else {
		if cap(fr.cells) < totalCells {
			fr.cells = make([]query.Cell, totalCells)
		} else {
			fr.cells = fr.cells[:totalCells]
		}
		for i := range numCols {
			start := i * numRows
			fr.cols[i] = query.ResultColumn{
				Header: headers[i],
				Cells:  fr.cells[start : start+numRows],
			}
		}
	}
	fr.res.Columns = fr.cols
	fr.res.RowCount = numRows
}

func (fr *fastQueryResult) setSingleInt64(headers []string, v int64) (query.Cursor, error) {
	fr.reset(headers, 1)
	if len(fr.res.Columns) > 0 {
		fr.res.Columns[0].Cells[0] = query.Int64Cell(v)
	}
	return query.NewResultCursor(&fr.res)
}

func (fr *fastQueryResult) appendFloat64Cell(v float64) query.Cell {
	start := len(fr.rawBuf)
	fr.rawBuf = pginput.AppendFloat8(fr.rawBuf, v)
	return query.FloatSpellingCell(v, fr.rawBuf[start:len(fr.rawBuf):len(fr.rawBuf)])
}

func (fr *fastQueryResult) appendTextCell(raw []byte) (query.Cell, error) {
	simple := true
	for _, b := range raw {
		if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
			simple = false
			break
		}
	}
	if simple {
		start := len(fr.rawBuf)
		fr.rawBuf = append(fr.rawBuf, '"')
		fr.rawBuf = append(fr.rawBuf, raw...)
		fr.rawBuf = append(fr.rawBuf, '"')
		return query.QuotedStringCell(fr.rawBuf[start:len(fr.rawBuf):len(fr.rawBuf)]), nil
	}
	tStart := len(fr.textBuf)
	fr.textBuf = append(fr.textBuf, raw...)
	text := byteview.String(fr.textBuf[tStart:len(fr.textBuf):len(fr.textBuf)])
	var cell query.Cell
	var err error
	fr.rawBuf, cell, err = query.AppendTextCell(fr.rawBuf, text)
	return cell, err
}

func (fr *fastQueryResult) release() {
	clear(fr.cells)
	fr.cells = fr.cells[:0]
	clear(fr.cols)
	fr.cols = fr.cols[:0]
	fr.res.Columns = nil
	fr.res.RowCount = 0
	if cap(fr.rawBuf) > 1<<20 {
		fr.rawBuf = nil
	} else {
		fr.rawBuf = fr.rawBuf[:0]
	}
	if cap(fr.textBuf) > 1<<20 {
		fr.textBuf = nil
	} else {
		fr.textBuf = fr.textBuf[:0]
	}
	if cap(fr.cells) > 16384 {
		fr.cells = nil
	}
	fastQueryResultPool.Put(fr)
}

func (p *Prepared) finishFastJoinRows(op *preparedCall, dst *Cursor, src sqldriver.Rows) error {
	fr := fastQueryResultPool.Get().(*fastQueryResult)
	jr := src.(*vrs1JoinRows)
	cur, err := materializeVRS1JoinIntoResult(jr, fr)
	jr.releaseToPool()
	if err != nil {
		fr.release()
		return p.fail(op.finish(err))
	}
	rowset := p.session.conn.resetRows(p.statement, cur, nil)
	p.session.conn.open = true
	if err = op.finish(nil); err != nil {
		_ = rowset.Close()
		fr.release()
		return p.fail(err)
	}
	*dst = Cursor{session: p.session, prepared: p, rows: rowset, fastResult: fr}
	p.session.current = dst
	return nil
}

func materializeVRS1JoinIntoResult(r *vrs1JoinRows, fr *fastQueryResult) (query.Cursor, error) {
	headers := r.plan.outHeaders
	if r.closed || r.cur >= r.end {
		fr.reset(headers, 0)
		return query.NewResultCursor(&fr.res)
	}
	numRows := r.end - r.cur
	numCols := len(headers)
	fr.reset(headers, numRows)
	cols := fr.res.Columns
	keys, keyArena := r.groupKeysAndArena()

	for outRow := range numRows {
		gi := r.groupOrder[r.cur+outRow]
		base := gi * r.numAggOutputs
		for i := range numCols {
			if i >= r.numAggOutputs {
				cols[i].Cells[outRow] = query.NullCell()
				continue
			}
			ao := r.plan.aggOutputs[i]
			if ao.agg == sqlast.AggNone {
				k := &keys[gi]
				if k.isNull {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				switch r.plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					cols[i].Cells[outRow] = query.Int64Cell(k.i64)
				case durable.TypedColFloat64:
					cols[i].Cells[outRow] = fr.appendFloat64Cell(k.f64)
				case durable.TypedColBool:
					cols[i].Cells[outRow] = query.BoolCell(k.bol)
				case durable.TypedColText:
					cell, err := fr.appendTextCell(keyArena[k.tOff : k.tOff+k.tLen])
					if err != nil {
						return query.Cursor{}, err
					}
					cols[i].Cells[outRow] = cell
				default:
					cols[i].Cells[outRow] = query.NullCell()
				}
				continue
			}
			if r.fastSumMode {
				if ao.agg == sqlast.AggCount {
					cols[i].Cells[outRow] = query.Int64Cell(r.groupHits[gi])
					continue
				}
				cnt := r.fastCounts[gi]
				if cnt == 0 {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				if ao.agg == sqlast.AggSum {
					cols[i].Cells[outRow] = query.Int64Cell(r.fastSums[gi])
				} else {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(float64(r.fastSums[gi]) / float64(cnt))
				}
				continue
			}
			acc := &r.groupAggs[base+i]
			if ao.agg == sqlast.AggCount {
				cols[i].Cells[outRow] = query.Int64Cell(acc.count)
				continue
			}
			if !acc.hasVal {
				cols[i].Cells[outRow] = query.NullCell()
				continue
			}
			switch ao.agg {
			case sqlast.AggSum:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					cols[i].Cells[outRow] = query.Int64Cell(acc.sumI64)
				} else {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64)
				}
			case sqlast.AggAvg:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(float64(acc.sumI64) / float64(acc.count))
				} else {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64 / float64(acc.count))
				}
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					cols[i].Cells[outRow] = query.Int64Cell(acc.minI64)
				case durable.TypedColFloat64:
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.minF64)
				case durable.TypedColBool:
					cols[i].Cells[outRow] = query.BoolCell(acc.minBol)
				case durable.TypedColText:
					cell, err := fr.appendTextCell(r.aggTextArena[acc.minOff : acc.minOff+acc.minLen])
					if err != nil {
						return query.Cursor{}, err
					}
					cols[i].Cells[outRow] = cell
				default:
					cols[i].Cells[outRow] = query.NullCell()
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					cols[i].Cells[outRow] = query.Int64Cell(acc.maxI64)
				case durable.TypedColFloat64:
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.maxF64)
				case durable.TypedColBool:
					cols[i].Cells[outRow] = query.BoolCell(acc.maxBol)
				case durable.TypedColText:
					cell, err := fr.appendTextCell(r.aggTextArena[acc.maxOff : acc.maxOff+acc.maxLen])
					if err != nil {
						return query.Cursor{}, err
					}
					cols[i].Cells[outRow] = cell
				default:
					cols[i].Cells[outRow] = query.NullCell()
				}
			}
		}
	}
	return query.NewResultCursor(&fr.res)
}

func (p *Prepared) finishComplexRouterRows(op *preparedCall, dst *Cursor, src sqldriver.Rows) error {
	fr := fastQueryResultPool.Get().(*fastQueryResult)
	cr := src.(*complexRouterRows)
	cur, err := cr.materializeIntoResult(fr)
	_ = cr.Close()
	if err != nil {
		fr.release()
		return p.fail(op.finish(err))
	}
	rowset := p.session.conn.resetRows(p.statement, cur, nil)
	p.session.conn.open = true
	if err = op.finish(nil); err != nil {
		_ = rowset.Close()
		fr.release()
		return p.fail(err)
	}
	*dst = Cursor{session: p.session, prepared: p, rows: rowset, fastResult: fr}
	p.session.current = dst
	return nil
}

func (p *Prepared) finishFastRows(op *preparedCall, dst *Cursor, src sqldriver.Rows, isVRS1 bool) error {
	fr := fastQueryResultPool.Get().(*fastQueryResult)
	var cur query.Cursor
	var err error
	if isVRS1 {
		vr := src.(*vrs1Rows)
		cur, err = vr.materializeIntoResult(fr)
		vr.releaseToPool()
	} else {
		pr := src.(*pgftsCountRows)
		cols := pr.cols
		val := pr.val
		_ = pr.Close()
		cur, err = fr.setSingleInt64(cols, val)
	}
	if err != nil {
		fr.release()
		return p.fail(op.finish(err))
	}
	rowset := p.session.conn.resetRows(p.statement, cur, nil)
	p.session.conn.open = true
	if err = op.finish(nil); err != nil {
		_ = rowset.Close()
		fr.release()
		return p.fail(err)
	}
	*dst = Cursor{session: p.session, prepared: p, rows: rowset, fastResult: fr}
	p.session.current = dst
	return nil
}

// Exec executes DDL or DML and reports its affected-row count.
func (p *Prepared) Exec(ctx context.Context, values []any) (Result, error) {
	if p != nil && p.backend != nil {
		return p.backend.Exec(ctx, values)
	}
	return p.execLocal(ctx, values)
}

// Session-owned statements never dispatch to a backend. Keep the interface
// call out of Session.Exec so its variadic argument slice can stay on stack.
func (p *Prepared) execLocal(ctx context.Context, values []any) (Result, error) {
	if err := p.usable(); err != nil {
		return Result{}, p.fail(err)
	}
	if p.ReturnsRows() {
		return Result{}, p.fail(fmt.Errorf(
			"vibedb: %s returns rows; use Query", p.Kind()))
	}
	op, err := p.beginCall(ctx, values, false)
	if err != nil {
		return Result{}, p.fail(err)
	}
	defer op.finish(nil)
	args := op.args
	driverResult, err := p.statement.exec(ctx, args)
	err = op.finish(err)
	if err != nil {
		return Result{}, p.fail(err)
	}
	affected, err := driverResult.RowsAffected()
	if err != nil {
		return Result{}, p.fail(err)
	}
	return Result{RowsAffected: affected}, nil
}

// CloseCursor releases this statement's current result, if any. Rollback
// uses it to invalidate borrowed rows without retiring a reusable plan.
func (p *Prepared) CloseCursor() error {
	if p == nil {
		return nil
	}
	if b := p.backend; b != nil {
		if b.active != nil {
			return b.active.Close()
		}
	} else if p.session != nil && p.session.current != nil && p.session.current.prepared == p {
		return p.session.current.Close()
	}
	return nil
}

// Close releases the parsed AST and compiler arenas. If this statement owns the
// session's live Cursor, that cursor is closed first. Close is idempotent.
func (p *Prepared) Close() error {
	if p == nil || p.closed {
		return nil
	}
	if b := p.backend; b != nil {
		p.closed = true
		err := p.CloseCursor()
		p.backend = nil
		closeErr := b.Close()
		b.StatementBackend = nil
		b.sets = nil
		return errors.Join(err, closeErr)
	}
	err := p.CloseCursor()
	if p.statement != nil {
		if closeErr := p.statement.Close(); err == nil {
			err = closeErr
		}
	}
	if p.session != nil && p.session.prepared != nil {
		delete(p.session.prepared, p)
	}
	p.closed = true
	p.statement = nil
	p.session = nil
	return err
}

func (p *Prepared) usable() error {
	if p == nil || p.closed || p.statement == nil {
		return ErrPreparedClosed
	}
	return p.session.live()
}

func (p *Prepared) fail(err error) error {
	if p != nil && p.session != nil {
		return p.session.fail(err)
	}
	return err
}

// Result is the outcome of one DDL or DML execution.
type Result struct {
	RowsAffected int64
}

// Cursor is a typed iterator over one materialized SELECT result.
//
// Cell values borrow runtime-owned storage. Close is their documented lifetime
// boundary: callers must copy payloads that need to survive it.
type Cursor struct {
	ownsPrepared bool
	session      *Session
	prepared     *Prepared
	rows         *rows
	fastResult   *fastQueryResult
	closed       bool
}

// Next advances directly through the underlying query.Cursor.
func (c *Cursor) Next() bool {
	if c == nil || c.closed || c.rows == nil {
		return false
	}
	return c.rows.cursor.Next()
}

// Cell returns the typed value at column in the current row.
func (c *Cursor) Cell(column int) query.Cell {
	if c == nil || c.closed || c.rows == nil {
		return query.Cell{}
	}
	return c.rows.cursor.Cell(column)
}

// Row reports the underlying materialized result row, or -1.
func (c *Cursor) Row() int {
	if c == nil || c.closed || c.rows == nil {
		return -1
	}
	return c.rows.cursor.Row()
}

// Snapshot returns an allocation-free value copy of the underlying materialized
// query cursor. Advancing the copy neither advances nor closes c, which lets a
// protocol adapter preflight every encoded row before it sends the first one.
//
// The copy borrows the same result and prepared statement as c and is valid only
// until c is closed or advances to a different result set.
func (c *Cursor) Snapshot() query.Cursor {
	if c == nil || c.closed || c.rows == nil {
		return query.Cursor{}
	}
	return c.rows.cursor
}

// Columns returns immutable borrowed output names.
func (c *Cursor) Columns() []string {
	if c == nil || c.closed || c.prepared == nil {
		return nil
	}
	if c.rows != nil && c.rows.resultColumns != nil {
		return c.rows.resultColumns
	}
	return c.prepared.Columns()
}

// AppendBorrowedSchema lends the output schema to protocol encoders.
// Copy header strings before Close if they must outlive the current cursor.
func (c *Cursor) AppendBorrowedSchema(dst []query.OutputColumn) []query.OutputColumn {
	if c == nil || c.closed || c.prepared == nil {
		return dst
	}
	if c.rows != nil && c.rows.resultColumns != nil {
		return append(dst, c.rows.schema...)
	}
	return c.prepared.AppendSchema(dst)
}

// AppendSchema appends the typed output schema to dst.
func (c *Cursor) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if c == nil || c.closed || c.prepared == nil {
		return dst
	}
	// Unlike Columns, the appended schema belongs to the caller. Retire
	// the implicit preparation with this cursor so header strings cannot
	// alias a source or compiler buffer used by a later call.
	if c.session != nil && c.session.lastRead == c.prepared {
		c.session.lastRead, c.session.lastSQL = nil, nil
		c.ownsPrepared = true
	}
	if c.rows != nil && c.rows.resultColumns != nil {
		start := len(dst)
		dst = append(dst, c.rows.schema...)
		// A remote result set may borrow its headers from the current
		// network frame. Owned schemas outlive both NextResultSet and Close.
		if c.prepared.backend != nil {
			for i := start; i < len(dst); i++ {
				dst[i].Header = strings.Clone(dst[i].Header)
			}
		}
		return dst
	}
	return c.prepared.AppendSchema(dst)
}

// Close releases the snapshot lease and invalidates this cursor and all cells
// borrowed through it. It is idempotent.
func (c *Cursor) Close() error {
	if c == nil || c.closed {
		return nil
	}
	c.closed = true
	var err error
	if c.prepared != nil && c.prepared.backend != nil {
		b := c.prepared.backend
		b.active = nil
		b.pending, b.resultCtx = nil, nil
		b.result.resultColumns, b.result.schema = nil, nil
		b.result.cursor = query.Cursor{}
		err = b.ReleaseRows()
	} else if c.rows != nil {
		err = c.rows.Close()
	}
	if fr := c.fastResult; fr != nil {
		c.fastResult = nil
		fr.release()
	}
	if c.session != nil && c.session.current == c {
		c.session.current = nil
		if err != nil {
			c.session.fail(err)
		}
	}
	if c.ownsPrepared {
		c.ownsPrepared = false
		if closeErr := c.prepared.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}
	c.rows = nil
	c.prepared = nil
	c.session = nil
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

func statementParamKinds(statement *sqlast.Statement) []ParamKind {
	return statementParamKindsInto(nil, statement)
}

func statementParamKindsInto(kinds []ParamKind, statement *sqlast.Statement) []ParamKind {
	if statement == nil || statement.Params() == 0 {
		return nil
	}
	if cap(kinds) < statement.Params() {
		kinds = make([]ParamKind, statement.Params())
	} else {
		kinds = kinds[:statement.Params()]
	}
	for i := range kinds {
		kinds[i] = ParamScalar
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		if statement.Insert.Source != nil {
			markInsertSourceDocumentParams(kinds, statement.Insert.Source)
		} else if len(statement.Insert.Columns) == 0 {
			for i := range statement.Insert.Rows {
				if len(statement.Insert.Rows[i].Values) != 0 {
					markDocumentParam(kinds, statement.Insert.Rows[i].Values[0])
				}
			}
		}
	case sqlast.KindUpdate:
		if len(statement.Update.Assignments) == 0 {
			markDocumentParam(kinds, statement.Update.Doc)
		}
	}
	return kinds
}

func statementDocumentParamPositions(
	statement *sqlast.Statement,
	kinds []ParamKind,
) []int {
	if statement == nil || len(kinds) == 0 {
		return nil
	}
	var positions []int
	record := func(operand sqlast.Operand) {
		if operand.Kind != sqlast.OperandParam || operand.Ordinal < 0 ||
			operand.Ordinal >= len(kinds) || kinds[operand.Ordinal] != ParamDocument {
			return
		}
		if positions == nil {
			positions = make([]int, len(kinds))
		}
		positions[operand.Ordinal] = operand.Pos + 1
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		if statement.Insert.Source != nil {
			if statement.Insert.Source.Set != nil {
				recordInsertSourceDocumentPositions(
					statement.Insert.Source.Set.Root, record,
				)
			}
		} else if len(statement.Insert.Columns) == 0 {
			for i := range statement.Insert.Rows {
				if len(statement.Insert.Rows[i].Values) != 0 {
					record(statement.Insert.Rows[i].Values[0])
				}
			}
		}
	case sqlast.KindUpdate:
		if len(statement.Update.Assignments) == 0 {
			record(statement.Update.Doc)
		}
	}
	return positions
}

func recordInsertSourceDocumentPositions(
	expression *sqlast.SetExpr,
	record func(sqlast.Operand),
) {
	if expression == nil {
		return
	}
	switch expression.Kind {
	case sqlast.SetValuesExpr:
		if expression.Columns != 1 || expression.Values == nil {
			return
		}
		for row := range expression.Values.Rows {
			values := expression.Values.Rows[row].Values
			if len(values) == 1 && !values[0].Null {
				record(values[0].Operand)
			}
		}
	case sqlast.SetBinaryExpr:
		recordInsertSourceDocumentPositions(expression.Left, record)
		recordInsertSourceDocumentPositions(expression.Right, record)
	case sqlast.SetGroupExpr:
		recordInsertSourceDocumentPositions(expression.Child, record)
	}
}

func (s *stmt) applyInsertSourceDocumentParams() {
	if s == nil || s.mutation == nil {
		return
	}
	for ordinal := range s.paramKinds {
		position, ok := s.mutation.InsertDocumentParameterPosition(ordinal)
		if !ok {
			continue
		}
		s.paramKinds[ordinal] = ParamDocument
		if s.paramPositions == nil {
			s.paramPositions = make([]int, len(s.paramKinds))
		}
		s.paramPositions[ordinal] = position + 1
	}
}

// markInsertSourceDocumentParams marks only VALUES leaves that directly feed
// the one-column INSERT query result. VALUES is scalar everywhere else: a
// standalone VALUES statement, a SELECT predicate, and a set tail retain
// ordinary SQL parameter inference. Binary and grouped set nodes preserve the
// one-column ordinal contract, so all of their VALUES leaves are document
// producers while SELECT-leaf predicate parameters remain scalar.
func markInsertSourceDocumentParams(kinds []ParamKind, source *sqlast.SelectStmt) {
	if source == nil || source.Set == nil || source.Set.Root == nil ||
		source.Set.Root.Columns != 1 {
		return
	}
	markInsertSourceSetDocumentParams(kinds, source.Set.Root)
}

func markInsertSourceSetDocumentParams(kinds []ParamKind, expression *sqlast.SetExpr) {
	if expression == nil {
		return
	}
	switch expression.Kind {
	case sqlast.SetValuesExpr:
		if expression.Columns != 1 || expression.Values == nil {
			return
		}
		for row := range expression.Values.Rows {
			values := expression.Values.Rows[row].Values
			if len(values) == 1 && !values[0].Null {
				markDocumentParam(kinds, values[0].Operand)
			}
		}
	case sqlast.SetBinaryExpr:
		markInsertSourceSetDocumentParams(kinds, expression.Left)
		markInsertSourceSetDocumentParams(kinds, expression.Right)
	case sqlast.SetGroupExpr:
		markInsertSourceSetDocumentParams(kinds, expression.Child)
	}
}

func markDocumentParam(kinds []ParamKind, operand sqlast.Operand) {
	if operand.Kind == sqlast.OperandParam &&
		operand.Ordinal >= 0 && operand.Ordinal < len(kinds) {
		kinds[operand.Ordinal] = ParamDocument
	}
}

// runtimeValues validates and copies caller-owned interface headers into the
// connection arena. queryRows and stmt.exec may clear the returned slice; they
// can therefore never mutate the caller's args slice.
func (c *conn) runtimeValuesOrdered(kinds []ParamKind, order []int, expectedInputs int, values []any) ([]any, error) {
	if len(values) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(values))
	}
	if len(order) == 0 {
		return c.runtimeValues(kinds, values)
	}
	if cap(c.runtimeArgs) < len(order) {
		c.runtimeArgs = make([]any, len(order))
	} else if len(c.runtimeArgs) > len(order) {
		clear(c.runtimeArgs[len(order):])
	}
	expanded := c.runtimeArgs[:len(order)]
	for i, paramNum := range order {
		if paramNum < 1 || paramNum > len(values) {
			clear(expanded)
			return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", paramNum, len(values))
		}
		expanded[i] = values[paramNum-1]
	}
	res, err := c.runtimeValues(kinds, expanded)
	clear(expanded)
	return res, err
}

func (c *conn) runtimeValues(kinds []ParamKind, values []any) ([]any, error) {
	if cap(c.args) < len(values) {
		c.args = make([]any, len(values))
	} else if len(c.args) > len(values) {
		clear(c.args[len(values):])
	}
	c.args = c.args[:len(values)]
	clear(c.args)

	total := 0
	for i, value := range values {
		normalized, err := normalizeRuntimeValue(value)
		if err != nil {
			clear(c.args)
			return nil, err
		}
		kind := ParamScalar
		if i < len(kinds) {
			kind = kinds[i]
		}
		if raw, ok := normalized.(vibejson.RawValue); ok {
			if kind == ParamDocument {
				// Documents stay byte-native all the way into the mutation path.
				if err := vibejson.Validate(raw.Bytes()); err != nil {
					clear(c.args)
					return nil, fmt.Errorf("vibedb: invalid raw JSON document parameter %d: %w", i+1, err)
				}
				normalized = raw.Bytes()
			} else {
				if _, ok := flatInsertRawValueBytes(raw); !ok {
					clear(c.args)
					return nil, fmt.Errorf(
						"vibedb: scalar parameter %d is not an exact JSON number, object, or array", i+1)
				}
				// Keep the exact JSON spelling byte-native. Query compilation and
				// mutation planning consume RawValue directly without materializing
				// a string header or copying its borrowed bytes.
			}
		}
		if err := addRuntimeArgumentBytes(&total, normalized); err != nil {
			clear(c.args)
			return nil, err
		}
		if kind == ParamDocument {
			switch value := normalized.(type) {
			case string, []byte:
			case *string:
				if value == nil {
					clear(c.args)
					return nil, fmt.Errorf(
						"vibedb: document parameter %d cannot be a nil *string",
						i+1,
					)
				}
			case *[]byte:
				if value == nil {
					clear(c.args)
					return nil, fmt.Errorf(
						"vibedb: document parameter %d cannot be a nil *[]byte",
						i+1,
					)
				}
			default:
				clear(c.args)
				return nil, fmt.Errorf(
					"vibedb: document parameter %d must be string, []byte, *string, or *[]byte containing JSON, got %T",
					i+1, normalized,
				)
			}
		}
		c.args[i] = normalized
	}
	return c.args, nil
}

func normalizeRuntimeValue(argument any) (any, error) {
	switch value := argument.(type) {
	case nil, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64:
		return argument, nil
	case float32:
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		return argument, nil
	case float64:
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		return argument, nil
	case string:
		if !utf8.ValidString(value) {
			return nil, errors.New("vibedb: string parameters must be valid UTF-8")
		}
		return argument, nil
	case []byte:
		if !utf8.Valid(value) {
			return nil, errors.New("vibedb: []byte parameters must be valid UTF-8")
		}
		return argument, nil
	case vibejson.RawValue:
		return argument, nil
	case query.Number:
		return argument, nil
	case *bool, *int64:
		return argument, nil
	case *float64:
		if value != nil && (math.IsNaN(*value) || math.IsInf(*value, 0)) {
			return nil, errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		return argument, nil
	case *string:
		if value != nil && !utf8.ValidString(*value) {
			return nil, errors.New("vibedb: string parameters must be valid UTF-8")
		}
		return argument, nil
	case *[]byte:
		if value != nil && !utf8.Valid(*value) {
			return nil, errors.New("vibedb: []byte parameters must be valid UTF-8")
		}
		return argument, nil
	case *query.Number:
		return argument, nil
	case time.Time:
		return formatCanonicalTimestampUTC(value), nil
	case *time.Time:
		if value == nil {
			return nil, nil
		}
		return formatCanonicalTimestampUTC(*value), nil
	case stdsql.NullTime:
		if !value.Valid {
			return nil, nil
		}
		return formatCanonicalTimestampUTC(value.Time), nil
	case *stdsql.NullTime:
		if value == nil || !value.Valid {
			return nil, nil
		}
		return formatCanonicalTimestampUTC(value.Time), nil
	default:
		return nil, fmt.Errorf(
			"vibedb: cannot bind %T as a SQL parameter", argument)
	}
}

func addRuntimeArgumentBytes(total *int, value any) error {
	size := runtimeArgumentBytes(value)
	if err := checkSQLParameterBytes(size); err != nil {
		return err
	}
	if size > maxSQLArgumentsBytes-*total {
		return fmt.Errorf(
			"%w: payload exceeds %d bytes",
			ErrArgumentsTooLarge, maxSQLArgumentsBytes,
		)
	}
	*total += size
	return nil
}

func runtimeArgumentBytes(value any) int {
	switch value := value.(type) {
	case string:
		return len(value)
	case []byte:
		return len(value)
	case query.Number:
		return len(value)
	case vibejson.RawValue:
		return len(value.Bytes())
	case *string:
		if value == nil {
			return 4
		}
		return len(*value)
	case *query.Number:
		if value == nil {
			return 4
		}
		return len(*value)
	case *[]byte:
		if value == nil {
			return 4
		}
		return len(*value)
	case nil:
		return 4
	default:
		return 8
	}
}

// Exec runs one statement without rows. Prepare once and use Prepared.Exec
// in a loop to reuse the compiled statement and argument storage.
func (s *Session) Exec(ctx context.Context, text string, args ...any) (Result, error) {
	if s != nil && (s.state == SessionIdle || s.state == SessionInTransaction) && len(text) <= 2048 && mutationPrefix(text) {
		if err := s.ready(ctx); err != nil {
			return Result{}, s.fail(err)
		}
		if c := s.conn; c.db == nil || c.db.wasmFuncs == nil || c.db.wasmFuncs.Count() == 0 {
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

// Query executes SQL and returns a new cursor. Use QueryInto to reuse the
// cursor as well as the most recent eligible read plan.
func (s *Session) Query(ctx context.Context, text string, args ...any) (*Cursor, error) {
	cur := new(Cursor)
	if err := s.QueryInto(ctx, text, args, cur); err != nil {
		return nil, err
	}
	return cur, nil
}

// QueryInto executes SQL into caller-owned cursor storage. Close dst before
// reuse. A session remembers one short direct SELECT outside transactions.
// Use Prepare when alternating statements or controlling plan lifetime.
func (s *Session) QueryInto(ctx context.Context, text string, args []any, dst *Cursor) error {
	if err := s.ready(ctx); err != nil {
		return s.fail(err)
	}
	p, err := s.readForCall(ctx, text)
	if err != nil {
		return err
	}
	err = p.QueryInto(ctx, args, dst)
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
