package pgwire

import (
	"context"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// SessionIdentity is the authenticated PostgreSQL principal. A backend must
// bind it to its own execution authority; it is not an RF3 service credential.
type SessionIdentity struct {
	User     string
	Database string
}

// Backend opens independent, single-consumer execution sessions. It is borrowed
// by Server, like the embedded Database, and must outlive the server. Opening a
// session happens only after authentication and connection admission succeed.
type Backend interface {
	NewSession(context.Context, SessionIdentity) (BackendSession, error)
}

// NotificationEvent is one committed PostgreSQL NOTIFY / pg_notify() event
// transported across a cluster NotificationBroker.
type NotificationEvent struct {
	// Origin uniquely identifies the Server instance that published the event
	// so it can skip re-delivering events already delivered locally.
	Origin string
	// PID is the PostgreSQL backend process ID of the publishing session.
	PID int32
	// Channel is the normalized PostgreSQL channel identifier.
	Channel string
	// Payload is the optional notification payload (at most MaxNotifyPayloadBytes).
	Payload string
}

// NotificationBroker distributes committed LISTEN/NOTIFY and pg_notify()
// notifications across multiple Server instances (such as gateways in a
// cluster).
//
// When nil on both Options and Backend, Server delivers notifications purely
// within its local notifyHub with zero additional goroutines or overhead.
//
// Implementations must be safe for concurrent use by multiple Server instances
// and sessions. Publish must preserve Origin, PID, Channel, and Payload, and
// must remain bounded so a slow or unreachable peer cannot block a session
// indefinitely.
type NotificationBroker interface {
	Publish(ctx context.Context, event NotificationEvent) error
	Subscribe(handler func(NotificationEvent)) (unsubscribe func())
}

// BackendNotificationBroker is an optional Backend interface that supplies a
// cluster NotificationBroker when Options.NotificationBroker is not explicitly
// set.
type BackendNotificationBroker interface {
	NotificationBroker() NotificationBroker
}

// BackendAutocommitWrites marks an adapter whose mutations are indivisible
// durable requests, not writes staged in BackendSession's read transaction.
// Such writes require a standalone Query or Execute/Sync batch. They cannot
// participate in explicit transactions, and cancellation after success cannot
// undo them. Embedded backends retain their normal transactional behavior.
type BackendAutocommitWrites interface {
	AutocommitWrites() bool
}

func autocommitWrites(s BackendSession) bool {
	b, ok := s.(BackendAutocommitWrites)
	return ok && b.AutocommitWrites()
}

// BackendDirectAutocommit marks a transactional backend that executes
// standalone idle statements (both reads and writes) directly without pgwire
// wrapping them in an implicit Begin/Commit transaction, while still
// supporting explicit BEGIN..COMMIT transactions.
//
// Idle non-returning DML statements remain eligible for pgwire's asynchronous
// direct-write pipeline when the session is idle.
type BackendDirectAutocommit interface {
	DirectAutocommit() bool
}

func directAutocommit(s BackendSession) bool {
	b, ok := s.(BackendDirectAutocommit)
	return ok && b.DirectAutocommit()
}

// BackendCopyRowLimit reports the largest number of rows one COPY FROM can
// carry in a single atomic transaction on this backend, or zero when the
// transaction itself bounds it. COPY FROM is all-or-nothing: a load that would
// pass the limit is rolled back and refused with 54000 before anything is
// written, never committed as a prefix.
type BackendCopyRowLimit interface {
	CopyRowLimit() int
}

func copyRowLimit(s BackendSession) int {
	if b, ok := s.(BackendCopyRowLimit); ok {
		return b.CopyRowLimit()
	}
	return 0
}

// BackendSession is the execution boundary beneath the PostgreSQL protocol.
// Implementations must provide the transaction semantics they report. An
// unsupported transaction mode must be rejected before executing mutations.
// Close releases all statements, cursors, and execution authority it owns.
type BackendSession interface {
	State() sqldriver.SessionState
	MarkFailed()
	SetCancelFlag(*query.CancelFlag) error
	SetResultLimits(int, int64) error
	SetIntermediateLimit(int64) error
	Prepare(context.Context, string) (BackendStatement, error)
	Begin(context.Context, sqldriver.TxOptions) error
	Commit(context.Context) error
	Rollback(context.Context) error
	Savepoint(context.Context, string) error
	ReleaseSavepoint(context.Context, string) error
	RollbackTo(context.Context, string) error
	Tables(context.Context) ([]sqldriver.TableInfo, error)
	Close() error
}

// BackendSessionParameterPreparer is the optional Parse-time parameter type
// channel. PostgreSQL clients may declare OIDs before analysis; backends that
// implement this interface can let supported boolean/string declarations and
// concrete declarations outside that bounded model
// participate in common-type resolution. Backends without it retain the
// post-analysis compatibility check.
type BackendSessionParameterPreparer interface {
	PrepareWithParameterTypes(
		context.Context,
		string,
		[]sqldriver.ParamType,
	) (BackendStatement, error)
}

// ReadPolicy is the consistency contract a session's read-only statements
// carry, selected by the vibedb.read_policy run-time parameter. The zero value
// is ReadPolicyStrong.
type ReadPolicy uint8

const (
	// ReadPolicyStrong serves reads from the leader. Every backend provides it.
	ReadPolicyStrong ReadPolicy = iota
	// ReadPolicyFollower serves linearizable reads from a follower at an
	// applied floor the leader certifies per read.
	ReadPolicyFollower
	// ReadPolicyStale serves bounded-staleness reads from a replica whose
	// closed timestamp has reached now minus the session's
	// vibedb.read_staleness. It is not a snapshot.
	ReadPolicyStale
)

// BackendSessionReadPolicySetter is the optional capability to serve read-only
// statements under a policy other than ReadPolicyStrong. pgwire calls
// SetReadPolicy only when the effective policy changes: with the session's
// vibedb.read_policy outside an explicit transaction block, and with
// ReadPolicyStrong for the duration of one, so an implementation applies the
// policy it was last given to its standalone reads and never to writes or the
// reads a write issues. It must refuse a policy it would ignore or could never
// serve, and must always accept ReadPolicyStrong.
//
// SetReadStaleness carries the session's vibedb.read_staleness whenever it
// changes outside a transaction block, whatever the policy, so the bound is
// validated when it is set rather than when a stale read first needs it. It
// is the bound ReadPolicyStale reads use; a session starts at
// DefaultReadStaleness without a call. It must refuse a bound it could never
// serve, and pgwire reports that refusal as 22023 with the returned text.
//
// A backend without this interface accepts only strong and the default
// staleness: pgwire refuses anything else with 0A000 rather than let a client
// believe its reads moved when they did not.
type BackendSessionReadPolicySetter interface {
	SetReadPolicy(ReadPolicy) error
	SetReadStaleness(time.Duration) error
}

// BackendSessionLockTimeoutSetter is optionally implemented by a BackendSession
// that enforces PostgreSQL's lock_timeout GUC on pessimistic row-lock waits
// (SELECT ... FOR UPDATE/SHARE). A duration <= 0 disables the explicit lock wait
// limit.
type BackendSessionLockTimeoutSetter interface {
	SetLockTimeout(time.Duration) error
}

// BackendSessionTransactionChecker is optionally implemented by a
// BackendSession whose active transaction may expire outside its own
// statements (for example after an idle timeout, settled on its next touch).
// pgwire calls CheckTransaction before executing non-COMMIT/non-ROLLBACK
// statements inside an open transaction block so even wire-handled statements
// such as SELECT 1 or SHOW report expiration promptly.
type BackendSessionTransactionChecker interface {
	CheckTransaction(ctx context.Context) error
}

// BackendSessionTransactionAccessSetter is optionally implemented by a
// BackendSession that can change the open transaction's access mode in place,
// keeping its work: SET TRANSACTION READ ONLY after the block's first query or
// inside a savepoint, and the return to the prior mode when RELEASE or
// ROLLBACK TO ends that savepoint. pgwire asks for read-write only to restore
// a transaction that began read-write. Writes after SetTransactionReadOnly(true)
// must fail with sqldriver.ErrReadOnlyTransaction.
type BackendSessionTransactionAccessSetter interface {
	SetTransactionReadOnly(readOnly bool) error
}

// BackendCatalogEpoch is an optional BackendSession interface reporting a
// non-zero epoch that changes whenever catalog metadata affecting
// RowDescription OIDs, attribute numbers, or column types (tables, columns,
// indexes, views, or materialized views) changes.
//
// Returning 0 disables session-level RowDescription catalog caching and falls
// back to querying Tables/Views on each prepare.
type BackendCatalogEpoch interface {
	CatalogEpoch() uint64
}

// BackendRoleLister is optionally implemented by a BackendSession to expose
// live SQL roles to pg_catalog.pg_roles and psql \du.
type BackendRoleLister interface {
	Roles(context.Context) ([]sqldriver.RoleInfo, error)
}

// BackendActiveRoleProvider is optionally implemented by a BackendSession to
// report the session's current active SQL role (used by current_user and
// direct-pipeline safety).
type BackendActiveRoleProvider interface {
	ActiveRole() string
}

// BackendPrivilegeChecker is optionally implemented by a BackendSession to
// preflight table-level privileges before streaming commands such as COPY.
type BackendPrivilegeChecker interface {
	CheckTablePrivilege(ctx context.Context, table string, priv sqlast.TablePrivilege) error
}

// DefaultReadStaleness is the vibedb.read_staleness a session starts with.
const DefaultReadStaleness = 3 * time.Second

// BackendStatement retains one parsed statement and its parameter/output
// contract. QueryInto borrows caller-owned cursor storage to avoid allocating a
// handle per execution. Rows and cells remain borrowed until that cursor closes.
type BackendStatement interface {
	Kind() sqlast.Kind
	ReturnsRows() bool
	NumParams() int
	ParamKind(int) sqldriver.ParamKind
	ParamPosition(int) int
	Columns() []string
	AppendSchema([]query.OutputColumn) []query.OutputColumn
	Exec(context.Context, []any) (sqldriver.Result, error)
	QueryInto(context.Context, []any, *BackendRows) error
	Close() error
}

// BackendStatementParseReuser is the optional contract for reusing a live
// backend statement when PostgreSQL replaces the unnamed statement with the
// exact same SQL and declared parameter types. Implementations must return
// false when external state that participates in Prepare, such as a catalog
// generation, has changed. Backends that do not implement this interface keep
// the ordinary close-and-prepare behavior.
type BackendStatementParseReuser interface {
	ReusableForParse() bool
}

// BackendReplyWaiter is optionally implemented by a BackendSession whose
// statements can commit a change that must not be reported at once. pgwire
// calls DeferReplies when the session opens, and AwaitReply before it sends
// anything to the client, so statements sent together wait together.
type BackendReplyWaiter interface {
	DeferReplies()
	AwaitReply()
}

// BackendStatementAutocommit identifies operations that establish their
// own read cut or change state outside the transaction overlay. Such an
// operation requires an idle session and its own extended-query batch.
type BackendStatementAutocommit interface {
	RequiresAutocommit() bool
}

// BackendStatementSessionLocal marks a prepared statement that operates on or
// depends on session-scoped state (such as temporary tables) and therefore must
// execute on the owning BackendSession rather than a pooled session or the
// shared catalog-metadata registry.
type BackendStatementSessionLocal interface {
	SessionLocal() bool
}

func isSessionLocalStatement(st BackendStatement) bool {
	sl, ok := st.(BackendStatementSessionLocal)
	return ok && sl.SessionLocal()
}

// BackendSessionTempDiscarder is optionally implemented by a BackendSession
// that maintains session-scoped temporary tables dropped by DISCARD ALL.
type BackendSessionTempDiscarder interface {
	DiscardTemp()
}

// BackendStatementRetainedBytes is the optional ownership contract for a
// prepared backend statement. The returned count covers only storage owned by
// that statement; pgwire still charges its fixed preparation allowance and
// its own parameter metadata separately. Implementations must return false
// when the statement has an ownership graph they cannot account exactly (for
// example, a compiled plan or a lazily growing sidecar). A true result must
// remain an upper bound until Close; pgwire does not poll the value again.
type BackendStatementRetainedBytes interface {
	RetainedBytes() (bytes int, ok bool)
}

// BackendStatementParamTyper is the optional analyzed SQL-input contract of a
// prepared statement. Keeping it separate from BackendStatement preserves
// compatibility for external backends whose schemaless parameters are all
// unspecified, while typed runtimes can let pgwire advertise and decode an
// exact inferred domain.
type BackendStatementParamTyper interface {
	ParamType(int) sqldriver.ParamType
}

// BackendStatementParamTypePositioner optionally reports the authored byte
// position at which one occurrence acquired its analyzed SQL type. It is used
// only on Parse-time errors, never on execution's hot path.
type BackendStatementParamTypePositioner interface {
	ParamTypePosition(int) int
}

// BackendStatementParamTypeTargetDefaulter distinguishes PostgreSQL's final
// unresolved SELECT-target coercion from a contextual type constraint. Numbered
// parameters can map several authored occurrences onto one wire parameter; a
// contextual occurrence must be considered before this last-resort text
// default, regardless of source order.
type BackendStatementParamTypeTargetDefaulter interface {
	ParamTypeTargetDefault(int) bool
}

// BatchStream delivers borrowed result pages synchronously. NextBatch
// invalidates the previous page. The caller must Close even on early exit.
type BatchStream interface {
	NextBatch() (query.Cursor, bool, error)
	Close() error
}

// BackendRows owns one live result. Embedded sessions retain their inline
// runtime cursor; distributed sessions install a materialized query cursor and
// a release callback. Neither path adds interface dispatch or allocation per
// row. A value must not be copied while open.
// ColwireBatchStream delivers decoded colwire batches directly to pgwire's
// direct DataRow encoder without materializing query.Cell slices. The returned
// decoder remains valid until the next call or Close.
type ColwireBatchStream interface {
	NextColwireBatch() (dec *colwire.Decoder, ok bool, err error)
	Close() error
}

// cwptSentinelDecoder marks rowEncoder.cwDec non-nil when encoding directly
// from a CWPT passthrough frame via ColwireDataRowWriter.cwpt. It is never
// dereferenced while ColwireDataRowWriter.cwptActive is true.
var cwptSentinelDecoder = new(colwire.Decoder)

type BackendRows struct {
	allowStream  bool
	wireDirect   bool
	stream       BatchStream
	streamErr    error
	local        sqldriver.Cursor
	materialized query.Cursor
	release      func() error
	cwActive     bool
	cwBatch      *colwire.Decoder
	cwStream     ColwireBatchStream
	cwPos        int
	cwDone       bool
	cwptActive   bool
	cwptRest     []byte
	cwptDec      colwire.PassthroughDecoder
	cwptLoaded   bool
	cwptPlanned  bool
	cwptPos      int
	csbaFrame    bool
	csbaRows     int
	open         bool
	remote       bool
}

// CheckDestination lets a backend reject an invalid cursor before a statement
// with side effects can commit.
func (rows *BackendRows) CheckDestination() error {
	if rows == nil {
		return errors.New("pgwire: nil result destination")
	}
	if rows.open {
		return sqldriver.ErrCursorOpen
	}
	return nil
}

// SetMaterialized transfers a result's lifetime into this previously closed
// destination. release is invoked at most once, including protocol-error and
// disconnect cleanup. Snapshot borrows that same lifetime for row preflight.
func (rows *BackendRows) SetMaterialized(cursor query.Cursor, release func() error) error {
	if err := rows.CheckDestination(); err != nil {
		return err
	}
	rows.materialized, rows.release = cursor, release
	rows.open, rows.remote = true, true
	return nil
}

// AllowStreaming opts into a forward-only result. A streaming Snapshot
// covers only the current page. Close reports deferred scan errors.
func (rows *BackendRows) AllowStreaming(allow bool) { rows.allowStream = allow }
func (rows *BackendRows) StreamingAllowed() bool {
	return rows != nil && rows.allowStream && !rows.open
}

// AllowWireDirect opts into direct colwire/CWPT wire frames consumed via
// nextRun. Callers that iterate via Next, Cell, or Snapshot leave this false.
func (rows *BackendRows) AllowWireDirect(allow bool) { rows.wireDirect = allow }
func (rows *BackendRows) WireDirectAllowed() bool {
	return rows != nil && rows.wireDirect && !rows.open
}

func (rows *BackendRows) SetStream(stream BatchStream) error {
	if !rows.StreamingAllowed() || stream == nil {
		return errors.New("pgwire: streaming destination unavailable")
	}
	rows.stream = stream
	rows.open, rows.remote = true, true
	return nil
}

// SetColwireBatch transfers one decoded colwire batch directly into pgwire's
// zero-alloc DataRow encoder without building intermediate query.Cell slices.
func (rows *BackendRows) SetColwireBatch(dec *colwire.Decoder, release func() error) error {
	if err := rows.CheckDestination(); err != nil {
		return err
	}
	if dec == nil {
		return errors.New("pgwire: nil colwire batch")
	}
	rows.cwActive = true
	rows.cwBatch = dec
	rows.cwStream = nil
	rows.cwPos = 0
	rows.cwDone = false
	rows.release = release
	rows.open, rows.remote = true, true
	return nil
}

// SetColwireStream attaches a forward-only stream of decoded colwire batches
// encoded directly into PGWire DataRow frames without query.Cell materialization.
func (rows *BackendRows) SetColwireStream(stream ColwireBatchStream) error {
	if !rows.StreamingAllowed() || stream == nil {
		return errors.New("pgwire: streaming destination unavailable")
	}
	rows.cwActive = true
	rows.cwBatch = nil
	rows.cwStream = stream
	rows.cwPos = 0
	rows.cwDone = false
	rows.open, rows.remote = true, true
	return nil
}

// SetCWPTStream transfers one or more consecutive CWPT passthrough frames
// directly into pgwire's zero-alloc CWPTDataRowWriter without building
// colwire.Decoder vectors or query.Cell slices.
func (rows *BackendRows) SetCWPTStream(data []byte, release func() error) error {
	if err := rows.CheckDestination(); err != nil {
		return err
	}
	if len(data) == 0 || (!colwire.IsPassthrough(data) && !IsCSBA(data)) {
		return errors.New("pgwire: invalid CWPT stream")
	}
	rows.cwptActive = true
	rows.cwptRest = data
	rows.cwptLoaded = false
	rows.cwptPlanned = false
	rows.cwptPos = 0
	rows.csbaFrame = false
	rows.csbaRows = 0
	rows.release = release
	rows.open, rows.remote = true, true
	return nil
}

// nextRun advances over up to limit consecutive rows, loads them into e and
// returns their number, zero at the end.
func (rows *BackendRows) nextRun(limit int, e *rowEncoder) (int, error) {
	if rows == nil || !rows.open {
		return 0, nil
	}
	if rows.cwptActive {
		for {
			curRows := rows.cwptDec.Rows()
			if rows.csbaFrame {
				curRows = rows.csbaRows
			}
			if !rows.cwptLoaded || rows.cwptPos >= curRows {
				if len(rows.cwptRest) == 0 {
					e.last = true
					return 0, nil
				}
				if IsCSBA(rows.cwptRest) {
					if e.cw == nil {
						e.cw = new(ColwireDataRowWriter)
					}
					rest, n, err := e.cw.cwpt.beginCSBA(rows.cwptRest, e.schema, e.formats)
					if err != nil {
						return 0, err
					}
					e.cw.fallback = false
					e.cw.cwptActive = true
					e.cwDec = cwptSentinelDecoder
					rows.cwptRest = rest
					rows.cwptLoaded = true
					rows.cwptPlanned = true
					rows.csbaFrame = true
					rows.csbaRows = n
					rows.cwptPos = 0
					curRows = n
				} else {
					rest, err := rows.cwptDec.Decode(rows.cwptRest)
					if err != nil {
						return 0, err
					}
					rows.cwptRest = rest
					rows.cwptLoaded = true
					rows.cwptPlanned = false
					rows.csbaFrame = false
					rows.csbaRows = 0
					rows.cwptPos = 0
					curRows = rows.cwptDec.Rows()
				}
			}
			if curRows == 0 {
				rows.cwptLoaded = false
				continue
			}
			if !rows.cwptPlanned {
				if e.cw == nil {
					e.cw = new(ColwireDataRowWriter)
				}
				if err := e.cw.beginCWPTBatch(&rows.cwptDec, e.schema, e.formats); err != nil {
					return 0, err
				}
				e.cwDec = cwptSentinelDecoder
				rows.cwptPlanned = true
			}
			avail := min(limit, curRows-rows.cwptPos)
			e.cwFrom = rows.cwptPos
			rows.cwptPos += avail
			if rows.cwptPos >= curRows && len(rows.cwptRest) == 0 {
				e.last = true
			}
			return avail, nil
		}
	}
	if rows.cwActive {
		for {
			if rows.cwBatch == nil || rows.cwPos >= rows.cwBatch.Rows() {
				if rows.cwStream == nil {
					e.last = true
					return 0, nil
				}
				if rows.cwDone {
					e.last = true
					return 0, nil
				}
				dec, ok, err := rows.cwStream.NextColwireBatch()
				if err != nil {
					return 0, err
				}
				if !ok || dec == nil {
					rows.cwDone = true
					e.last = true
					return 0, nil
				}
				rows.cwBatch = dec
				rows.cwPos = 0
				e.cwDec = nil
			}
			if rows.cwBatch.Rows() == 0 {
				rows.cwPos = 0
				if rows.cwStream == nil {
					e.last = true
					return 0, nil
				}
				rows.cwBatch = nil
				continue
			}
			if e.cwDec != rows.cwBatch {
				if err := e.beginColwire(rows.cwBatch, rows.cwPos); err != nil {
					return 0, err
				}
			}
			avail := min(limit, rows.cwBatch.Rows()-rows.cwPos)
			e.cwFrom = rows.cwPos
			rows.cwPos += avail
			if rows.cwPos >= rows.cwBatch.Rows() && rows.cwStream == nil {
				e.last = true
			}
			return avail, nil
		}
	}
	if !rows.remote {
		cursor := rows.local.Runs()
		n, err := cursor.NextRun(limit, nil)
		if n == 0 || err != nil {
			return 0, err
		}
		e.last = cursor.Exhausted()
		return n, e.load(cursor, n)
	}
	for {
		n, err := rows.materialized.NextRun(limit, nil)
		if err != nil {
			return 0, err
		}
		if n != 0 {
			return n, e.load(&rows.materialized, n)
		}
		if rows.stream == nil || rows.streamErr != nil {
			return 0, nil
		}
		var ok bool
		rows.materialized, ok, rows.streamErr = rows.stream.NextBatch()
		if !ok || rows.streamErr != nil {
			return 0, nil
		}
	}
}

func (rows *BackendRows) Next() bool {
	if rows == nil || !rows.open {
		return false
	}
	if rows.remote {
		for !rows.materialized.Next() {
			if rows.stream == nil || rows.streamErr != nil {
				return false
			}
			var ok bool
			rows.materialized, ok, rows.streamErr = rows.stream.NextBatch()
			if !ok || rows.streamErr != nil {
				return false
			}
		}
		return true
	}
	return rows.local.Next()
}

func (rows *BackendRows) Cell(column int) query.Cell {
	if rows == nil || !rows.open {
		return query.Cell{}
	}
	if rows.remote {
		return rows.materialized.Cell(column)
	}
	return rows.local.Cell(column)
}

func (rows *BackendRows) Snapshot() query.Cursor {
	if rows == nil || !rows.open {
		return query.Cursor{}
	}
	if rows.remote {
		return rows.materialized
	}
	return rows.local.Snapshot()
}

func (rows *BackendRows) Close() error {
	if rows == nil || !rows.open {
		return nil
	}
	rows.open = false
	if !rows.remote {
		return rows.local.Close()
	}
	if rows.cwptActive {
		rows.cwptActive = false
		rows.cwptRest = nil
		rows.cwptLoaded = false
		rows.cwptPlanned = false
		rows.cwptPos = 0
		rows.csbaFrame = false
		rows.csbaRows = 0
		rows.cwptDec.Release()
		release := rows.release
		rows.release = nil
		if release != nil {
			return release()
		}
		return nil
	}
	if rows.cwActive {
		rows.cwActive = false
		rows.cwBatch = nil
		rows.cwPos = 0
		rows.cwDone = false
		if rows.cwStream != nil {
			st := rows.cwStream
			rows.cwStream = nil
			return st.Close()
		}
		release := rows.release
		rows.release = nil
		if release != nil {
			return release()
		}
		return nil
	}
	if rows.stream != nil {
		st, err := rows.stream, rows.streamErr
		rows.stream, rows.streamErr, rows.materialized = nil, nil, query.Cursor{}
		if closeErr := st.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		return err
	}
	release := rows.release
	rows.release, rows.materialized = nil, query.Cursor{}
	if release != nil {
		return release()
	}
	return nil
}

// NewSessionBackend serves each connection from a session that newSession
// opens, so an engine without a [sqldriver.Database] (an isolated memory
// session, for instance) speaks the same protocol path as an embedded file
// database. newSession owns the session's catalog; the returned session is
// closed with the connection.
func NewSessionBackend(newSession func(context.Context, SessionIdentity) (*sqldriver.Session, error)) Backend {
	if newSession == nil {
		return nil
	}
	return sessionFactoryBackend(newSession)
}

type sessionFactoryBackend func(context.Context, SessionIdentity) (*sqldriver.Session, error)

func (backend sessionFactoryBackend) NewSession(ctx context.Context, identity SessionIdentity) (BackendSession, error) {
	session, err := backend(ctx, identity)
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, errors.New("pgwire: session factory returned a nil session")
	}
	session.BindJobOwner(identity.User)
	return &embeddedSession{session}, nil
}

type embeddedBackend struct {
	database *sqldriver.Database
	graph    func(SessionIdentity) query.GraphReader
}

func (backend embeddedBackend) NewSession(ctx context.Context, identity SessionIdentity) (BackendSession, error) {
	session, err := backend.database.NewSession(ctx)
	if err != nil {
		return nil, err
	}
	if backend.graph != nil {
		if err := session.BindGraph(backend.graph(identity)); err != nil {
			session.Close()
			return nil, err
		}
	}
	session.BindJobOwner(identity.User)
	return &embeddedSession{session}, nil
}

type embeddedSession struct{ *sqldriver.Session }

func (session *embeddedSession) DiscardTemp() {
	session.Session.DiscardTemp()
}

func (session *embeddedSession) Prepare(ctx context.Context, sql string) (BackendStatement, error) {
	statement, err := session.Session.Prepare(ctx, sql)
	if err != nil {
		return nil, err
	}
	return &embeddedStatement{statement}, nil
}

func (session *embeddedSession) PrepareWithParameterTypes(
	ctx context.Context,
	sql string,
	parameterTypes []sqldriver.ParamType,
) (BackendStatement, error) {
	statement, err := session.Session.PrepareWithParameterTypes(
		ctx, sql, parameterTypes,
	)
	if err != nil {
		return nil, err
	}
	return &embeddedStatement{statement}, nil
}

// BackendDirectPGv3Writer is an optional interface implemented by
// BackendStatement values whose eligible columnar plans (such as VRS1) can
// emit standard PostgreSQL v3 DataRow ('D') frames straight into a
// caller-owned wire buffer, bypassing query.Cell materialization and cursor
// iteration entirely.
type BackendDirectPGv3Writer interface {
	WriteDirectPGv3(
		ctx context.Context,
		dst []byte,
		colOIDs []int32,
		formats []int16,
		args []any,
		flush func([]byte) error,
	) (written []byte, rows int64, handled bool, err error)
}

// BackendDirectPGv3Int64Writer is implemented by BackendStatement values that
// support zero-argument-slice fused Bind+Execute(0)+Sync execution directly
// from stack-parsed int64 parameters.
type BackendDirectPGv3Int64Writer interface {
	WriteDirectPGv3Int64(
		ctx context.Context,
		dst []byte,
		colOIDs []int32,
		formats []int16,
		params [2]int64,
		paramCount int,
		flush func([]byte) error,
	) (written []byte, rows int64, handled bool, err error)
}

// BackendDirectPGv3ExecInt64 is implemented by BackendStatement values that
// support zero-argument-slice fused Bind+Execute(0)+Sync execution of
// non-returning DML statements (such as single-PK UPDATE or DELETE) directly
// from stack-parsed int64 parameters.
type BackendDirectPGv3ExecInt64 interface {
	ExecDirectPGv3Int64(
		ctx context.Context,
		params [2]int64,
		paramCount int,
	) (affected int64, handled bool, err error)
}

// BackendDirectPGv3ExecInt64Batch is implemented by BackendStatement values
// that execute K eligible non-returning DML statements of the same prepared
// statement in one durable write wave and one DataSync, storing exact per-op
// affected row counts into outAffected[:len(params)].
type BackendDirectPGv3ExecInt64Batch interface {
	ExecDirectPGv3Int64Batch(
		ctx context.Context,
		params [][2]int64,
		paramCount int,
		outAffected []int64,
	) (handled bool, err error)
}

// BackendDirectPGv3InsertBatch is implemented by BackendStatement values that
// execute K eligible single-row prepared INSERTs in one durable write wave and
// one DataSync, storing 1 into outAffected[i] for each inserted row.
type BackendDirectPGv3InsertBatch interface {
	ExecDirectPGv3InsertBatch(
		ctx context.Context,
		rows []sqldriver.DirectInsertRow,
		paramCount int,
		outAffected []int64,
	) (handled bool, err error)
}

type embeddedStatement struct{ *sqldriver.Prepared }

func (statement *embeddedStatement) SessionLocal() bool {
	return statement.Prepared.SessionLocal()
}

func (statement *embeddedStatement) QueryInto(ctx context.Context, args []any, rows *BackendRows) error {
	if rows == nil {
		return errors.New("pgwire: nil result destination")
	}
	if rows.open {
		return sqldriver.ErrCursorOpen
	}
	if err := statement.Prepared.QueryInto(ctx, args, &rows.local); err != nil {
		return err
	}
	rows.open, rows.remote = true, false
	return nil
}
