package pgwire

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// One connection: startup, the message loop, and the simple query protocol.
//
// # Lifecycle
//
// A session is created, negotiates, runs a message loop until the client sends
// Terminate or the connection fails, and then releases everything it owns. The
// release is unconditional and runs on every exit path so prepared runtimes,
// cursors, and the underlying SQL session cannot outlive the connection.
//
// A client that vanishes mid-message produces a read error from io.ReadFull —
// io.ErrUnexpectedEOF for a partial message, io.EOF for a clean disconnect —
// and both take the same exit. There is no attempt to write an error to a
// connection that just failed to be read.

// A session is one client connection.
type session struct {
	server *Server
	conn   net.Conn
	// baseContext carries the immutable accepted-socket token and its dynamic
	// continuation provider. It is captured after pgwire admission and reused
	// for every backend operation, including an idle session's next query.
	baseContext context.Context
	// clockCtx is baseContext with the current statement's SQL clock
	// (sql_clock.go); baseContext points at it once the session is built.
	clockCtx query.ClockContext
	clock    sessionClock
	r        *reader
	w        *writer

	// pid and secret are the backend key a cancel request names this session
	// by. See session.cancel.
	pid    int32
	secret int32

	user     string
	database string
	// params are the run-time settings in effect. It is keyed by the canonical
	// parameter spelling, never by whatever case the client used.
	params map[string]string
	// resetValues holds, per parameter, the value RESET restores when it is
	// not the built-in one: from the startup packet or a catalog default.
	// paramSources records each such value's source. Both stay nil for a
	// session with neither.
	resetValues map[string]string
	// roleAdmitted marks a session counted against its role's CONNECTION
	// LIMIT. It is written and read under the server's registry lock.
	roleAdmitted bool
	paramSources map[string]settings.Source

	// sql is the shared typed SQL runtime used by both database/sql and this
	// protocol adapter.
	sql         BackendSession
	queryCancel query.CancelFlag
	// cancelCheck is the session-bound method value passed through protocol-side
	// scanners and the SQL runtime. Binding it once avoids rebuilding an escaping
	// closure for every Parse or Query; a nil callback remains the standalone
	// command helpers' no-check hot path.
	cancelCheck func() error
	// cancelMu makes the active-command boundary atomic with delivery of an
	// out-of-band CancelRequest. Without it, a request received while this
	// backend was idle could leave queryCancel armed and cancel the next
	// statement instead. The mutex is touched once at command entry/exit and
	// once per CancelRequest, never at an executor checkpoint or row.
	cancelMu          sync.Mutex
	cancelActive      bool
	cancelShutdown    bool
	cancelBackend     func()
	directCancel      context.CancelFunc
	directCtx         context.Context
	statementTimeout  time.Duration
	lockTimeout       time.Duration
	statementDeadline time.Time
	statementTimer    *time.Timer
	statementTimerFn  func()
	statementTimedOut bool
	// transactionTimeout caches transaction_timeout. txDeadline is when the
	// current transaction, explicit or implicit, must end; zero outside a
	// transaction or with no timeout. timerIsTx marks the armed statement
	// timer as the transaction deadline, and txTimedOut records that it fired.
	// txTimedOut is guarded by cancelMu and survives endCancelable: the
	// message loop turns it into the FATAL.
	transactionTimeout time.Duration
	// txWriteKeys and txWriteBytes cache the per-transaction write limits
	// handed to the backend.
	txWriteKeys  int64
	txWriteBytes int64
	// rate is the role's shared bucket pair while either rate limit is set,
	// and nil otherwise; see rate_limit.go.
	// tempFileLimit caches temp_file_limit in bytes, -1 for unlimited.
	tempFileLimit int64
	// resultRows and resultBytes cache vibedb.max_result_rows and
	// vibedb.max_result_bytes, 0 for unlimited.
	resultRows, resultBytes int64
	rate                    *roleRate
	stmtRate                int64
	byteRate                int64
	rateMark                int64
	txDeadline              time.Time
	timerIsTx               bool
	txTimedOut              bool
	txTimeoutReported       bool
	// Activity telemetry read concurrently by pg_stat_activity under cancelMu.
	startedAt       time.Time
	clientAddr      string
	activityAppName string
	activityState   string
	activityQuery   string

	// idleSessionTimeout and idleInTxTimeout cache idle_session_timeout and
	// idle_in_transaction_session_timeout so the message loop never parses a
	// setting per message.
	idleSessionTimeout time.Duration
	idleInTxTimeout    time.Duration

	// implicitExtended records the transaction opened for an extended-query
	// batch. An explicit BEGIN leaves it false and therefore survives Sync.
	implicitExtended bool
	// DDL and statements that require autocommit must execute alone
	// between Sync points.
	extendedStandalone bool
	extendedSQL        bool
	// Session parameter changes are not transactionally undoable yet. They
	// therefore require their own Sync-delimited batch instead of pretending
	// to roll back with a later stored-row error.
	extendedSessionChange bool

	statements map[string]*prepared
	portals    map[string]*portal
	// Simple queries execute synchronously and never suspend a portal.
	// Allocate scratch only on first use and release all references after
	// each statement, including failures.
	simplePortal *portal
	// sparePortal caches one closed extended-protocol portal across Sync and
	// Close('P') so steady-state Bind/Execute/Sync loops avoid reallocating the
	// portal struct and its argument stores.
	sparePortal *portal

	// simpleCache reuses lowered preparations across identical simple-query
	// texts; see simple_cache.go. It shares the prepared-input byte budget
	// with the named tables and dies with the session.
	simpleCache map[string]*prepared
	simpleOrder []string
	// statementBytes and portalBytes account input retained by the two object
	// tables. statementBytes includes statement/query names, parameter OIDs,
	// numbered-parameter metadata, and a conservative parser/AST/lowered-plan
	// shape charge, not merely SQL text. Per-message bounds alone are not
	// enough: one session may hold many named statements and portals
	// concurrently.
	statementBytes int
	// statementBindBytes accounts the high-water literal storage prepared
	// statement compilers may retain after binding. It is separate from portal
	// bytes because closing a portal does not release its statement's compiler
	// arenas.
	statementBindBytes int
	portalBytes        int
	// catalogOIDs are session-local continuation tokens for psql's multi-query
	// \d exchange. They are assigned monotonically and never reused, so a table
	// created between name resolution and detail lookup cannot retarget an oid.
	catalogOIDs          []catalogOIDEntry
	nextCatalogOID       uint32
	transactionIsolation sqldriver.IsolationLevel
	// transactionReadOnly is the access mode the open block began with, and
	// transactionUsed records that the block has run a statement. SET
	// TRANSACTION may change the block's modes only while it is unused.
	transactionReadOnly bool
	transactionUsed     bool
	// transactionUncommitted labels the open block's READ COMMITTED run as
	// READ UNCOMMITTED, and transactionDeferrable is its [NOT] DEFERRABLE
	// mode. Both are what SHOW reports; neither changes execution.
	transactionUncommitted bool
	transactionDeferrable  bool
	txSavedParams          map[string]string
	txLocalParams          map[string]string
	// txParamUndo journals every parameter change of the open block, oldest
	// first, so ROLLBACK TO can revert the changes made after its savepoint
	// (each savepoint records the journal length it was created at).
	txParamUndo []txParamUndo
	// readPolicy is the session's vibedb.read_policy; appliedReadPolicy is
	// the policy the backend last accepted. They differ only inside an
	// explicit transaction block, whose reads run strong whatever the session
	// value says.
	readPolicy        ReadPolicy
	appliedReadPolicy ReadPolicy
	// readStaleness is the session's vibedb.read_staleness and
	// appliedReadStaleness the bound the backend last accepted. Unlike the
	// policy it is not withdrawn for a transaction block: the strong policy
	// that block runs under ignores it, so the two never differ once a SET
	// returns.
	readStaleness        time.Duration
	appliedReadStaleness time.Duration
	// typedResults controls whether plain column projections on declared tables
	// emit native PostgreSQL column OIDs (text, int8, float8, bool) instead of
	// json (OID 114). Controlled by SET vibedb.typed_results = on|off.
	typedResults bool
	// connMemShare/connMemReserved track enforced reservations against
	// nodemem.ShareConnections for this session's baseline and retained
	// prepared-statement/portal buffers.
	connMemShare    *nodemem.Share
	connMemReserved int64

	// copyChunkRows > 0 commits autocommit COPY FROM in streaming chunks of
	// at most copyChunkRows rows. Controlled by SET vibedb.copy_chunk_rows = N.
	copyChunkRows int

	// msg is the decoded frontend message, reused so a session that serves a
	// million messages allocates one set of parameter slices.
	msg frontendMessage
	// rows is the per-row encoding scratch, retained for the same reason.
	rows rowEncoder
	// cells is scratch for collecting one row out of a cursor.
	// rowDescParser is lazily allocated and reused across statement prepares
	// to resolve RowDescription table OIDs, attribute numbers, and optional
	// native typed result OIDs without reallocating parser arenas per prepare.
	rowDescParser *sqlast.Parser
	// rowDescCat caches precomputed RowDescription table/view OIDs and O(1)
	// column attribute maps pinned to rowDescEpoch when the backend implements
	// BackendCatalogEpoch.
	rowDescCat   *rowDescCatalog
	rowDescEpoch uint64

	// failed marks the extended-protocol error state: after an error, every
	// message up to the next Sync is discarded. Losing this would let a client
	// that sent Parse/Bind/Execute/Sync as one batch have the Execute run
	// against a Bind that had already failed.
	failed bool
	// terminated marks a clean client Terminate, which is not an error.
	terminated bool

	// directPool lends independent backend sessions to pipelined single-shard
	// autocommit writes (see executeRuntimeExecAsync). Each borrowed session is
	// unrelated to s.sql, so several such writes can have their durable commit
	// in flight at once on one connection instead of serializing one at a time
	// behind the read loop. directCreated bounds total pool membership;
	// directPending is the ordered, not-yet-answered queue for this connection.
	directPool    chan *directPooledSession
	directCreated int
	directPending []pendingDirectExec
	activeRoleSet bool
	// replyWaiter delays what the client sees until a committed change is in
	// force everywhere. Nil for backends without such changes.
	replyWaiter BackendReplyWaiter

	// Asynchronous LISTEN / NOTIFY state. notifyMu protects notifyQueue,
	// notifyDropped, notifyWaiting, notifyWoken, and notifyClosed.
	notifyMu           sync.Mutex
	notifyPending      atomic.Bool
	notifyQueue        []notification
	notifyDrain        []notification
	notifyDropped      uint64
	notifyWaiting      bool
	notifyWoken        bool
	notifyClosed       bool
	notifyListenCount  int
	txPendingNotifies  []queuedNotify
	txPendingListens   []txListenOp
	txNotifySavepoints []txNotifySavepoint
}

// directPipelineDepth bounds concurrent in-flight direct writes per
// connection. It matches gatewayruntime's postgresDirectPool lane count so
// this pipeline can never present more concurrent direct writes than the
// backend already provisions capacity for.
const directPipelineDepth = 16

// pendingDirectExec is one deferred single-shard autocommit write: submitted
// without blocking the read loop, and answered in submission order once its
// durable commit resolves.
// pendingDirectKind distinguishes the queue items directPending can hold.
// The three handshake kinds carry no data and are never waited on — they
// exist so a deferred statement's ParseComplete/BindComplete/NoData are
// answered in the same submission-ordered queue as its eventual
// CommandComplete, instead of being written immediately and landing ahead of
// an earlier statement's still-pending result.
type pendingDirectKind uint8

const (
	pendingDirectParseComplete pendingDirectKind = iota
	pendingDirectBindComplete
	pendingDirectNoData
	pendingDirectExecResult
	// pendingDirectReadyForQuery is a Sync's own ReadyForQuery, queued
	// instead of written immediately when finishExtendedBatch finds more
	// already buffered to read — see its comment for why.
	pendingDirectReadyForQuery
)

// directPreparedCacheMaxEntries bounds the per-pooled-session prepared
// statement cache for pipelined async DML writes.
const directPreparedCacheMaxEntries = 32

// directPooledSession pairs one borrowed BackendSession with a small FIFO
// cache of prepared statements validated by BackendStatementParseReuser
// (layoutEpoch). Each pooled session is owned by at most one goroutine at a
// time, so its cache needs no lock.
type directExecWork struct {
	ctx      context.Context
	clock    query.Clock
	timeout  time.Duration
	text     string
	rawSQL   string
	kind     sqlast.Kind
	args     []any
	srv      *Server
	dbName   string
	userName string
}

type directPooledSession struct {
	sess  BackendSession
	cache map[string]BackendStatement
	order []string

	// Long-lived worker state for pipelined autocommit writes. At most one
	// job is in flight per pooled session at any time (guarded by directPool).
	workCh        chan directExecWork
	doneCh        chan struct{}
	workerDone    chan struct{}
	detachedArgs  []any
	detachedSlots []boundValueSlot
	detachedBuf   []byte
	clockCtx      query.ClockContext
	resKind       sqlast.Kind
	resRows       int64
	resErr        error
}

func (p *directPooledSession) startWorker() {
	if p.workCh != nil {
		return
	}
	p.workCh = make(chan directExecWork, 1)
	p.doneCh = make(chan struct{}, 1)
	p.workerDone = make(chan struct{})
	go p.workerLoop()
}

func (p *directPooledSession) workerLoop() {
	defer close(p.workerDone)
	const maxSerializationRetries = 8
	for job := range p.workCh {
		execStart := time.Now()
		p.resKind = 0
		p.resRows = 0
		p.resErr = nil
		var execCtx context.Context = &p.clockCtx
		p.clockCtx.Context, p.clockCtx.Clock = job.ctx, job.clock
		if job.ctx == nil {
			p.clockCtx.Context = context.Background()
		}
		var cancelTimeout context.CancelFunc
		if job.timeout > 0 {
			execCtx, cancelTimeout = context.WithTimeout(execCtx, job.timeout)
		}
		for attempt := 0; ; attempt++ {
			if err := execCtx.Err(); err != nil {
				p.resErr = err
				break
			}
			var (
				prepared BackendStatement
				cached   bool
				prepErr  error
			)
			if attempt == 0 {
				prepared, cached, prepErr = p.getOrPrepare(execCtx, job.text)
			} else {
				p.evict(job.text)
				prepared, prepErr = p.sess.Prepare(execCtx, job.text)
			}
			if prepErr != nil {
				p.resErr = prepErr
				break
			}
			result, execErr := prepared.Exec(execCtx, job.args)
			if execErr == nil {
				if !cached {
					if reuser, ok := prepared.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
						p.store(job.text, prepared)
					} else {
						_ = prepared.Close()
					}
				}
				job.srv.recordStatementStat(job.dbName, job.userName, job.rawSQL, time.Since(execStart), result.RowsAffected)
				p.resKind = job.kind
				p.resRows = result.RowsAffected
				break
			}
			if cached {
				p.evict(job.text)
			} else {
				_ = prepared.Close()
			}
			if execCtx.Err() != nil {
				p.resErr = execCtx.Err()
				break
			}
			if pg, ok := classifiedProtocolError(asPGErrorIn(execErr, job.text)); ok &&
				pg.code == sqlstateSerializationFailure && attempt < maxSerializationRetries {
				continue
			}
			p.resErr = execErr
			break
		}
		if cancelTimeout != nil {
			cancelTimeout()
		}
		p.doneCh <- struct{}{}
	}
}

func (p *directPooledSession) getOrPrepare(ctx context.Context, text string) (st BackendStatement, cached bool, err error) {
	if p.cache != nil {
		if existing, ok := p.cache[text]; ok {
			if reuser, ok := existing.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
				return existing, true, nil
			}
			p.evict(text)
		}
	}
	st, err = p.sess.Prepare(ctx, text)
	if err != nil {
		return nil, false, err
	}
	if reuser, ok := st.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
		p.store(text, st)
		return st, true, nil
	}
	return st, false, nil
}

func (p *directPooledSession) store(text string, st BackendStatement) {
	if p.cache == nil {
		p.cache = make(map[string]BackendStatement, 8)
	}
	if _, exists := p.cache[text]; exists {
		p.evict(text)
	}
	for len(p.order) >= directPreparedCacheMaxEntries && len(p.order) > 0 {
		victim := p.order[0]
		copy(p.order, p.order[1:])
		p.order[len(p.order)-1] = ""
		p.order = p.order[:len(p.order)-1]
		if old, ok := p.cache[victim]; ok {
			_ = old.Close()
			delete(p.cache, victim)
		}
	}
	p.cache[text] = st
	p.order = append(p.order, text)
}

func (p *directPooledSession) evict(text string) {
	if p.cache == nil {
		return
	}
	if old, ok := p.cache[text]; ok {
		_ = old.Close()
		delete(p.cache, text)
		for i, k := range p.order {
			if k == text {
				copy(p.order[i:], p.order[i+1:])
				p.order[len(p.order)-1] = ""
				p.order = p.order[:len(p.order)-1]
				break
			}
		}
	}
}

func (p *directPooledSession) clearCache() {
	if p == nil {
		return
	}
	for k, st := range p.cache {
		_ = st.Close()
		delete(p.cache, k)
	}
	clear(p.order)
	p.order = p.order[:0]
}

func (p *directPooledSession) close() error {
	if p == nil {
		return nil
	}
	if p.workCh != nil {
		close(p.workCh)
		<-p.workerDone
		p.workCh = nil
		p.doneCh = nil
		p.workerDone = nil
	}
	p.clearCache()
	p.cache = nil
	p.order = nil
	p.detachedArgs = nil
	p.detachedSlots = nil
	p.detachedBuf = nil
	if p.sess != nil {
		return p.sess.Close()
	}
	return nil
}

// pendingDirectExec is one queued, not-yet-written response for a
// direct-pipeline-deferred statement, answered in submission order by
// drainDirectPending.
type pendingDirectExec struct {
	kind pendingDirectKind
	// pooled and text apply only to pendingDirectExecResult.
	pooled *directPooledSession
	text   string
	// conflict metadata prevents out-of-order execution of dependent writes
	// across pooled backend sessions while preserving parallelism for
	// provably disjoint single-key operations.
	conflictTable  string
	conflictKind   sqlast.Kind
	conflictKeyCol string
	conflictKey    directPipelineKey
	conflictHasKey bool
	// txStatus applies only to pendingDirectReadyForQuery.
	txStatus byte
}

const (
	directPipelineKeyKindNone uint8 = iota
	directPipelineKeyKindNull
	directPipelineKeyKindBool
	directPipelineKeyKindInt64
	directPipelineKeyKindUint64
	directPipelineKeyKindFloat64
	directPipelineKeyKindNumber
	directPipelineKeyKindString
	directPipelineKeyKindBytes
)

// directPipelineKey is a comparable, allocation-free key value extracted from
// a pipelined write's literal or bound parameter. Any string/bytes field views
// an owned immutable buffer (lowered SQL for literals, or pooled.detachedBuf
// for in-flight parameterized writes) and never allocates.
type directPipelineKey struct {
	kind uint8
	i64  int64
	u64  uint64
	str  string
}

type directPipelineKeySource uint8

const (
	directPipelineKeyUnknown directPipelineKeySource = iota
	directPipelineKeyParam
	directPipelineKeyLiteral
)

type directPipelineSpec struct {
	table      string
	kind       sqlast.Kind
	keyCol     string
	keySource  directPipelineKeySource
	keyParam   int
	keyLiteral directPipelineKey
}

// A prepared is one prepared statement.
//
// It is a small discriminated union rather than an interface: a shared-runtime
// SQL statement, a fixed protocol result, a session parameter command, or
// transaction control. All variants have explicit ownership in release.
type prepared struct {
	// showTransaction names a SHOW answered at execution: transaction_isolation,
	// transaction_read_only, transaction_deferrable, or a custom placeholder.
	showTransaction string
	name            string
	sql             string
	// lowered is sql after numbered-parameter and schema-qualification
	// rewriting — the exact text this statement's runtime was compiled
	// against. Empty unless kind reached that rewrite (see prepare).
	lowered string
	kind    statementKind
	// pipelineDeferred marks a statement whose Parse/Bind/Describe/Execute
	// responses all go through s.directPending instead of being written
	// immediately (see executeRuntimeExecAsync). It is decided once, from
	// stmt.kind alone, right after Parse succeeds — Bind and Describe cannot
	// change eligibility, only fail it, and a failure drains the queue before
	// reporting the error, so the deferred and immediate paths always answer
	// every message in the order it arrived.
	pipelineDeferred bool
	pipelineSpec     directPipelineSpec
	// retainedBytes is this statement's charge against the session-wide
	// prepared-input bound: its statement name, SQL text, parameter OIDs,
	// PostgreSQL placeholder mappings/roles/types, and conservative retained
	// parser/compiler shape.
	retainedBytes int
	// bindBytes is the largest bound-literal expansion admitted for this
	// statement. The compiler retains high-water arenas between executions, so
	// this charge remains until the statement closes.
	bindBytes int

	// runtime is the shared typed SQL runtime statement for a writable catalog.
	runtime BackendStatement
	// catalogEpoch pins the session's BackendCatalogEpoch (which includes any
	// session-local temporary table generation) at Prepare time so cached
	// preparations never serve stale permanent plans after shadowing DDL.
	catalogEpoch uint64
	// paramKinds consolidates the scalar/document role of every wire parameter,
	// including repeated $n occurrences.
	paramKinds []sqldriver.ParamKind
	// paramTypes consolidates analysis-time SQL input types for wire
	// parameters. It remains nil when every scalar is schemaless.
	paramTypes []sqldriver.ParamType
	// paramTypePositions stores the first authored typed occurrence's byte
	// position plus one for each wire parameter. It remains nil for the
	// schemaless path and is consulted only while reporting Parse errors.
	paramTypePositions []int
	// paramPositions stores the first authored document occurrence's byte
	// position plus one for each wire parameter. It stays nil for scalar-only
	// statements and is converted to PostgreSQL character coordinates only on
	// the bind-error path.
	paramPositions []int
	// fixed is the result of a statement this package answers itself.
	fixed *fixedResult
	// set is the decoded SET or RESET.
	set setCommand
	// copy is the decoded COPY FROM STDIN / TO STDOUT command.
	copy *copyCommand
	// notify is the decoded LISTEN, UNLISTEN, or NOTIFY command.
	notify *notifyCommand
	// pgNotify is the decoded SELECT pg_notify(...) command.
	pgNotify *pgNotifyCommand
	// settingCalls is the decoded set_config / current_setting list.
	settingCalls []settingCall
	// cols is the RowDescription, empty for a statement that returns no rows.
	cols []column
	// tag is the CommandComplete tag for a statement with no row count.
	tag string
	// txMode carries every parsed BEGIN mode.
	txMode transactionMode
	// savepointName is the mark named by SAVEPOINT, RELEASE, or ROLLBACK TO.
	savepointName string
	// deallocateName / deallocateAll capture SQL-level DEALLOCATE targets.
	deallocateName string
	deallocateAll  bool
	// typedResults records the session's vibedb.typed_results setting when
	// cols were constructed so unnamed Parse reuse never serves stale OIDs.
	typedResults bool
	// colParamOIDs holds column-inferred PostgreSQL parameter OIDs for
	// specialized column types (JSONB, JSON, UUID, BYTEA, DATE, TIME,
	// TIMESTAMP, TIMESTAMPTZ, NUMERIC, BOOL).
	colParamOIDs []int32
	// dmlValueParams marks wire parameters used directly as INSERT/UPDATE/ON
	// CONFLICT column values, where JSONB/JSON parameters may carry objects or
	// arrays rather than only scalar JSON values.
	dmlValueParams []bool
	// paramOIDs are the parameter types the client declared in Parse. They
	// disambiguate schemaless values and must be compatible with any type SQL
	// analysis inferred for the same wire parameter.
	paramOIDs []int32
	// paramOrder maps each '?' in the statement the engine compiled to the
	// 1-based numbered parameter it was rewritten from, and is nil when the
	// client wrote '?' directly. wireParams is how many values a Bind must
	// supply, which is the highest number used rather than the number of
	// placeholders: "$1 = a AND $1 = b" has two placeholders and one parameter.
	paramOrder []int
	wireParams int

	// Pre-encoded wire frames built lazily on first Describe/Execute.
	paramDescFrame []byte
	rowDescText    []byte
	rowDescBin     []byte
	rowDescCustom  []byte
	rowDescFormats []int16
}

func (p *prepared) release() {
	if p.runtime != nil {
		_ = p.runtime.Close()
		p.runtime = nil
	}
	p.paramKinds = nil
	p.paramTypes = nil
	p.paramTypePositions = nil
	p.paramPositions = nil
	p.colParamOIDs = nil
	p.dmlValueParams = nil
	p.paramDescFrame = nil
	p.rowDescText = nil
	p.rowDescBin = nil
	p.rowDescCustom = nil
	p.rowDescFormats = nil
}

// A portal is one bound, executable instance of a prepared statement.
//
// A suspended portal borrows the session's one executor. The next execution
// invalidates it rather than allocating one executor per portal. Resumption
// after invalidation returns 55000; silently reading overwritten result storage
// is never an option.
type portalState uint8

const (
	portalBound portalState = iota
	portalActiveRuntime
	portalInvalidated
	portalExhausted
)

type portal struct {
	session *session
	name    string
	stmt    *prepared
	// args are the bound parameters, copied out of the Bind message because the
	// message's buffer is reused by the next one.
	args []any
	// wireArgs holds each wire parameter exactly once. args is then a cheap
	// permutation of these values for $n placeholders, including repeated
	// references. Without this intermediate vector a statement containing $1
	// many times copied the same value many times and defeated the message-size
	// bound.
	wireArgs []any
	// valueSlots own pointer-shaped scalar boxes for wireArgs. Returning a
	// string or Number directly as any makes Go allocate an interface payload
	// on every Bind; pointing at a stable slot keeps the hot unnamed-portal path
	// allocation-free while retaining the same typed value.
	valueSlots []boundValueSlot
	// argStore backs the string and []byte arguments for the same reason.
	argStore []byte
	// decodeStore owns decoded JSON string contents. The wire spelling remains
	// in argStore for exact accounting and portal lifetime; escaped JSON strings
	// need a distinct destination because their comparison value is the decoded
	// string, not the quoted wire representation.
	decodeStore []byte
	formats     []int16
	// literalCharges holds one compiler-retention upper bound per wire
	// parameter. Keeping it beside wireArgs means a repeated $1 scans and
	// classifies the value once, then sums a machine word per occurrence.
	literalCharges []int
	// retainedBytes is this portal's conservative charge against the
	// session-wide portal bound.
	retainedBytes int

	// state tracks the portal's explicit execution lifecycle; row is the next
	// row ordinal sent.
	state         portalState
	rowsVerified  bool
	row           int
	execStart     time.Time
	runtime       BackendRows
	discoveryRows *fixedResult
}

// boundValueSlot has one stable address for every scalar representation the
// PostgreSQL decoder can produce. Only one field is live for a given Bind.
// query.Statement accepts the corresponding pointer-shaped literals and copies
// their bytes into its own reusable compiler arena before execution.
type boundValueSlot struct {
	text     string
	number   query.Number
	integer  int64
	floating float64
	boolean  bool
}

func (p *portal) release() {
	p.discoveryRows = nil
	if p.state == portalActiveRuntime {
		_ = p.runtime.Close()
		p.state = portalBound
	}
}

// resetForBind returns an existing portal object to its just-created state
// while preserving the reusable argument buffers. The unnamed portal is
// replaced on nearly every prepared execution; reusing the object as well as
// its buffers is what makes that steady-state path allocation-free.
func (s *session) recyclePortal(p *portal) {
	p.release()
	if s.sparePortal != nil || cap(p.argStore) > retainedBuffer || cap(p.decodeStore) > retainedBuffer {
		return
	}
	clear(p.args[:cap(p.args)])
	clear(p.wireArgs[:cap(p.wireArgs)])
	clear(p.valueSlots[:cap(p.valueSlots)])
	p.args = p.args[:0]
	p.wireArgs = p.wireArgs[:0]
	p.valueSlots = p.valueSlots[:0]
	p.formats = p.formats[:0]
	p.literalCharges = p.literalCharges[:0]
	p.argStore = p.argStore[:0]
	p.decodeStore = p.decodeStore[:0]
	p.name = ""
	p.stmt = nil
	p.retainedBytes = 0
	p.state = portalBound
	p.rowsVerified = false
	p.row = 0
	p.runtime = BackendRows{}
	p.discoveryRows = nil
	s.sparePortal = p
}

func (p *portal) resetForBind(name string, stmt *prepared) {
	p.release()
	p.name = name
	p.stmt = stmt
	p.retainedBytes = 0
	p.state = portalBound
	p.rowsVerified = false
	p.row = 0
}

func (p *portal) operationContext() context.Context {
	if p != nil && p.session != nil {
		return p.session.operationContext()
	}
	return context.Background()
}

func newSession(s *Server, conn net.Conn) *session {
	session := &session{
		server:      s,
		baseContext: serviceauthz.FrontendConnectionContextFromConn(context.Background(), conn),
		params:      map[string]string{},
		statements:  map[string]*prepared{},
		portals:     map[string]*portal{},
		// A fresh backend session reads at the default bound without a call.
		readStaleness:        DefaultReadStaleness,
		appliedReadStaleness: DefaultReadStaleness,
	}
	session.clockCtx.Context = session.baseContext
	session.baseContext = &session.clockCtx
	session.setTransport(conn)
	session.bindCancellationCheck()
	return session
}

func (s *session) operationContext() context.Context {
	if s != nil && s.baseContext != nil {
		return s.baseContext
	}
	return context.Background()
}

// setTransport installs one protocol transport. It is called once for the raw
// connection and once more after a successful TLS handshake. PostgreSQL's
// SSLRequest exchange is outside TLS, so its buffered reader and writer must
// not be reused for encrypted records.
func (s *session) setTransport(conn net.Conn) {
	s.conn = conn
	s.r = newReader(conn, 16<<10)
	s.w = newWriter(conn, 16<<10)
	// bufio.Writer may flush from inside Write when one DataRow is larger than
	// its buffer. Arming only session.flush is therefore too late: the socket
	// write has already happened. Refresh immediately before every operation
	// that can reach the connection, including an automatic flush.
	s.w.beforeWrite = func() {
		if s.replyWaiter != nil {
			s.replyWaiter.AwaitReply()
		}
		deadline(conn, conn.SetWriteDeadline, s.server.opts.WriteTimeout)
	}
}

// out and push implement authConn, which is how a SASL mechanism reaches the
// connection without being handed the session.
func (s *session) out() *writer { return s.w }
func (s *session) push() error  { return s.flush() }

// cancel records that a cancel request arrived for this session.
//
// One shared atomic flag reaches heap/durable scans, workers, joins, filtered
// DML, spills, and DataRow delivery. Execution cleans its reusable pipeline and
// returns ErrCanceled; rows already written cannot be retracted. takeCancel
// uses the flag's atomic Take operation, so a racing request is either consumed
// by this call or remains armed for the next checkpoint and can never disappear
// in a load-then-reset window.
func (s *session) cancel() {
	s.cancelMu.Lock()
	defer s.cancelMu.Unlock()
	if !s.cancelActive {
		return
	}
	s.queryCancel.Cancel()
	if s.cancelBackend != nil {
		s.cancelBackend()
	}
	if s.directCancel != nil {
		s.directCancel()
	}
}

// shutdownCancel is stronger than a protocol CancelRequest: Close must also
// stop a command whose bytes were already read but whose cancellation window
// has not opened yet. Latching cancelShutdown makes a future beginCancelable
// re-arm the executor instead of clearing the shutdown signal.
func (s *session) shutdownCancel() {
	s.cancelMu.Lock()
	s.cancelShutdown = true
	s.queryCancel.Cancel()
	if s.cancelBackend != nil {
		s.cancelBackend()
	}
	if s.directCancel != nil {
		s.directCancel()
	}
	s.cancelMu.Unlock()
}

// beginCancelable marks one frontend command as the only target of an
// out-of-band CancelRequest and arms statement_timeout when > 0. Session
// execution is single-threaded, so command windows never nest.
func (s *session) beginCancelable() {
	s.bindCancellationCheck()
	timeout, isTx := s.statementTimeout, false
	if s.transactionTimeout > 0 {
		timeout, isTx = s.armTransactionDeadline(timeout)
	}
	s.cancelMu.Lock()
	s.timerIsTx = isTx
	s.statementTimedOut = false
	s.queryCancel.Reset()
	s.cancelActive = true
	s.activityState = "active"
	if s.cancelShutdown {
		if s.statementTimer != nil {
			s.statementTimer.Stop()
		}
		s.queryCancel.Cancel()
	} else if timeout > 0 {
		s.statementDeadline = time.Now().Add(timeout)
		if s.statementTimer == nil {
			if s.statementTimerFn == nil {
				s.statementTimerFn = s.triggerStatementTimeout
			}
			s.statementTimer = time.AfterFunc(timeout, s.statementTimerFn)
		} else {
			s.statementTimer.Reset(timeout)
		}
	} else {
		s.statementDeadline = time.Time{}
		if s.statementTimer != nil {
			s.statementTimer.Stop()
		}
	}
	s.cancelMu.Unlock()
}

func (s *session) triggerStatementTimeout() {
	s.cancelMu.Lock()
	defer s.cancelMu.Unlock()
	if !s.cancelActive || s.statementDeadline.IsZero() || time.Now().Before(s.statementDeadline) {
		return
	}
	if s.timerIsTx {
		s.txTimedOut = true
	} else {
		s.statementTimedOut = true
	}
	s.queryCancel.Cancel()
	if s.cancelBackend != nil {
		s.cancelBackend()
	}
	if s.directCancel != nil {
		s.directCancel()
	}
}

func (s *session) wasStatementTimeout() bool {
	s.cancelMu.Lock()
	timedOut := s.statementTimedOut
	s.cancelMu.Unlock()
	return timedOut
}

func (s *session) updateCachedParam(name, value string) {
	if s.applyLimitParam(name, value) {
		return
	}
	if name == "work_mem" {
		s.applyWorkMem(value)
		return
	}
	if name == typedResultsParameter {
		next := parseBoolGUC(value)
		if next != s.typedResults {
			s.typedResults = next
			s.clearSimpleCache()
		}
		return
	}
	if name == copyChunkRowsParameter {
		n, _ := strconv.Atoi(strings.TrimSpace(strings.Trim(value, "'\"")))
		if n < 0 {
			n = 0
		}
		s.copyChunkRows = n
		return
	}
	var target *time.Duration
	isLockTimeout := false
	switch name {
	case "statement_timeout":
		target = &s.statementTimeout
	case "lock_timeout":
		target = &s.lockTimeout
		isLockTimeout = true
	case "idle_session_timeout":
		target = &s.idleSessionTimeout
	case "idle_in_transaction_session_timeout":
		target = &s.idleInTxTimeout
	case "transaction_timeout":
		target = &s.transactionTimeout
	default:
		return
	}
	*target = 0
	if value != "" && value != "0" {
		if ms, err := parsePGDurationMillis(value); err == nil && ms > 0 {
			*target = time.Duration(ms) * time.Millisecond
		}
	}
	if isLockTimeout && s.sql != nil {
		if setter, ok := s.sql.(BackendSessionLockTimeoutSetter); ok {
			_ = setter.SetLockTimeout(s.lockTimeout)
		}
	}
}

func (s *session) applyWorkMem(value string) {
	if s == nil || s.sql == nil {
		return
	}
	limit, ok := parsePGMemoryBytes(value)
	if !ok || limit <= 0 {
		return
	}
	if s.server != nil && s.server.opts.MaxIntermediateBytes > 0 && limit > s.server.opts.MaxIntermediateBytes {
		limit = s.server.opts.MaxIntermediateBytes
	}
	_ = s.sql.SetIntermediateLimit(limit)
}

func parsePGMemoryBytes(raw string) (int64, bool) {
	v := strings.TrimSpace(strings.Trim(raw, "'\""))
	if v == "" {
		return 0, false
	}
	split := 0
	for split < len(v) && v[split] >= '0' && v[split] <= '9' {
		split++
	}
	if split == 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(v[:split], 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	unit := strings.ToLower(strings.TrimSpace(v[split:]))
	var mult int64
	switch unit {
	case "", "kb":
		mult = 1024
	case "b":
		mult = 1
	case "mb":
		mult = 1024 * 1024
	case "gb":
		mult = 1024 * 1024 * 1024
	case "tb":
		mult = 1024 * 1024 * 1024 * 1024
	default:
		return 0, false
	}
	if n > math.MaxInt64/mult {
		return math.MaxInt64, true
	}
	return n * mult, true
}

func formatDurationGUCParam(d time.Duration) string {
	ms := d.Milliseconds()
	if ms <= 0 && d > 0 {
		ms = 1
	}
	return strconv.FormatInt(ms, 10) + "ms"
}

// initialParam is the value a fresh session has and RESET restores. Every
// setting starts at its fixed initial value unless the server overrides it.
func (s *session) initialParam(name string, p *parameter) string {
	if v, ok := s.resetValues[name]; ok {
		return v
	}
	switch name {
	case typedResultsParameter:
		if s.server.opts.DefaultTypedResults {
			return "on"
		}
	case "idle_session_timeout":
		if s.server.opts.IdleSessionTimeout > 0 {
			return formatDurationGUCParam(s.server.opts.IdleSessionTimeout)
		}
	case "idle_in_transaction_session_timeout":
		if s.server.opts.IdleInTransactionSessionTimeout > 0 {
			return formatDurationGUCParam(s.server.opts.IdleInTransactionSessionTimeout)
		}
	case "statement_timeout":
		if s.server.opts.StatementTimeout > 0 {
			return formatDurationGUCParam(s.server.opts.StatementTimeout)
		}
	}
	return p.initial
}

func (s *session) durationParam(name string) time.Duration {
	switch name {
	case "statement_timeout":
		return s.statementTimeout
	case "idle_session_timeout":
		return s.idleSessionTimeout
	case "idle_in_transaction_session_timeout":
		return s.idleInTxTimeout
	}
	raw, ok := s.params[name]
	if !ok || raw == "" || raw == "0" {
		return 0
	}
	ms, err := parsePGDurationMillis(raw)
	if err != nil || ms <= 0 {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}

func (s *session) bindCancellationCheck() {
	if s.cancelCheck == nil {
		s.cancelCheck = s.cancellationError
	}
}

// endCancelable closes the current cancellation window and consumes any
// request which raced with its final response, then publishes the session's
// idle activity state. A command that answers with ReadyForQuery reaches it
// through writeReadyForQuery, before that message is written; calling it again
// is harmless. Holding cancelMu across the close and the reset is the crucial
// handshake: a cancel either arms this command before the reset or observes
// the backend as idle and is ignored; it cannot arm the next command.
func (s *session) endCancelable() {
	s.cancelMu.Lock()
	if s.statementTimer != nil {
		s.statementTimer.Stop()
	}
	s.statementDeadline = time.Time{}
	s.statementTimedOut = false
	s.cancelActive = false
	s.queryCancel.Reset()
	s.cancelMu.Unlock()
	s.refreshIdleActivityState()
}

func (s *session) refreshIdleActivityState() {
	state := "idle"
	switch s.transactionStatus() {
	case statusInTx:
		state = "idle in transaction"
	case statusFailedT:
		state = "idle in transaction (aborted)"
	}
	appName := s.params["application_name"]
	s.cancelMu.Lock()
	if !s.cancelActive {
		s.activityState = state
	}
	s.activityAppName = appName
	s.cancelMu.Unlock()
}

func (s *session) recordActivityQuery(sql string) {
	appName := s.params["application_name"]
	s.cancelMu.Lock()
	s.activityQuery = sql
	s.activityAppName = appName
	s.cancelMu.Unlock()
}

// serve runs the whole session.
func (s *session) serve() error {
	defer s.release()
	// Unregistering is deferred before startup rather than after it, because
	// startup can fail after the session has been admitted; a session that
	// returned while still in the registry would be a permanently occupied
	// connection slot and a cancel target that no longer exists. Unregistering
	// a session that was never registered is a no-op, since a backend PID is
	// assigned only on admission and is never zero.
	defer s.server.unregister(s)
	if err := s.startup(); err != nil {
		s.reportStartupFailure(err)
		return err
	}
	if s.terminated {
		return nil
	}
	return s.loop()
}

// release drops everything the session owns. It runs once, on every exit path.
func (s *session) release() {
	s.unbindRate()
	if s.server != nil && s.server.notifyHub != nil {
		s.server.notifyHub.unsubscribeAll(s)
	}
	s.notifyMu.Lock()
	s.notifyClosed = true
	clear(s.notifyQueue)
	s.notifyQueue = nil
	s.notifyPending.Store(false)
	s.notifyMu.Unlock()
	s.notifyListenCount = 0
	s.discardTxNotifications()

	// Every pending direct write already ran, or is running, against its own
	// borrowed session and its own committed-or-not raft proposal: closing this
	// connection does not cancel it (matching this backend's documented "server
	// retains the request for automatic recovery" outcome-unknown contract).
	// Wait so every borrowed BackendSession can be closed below, not leaked.
	s.cancelMu.Lock()
	if s.statementTimer != nil {
		s.statementTimer.Stop()
		s.statementTimer = nil
	}
	if s.directCancel != nil {
		s.directCancel()
		s.directCancel = nil
		s.directCtx = nil
	}
	s.cancelMu.Unlock()

	for i := range s.directPending {
		pending := &s.directPending[i]
		if pending.kind == pendingDirectExecResult && pending.pooled != nil {
			<-pending.pooled.doneCh
			_ = pending.pooled.close()
		}
	}
	s.directPending = nil
	if s.directPool != nil {
		close(s.directPool)
		for pooled := range s.directPool {
			_ = pooled.close()
		}
		s.directPool = nil
	}
	for _, p := range s.portals {
		p.release()
	}
	s.portals = nil
	s.sparePortal = nil
	s.portalBytes = 0
	for _, st := range s.statements {
		st.release()
	}
	s.statements = nil
	s.clearSimpleCache()
	s.statementBytes = 0
	s.statementBindBytes = 0
	if s.connMemShare != nil && s.connMemReserved > 0 {
		s.connMemShare.Release(s.connMemReserved)
		s.connMemReserved = 0
		s.connMemShare = nil
	}
	s.rowDescCat = nil
	s.rowDescEpoch = 0
	if s.rowDescParser != nil {
		s.rowDescParser.Release()
		s.rowDescParser = nil
	}
	if s.sql != nil {
		_ = s.sql.Close()
		s.sql = nil
	}
}

// reportStartupFailure tells the client why the connection is being closed,
// when there is a client left to tell.
func (s *session) reportStartupFailure(err error) {
	var pg *pgError
	if !errors.As(err, &pg) {
		// A transport failure has no client to report to.
		return
	}
	s.w.errorResponse(pg)
	_ = s.flush()
}

// flush pushes buffered output, applying the write deadline.
func (s *session) flush() error {
	return s.w.flush()
}

// startup negotiates the connection: optional TLS, GSS refusal, the startup
// packet, authentication, the parameter report, and the backend key.
func (s *session) startup() error {
	var sawSSLRequest, sawGSSENCRequest, tlsActive bool
	for {
		deadline(s.conn, s.conn.SetReadDeadline, s.server.opts.ReadTimeout)
		code, body, err := s.r.startup()
		if err != nil {
			return err
		}
		switch code {
		case codeSSLRequest, codeGSSENCRequest:
			if len(body) != 0 {
				return protocolError(errTrailing)
			}
			requestName := "SSLRequest"
			seen := &sawSSLRequest
			if code == codeGSSENCRequest {
				requestName = "GSSENCRequest"
				seen = &sawGSSENCRequest
			}
			if *seen {
				return fatal(sqlstateProtocolViolation,
					requestName+" may be sent at most once during startup")
			}
			*seen = true
			if tlsActive {
				return fatal(sqlstateProtocolViolation,
					requestName+" cannot be sent after TLS is established")
			}
			if code == codeSSLRequest && s.server.opts.TLSConfig != nil {
				// The SSLRequest packet and the TLS ClientHello are separate
				// request/response steps. Refusing already-buffered bytes prevents
				// plaintext selected by the old reader from crossing the transport
				// boundary or disappearing when that reader is replaced.
				if s.r.br.Buffered() != 0 {
					return fatal(sqlstateProtocolViolation,
						"SSLRequest must not be pipelined with a TLS handshake")
				}
				s.w.write([]byte{'S'})
				if err := s.flush(); err != nil {
					return err
				}
				tlsConn := tls.Server(s.conn, s.server.opts.TLSConfig)
				deadline(tlsConn, tlsConn.SetDeadline, s.server.opts.ReadTimeout)
				if err := tlsConn.Handshake(); err != nil {
					return fmt.Errorf("pgwire: TLS handshake: %w", err)
				}
				_ = tlsConn.SetDeadline(time.Time{})
				s.setTransport(tlsConn)
				tlsActive = true
				continue
			}
			// A single byte, not a framed message: this reply is read before
			// the client has agreed on a framing. 'N' means "not available",
			// after which a conforming client continues in the clear or gives
			// up. A server that answered 'S' without a TLS handshake behind it
			// would hang every client that asked.
			//
			// PostgreSQL permits one fallback from SSL to GSS after an 'N'
			// response (and the reverse order), so each mechanism gets one
			// attempt rather than imposing one combined attempt. That also makes
			// the number of deadline resets finite for an unauthenticated peer.
			s.w.write([]byte{'N'})
			if err := s.flush(); err != nil {
				return err
			}
			continue

		case codeCancelRequest:
			if s.server.opts.RequireTLS && !tlsActive {
				// CancelRequest never receives a reply. Closing without one also
				// avoids revealing whether the supplied backend key was valid.
				return errors.New("pgwire: plaintext CancelRequest rejected: TLS is required")
			}
			f := fields{b: body}
			pid := f.int32()
			secret := f.int32()
			if err := f.end(); err != nil {
				return protocolError(err)
			}
			s.server.cancelRequest(pid, secret)
			// The protocol specifies no reply to a cancel request at all, and
			// the connection is closed. Answering would let a peer probe for
			// valid backend keys.
			s.terminated = true
			return nil

		case protocolVersion30:
			if s.server.opts.RequireTLS && !tlsActive {
				return fatal(sqlstateInvalidAuthorization,
					"TLS is required for this server")
			}
			return s.negotiate(body)

		default:
			major := code >> 16
			return fatal(sqlstateFeatureNotSupported, fmt.Sprintf(
				"unsupported frontend protocol %d.%d; this server speaks 3.0",
				major, code&0xffff))
		}
	}
}

// reserveConnMem reserves this session's baseline connection memory from the
// node connection share. CancelRequest never enters negotiate and is therefore
// never blocked by connection memory exhaustion.
func (s *session) reserveConnMem() error {
	ledger := nodemem.Installed()
	if ledger == nil {
		return nil
	}
	if !ledger.Connections.TryReserve(SessionBaseBytes) {
		return fatal(sqlstateOutOfMemory, nodemem.ErrConnectionMemory.Error())
	}
	s.connMemShare = ledger.Connections
	s.connMemReserved = SessionBaseBytes
	return nil
}

// syncConnMem reconciles the session's dynamic statement + portal buffer charge
// with the node connection share, refusing growth with SQLSTATE 53200 when the
// share is full.
func (s *session) syncConnMem() error {
	if s.connMemShare == nil {
		return nil
	}
	desired := int64(SessionBaseBytes) + int64(s.statementBytes) + int64(s.portalBytes)
	if desired < int64(SessionBaseBytes) {
		desired = int64(SessionBaseBytes)
	}
	delta := desired - s.connMemReserved
	if delta > 0 {
		if !s.connMemShare.TryReserve(delta) {
			return asPGError(nodemem.ErrConnectionMemory)
		}
		s.connMemReserved = desired
	} else if delta < 0 {
		s.connMemShare.Release(-delta)
		s.connMemReserved = desired
	}
	return nil
}

// negotiate consumes the startup packet's parameter list and authenticates.
func (s *session) negotiate(body []byte) error {
	if err := s.reserveConnMem(); err != nil {
		return err
	}
	for name, p := range parameters {
		initial := s.initialParam(name, p)
		s.params[name] = initial
		s.updateCachedParam(name, initial)
	}
	f := fields{b: body}
	for {
		name := f.cstring()
		if f.bad() {
			return protocolError(errTruncated)
		}
		if name == "" {
			break
		}
		value := f.cstring()
		if f.bad() {
			return protocolError(errTruncated)
		}
		if err := s.startupParameter(name, value); err != nil {
			return err
		}
	}
	if err := f.end(); err != nil {
		return protocolError(err)
	}
	if s.user == "" {
		return fatal(sqlstateInvalidAuthorization,
			"no PostgreSQL user name was specified in the startup packet")
	}
	if s.server.opts.Database != "" && s.database != s.server.opts.Database {
		return fatal(sqlstateInvalidAuthorization, fmt.Sprintf(
			"database %q does not exist; this server serves %q",
			s.database, s.server.opts.Database))
	}
	if s.database == "" {
		s.database = s.user
	}

	// The backend key is generated before the session enters the registry.
	// After registration another goroutine may read secret to match a cancel
	// request, and writing it afterwards would be a data race with a reader
	// that is by construction on another connection.
	secret, err := randomKey()
	if err != nil {
		return err
	}
	s.secret = secret
	s.startedAt = time.Now().UTC()
	if s.conn != nil && s.conn.RemoteAddr() != nil {
		s.clientAddr = s.conn.RemoteAddr().String()
	}
	s.activityAppName = s.params["application_name"]
	s.activityState = "idle"
	// Admission happens before authentication, not after. SCRAM costs a PBKDF2
	// round per attempt, so a limit enforced afterwards would bound the sessions
	// that succeeded while leaving the work an unauthenticated peer can demand
	// unbounded. serve unregisters on every exit path, so a connection admitted
	// here and refused below frees its slot.
	if !s.server.register(s) {
		return fatal(sqlstateTooManyConnections,
			"this server is closed or has reached its connection limit")
	}
	if err := s.server.opts.Auth.authenticate(s, s.user); err != nil {
		return err
	}
	runtime, err := s.server.backend.NewSession(s.operationContext(), SessionIdentity{User: s.user, Database: s.database})
	if err != nil {
		return fatal(sqlstateOr(err, sqlstateInternalError),
			"could not open this connection's SQL session: "+err.Error())
	}
	if runtime == nil {
		return fatal(sqlstateInternalError, "execution backend returned a nil session")
	}
	if err := runtime.SetCancelFlag(&s.queryCancel); err != nil {
		_ = runtime.Close()
		return fatal(sqlstateInternalError,
			"could not configure this connection's SQL session: "+err.Error())
	}
	if err := runtime.SetResultLimits(
		s.server.opts.MaxResultRows,
		int64(s.server.opts.MaxResultBytes),
	); err != nil {
		_ = runtime.Close()
		return fatal(sqlstateInternalError,
			"could not configure this connection's result limits: "+err.Error())
	}
	if err := runtime.SetIntermediateLimit(
		s.server.opts.MaxIntermediateBytes,
	); err != nil {
		_ = runtime.Close()
		return fatal(sqlstateInternalError,
			"could not configure this connection's intermediate limit: "+err.Error())
	}
	s.sql = runtime
	if s.txWriteKeys != 0 || s.txWriteBytes != 0 {
		s.pushWriteLimits()
	}
	s.pushTempFileLimit()
	if s.resultRows != 0 || s.resultBytes != 0 {
		s.pushResultLimits()
	}
	s.bindRate()
	if provider, ok := runtime.(BackendActiveRoleProvider); ok {
		s.activeRoleSet = provider.ActiveRole() != ""
	}
	if err := s.applyCatalogDefaults(s.operationContext()); err != nil {
		e := asPGError(err)
		return fatal(e.code, e.message).withHint(e.hint)
	}
	if err := s.admitRoleConnection(); err != nil {
		return err
	}
	if err := s.checkStartupPrivileges(); err != nil {
		return err
	}
	// The bound first, so a stale policy is never live with a bound the
	// backend has not accepted.
	if err := s.applyReadStaleness(s.readStaleness); err != nil {
		e := asPGError(err)
		return fatal(e.code, e.message).withHint(e.hint)
	}
	if err := s.applyReadPolicy(s.readPolicy); err != nil {
		e := asPGError(err)
		return fatal(e.code, e.message).withHint(e.hint)
	}
	if waiter, ok := runtime.(BackendReplyWaiter); ok {
		waiter.DeferReplies()
		s.replyWaiter = waiter
	}
	if remote, ok := runtime.(interface{ Cancel() }); ok {
		s.cancelMu.Lock()
		s.cancelBackend = remote.Cancel
		s.cancelMu.Unlock()
	}
	s.w.authenticationOK()

	s.reportParameters()
	s.w.backendKeyData(s.pid, s.secret)
	s.w.readyForQuery(s.transactionStatus())
	return s.flush()
}

func (s *session) transactionStatus() byte {
	if s.sql == nil {
		return statusIdle
	}
	switch s.sql.State() {
	case sqldriver.SessionInTransaction:
		return statusInTx
	case sqldriver.SessionFailedTransaction:
		return statusFailedT
	default:
		return statusIdle
	}
}

func (s *session) markTransactionFailed() {
	if s.sql != nil {
		s.sql.MarkFailed()
	}
}

func (s *session) takeCancel() bool {
	return s.queryCancel.Take()
}

func (s *session) cancellationError() error {
	if s.queryCancel.Canceled() {
		if s.wasTransactionTimeout() {
			return s.transactionTimeoutError()
		}
		if s.wasStatementTimeout() {
			return statementTimeoutCanceled()
		}
		return query.ErrCanceled
	}
	return nil
}

func (s *session) queryCanceledError() *pgError {
	if s.wasTransactionTimeout() {
		return s.transactionTimeoutError()
	}
	if s.wasStatementTimeout() {
		return statementTimeoutCanceled()
	}
	return queryCanceled()
}

// backendError maps a runtime/backend error to a pgError while ensuring a
// cancellation triggered by statement_timeout (whether surfaced as
// query.ErrCanceled or context.Canceled from a remote backend) always carries
// the statement-timeout message, without ever overriding an authoritative
// non-57014 classification such as 40003 (unknown commit outcome) or 40001.
func (s *session) backendError(err error, sql string) *pgError {
	pg := asPGErrorIn(err, sql)
	if pg != nil && pg.code == sqlstateQueryCanceled && s.wasTransactionTimeout() {
		return s.transactionTimeoutError()
	}
	if pg != nil && pg.code == sqlstateQueryCanceled && s.wasStatementTimeout() {
		return statementTimeoutCanceled()
	}
	return pg
}

// startupParameter applies one startup-packet parameter.
//
// The four protocol-level names are handled here; everything else goes through
// the same policy as a SET, and a refusal is fatal because a client that could
// not have its connection configured the way it asked has not connected. That
// is PostgreSQL's own behaviour for an unrecognized parameter at startup, and
// it is the behaviour this package's refuse-rather-than-ignore rule implies:
// accepting a startup parameter and ignoring it is the same mistake as
// accepting a SET and ignoring it, made once per connection instead of once per
// statement.
func (s *session) startupParameter(name, value string) error {
	if !utf8.ValidString(name) || !utf8.ValidString(value) {
		return fatal(sqlstateCharacterNotInRepertoire,
			"startup parameter names and values must be valid UTF-8")
	}
	switch strings.ToLower(name) {
	case "user":
		s.user = value
		return nil
	case "database":
		s.database = value
		return nil
	case "options":
		if strings.TrimSpace(value) == "" {
			return nil
		}
		return fatal(sqlstateFeatureNotSupported,
			"the startup 'options' parameter is not supported: it carries command-line "+
				"settings this server has no equivalent for")
	case "replication":
		if strings.EqualFold(value, "false") || value == "" {
			return nil
		}
		return fatal(sqlstateFeatureNotSupported,
			"this server does not implement the replication protocol")
	case "client_encoding", "datestyle", "intervalstyle", "timezone",
		"application_name", "extra_float_digits", "standard_conforming_strings",
		"bytea_output", "search_path":
		// Fall through to the shared policy below.
	}
	setting, refusal := resolveSettable(name)
	if refusal != nil {
		return fatal(refusal.code, refusal.message).withHint(refusal.hint).withDetail(refusal.detail)
	}
	canonical, p := setting.name, setting.p
	if p.check != nil {
		if err := p.check(value); err != nil {
			return fatal(sqlstateInvalidParameterValue, err.Error())
		}
	}
	if canonical == readPolicyParameter {
		// The backend session does not exist yet; negotiate applies the
		// policy once it does, and a refusal there is fatal like this one.
		s.readPolicy, _ = parseReadPolicy(value)
		value = readPolicyName(s.readPolicy)
	}
	if canonical == readStalenessParameter {
		// Applied by negotiate like the policy.
		s.readStaleness, _ = parseReadStaleness(value)
	}
	s.params[canonical] = value
	s.updateCachedParam(canonical, value)
	s.setResetValue(canonical, value, settings.SourceClient)
	return nil
}

// reportParameters sends the ParameterStatus messages a client reads at
// startup. The reported set is PostgreSQL's GUC_REPORT set restricted to the
// parameters that mean anything here, plus the two server_version spellings
// every client library looks for.
func (s *session) reportParameters() {
	s.w.parameterStatus("server_version", serverVersion)
	s.w.parameterStatus("server_version_num", serverVersionNum)
	s.w.parameterStatus("server_encoding", "UTF8")
	s.w.parameterStatus("integer_datetimes", "on")
	s.w.parameterStatus("is_superuser", "off")
	s.w.parameterStatus("session_authorization", s.user)
	for name, p := range parameters {
		if p.report {
			s.w.parameterStatus(name, s.params[name])
		}
	}
}

// nextAuthReply reads the client's next authentication message.
func (s *session) nextAuthReply() ([]byte, error) {
	deadline(s.conn, s.conn.SetReadDeadline, s.server.opts.ReadTimeout)
	tag, body, err := s.r.next(maxStartupPacket)
	if err != nil {
		if isTimeout(err) {
			// The startup packet named a protocol the client speaks, so it
			// is told why it is being closed.
			return nil, fatal(sqlstateProtocolViolation, fmt.Sprintf(
				"terminating connection: authentication did not complete within %s", s.server.opts.ReadTimeout))
		}
		return nil, err
	}
	if tag != msgPasswordOrSASL {
		return nil, fatal(sqlstateProtocolViolation, fmt.Sprintf(
			"expected an authentication response, got message type %q", string(rune(tag))))
	}
	return body, nil
}

// loop runs the message loop until the client terminates or the connection
// fails.
func (s *session) loop() error {
	for {
		txStatus := s.transactionStatus()
		idleClean := txStatus == statusIdle && !s.failed && len(s.directPending) == 0 && s.w.bw.Buffered() == 0
		if idleClean && s.notifyPending.Load() {
			if err := s.flushNotifications(); err != nil {
				return err
			}
		}
		// The wait for the next message is bounded only by the session's own
		// idle settings, as in PostgreSQL: idle_in_transaction_session_timeout
		// inside a transaction block and idle_session_timeout outside one.
		// With both at zero a session waits indefinitely and TCP keepalive
		// finds a dead peer.
		wait, waitKind := s.idleSessionTimeout, waitIdleSession
		if txStatus != statusIdle {
			wait, waitKind = s.idleInTxTimeout, waitIdleInTransaction
			if !s.txDeadline.IsZero() {
				wait, waitKind = s.transactionIdleWait(wait, waitKind)
			}
		} else {
			s.txDeadline = time.Time{}
		}
		if idleClean && s.notifyListenCount > 0 && s.r.buffered() == 0 {
			var idleDeadline time.Time
			if wait > 0 {
				idleDeadline = time.Now().Add(wait)
			}
			for s.r.buffered() == 0 {
				s.notifyMu.Lock()
				if len(s.notifyQueue) > 0 {
					s.notifyMu.Unlock()
					if err := s.flushNotifications(); err != nil {
						return err
					}
					continue
				}
				_ = s.conn.SetReadDeadline(idleDeadline)
				s.notifyWaiting = true
				s.notifyWoken = false
				s.notifyMu.Unlock()

				_, peekErr := s.r.br.Peek(1)

				s.notifyMu.Lock()
				s.notifyWaiting = false
				woken := s.notifyWoken
				s.notifyWoken = false
				s.notifyMu.Unlock()

				if peekErr == nil {
					break
				}
				if isTimeout(peekErr) {
					if woken {
						if err := s.flushNotifications(); err != nil {
							return err
						}
					}
					if !idleDeadline.IsZero() && !time.Now().Before(idleDeadline) {
						return s.die(s.timeoutError(waitKind))
					}
					if woken {
						continue
					}
				}
				if s.terminated || errors.Is(peekErr, io.EOF) {
					return nil
				}
				return peekErr
			}
		}
		tag, body, err := s.nextMessage(maxMessageBody, wait, waitKind)
		if err != nil {
			if s.terminated || errors.Is(err, io.EOF) {
				return nil
			}
			var expired *pgError
			if errors.As(err, &expired) {
				if (expired.code == sqlstateIdleInTransactionTimeout || expired.code == sqlstateTransactionTimeout) &&
					s.sql != nil && s.sql.State() != sqldriver.SessionIdle {
					// Release open transaction state, participant intents, and
					// MVCC pins immediately before flushing FATAL to a peer
					// that may no longer be reading.
					s.closeRuntimePortals()
					_ = s.sql.Rollback(s.operationContext())
					s.restoreTxParams(true)
					s.discardTxNotifications()
				}
				return s.die(expired)
			}
			return err
		}
		if err := s.dispatch(tag, body); err != nil {
			return err
		}
		if s.terminated {
			return nil
		}
		if s.transactionTimeout > 0 && s.wasTransactionTimeout() {
			return s.endTimedOutTransaction()
		}
	}
}

// waitKind names the bound on the wait for a frontend message, and so the
// FATAL a session sends when that wait expires.
type waitKind uint8

const (
	waitIdleSession waitKind = iota
	waitIdleInTransaction
	waitCopyData
	// waitTransaction is an idle wait cut short by transaction_timeout.
	waitTransaction
)

// nextMessage reads one frontend message. wait bounds the wait for its first
// byte, zero meaning no bound; once that byte has arrived the rest of the
// message must arrive within the server's MessageReadTimeout. Splitting the
// two is what lets an idle session wait indefinitely while a client that sends
// half a message and stops is still cut off. An expiry returns the FATAL
// *pgError the caller sends before closing, never a bare transport error, so
// no timeout ends a session silently.
func (s *session) nextMessage(max int, wait time.Duration, kind waitKind) (byte, []byte, error) {
	s.r.discardPending()
	if s.r.buffered() == 0 {
		deadline(s.conn, s.conn.SetReadDeadline, wait)
		if _, err := s.r.br.Peek(1); err != nil {
			if wait > 0 && isTimeout(err) {
				return 0, nil, s.timeoutError(kind)
			}
			return 0, nil, err
		}
	}
	if !s.r.hasCompleteMessage() {
		deadline(s.conn, s.conn.SetReadDeadline, s.server.opts.MessageReadTimeout)
	}
	tag, body, err := s.r.next(max)
	if err != nil && isTimeout(err) {
		deadline(s.conn, s.conn.SetReadDeadline, 0)
		return 0, nil, fatal(sqlstateProtocolViolation, fmt.Sprintf(
			"terminating connection: a frontend message did not arrive within %s of its first byte",
			s.server.opts.MessageReadTimeout))
	}
	return tag, body, err
}

// timeoutError is the FATAL for an expired wait. It clears the expired read
// deadline so nothing else on the connection inherits it.
func (s *session) timeoutError(kind waitKind) *pgError {
	deadline(s.conn, s.conn.SetReadDeadline, 0)
	switch kind {
	case waitIdleInTransaction:
		return fatal(sqlstateIdleInTransactionTimeout,
			"terminating connection due to idle-in-transaction timeout")
	case waitTransaction:
		return fatal(sqlstateTransactionTimeout, transactionTimeoutMessage)
	case waitCopyData:
		return fatal(sqlstateProtocolViolation, fmt.Sprintf(
			"terminating connection: no COPY data arrived within %s", s.server.opts.MessageReadTimeout))
	default:
		return fatal(sqlstateIdleSessionTimeout,
			"terminating connection due to idle-session timeout")
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// dispatch decodes and handles one frontend message.
//
// A decode failure is fatal. It has to be: the framing is intact (the message
// was read at its declared length) but the sender and this server disagree
// about the message's contents, and there is no way to resynchronize a
// disagreement about semantics. Continuing would mean guessing what the client
// meant.
func (s *session) dispatch(tag byte, body []byte) error {
	defer s.r.discardPending()
	defer s.msg.releaseBodyViews()
	if err := decodeFrontend(&s.msg, tag, body); err != nil {
		code := sqlstateProtocolViolation
		if errors.Is(err, errUnimplementedSubprotocol) {
			code = sqlstateFeatureNotSupported
		}
		return s.die(fatal(code, err.Error()))
	}
	switch tag {
	case msgQuery:
		// A Query is its own implicit transaction unless a block is open.
		s.endImplicitTransaction()
		s.stampMessage()
		defer s.endImplicitTransaction()
	case msgParse, msgBind, msgExecute:
		s.stampMessage()
	case msgSync:
		defer s.endImplicitTransaction()
	}
	switch tag {
	case msgTerminate:
		if len(s.directPending) > 0 {
			if err := s.drainDirectPending(); err != nil {
				return err
			}
		}
		if s.w.bw.Buffered() > 0 {
			_ = s.flush()
		}
		s.terminated = true
		return nil
	case msgQuery:
		if len(s.directPending) > 0 {
			// A simple Query answers its own ReadyForQuery immediately; every
			// direct write submitted before it must be answered first so
			// responses stay in the order the client sent the requests.
			if err := s.drainDirectPending(); err != nil {
				return err
			}
		}
		if s.failed {
			// The extended protocol's error state discards every message up to
			// the next Sync, and a simple Query is one of them. Running it would
			// answer with a ReadyForQuery of its own, telling a pipelining
			// client the batch had resynchronized while the messages after it
			// were still being thrown away.
			return nil
		}
		s.recordActivityQuery(s.msg.query)
		return s.simpleQuery(s.msg.query)
	case msgParse, msgBind, msgDescribe, msgExecute, msgClose, msgSync, msgFlush:
		return s.extended(tag)
	default:
		// A 'p' after authentication is the only tag that reaches here:
		// decodeFrontend accepts it, and there is no exchange left for it to
		// belong to.
		return s.die(fatal(sqlstateProtocolViolation,
			"an authentication response arrived after authentication had completed"))
	}
}

// die reports a session-ending failure to the client and returns it. Telling
// the client before closing is what turns a dropped connection into a
// diagnosable error on the other end.
func (s *session) die(e *pgError) error {
	s.w.errorResponse(e)
	_ = s.flush()
	return e
}

// simpleQuery runs the 'Q' path: split, run each statement, and finish with one
// ReadyForQuery.
//
// The protocol's rule is that an error abandons the rest of the message, and
// that exactly one ReadyForQuery closes it however it went. Sending one per
// statement is the classic bug and desynchronizes every client that counts
// them.
func (s *session) simpleQuery(sql string) error {
	s.beginCancelable()
	defer s.endCancelable()
	if s.rate != nil {
		if e := s.admitStatement(); e != nil {
			s.markTransactionFailed()
			s.w.errorResponse(e)
			s.writeReadyForQuery()
			return s.flush()
		}
	}

	// PostgreSQL defines a simple Query as destroying both unnamed extended-
	// protocol objects. Closing the unnamed statement also closes every portal
	// built from it, including named portals; the remaining unnamed portal may
	// have been built from a named statement and is closed separately.
	s.destroyUnnamed()
	implicit, preflightErr := s.preflightSimpleQuery(sql)
	if preflightErr != nil {
		s.markTransactionFailed()
		s.w.errorResponse(asPGErrorIn(preflightErr, sql))
		s.writeReadyForQuery()
		return s.flush()
	}
	if implicit {
		if err := s.beginImplicitTransaction(); err != nil {
			s.w.errorResponse(asPGError(err))
			s.writeReadyForQuery()
			return s.flush()
		}
	}

	iter := statementIterator{src: sql, check: s.cancelCheck}
	count := 0
	failed := false
	for {
		text, ok, nextErr := iter.next()
		if nextErr != nil {
			s.markTransactionFailed()
			s.w.errorResponse(asPGErrorIn(nextErr, sql))
			failed = true
			break
		}
		if !ok {
			break
		}
		count++
		if count > maxSimpleStatements {
			s.w.errorResponse(newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"a simple Query message may contain at most %d non-empty statements",
				maxSimpleStatements)))
			failed = true
			break
		}
		if s.takeCancel() {
			s.markTransactionFailed()
			s.w.errorResponse(s.queryCanceledError())
			failed = true
			break
		}
		if err := s.runSimple(text); err != nil {
			pg, ok := classifiedProtocolError(err)
			if !ok {
				return err
			}
			s.markTransactionFailed()
			s.w.errorResponse(pg)
			failed = true
			if pg.severity == "FATAL" {
				_ = s.flush()
				return pg
			}
			break
		}
	}
	if implicit {
		if !failed && s.takeCancel() {
			s.markTransactionFailed()
			s.w.errorResponse(s.queryCanceledError())
			failed = true
		}
		if failed {
			if err := s.sql.Rollback(s.operationContext()); err != nil {
				s.reportTransactionCompletionError(err)
			}
			s.discardTxNotifications()
			s.restoreTxParams(true)
		} else if err := s.sql.Commit(s.operationContext()); err != nil {
			s.reportTransactionCompletionError(err)
			s.discardTxNotifications()
			s.restoreTxParams(true)
		} else {
			s.commitTxNotifications()
			s.restoreTxParams(false)
		}
		// A cancel racing with the indivisible commit/rollback step cannot
		// replace the storage outcome that operation returned (including an
		// explicitly unknown durability outcome) and must not leak into the
		// next Query message.
		_ = s.takeCancel()
	}
	// Every non-fatal exit completes this Query message. Consume a cancel
	// that raced with final encoding or cleanup so it cannot affect the
	// next message; earlier checkpoints already turned every cancel seen
	// before a reversible outcome into 57014.
	_ = s.takeCancel()
	s.writeReadyForQuery()
	return s.flush()
}

// writeReadyForQuery closes the current command and acknowledges it.
//
// The command's cancellation window and activity state are closed before the
// message is buffered, not by the caller's deferred endCancelable after the
// flush. ReadyForQuery is the client's evidence that the command finished, and
// a client may act on it at once, for example by reading pg_stat_activity
// from another connection; publishing the new state only after the write
// would let that reader see the session still "active" in a transaction it
// has already been told is open, aborted or closed. The deferred
// endCancelable that follows is then a no-op repeat.
func (s *session) writeReadyForQuery() {
	s.endCancelable()
	status := s.transactionStatus()
	if status == statusIdle {
		s.writePendingNotifications()
	}
	s.w.readyForQuery(status)
}

// reportTransactionCompletionError is the shared simple/extended commit
// boundary. The runtime has already selected its final transaction state, so
// this reports the exact typed failure without marking that completed
// transaction failed or poisoning a later independent statement.
func (s *session) reportTransactionCompletionError(err error) {
	s.w.errorResponse(asPGError(err))
}

func (s *session) preflightSimpleQuery(src string) (bool, error) {
	iter := statementIterator{src: src, check: s.cancelCheck}
	count := 0
	var first statementKind
	catalogSQL := false
	ddl := false
	dml := false
	notifyOp := false
	sessionChange := false
	txCount := 0
	beginCount := 0
	terminalCount := 0
	terminalAt := 0
	for {
		text, ok, err := iter.next()
		if err != nil {
			return false, err
		}
		if !ok {
			break
		}
		count++
		if count > maxSimpleStatements {
			return false, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"a simple Query message may contain at most %d non-empty statements",
				maxSimpleStatements))
		}
		kind, _, err := classifyCancelable(text, s.cancelCheck)
		if err != nil {
			return false, err
		}
		if count == 1 {
			first = kind
		}
		switch kind {
		case kindSelect:
			catalogSQL = true
		case kindCatalogSQL:
			catalogSQL = true
			scan := newScanner(text, s.cancelCheck)
			word := scan.word()
			if scan.cancelErr != nil {
				return false, scan.cancelErr
			}
			if isCatalogDDLWord(word) && !isTempTableDDLText(text) {
				ddl = true
			} else if eqFoldASCIIUpper(word, "SET") || eqFoldASCIIUpper(word, "RESET") {
				// SET ROLE / RESET ROLE modify session state without opening
				// an implicit transaction.
			} else {
				dml = true
			}
		case kindSet, kindReset, kindDiscard:
			sessionChange = true
		case kindListen, kindUnlisten, kindNotify:
			notifyOp = true
		case kindBegin:
			txCount++
			beginCount++
		case kindCommit, kindRollback:
			txCount++
			terminalCount++
			terminalAt = count
		case kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint:
			// Savepoint commands are non-terminal members of a transaction
			// block: they may appear between BEGIN and a final COMMIT/ROLLBACK,
			// including ROLLBACK TO recovering a failed transaction mid-batch.
			txCount++
		}
	}
	if dml && autocommitWrites(s.sql) {
		if count != 1 || s.sql.State() != sqldriver.SessionIdle {
			return false, newError(sqlstateFeatureNotSupported,
				"distributed writes require one statement in auto-commit mode")
		}
		return false, nil
	}
	if count <= 1 {
		if directAutocommit(s.sql) {
			return false, nil
		}
		// A simple DML Query is an implicit transaction even when it carries
		// one statement. Wrapping that mutation matters for
		// cancellation: a CancelRequest observed after DML has staged its
		// result but before CommandComplete can still roll the mutation back.
		// DDL is the deliberate exception because the catalog cannot publish it
		// through the transaction overlay.
		return count == 1 && s.sql.State() == sqldriver.SessionIdle && dml, nil
	}
	if ddl {
		return false, newError(sqlstateFeatureNotSupported,
			"DDL must be the only non-empty statement in a simple Query message").
			withHint("send each CREATE, ALTER, DROP, or TRUNCATE statement in its own Query message")
	}
	if txCount != 0 {
		state := s.sql.State()
		switch {
		case state == sqldriver.SessionIdle && first != kindBegin:
			return false, newError(sqlstateFeatureNotSupported,
				"a multi-statement transaction command must begin with BEGIN")
		case state != sqldriver.SessionIdle && beginCount != 0:
			return false, newError(sqlstateFeatureNotSupported,
				"BEGIN cannot appear inside an active transaction")
		case beginCount > 1:
			return false, newError(sqlstateFeatureNotSupported,
				"a simple Query message may open at most one explicit transaction")
		case terminalCount > 1:
			return false, newError(sqlstateFeatureNotSupported,
				"a simple Query message may contain at most one terminal COMMIT or ROLLBACK")
		case terminalCount == 1 && terminalAt != count:
			return false, newError(sqlstateFeatureNotSupported,
				"COMMIT or ROLLBACK must be the final statement in this simple Query message")
		}
		return false, nil
	}
	// As in PostgreSQL, the statements of one Query message outside a block
	// form one implicit transaction: a SET in it is undone if a later
	// statement fails, SET LOCAL lasts to the end of the message, and SET
	// TRANSACTION applies to it.
	return s.sql.State() == sqldriver.SessionIdle && (catalogSQL || notifyOp || sessionChange), nil
}

func (s *session) destroyUnnamed() {
	changed := false
	if stmt := s.statements[""]; stmt != nil {
		s.closePortalsOf(stmt)
		stmt.release()
		delete(s.statements, "")
		s.statementBytes -= stmt.retainedBytes
		s.statementBindBytes -= stmt.bindBytes
		changed = true
	}
	if p := s.portals[""]; p != nil {
		delete(s.portals, "")
		s.portalBytes -= p.retainedBytes
		s.recyclePortal(p)
		changed = true
	}
	if changed {
		_ = s.syncConnMem()
	}
}

// runSimple executes one statement of a simple query, in text format
// throughout, as the protocol requires: the simple query message has no place
// to request a format, so every column is text.
func (s *session) runSimple(text string) error {
	stmt, release, err := s.prepareSimple(text)
	if err != nil {
		return err
	}
	// An uncached simple-query statement is not retained, so its plan is
	// released as soon as the rows are gone; a borrowed cache hit runs
	// under a no-op release instead.
	defer release()

	if stmt.kind == kindEmpty {
		s.w.emptyQueryResponse()
		return nil
	}
	p := s.simplePortal
	if p == nil {
		p = new(portal)
		s.simplePortal = p
	}
	p.session, p.stmt = s, stmt
	defer func() { p.release(); *p = portal{} }()
	if (stmt.runtime != nil && stmt.runtime.NumParams() != 0) ||
		((stmt.kind == kindPGNotify || stmt.kind == kindSettingSelect) && stmt.wireParams != 0) {
		return newError(sqlstateSyntaxError,
			"a statement with placeholders cannot be run through the simple query "+
				"protocol; use Parse and Bind, which every client library exposes")
	}
	if len(stmt.cols) != 0 {
		if err := s.w.preparedRowDescription(stmt, nil); err != nil {
			return err
		}
	}
	return s.execute(p, 0)
}

// prepare turns statement text into a prepared statement, classifying it first
// so that a refusal carries the right SQLSTATE.
func (s *session) prepare(
	name string,
	text string,
	declaredOIDs []int32,
) (*prepared, error) {
	valid, err := validUTF8Cancelable(text, s.cancelCheck)
	if err != nil {
		return nil, s.backendError(err, text)
	}
	if !valid {
		return nil, newError(sqlstateCharacterNotInRepertoire,
			"SQL text is not valid UTF-8")
	}
	kind, reason, err := classifyCancelable(text, s.cancelCheck)
	if err != nil {
		return nil, s.backendError(err, text)
	}
	p := &prepared{name: name, sql: text, kind: kind}
	switch kind {
	case kindEmpty:
		return p, nil

	case kindCatalogSQL:

	case kindBegin, kindCommit, kindRollback:
		mode, err := parseTransactionCommandCancelable(
			text, kind, s.cancelCheck,
		)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.txMode = mode
		switch kind {
		case kindBegin:
			p.tag = "BEGIN"
		case kindCommit:
			p.tag = "COMMIT"
		case kindRollback:
			p.tag = "ROLLBACK"
		}
		return p, nil

	case kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint:
		name, err := parseSavepointCommandCancelable(
			text, kind, s.cancelCheck,
		)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.savepointName = name
		switch kind {
		case kindSavepoint:
			p.tag = "SAVEPOINT"
		case kindReleaseSavepoint:
			p.tag = "RELEASE"
		case kindRollbackToSavepoint:
			// PostgreSQL reports ROLLBACK for ROLLBACK TO SAVEPOINT.
			p.tag = "ROLLBACK"
		}
		return p, nil

	case kindUnknown:
		if reason != "" {
			return nil, newError(sqlstateSyntaxError, reason)
		}
		return nil, newError(sqlstateSyntaxError,
			"this statement does not begin with a keyword this server recognizes").
			withHint("the SQL surface is SELECT, INSERT, UPDATE, DELETE, CREATE TABLE, " +
				"CREATE INDEX, transactions, savepoints, SET, RESET, SHOW, and DISCARD")

	case kindSet, kindReset:
		var cmd setCommand
		var err error
		if kind == kindSet {
			cmd, err = parseSetCancelable(text, s.cancelCheck)
		} else {
			cmd, err = parseResetCancelable(text, s.cancelCheck)
		}
		if err != nil {
			return nil, s.backendError(err, text)
		}
		if converted, ok, err := transactionParameterSet(cmd); err != nil {
			return nil, s.backendError(err, text)
		} else if ok {
			cmd = converted
		}
		if !cmd.all && cmd.transaction == nil {
			if _, err := resolveSettable(cmd.name); err != nil {
				return nil, err
			}
		}
		p.set, p.tag = cmd, "SET"
		if kind == kindReset {
			p.tag = "RESET"
		}
		return p, nil

	case kindShow:
		name, err := parseShowCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		if setting, err := resolveSetting(name); err == nil && setting.class == settingCustom {
			// A placeholder's value, and whether it exists at all, is read
			// when the statement executes: a SET earlier in the same batch
			// or before Execute may define it.
			p.showTransaction = setting.name
			p.fixed = &fixedResult{cols: textCols(setting.name), tag: "SHOW"}
			p.cols, p.tag = p.fixed.cols, p.fixed.tag
			return p, nil
		}
		fixed, err := s.showResult(name)
		if err != nil {
			return nil, err
		}
		p.fixed, p.cols, p.tag = fixed, fixed.cols, fixed.tag
		if isTransactionShowParameter(name) {
			p.showTransaction = strings.ToLower(name)
		}
		return p, nil

	case kindDiscard:
		if err := parseDiscardCancelable(text, s.cancelCheck); err != nil {
			return nil, s.backendError(err, text)
		}
		p.tag = "DISCARD"
		return p, nil

	case kindDeallocate:
		name, all, err := parseDeallocateCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.deallocateName = name
		p.deallocateAll = all
		if all {
			p.tag = "DEALLOCATE ALL"
		} else {
			p.tag = "DEALLOCATE"
		}
		return p, nil

	case kindCopy:
		cmd, err := parseCopyCommand(text)
		if err != nil {
			return nil, err
		}
		p.copy = cmd
		return p, nil

	case kindListen:
		cmd, err := parseListenCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.notify = cmd
		p.tag = "LISTEN"
		return p, nil

	case kindUnlisten:
		cmd, err := parseUnlistenCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.notify = cmd
		p.tag = "UNLISTEN"
		return p, nil

	case kindNotify:
		cmd, err := parseNotifyCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.notify = cmd
		p.tag = "NOTIFY"
		return p, nil
	}

	// A SELECT tries pg_notify() and the compatibility shim before the stored-row front end.
	if kind == kindSelect {
		if pgCmd, wireParams, ok, err := parsePGNotifySelectCancelable(text, s.cancelCheck); err != nil {
			return nil, s.backendError(err, text)
		} else if ok {
			p.kind = kindPGNotify
			p.pgNotify = pgCmd
			p.wireParams = wireParams
			if wireParams > 0 {
				p.paramTypes = make([]sqldriver.ParamType, wireParams)
				for i := range p.paramTypes {
					p.paramTypes[i] = sqldriver.ParamTypeText
				}
			}
			p.cols = []column{{name: pgCmd.alias, typ: typeVoid}}
			p.tag = "SELECT 1"
			return p, nil
		}
		if calls, wireParams, ok, err := parseSettingSelectCancelable(text, s.cancelCheck); err != nil {
			return nil, s.backendError(err, text)
		} else if ok {
			p.kind = kindSettingSelect
			p.settingCalls = calls
			p.wireParams = wireParams
			if wireParams > 0 {
				p.paramTypes = make([]sqldriver.ParamType, wireParams)
				for i := range p.paramTypes {
					p.paramTypes[i] = sqldriver.ParamTypeText
				}
			}
			p.cols = make([]column, len(calls))
			for i, call := range calls {
				p.cols[i] = column{name: call.alias, typ: typeText}
			}
			p.tag = "SELECT 1"
			return p, nil
		}
		shim := shimFunctions{
			session:     s,
			database:    s.database,
			user:        s.user,
			currentUser: s.currentUser,
			pid:         s.pid,
			server:      s.server,
		}
		fixed, ok, err := shim.parseFixedSelectCancelable(
			text, s.cancelCheck,
		)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		if ok {
			p.fixed, p.cols, p.tag = &fixed, fixed.cols, fixed.tag
			return p, nil
		}
	}
	// Numbered parameters are rewritten to this dialect's '?' before the parser
	// ever sees them; see command.go for why that happens here rather than in
	// the parser. The rewrite preserves byte offsets, so the error reported
	// below still points at the byte the client wrote.
	lowered, order, highest, err := rewriteNumberedParameters(
		text, s.cancelCheck,
	)
	if err != nil {
		return nil, s.backendError(err, text)
	}
	// Resolve the one wire namespace before Prepare: a failed Prepare can
	// poison an embedded transaction and must never be retried in that state.
	if strings.Contains(lowered, ".") {
		publicSQL, changed, lowerErr := lowerPublicRelations(lowered, s.cancelCheck)
		if lowerErr != nil {
			return nil, asPGErrorIn(lowerErr, text)
		}
		if changed {
			lowered = publicSQL
		}
	}
	p.lowered = lowered
	parameterTypes := declaredOccurrenceTypes(declaredOIDs, order)
	var runtime BackendStatement
	if typed, ok := s.sql.(BackendSessionParameterPreparer); ok &&
		len(parameterTypes) != 0 {
		runtime, err = typed.PrepareWithParameterTypes(
			s.operationContext(), lowered, parameterTypes,
		)
	} else {
		runtime, err = s.sql.Prepare(s.operationContext(), lowered)
	}
	if err != nil {
		// The catalog shim engages only here, behind the front end's own
		// refusal: a statement the runtime accepted never reaches it, so
		// the successful path's behavior and allocation profile are
		// untouched, and a refused statement pays one recognition attempt
		// on an already-failed cold path. An unrecognized statement keeps
		// the runtime's original error unchanged. See catalog_shim.go.
		fixed, ok, shimErr := s.catalogShim(text, s.cancelCheck)
		if shimErr != nil {
			return nil, asPGErrorIn(shimErr, text)
		}
		if ok {
			p.fixed, p.cols, p.tag = fixed, fixed.cols, fixed.tag
			if fixed.discovery != nil {
				p.wireParams = highest
			}
			return p, nil
		}
		return nil, s.backendError(err, text)
	}
	p.runtime = runtime
	p.paramOrder = order
	p.wireParams = runtime.NumParams()
	if order != nil {
		p.wireParams = highest
	}
	if order != nil && len(order) != runtime.NumParams() {
		p.release()
		return nil, newError(sqlstateInternalError,
			"the numbered-parameter rewrite and the SQL runtime disagree about the placeholder count")
	}
	if p.wireParams > maxParameters {
		p.release()
		return nil, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"a PostgreSQL prepared statement may hold at most %d parameters",
			maxParameters))
	}
	if err := configureRuntimeParams(p); err != nil {
		p.release()
		return nil, err
	}
	if p.wireParams > 0 {
		s.inferColumnParamOIDs(p, lowered)
	}
	p.typedResults = s.typedResults
	if runtime.ReturnsRows() {
		p.cols = columnsFor(nil, runtime.Columns(), runtime.AppendSchema(nil))
		s.enrichResultColumns(p.cols, lowered, s.typedResults)
	}
	if ep, ok := s.sql.(BackendCatalogEpoch); ok {
		p.catalogEpoch = ep.CatalogEpoch()
	}
	return p, nil
}

func (s *session) catalogEpochCurrent(p *prepared) bool {
	if p == nil || p.catalogEpoch == 0 {
		return true
	}
	ep, ok := s.sql.(BackendCatalogEpoch)
	return !ok || ep.CatalogEpoch() == p.catalogEpoch
}

func configureRuntimeParams(p *prepared) error {
	if p == nil || p.runtime == nil || p.wireParams == 0 {
		return nil
	}
	p.paramKinds = make([]sqldriver.ParamKind, p.wireParams)
	for occurrence := 0; occurrence < p.runtime.NumParams(); occurrence++ {
		wire := occurrence
		if p.paramOrder != nil {
			wire = p.paramOrder[occurrence] - 1
		}
		role := p.runtime.ParamKind(occurrence)
		if wire < 0 || wire >= len(p.paramKinds) ||
			role == sqldriver.ParamInvalid {
			return newError(sqlstateInternalError,
				"the SQL runtime returned invalid parameter metadata")
		}
		if existing := p.paramKinds[wire]; existing != sqldriver.ParamInvalid &&
			existing != role {
			return newError(sqlstateDatatypeMismatch, fmt.Sprintf(
				"parameter $%d is used as both a JSON document and a scalar", wire+1)).
				withHint("use separate parameters for whole-document writes and scalar predicates")
		}
		p.paramKinds[wire] = role
		if role == sqldriver.ParamDocument {
			position := p.runtime.ParamPosition(occurrence)
			if position >= 0 {
				if p.paramPositions == nil {
					p.paramPositions = make([]int, p.wireParams)
				}
				encoded := position + 1
				if p.paramPositions[wire] == 0 ||
					encoded < p.paramPositions[wire] {
					p.paramPositions[wire] = encoded
				}
			}
		}
	}

	// PostgreSQL transforms contextual expressions before it applies the final
	// unknown-target-to-text rule. A numbered parameter may have been rewritten
	// into several runtime occurrences, so preserve that semantic ordering rather
	// than letting authored source order make a target-list default win.
	typer, hasTypes := p.runtime.(BackendStatementParamTyper)
	positioner, hasTypePositions := p.runtime.(BackendStatementParamTypePositioner)
	defaulter, hasTargetDefaults := p.runtime.(BackendStatementParamTypeTargetDefaulter)
	if hasTypes {
		passes := 1
		if hasTargetDefaults {
			passes = 2
		}
		for pass := 0; pass < passes; pass++ {
			wantTargetDefault := pass == 1
			for occurrence := 0; occurrence < p.runtime.NumParams(); occurrence++ {
				if hasTargetDefaults &&
					defaulter.ParamTypeTargetDefault(occurrence) != wantTargetDefault {
					continue
				}
				wire := occurrence
				if p.paramOrder != nil {
					wire = p.paramOrder[occurrence] - 1
				}
				if err := configureRuntimeParamType(
					p, typer, positioner, hasTypePositions, occurrence, wire,
				); err != nil {
					return err
				}
			}
		}
	}
	for i := range p.paramKinds {
		if p.paramKinds[i] == sqldriver.ParamInvalid {
			// Numbered placeholders may leave gaps (for example, a statement
			// using only $2). PostgreSQL still requires Bind to send $1, but its
			// unused bytes need no document-specific decoding.
			p.paramKinds[i] = sqldriver.ParamScalar
		}
	}
	return nil
}

func configureRuntimeParamType(
	p *prepared,
	typer BackendStatementParamTyper,
	positioner BackendStatementParamTypePositioner,
	hasTypePositions bool,
	occurrence int,
	wire int,
) error {
	inferred := typer.ParamType(occurrence)
	switch inferred {
	case sqldriver.ParamTypeUnspecified:
		return nil
	case sqldriver.ParamTypeBool,
		sqldriver.ParamTypeText,
		sqldriver.ParamTypeVarchar,
		sqldriver.ParamTypeName,
		sqldriver.ParamTypeBPChar,
		sqldriver.ParamTypeOther:
		// Exact analyzed domains supported by the shared runtime.
	default:
		return newError(sqlstateInternalError,
			"the SQL runtime returned invalid parameter type metadata")
	}
	if wire < 0 || wire >= len(p.paramKinds) ||
		p.paramKinds[wire] != sqldriver.ParamScalar {
		return newError(sqlstateDatatypeMismatch, fmt.Sprintf(
			"parameter $%d is used as both a JSON document and %s", wire+1, inferred))
	}
	if p.paramTypes == nil {
		p.paramTypes = make([]sqldriver.ParamType, p.wireParams)
	}
	position := -1
	if hasTypePositions {
		position = positioner.ParamTypePosition(occurrence)
	}
	if existing := p.paramTypes[wire]; existing != sqldriver.ParamTypeUnspecified &&
		existing != inferred {
		err := newError(sqlstateAmbiguousParameter, fmt.Sprintf(
			"inconsistent types deduced for parameter $%d", wire+1)).
			withDetail(existing.String() + " versus " + inferred.String())
		if position >= 0 {
			err.position = charPosition(p.sql, position)
		}
		return err
	}
	p.paramTypes[wire] = inferred
	if position >= 0 {
		if p.paramTypePositions == nil {
			p.paramTypePositions = make([]int, p.wireParams)
		}
		encoded := position + 1
		if p.paramTypePositions[wire] == 0 || encoded < p.paramTypePositions[wire] {
			p.paramTypePositions[wire] = encoded
		}
	}
	return nil
}

// declaredOccurrenceTypes expands Parse's wire-parameter declarations onto
// the positional placeholders the shared SQL runtime sees after $n rewriting.
// It allocates only when at least one declaration belongs to the BOOL or
// string categories the query analyzer models. A nil result preserves the
// legacy backend Prepare call and its allocation profile.
func declaredOccurrenceTypes(
	declaredOIDs []int32,
	order []int,
) []sqldriver.ParamType {
	if len(declaredOIDs) == 0 || len(order) == 0 {
		return nil
	}
	hasType := false
	for _, wire := range order {
		if wire <= 0 || wire > len(declaredOIDs) {
			continue
		}
		if declaredParamType(declaredOIDs[wire-1]) != sqldriver.ParamTypeUnspecified {
			hasType = true
			break
		}
	}
	if !hasType {
		return nil
	}
	parameterTypes := make([]sqldriver.ParamType, len(order))
	for occurrence, wire := range order {
		if wire > 0 && wire <= len(declaredOIDs) {
			parameterTypes[occurrence] = declaredParamType(declaredOIDs[wire-1])
		}
	}
	return parameterTypes
}

func declaredParamType(oid int32) sqldriver.ParamType {
	switch oid {
	case oidBool:
		return sqldriver.ParamTypeBool
	case oidText:
		return sqldriver.ParamTypeText
	case oidVarchar:
		return sqldriver.ParamTypeVarchar
	case oidName:
		return sqldriver.ParamTypeName
	case oidBPChar:
		return sqldriver.ParamTypeBPChar
	case 0, oidUnknown:
		return sqldriver.ParamTypeUnspecified
	default:
		// A concrete declaration outside the bounded BOOL/string model must
		// remain concrete during analysis. Otherwise a BOOL/TEXT operator can
		// infer through it and fail later with a generic compatibility error.
		return sqldriver.ParamTypeOther
	}
}

// isTransactionShowParameter reports the SHOW parameters that describe the
// open transaction, which are read when the statement executes rather than
// when it is prepared.
func isTransactionShowParameter(name string) bool {
	switch len(name) {
	case 21:
		return eqFoldASCIIUpper(name, "TRANSACTION_ISOLATION") || eqFoldASCIIUpper(name, "TRANSACTION_READ_ONLY")
	case 22:
		return eqFoldASCIIUpper(name, "TRANSACTION_DEFERRABLE")
	default:
		return false
	}
}

// showResult builds the one-row, one-column result SHOW returns.
func (s *session) showResult(name string) (*fixedResult, error) {
	// Outside a block each statement is a transaction of its own, begun
	// with the session's default modes, so those are what SHOW reports.
	inBlock := s.sql != nil && s.sql.State() != sqldriver.SessionIdle
	if eqFoldASCIIUpper(name, "TRANSACTION_READ_ONLY") {
		on := s.boolParam("default_transaction_read_only")
		if inBlock {
			on = s.transactionReadOnly
		}
		return &fixedResult{cols: textCols("transaction_read_only"), rows: [][]*string{{strPtr(boolSetting(on))}}, tag: "SHOW"}, nil
	}
	if eqFoldASCIIUpper(name, "TRANSACTION_DEFERRABLE") {
		on := s.boolParam("default_transaction_deferrable")
		if inBlock {
			on = s.transactionDeferrable
		}
		return &fixedResult{cols: textCols("transaction_deferrable"), rows: [][]*string{{strPtr(boolSetting(on))}}, tag: "SHOW"}, nil
	}
	if eqFoldASCIIUpper(name, "TRANSACTION_ISOLATION") {
		level, uncommitted, _ := parseIsolationName(s.params["default_transaction_isolation"])
		if inBlock {
			level, uncommitted = s.transactionIsolation, s.transactionUncommitted
		}
		return &fixedResult{cols: textCols("transaction_isolation"), rows: [][]*string{{strPtr(isolationName(level, uncommitted))}}, tag: "SHOW"}, nil
	}
	if eqFoldASCIIUpper(name, "ALL") {
		result := &fixedResult{
			cols: []column{
				{name: "name", typ: typeText},
				{name: "setting", typ: typeText},
				{name: "description", typ: typeText},
			},
			tag: "SHOW",
		}
		for canonical, p := range parameters {
			if p.setting != nil && p.setting.Flags&settings.FlagNoShowAll != 0 {
				continue
			}
			value := s.params[canonical]
			desc := p.why
			if p.setting != nil {
				desc = p.setting.Short
			}
			result.rows = append(result.rows, []*string{
				strPtr(canonical), strPtr(value), strPtr(desc),
			})
		}
		sortRowsByFirstColumn(result.rows)
		return result, nil
	}
	setting, resolveErr := resolveSetting(name)
	if resolveErr != nil {
		// SHOW never creates a placeholder, so an invalid custom name is
		// simply not there: PostgreSQL's find_option reports 42704.
		return nil, unrecognizedParameter(name)
	}
	canonical := setting.name
	switch setting.class {
	case settingUnprovided:
		return nil, unsupportedParameter(name)
	case settingCustom:
		// A placeholder exists once SET, RESET or set_config has named it.
		if _, ok := s.params[canonical]; !ok {
			return nil, unrecognizedParameter(name)
		}
	}
	value := s.params[canonical]
	return &fixedResult{
		cols: []column{{name: canonical, typ: typeText}},
		rows: [][]*string{{strPtr(value)}},
		tag:  "SHOW",
	}, nil
}

func strPtr(s string) *string { return &s }

// sortRowsByFirstColumn keeps SHOW ALL deterministic. Go's map iteration is
// randomized, and a result set whose row order changed between calls would make
// every test of it flaky and every diff of its output noise.
func sortRowsByFirstColumn(rows [][]*string) {
	slices.SortFunc(rows, func(a, b []*string) int { return strings.Compare(*a[0], *b[0]) })
}

// execute runs a portal for up to limit rows, writing DataRows and finishing
// with either CommandComplete or PortalSuspended.
//
// limit is Execute's row maximum; zero means every remaining row.
func (s *session) execute(p *portal, limit int32) error {
	stmt := p.stmt
	if s.sql != nil && s.sql.State() == sqldriver.SessionFailedTransaction &&
		stmt.kind != kindCommit && stmt.kind != kindRollback &&
		stmt.kind != kindRollbackToSavepoint {
		return asPGError(sqldriver.ErrTransactionFailed)
	}
	if s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction &&
		stmt.kind != kindCommit && stmt.kind != kindRollback {
		if checker, ok := s.sql.(BackendSessionTransactionChecker); ok {
			if err := checker.CheckTransaction(s.operationContext()); err != nil {
				return s.backendError(err, stmt.sql)
			}
		}
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if stmt.kind.takesSnapshot() && s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction {
		s.transactionUsed = true
	}
	switch {
	case stmt.kind == kindSet || stmt.kind == kindReset:
		if err := s.applySet(stmt.set); err != nil {
			return err
		}
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindDiscard:
		if s.sql != nil && s.sql.State() != sqldriver.SessionIdle {
			return newError(sqlstateActiveSQLTransaction,
				"DISCARD ALL cannot run inside a transaction block")
		}
		// DISCARD is honoured rather than ignored, because everything it names
		// that exists here really is discardable: the prepared statements and
		// the portals. A client pooling connections uses it to be sure it got a
		// clean one, and a server that answered "DISCARD" without discarding
		// would be answering a question about state with a lie. The read policy
		// and staleness are reset with them: a pooled connection must not hand
		// the next borrower follower or stale reads it never asked for.
		if err := s.resetReadSettings(); err != nil {
			return err
		}
		// DISCARD ALL includes RESET ALL, which also empties custom
		// placeholders, so a pooled connection carries no setting from its
		// previous borrower.
		if err := s.applySet(setCommand{all: true, reset: true}); err != nil {
			return err
		}
		s.discardAll()
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindDeallocate:
		if stmt.deallocateAll {
			s.deallocateAllStatements(stmt)
		} else {
			target, ok := s.statements[stmt.deallocateName]
			if !ok {
				return newError(sqlstateInvalidStatementName,
					fmt.Sprintf("prepared statement %q does not exist", stmt.deallocateName))
			}
			if target != stmt {
				s.closePortalsOf(target)
			}
			target.release()
			delete(s.statements, stmt.deallocateName)
			s.statementBytes -= target.retainedBytes
			s.statementBindBytes -= target.bindBytes
			_ = s.syncConnMem()
		}
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindCopy:
		return s.executeCopy(stmt.copy)

	case stmt.kind == kindListen:
		return s.executeListen(stmt.notify)

	case stmt.kind == kindUnlisten:
		return s.executeUnlisten(stmt.notify)

	case stmt.kind == kindNotify:
		return s.executeNotify(stmt.notify)

	case stmt.kind == kindPGNotify:
		return s.executePGNotify(p, limit)

	case stmt.kind == kindSettingSelect:
		return s.executeSettingSelect(p)

	case stmt.fixed != nil:
		return s.executeFixed(p, limit)

	case stmt.kind == kindBegin || stmt.kind == kindCommit || stmt.kind == kindRollback:
		return s.executeTransaction(stmt)

	case isSavepointCommandKind(stmt.kind):
		return s.executeSavepoint(stmt)

	case stmt.runtime != nil && stmt.runtime.ReturnsRows():
		return s.executeRuntimeQuery(p, limit)

	case stmt.runtime != nil:
		return s.executeRuntimeExec(p)
	}

	_ = s.takeCancel()
	s.w.emptyQueryResponse()
	return nil
}

func (s *session) executeTransaction(stmt *prepared) error {
	defer s.syncTransactionReadPolicy()
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	var err error
	tag := stmt.tag
	switch stmt.kind {
	case kindBegin:
		mode, defaults := stmt.txMode, s.defaultTransactionMode()
		txOpts := sqldriver.TxOptions{ReadOnly: mode.readOnly, Isolation: mode.isolation}
		uncommitted := mode.uncommitted
		if txOpts.Isolation == sqldriver.IsolationDefault {
			txOpts.Isolation, uncommitted = defaults.isolation, defaults.uncommitted
		}
		if !mode.accessSet {
			txOpts.ReadOnly = defaults.readOnly
		}
		deferrable := mode.deferrable
		if !mode.deferrableSet {
			deferrable = defaults.deferrable
		}
		err = s.sql.Begin(s.operationContext(), txOpts)
		if err == nil {
			s.transactionIsolation = txOpts.Isolation
			s.transactionUncommitted = uncommitted
			s.transactionReadOnly = txOpts.ReadOnly
			s.transactionDeferrable = deferrable
			s.transactionUsed = false
			s.beginBlockClock()
		}
	case kindCommit:
		s.closeRuntimePortals()
		err = s.sql.Commit(s.operationContext())
		if errors.Is(err, sqldriver.ErrTransactionFailed) {
			// PostgreSQL treats COMMIT in an aborted transaction as a rollback
			// and reports ROLLBACK rather than returning another transaction
			// error. The runtime has already discarded every staged write.
			err = nil
			tag = "ROLLBACK"
			s.restoreTxParams(true)
			s.discardTxNotifications()
		} else if err == nil {
			s.restoreTxParams(false)
			s.commitTxNotifications()
		} else {
			if s.sql.State() == sqldriver.SessionIdle {
				s.restoreTxParams(true)
			}
			s.discardTxNotifications()
		}
		s.implicitExtended = false
		s.endBlockClock()
	case kindRollback:
		s.closeRuntimePortals()
		err = s.sql.Rollback(s.operationContext())
		s.restoreTxParams(true)
		s.discardTxNotifications()
		s.implicitExtended = false
		s.endBlockClock()
	}
	pendingCancel := s.takeCancel()
	if err != nil {
		return s.backendError(err, stmt.sql)
	}
	if pendingCancel && stmt.kind == kindBegin {
		return s.cancelSuccessfulBegin(stmt)
	}
	s.w.commandComplete(tag)
	return nil
}

func (s *session) cancelSuccessfulBegin(stmt *prepared) error {
	rollbackErr := s.sql.Rollback(s.operationContext())
	if rollbackErr == nil {
		return s.queryCanceledError()
	}
	return asPGErrorIn(errors.Join(s.queryCanceledError(), rollbackErr), stmt.sql)
}

func (s *session) executeSavepoint(stmt *prepared) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	// Clone the mark name before it escapes into the typed session: simple
	// Query text is a view into the reader's reused body buffer, and the
	// savepoint stack must outlive that message.
	name := strings.Clone(stmt.savepointName)
	var err error
	switch stmt.kind {
	case kindSavepoint:
		err = s.sql.Savepoint(s.operationContext(), name)
		if err == nil {
			s.recordNotifySavepoint(name)
		}
	case kindReleaseSavepoint:
		err = s.sql.ReleaseSavepoint(s.operationContext(), name)
		if err == nil {
			if readOnly, ok := s.releaseNotifySavepoint(name); ok {
				err = s.restoreTransactionReadOnly(readOnly)
			}
		}
	case kindRollbackToSavepoint:
		// ROLLBACK TO recovers SessionFailedTransaction to SessionInTransaction
		// at the runtime; ReadyForQuery then reports T rather than E.
		err = s.sql.RollbackTo(s.operationContext(), name)
		if err == nil {
			if readOnly, ok := s.rollbackNotifySavepoint(name); ok {
				err = s.restoreTransactionReadOnly(readOnly)
			}
		}
	default:
		return newError(sqlstateInternalError, "invalid savepoint command kind")
	}
	_ = s.takeCancel()
	if err != nil {
		return s.backendError(err, stmt.sql)
	}
	s.w.commandComplete(stmt.tag)
	return nil
}

func (s *session) executeRuntimeExec(p *portal) error {
	kind := p.stmt.runtime.Kind()
	if p.state == portalExhausted {
		s.w.commandCompleteRuntime(kind, 0, p.stmt.sql)
		return nil
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	s.invalidateRuntimePortals(p)
	execStart := time.Now()
	result, err := p.stmt.runtime.Exec(p.operationContext(), p.args)
	if err != nil {
		_ = s.takeCancel()
		return s.backendError(err, p.stmt.sql)
	}
	sessionLocal := isSessionLocalStatement(p.stmt.runtime)
	if s.takeCancel() {
		if (!runtimeKindIsDDL(kind) || sessionLocal) && !autocommitWrites(s.sql) &&
			!(directAutocommit(s.sql) && s.sql.State() == sqldriver.SessionIdle) {
			return s.queryCanceledError()
		}
		// DDL's atomic catalog publication is the commit point and cannot
		// participate in the transaction overlay. Once it succeeds, a cancel
		// racing with the acknowledgement is consumed but cannot truthfully
		// turn that durable success into a 57014 failure.
	}
	p.state = portalExhausted
	if kind == sqlast.KindSetRole || kind == sqlast.KindResetRole {
		if provider, ok := s.sql.(BackendActiveRoleProvider); ok {
			s.activeRoleSet = provider.ActiveRole() != ""
		} else if kind == sqlast.KindSetRole {
			s.activeRoleSet = !isSetRoleNoneSQL(p.stmt.sql)
		} else {
			s.activeRoleSet = false
		}
		s.clearSimpleCache()
	} else if kind == sqlast.KindCreateRole || kind == sqlast.KindAlterRole ||
		kind == sqlast.KindDropRole || kind == sqlast.KindGrant || kind == sqlast.KindRevoke {
		s.clearSimpleCache()
	}
	if runtimeKindIsDDL(kind) && !sessionLocal {
		s.server.recordCatalogDDLWithProbe(p.stmt.sql, s.probeSequenceCurrval)
	}
	s.server.recordStatementStat(s.database, s.user, p.stmt.sql, time.Since(execStart), result.RowsAffected)
	s.w.commandCompleteRuntime(kind, result.RowsAffected, p.stmt.sql)
	return nil
}

// directPipelineEligible reports whether stmt is a plain autocommit mutation
// this backend can run on a borrowed, independent BackendSession instead of
// s.sql. It must return no rows (the caller already restricts to that case)
// and must not be schema DDL or session-role control, which must execute
// directly on s.sql.
func directPipelineEligible(sqlSession BackendSession, stmt *prepared) bool {
	if stmt == nil || stmt.runtime == nil || stmt.runtime.ReturnsRows() || isSessionLocalStatement(stmt.runtime) {
		return false
	}
	if !autocommitWrites(sqlSession) && !directAutocommit(sqlSession) {
		return false
	}
	kind := stmt.runtime.Kind()
	// A routine can depend on session state and touch more than one key.
	if runtimeKindIsDDL(kind) || kind == sqlast.KindCloseCursor || kind == sqlast.KindCall || kind == sqlast.KindDo || kind == sqlast.KindMerge || kind == sqlast.KindSetRole || kind == sqlast.KindResetRole {
		return false
	}
	return true
}

func (s *session) canDeferPipeline(stmt *prepared) bool {
	return stmt != nil && stmt.pipelineDeferred && !s.activeRoleSet &&
		(s.sql == nil || s.sql.State() == sqldriver.SessionIdle)
}

// acquireDirectSession returns a spare backend session for a pipelined write,
// reusing one released by an earlier completed write when available and
// otherwise creating a new one up to directPipelineDepth. A nil, nil result
// means the pool is at capacity; the caller falls back to the ordinary
// synchronous path rather than wait, so a single connection never queues more
// concurrent direct writes than the backend provisioned lanes for.
func (s *session) acquireDirectSession() (*directPooledSession, error) {
	if s.directPool == nil {
		s.directPool = make(chan *directPooledSession, directPipelineDepth)
	}
	select {
	case pooled := <-s.directPool:
		return pooled, nil
	default:
	}
	if s.directCreated >= directPipelineDepth {
		return nil, nil
	}
	sess, err := s.server.backend.NewSession(s.operationContext(), SessionIdentity{User: s.user, Database: s.database})
	if err != nil {
		return nil, err
	}
	s.directCreated++
	return &directPooledSession{sess: sess}, nil
}

func analyzeDirectPipelineSpec(lowered string) directPipelineSpec {
	parsed, err := sqlast.ParseStatement(lowered)
	if err != nil || parsed == nil {
		return directPipelineSpec{}
	}
	extractOperand := func(op sqlast.Operand) (directPipelineKeySource, int, directPipelineKey) {
		switch op.Kind {
		case sqlast.OperandParam:
			return directPipelineKeyParam, op.Ordinal, directPipelineKey{}
		case sqlast.OperandString:
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindString, str: op.Text}
		case sqlast.OperandNumber:
			return directPipelineKeyLiteral, 0, parseNumericPipelineKey(op.Text)
		case sqlast.OperandBool:
			var b uint64
			if op.Bool {
				b = 1
			}
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindBool, u64: b}
		case sqlast.OperandNull:
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindNull}
		default:
			return directPipelineKeyUnknown, 0, directPipelineKey{}
		}
	}
	extractWhereEq := func(sel *sqlast.SelectStmt) (string, directPipelineKeySource, int, directPipelineKey) {
		if sel == nil || sel.Where == nil || len(sel.From) != 1 || sel.Where.Kind != sqlast.ExprCompare || sel.Where.Op != sqlast.OpEq || sel.Where.RightPath != nil || sel.Where.Subquery != nil || sel.Where.Path == nil || len(sel.Where.Path.Segments) != 1 || sel.Where.Path.Segments[0].IsIndex {
			return "", directPipelineKeyUnknown, 0, directPipelineKey{}
		}
		src, param, lit := extractOperand(sel.Where.Value)
		if src == directPipelineKeyUnknown {
			return "", directPipelineKeyUnknown, 0, directPipelineKey{}
		}
		return asciiLowerIfUpper(sel.Where.Path.Segments[0].Key), src, param, lit
	}
	switch parsed.Kind {
	case sqlast.KindInsert:
		ins := parsed.Insert
		if ins == nil || ins.Source != nil || len(ins.Rows) != 1 || ins.HasConflictAction() || len(ins.Columns) == 0 || len(ins.Rows[0].Values) != len(ins.Columns) || len(ins.Rows[0].Exprs) != 0 {
			return directPipelineSpec{table: asciiLowerIfUpper(parsed.Table()), kind: parsed.Kind}
		}
		if ins.Columns[0] == nil || len(ins.Columns[0].Segments) != 1 || ins.Columns[0].Segments[0].IsIndex {
			return directPipelineSpec{table: asciiLowerIfUpper(ins.Table), kind: parsed.Kind}
		}
		src, param, lit := extractOperand(ins.Rows[0].Values[0])
		return directPipelineSpec{
			table:      asciiLowerIfUpper(ins.Table),
			kind:       sqlast.KindInsert,
			keyCol:     asciiLowerIfUpper(ins.Columns[0].Segments[0].Key),
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	case sqlast.KindUpdate:
		upd := parsed.Update
		if upd == nil {
			return directPipelineSpec{}
		}
		col, src, param, lit := extractWhereEq(upd.Filter)
		return directPipelineSpec{
			table:      asciiLowerIfUpper(upd.Table),
			kind:       sqlast.KindUpdate,
			keyCol:     col,
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	case sqlast.KindDelete:
		del := parsed.Delete
		if del == nil {
			return directPipelineSpec{}
		}
		col, src, param, lit := extractWhereEq(del.Filter)
		return directPipelineSpec{
			table:      asciiLowerIfUpper(del.Table),
			kind:       sqlast.KindDelete,
			keyCol:     col,
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	default:
		return directPipelineSpec{table: asciiLowerIfUpper(parsed.Table()), kind: parsed.Kind}
	}
}

func parseNumericPipelineKey(s string) directPipelineKey {
	start, end := 0, len(s)
	for start < end && isPGWhitespace(s[start]) {
		start++
	}
	for end > start && isPGWhitespace(s[end-1]) {
		end--
	}
	s = s[start:end]
	if len(s) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	neg := false
	num := s
	switch num[0] {
	case '-':
		neg = true
		num = num[1:]
	case '+':
		num = num[1:]
	}
	if len(num) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	dot := -1
	for i := 0; i < len(num); i++ {
		b := num[i]
		if b >= '0' && b <= '9' {
			continue
		}
		if b == '.' && dot < 0 {
			dot = i
			continue
		}
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	intPart := num
	if dot >= 0 {
		intPart = num[:dot]
		fracPart := num[dot+1:]
		for len(fracPart) > 0 && fracPart[len(fracPart)-1] == '0' {
			fracPart = fracPart[:len(fracPart)-1]
		}
		if len(fracPart) > 0 {
			trimmed := s
			if trimmed[0] == '+' {
				trimmed = trimmed[1:]
			}
			for len(trimmed) > 0 && trimmed[len(trimmed)-1] == '0' {
				trimmed = trimmed[:len(trimmed)-1]
			}
			if !neg {
				for len(trimmed) > 1 && trimmed[0] == '0' && trimmed[1] != '.' {
					trimmed = trimmed[1:]
				}
			}
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: trimmed}
		}
	}
	for len(intPart) > 0 && intPart[0] == '0' {
		intPart = intPart[1:]
	}
	if len(intPart) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: 0}
	}
	var mag uint64
	for i := 0; i < len(intPart); i++ {
		d := uint64(intPart[i] - '0')
		if mag > (math.MaxUint64-d)/10 {
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
		}
		mag = mag*10 + d
	}
	if neg {
		const maxNegMag = uint64(1) << 63
		if mag > maxNegMag {
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
		}
		if mag == maxNegMag {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: math.MinInt64}
		}
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: -int64(mag)}
	}
	if mag <= math.MaxInt64 {
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(mag)}
	}
	return directPipelineKey{kind: directPipelineKeyKindUint64, u64: mag}
}

func float64PipelineKey(v float64) directPipelineKey {
	if !math.IsNaN(v) && !math.IsInf(v, 0) {
		if v == 0 {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: 0}
		}
		if v >= -9223372036854775808.0 && v < 9223372036854775808.0 && math.Trunc(v) == v {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}
		}
	}
	return directPipelineKey{kind: directPipelineKeyKindFloat64, u64: math.Float64bits(v)}
}

func resolveDirectPipelineKey(spec directPipelineSpec, args []any) (directPipelineKey, bool) {
	if spec.table == "" || spec.keyCol == "" {
		return directPipelineKey{}, false
	}
	switch spec.keySource {
	case directPipelineKeyLiteral:
		return spec.keyLiteral, true
	case directPipelineKeyParam:
		if spec.keyParam < 0 || spec.keyParam >= len(args) {
			return directPipelineKey{}, false
		}
		switch v := args[spec.keyParam].(type) {
		case nil:
			return directPipelineKey{kind: directPipelineKeyKindNull}, true
		// Pointer-shaped scalar boxes from portal.valueSlots (bindArgs hot path):
		case *int64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: *v}, true
		case *query.Number:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return parseNumericPipelineKey(string(*v)), true
		case *string:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindString, str: *v}, true
		case *float64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return float64PipelineKey(*v), true
		case *bool:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			var b uint64
			if *v {
				b = 1
			}
			return directPipelineKey{kind: directPipelineKeyKindBool, u64: b}, true
		case *[]byte:
			if v == nil || *v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindBytes, str: byteview.String(*v)}, true
		case *int32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int16:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int8:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *uint64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			if *v <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: *v}, true
		case *uint32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *float32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return float64PipelineKey(float64(*v)), true
		// Value scalar types:
		case int64:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: v}, true
		case int32:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int16:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int8:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint64:
			if v <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: v}, true
		case uint32:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint16:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint8:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint:
			if uint64(v) <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: uint64(v)}, true
		case query.Number:
			return parseNumericPipelineKey(string(v)), true
		case string:
			return directPipelineKey{kind: directPipelineKeyKindString, str: v}, true
		case []byte:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindBytes, str: byteview.String(v)}, true
		case float64:
			return float64PipelineKey(v), true
		case float32:
			return float64PipelineKey(float64(v)), true
		case bool:
			var b uint64
			if v {
				b = 1
			}
			return directPipelineKey{kind: directPipelineKeyKindBool, u64: b}, true
		default:
			return directPipelineKey{}, false
		}
	default:
		return directPipelineKey{}, false
	}
}

func isNumericPipelineKeyKind(kind uint8) bool {
	return kind == directPipelineKeyKindInt64 ||
		kind == directPipelineKeyKindUint64 ||
		kind == directPipelineKeyKindFloat64 ||
		kind == directPipelineKeyKindNumber
}

func hasNumericExponent(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			return true
		}
	}
	return false
}

func hasNegLeadingZero(s string) bool {
	return len(s) > 2 && s[0] == '-' && s[1] == '0' && s[2] != '.'
}

func directPipelineKeysConflict(a, b directPipelineKey) bool {
	if a == b {
		return true
	}
	if a.kind == directPipelineKeyKindNumber || b.kind == directPipelineKeyKindNumber {
		if isNumericPipelineKeyKind(a.kind) && isNumericPipelineKeyKind(b.kind) {
			if a.kind != b.kind || hasNumericExponent(a.str) || hasNumericExponent(b.str) ||
				hasNegLeadingZero(a.str) || hasNegLeadingZero(b.str) {
				return true
			}
		}
	}
	return false
}

func (s *session) directPipelineConflicts(spec directPipelineSpec, keyVal directPipelineKey, hasKey bool) bool {
	hasInFlight := false
	for i := range s.directPending {
		item := &s.directPending[i]
		if item.kind != pendingDirectExecResult {
			continue
		}
		hasInFlight = true
		if !hasKey || !item.conflictHasKey {
			return true
		}
		if item.conflictTable == spec.table {
			if item.conflictKind != spec.kind || item.conflictKeyCol != spec.keyCol || directPipelineKeysConflict(item.conflictKey, keyVal) {
				return true
			}
		}
	}
	return !hasKey && hasInFlight
}

func (s *session) ensureDirectPipelineContext() context.Context {
	s.cancelMu.Lock()
	defer s.cancelMu.Unlock()
	if s.directCtx == nil {
		s.directCtx, s.directCancel = context.WithCancel(s.operationContext())
		if s.cancelShutdown || s.queryCancel.Canceled() {
			s.directCancel()
		}
	}
	return s.directCtx
}

func (s *session) resetDirectPipelineContext() {
	s.cancelMu.Lock()
	if s.directCancel != nil {
		s.directCancel()
		s.directCancel = nil
		s.directCtx = nil
	}
	s.cancelMu.Unlock()
}

// executeRuntimeExecAsync submits an eligible autocommit mutation on a
// borrowed session and returns immediately without waiting for its durable
// commit, so the read loop can go on to parse, bind, and submit the next
// pipelined statement. Responses are held until drainDirectPending or
// finishExtendedBatch answers them, strictly in submission order.
//
// It returns handled=false when the statement is ineligible or the pipeline
// is momentarily at capacity; the caller then runs the ordinary synchronous
// path, which itself provides backpressure.
func (s *session) executeRuntimeExecAsync(p *portal) (handled bool, err error) {
	stmt := p.stmt
	if !stmt.pipelineDeferred {
		return false, nil
	}
	// stmt.pipelineDeferred means Parse (and Bind, and Describe, via
	// answerOrDefer) already queued this statement's handshake instead of
	// answering it directly. A path below that returns an error is safe
	// unchanged: every error reaches rejectExtended, which drains first (see
	// its comment) before reporting it. A path that falls through to the
	// ordinary synchronous executeRuntimeExec, though, is about to write a
	// CommandComplete directly — exactly the write answerOrDefer would drain
	// for, so it must drain here for the same reason.
	if p.state == portalExhausted || s.activeRoleSet || (s.sql != nil && s.sql.State() != sqldriver.SessionIdle) {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
		return false, nil
	}
	if s.takeCancel() {
		return true, s.queryCanceledError()
	}
	keyVal, hasKey := resolveDirectPipelineKey(stmt.pipelineSpec, p.args)
	if s.directPipelineConflicts(stmt.pipelineSpec, keyVal, hasKey) {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
	}
	pooled, err := s.acquireDirectSession()
	if err != nil {
		return true, err
	}
	if pooled == nil {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
		return false, nil
	}
	s.invalidateRuntimePortals(p)
	pooled.startWorker()
	args := detachBoundArgsInto(p.args, &pooled.detachedArgs, &pooled.detachedSlots, &pooled.detachedBuf)
	storedKey := keyVal
	if hasKey && storedKey.str != "" && stmt.pipelineSpec.keySource == directPipelineKeyParam {
		// Re-resolve from detached args so conflictKey.str views pooled.detachedBuf
		// (immutable until drainDirectPending returns pooled) rather than p.argStore.
		storedKey, hasKey = resolveDirectPipelineKey(stmt.pipelineSpec, args)
	}
	// lowered is what stmt.runtime was itself compiled from (numbered
	// parameters and schema-qualification already rewritten, see prepare);
	// stmt.sql is the original client text, kept only for error messages.
	pooled.workCh <- directExecWork{
		ctx:      s.ensureDirectPipelineContext(),
		clock:    s.clockCtx.Clock,
		timeout:  s.statementTimeout,
		text:     stmt.lowered,
		rawSQL:   stmt.sql,
		kind:     stmt.runtime.Kind(),
		args:     args,
		srv:      s.server,
		dbName:   s.database,
		userName: s.user,
	}
	p.state = portalExhausted
	s.directPending = append(s.directPending, pendingDirectExec{
		kind:           pendingDirectExecResult,
		pooled:         pooled,
		text:           stmt.sql,
		conflictTable:  stmt.pipelineSpec.table,
		conflictKind:   stmt.pipelineSpec.kind,
		conflictKeyCol: stmt.pipelineSpec.keyCol,
		conflictKey:    storedKey,
		conflictHasKey: hasKey,
	})
	return true, nil
}

// detachBoundArgs returns an owned copy of portal-bound arguments safe to read
// concurrently after the portal is rebound by a subsequent pipelined Bind
// message. Portal-bound scalars point into portal.valueSlots and alias
// portal.argStore / portal.decodeStore via byteview.String, so a shallow
// slices.Clone(p.args) races with the next Bind on the unnamed portal.
//
// All scalar boxes and byte payloads are packed into at most two contiguous
// backing allocations (one []boundValueSlot and one []byte arena) so heap
// allocations remain O(1) regardless of parameter count while preserving the
// exact pointer-shaped scalar types expected by the SQL runtime.
func detachBoundArgs(args []any) []any {
	var out []any
	var slots []boundValueSlot
	var buf []byte
	return detachBoundArgsInto(args, &out, &slots, &buf)
}

func detachBoundArgsInto(args []any, outPtr *[]any, slotsPtr *[]boundValueSlot, bufPtr *[]byte) []any {
	if len(args) == 0 {
		return nil
	}
	var totalBytes int
	var needSlots bool
	for _, a := range args {
		switch v := a.(type) {
		case *string:
			if v != nil {
				needSlots = true
				totalBytes += len(*v)
			}
		case *query.Number:
			if v != nil {
				needSlots = true
				totalBytes += len(*v)
			}
		case *int64:
			if v != nil {
				needSlots = true
			}
		case *float64:
			if v != nil {
				needSlots = true
			}
		case *bool:
			if v != nil {
				needSlots = true
			}
		case *[]byte:
			if v != nil {
				totalBytes += len(*v)
			}
		case string:
			needSlots = true
			totalBytes += len(v)
		case query.Number:
			needSlots = true
			totalBytes += len(v)
		case []byte:
			totalBytes += len(v)
		case vibejson.RawValue:
			totalBytes += len(v.Src)
		}
	}
	out := *outPtr
	if cap(out) < len(args) {
		out = make([]any, len(args))
	} else {
		out = out[:len(args)]
		clear(out)
	}
	*outPtr = out
	var slots []boundValueSlot
	if needSlots {
		slots = *slotsPtr
		if cap(slots) < len(args) {
			slots = make([]boundValueSlot, len(args))
		} else {
			slots = slots[:len(args)]
			clear(slots)
		}
		*slotsPtr = slots
	}
	var buf []byte
	if totalBytes > 0 {
		buf = *bufPtr
		if cap(buf) < totalBytes {
			buf = make([]byte, 0, totalBytes)
		} else {
			buf = buf[:0]
		}
	}
	copyString := func(s string) string {
		if len(s) == 0 {
			return ""
		}
		start := len(buf)
		buf = append(buf, s...)
		return byteview.String(buf[start:len(buf):len(buf)])
	}
	copyBytes := func(b []byte) []byte {
		if b == nil {
			return nil
		}
		if len(b) == 0 {
			return []byte{}
		}
		start := len(buf)
		buf = append(buf, b...)
		return buf[start:len(buf):len(buf)]
	}
	for i, a := range args {
		switch v := a.(type) {
		case nil:
			out[i] = nil
		case *string:
			if v != nil {
				slots[i].text = copyString(*v)
				out[i] = &slots[i].text
			}
		case *query.Number:
			if v != nil {
				slots[i].number = query.Number(copyString(string(*v)))
				out[i] = &slots[i].number
			}
		case *int64:
			if v != nil {
				slots[i].integer = *v
				out[i] = &slots[i].integer
			}
		case *float64:
			if v != nil {
				slots[i].floating = *v
				out[i] = &slots[i].floating
			}
		case *bool:
			if v != nil {
				slots[i].boolean = *v
				out[i] = &slots[i].boolean
			}
		case *[]byte:
			if v != nil {
				b := copyBytes(*v)
				out[i] = &b
			}
		case string:
			slots[i].text = copyString(v)
			out[i] = &slots[i].text
		case query.Number:
			slots[i].number = query.Number(copyString(string(v)))
			out[i] = &slots[i].number
		case []byte:
			out[i] = copyBytes(v)
		case vibejson.RawValue:
			out[i] = vibejson.RawValue{Src: copyBytes(v.Src)}
		default:
			out[i] = a
		}
	}
	if cap(buf) <= 64<<10 {
		*bufPtr = buf[:0]
	} else {
		*bufPtr = nil
	}
	return out
}

// drainDirectPendingIfAny is drainDirectPending guarded by a length check,
// for call sites on a path that doesn't already know the queue is non-empty.
func (s *session) drainDirectPendingIfAny() error {
	if len(s.directPending) == 0 {
		return nil
	}
	return s.drainDirectPending()
}

// drainDirectPending waits for every currently queued direct write, in
// submission order, and writes its deferred response. Because a single raft
// group commits log entries strictly in submission order, entries already
// resolve in the order they must be answered in — this never reorders.
func (s *session) drainDirectPending() error {
	for i := range s.directPending {
		item := s.directPending[i]
		switch item.kind {
		case pendingDirectParseComplete:
			s.w.parseComplete()
		case pendingDirectBindComplete:
			s.w.bindComplete()
		case pendingDirectNoData:
			s.w.noData()
		case pendingDirectExecResult:
			<-item.pooled.doneCh
			resKind := item.pooled.resKind
			resRows := item.pooled.resRows
			resErr := item.pooled.resErr
			s.directPool <- item.pooled
			if resErr != nil {
				if !isUnknownOutcomeError(resErr) {
					if errors.Is(resErr, context.DeadlineExceeded) {
						resErr = statementTimeoutCanceled()
					} else if errors.Is(resErr, context.Canceled) {
						resErr = s.queryCanceledError()
					}
				}
				pg, ok := classifiedProtocolError(asPGErrorIn(resErr, item.text))
				if !ok {
					// Drain remaining in-flight pooled workers back to directPool
					// so closeDirectPool can stop every goroutine cleanly.
					for j := i + 1; j < len(s.directPending); j++ {
						if rem := s.directPending[j]; rem.kind == pendingDirectExecResult && rem.pooled != nil {
							<-rem.pooled.doneCh
							s.directPool <- rem.pooled
						}
					}
					clear(s.directPending)
					s.directPending = s.directPending[:0]
					s.resetDirectPipelineContext()
					return resErr
				}
				s.w.errorResponse(pg)
			} else {
				s.w.commandCompleteRuntime(resKind, resRows, "")
			}
		case pendingDirectReadyForQuery:
			if item.txStatus == statusIdle {
				s.writePendingNotifications()
			}
			s.w.readyForQuery(item.txStatus)
		}
	}
	clear(s.directPending)
	s.directPending = s.directPending[:0]
	s.resetDirectPipelineContext()
	return s.flush()
}

func appendRuntimeCommandTag(dst []byte, kind sqlast.Kind, rows int64, src string) []byte {
	switch kind {
	case sqlast.KindInsert:
		dst = append(dst, "INSERT 0 "...)
		return strconv.AppendInt(dst, rows, 10)
	case sqlast.KindUpdate:
		dst = append(dst, "UPDATE "...)
		return strconv.AppendInt(dst, rows, 10)
	case sqlast.KindDelete:
		dst = append(dst, "DELETE "...)
		return strconv.AppendInt(dst, rows, 10)
	case sqlast.KindMerge:
		dst = append(dst, "MERGE "...)
		return strconv.AppendInt(dst, rows, 10)
	case sqlast.KindCreateTable:
		return append(dst, "CREATE TABLE"...)
	case sqlast.KindCreateIndex:
		return append(dst, "CREATE INDEX"...)
	case sqlast.KindAlterTable:
		return append(dst, "ALTER TABLE"...)
	case sqlast.KindDropTable:
		return append(dst, "DROP TABLE"...)
	case sqlast.KindTruncate:
		return append(dst, "TRUNCATE TABLE"...)
	case sqlast.KindDropIndex:
		return append(dst, "DROP INDEX"...)
	case sqlast.KindCreateView:
		if isMaterializedViewSQL(src) {
			return append(dst, "CREATE MATERIALIZED VIEW"...)
		}
		return append(dst, "CREATE VIEW"...)
	case sqlast.KindDropView:
		if isMaterializedViewSQL(src) {
			return append(dst, "DROP MATERIALIZED VIEW"...)
		}
		return append(dst, "DROP VIEW"...)
	case sqlast.KindRefreshMaterializedView:
		return append(dst, "REFRESH MATERIALIZED VIEW"...)
	case sqlast.KindAnalyze:
		return append(dst, "ANALYZE"...)
	case sqlast.KindCreateRole:
		return append(dst, "CREATE ROLE"...)
	case sqlast.KindAlterRole:
		return append(dst, "ALTER ROLE"...)
	case sqlast.KindAlterSetting:
		return append(dst, alterSettingTag(src)...)
	case sqlast.KindDropRole:
		return append(dst, "DROP ROLE"...)
	case sqlast.KindGrant:
		return append(dst, "GRANT"...)
	case sqlast.KindRevoke:
		return append(dst, "REVOKE"...)
	case sqlast.KindSetRole:
		return append(dst, "SET"...)
	case sqlast.KindResetRole:
		return append(dst, "RESET"...)
	case sqlast.KindCreateSequence:
		return append(dst, "CREATE SEQUENCE"...)
	case sqlast.KindAlterSequence:
		return append(dst, "ALTER SEQUENCE"...)
	case sqlast.KindDropSequence:
		return append(dst, "DROP SEQUENCE"...)
	case sqlast.KindCreateExtension:
		return append(dst, "CREATE EXTENSION"...)
	case sqlast.KindDropExtension:
		return append(dst, "DROP EXTENSION"...)
	case sqlast.KindCreateProcedure:
		return append(dst, "CREATE PROCEDURE"...)
	case sqlast.KindDropProcedure:
		return append(dst, "DROP PROCEDURE"...)
	case sqlast.KindCreatePropertyGraph:
		return append(dst, "CREATE PROPERTY GRAPH"...)
	case sqlast.KindDropPropertyGraph:
		return append(dst, "DROP PROPERTY GRAPH"...)
	case sqlast.KindDo:
		return append(dst, "DO"...)
	case sqlast.KindFetch:
		return strconv.AppendInt(append(dst, "FETCH "...), rows, 10)
	case sqlast.KindCloseCursor:
		return append(dst, "CLOSE CURSOR"...)
	case sqlast.KindCall:
		return append(dst, "CALL"...)
	case sqlast.KindCreateFunction:
		return append(dst, "CREATE FUNCTION"...)
	case sqlast.KindDropFunction:
		return append(dst, "DROP FUNCTION"...)
	case sqlast.KindCreateTrigger:
		return append(dst, "CREATE TRIGGER"...)
	case sqlast.KindDropTrigger:
		return append(dst, "DROP TRIGGER"...)
	case sqlast.KindComment:
		return append(dst, "COMMENT"...)
	case sqlast.KindAlterOwner:
		if isMaterializedViewAlterSQL(src) {
			return append(dst, "ALTER MATERIALIZED VIEW"...)
		}
		if isViewAlterSQL(src) {
			return append(dst, "ALTER VIEW"...)
		}
		return append(dst, "ALTER FUNCTION"...)
	default:
		return append(dst, kind.String()...)
	}
}

func isCatalogDDLWord(word string) bool {
	switch len(word) {
	case 4:
		return eqFoldASCIIUpper(word, "DROP")
	case 5:
		return eqFoldASCIIUpper(word, "ALTER") || eqFoldASCIIUpper(word, "GRANT")
	case 6:
		return eqFoldASCIIUpper(word, "CREATE") || eqFoldASCIIUpper(word, "REVOKE")
	case 7:
		return eqFoldASCIIUpper(word, "REFRESH") || eqFoldASCIIUpper(word, "ANALYZE") || eqFoldASCIIUpper(word, "ANALYSE")
	case 8:
		return eqFoldASCIIUpper(word, "TRUNCATE")
	default:
		return false
	}
}

func isMaterializedViewAlterSQL(src string) bool {
	if src == "" {
		return false
	}
	sc := newScanner(src, nil)
	return eqFoldASCIIUpper(sc.word(), "ALTER") && eqFoldASCIIUpper(sc.word(), "MATERIALIZED")
}

func isViewAlterSQL(src string) bool {
	if src == "" {
		return false
	}
	sc := newScanner(src, nil)
	return eqFoldASCIIUpper(sc.word(), "ALTER") && eqFoldASCIIUpper(sc.word(), "VIEW")
}

func isMaterializedViewSQL(src string) bool {
	if src == "" {
		return false
	}
	sc := newScanner(src, nil)
	first := sc.word()
	if !eqFoldASCIIUpper(first, "CREATE") && !eqFoldASCIIUpper(first, "DROP") {
		return false
	}
	return eqFoldASCIIUpper(sc.word(), "MATERIALIZED")
}

func isSetRoleNoneSQL(src string) bool {
	sc := newScanner(src, nil)
	if !eqFoldASCIIUpper(sc.word(), "SET") || !eqFoldASCIIUpper(sc.word(), "ROLE") {
		return false
	}
	target := sc.word()
	return eqFoldASCIIUpper(target, "NONE") || eqFoldASCIIUpper(target, "DEFAULT")
}

func (s *session) currentUser() string {
	if s == nil {
		return ""
	}
	if provider, ok := s.sql.(BackendActiveRoleProvider); ok {
		if role := provider.ActiveRole(); role != "" {
			return role
		}
	}
	return s.user
}

func isTempTableDDLText(src string) bool {
	sc := newScanner(src, nil)
	first := sc.word()
	switch {
	case eqFoldASCIIUpper(first, "CREATE"):
		next := sc.word()
		if eqFoldASCIIUpper(next, "LOCAL") || eqFoldASCIIUpper(next, "GLOBAL") {
			next = sc.word()
		}
		if eqFoldASCIIUpper(next, "TEMP") || eqFoldASCIIUpper(next, "TEMPORARY") {
			return eqFoldASCIIUpper(sc.word(), "TABLE")
		}
		if eqFoldASCIIUpper(next, "TABLE") {
			w := sc.word()
			if eqFoldASCIIUpper(w, "IF") {
				_ = sc.word() // NOT
				_ = sc.word() // EXISTS
				w = sc.word()
			}
			return eqFoldASCIIUpper(w, "PG_TEMP") && sc.symbol('.')
		}
	case eqFoldASCIIUpper(first, "DROP"), eqFoldASCIIUpper(first, "ALTER"), eqFoldASCIIUpper(first, "TRUNCATE"):
		next := sc.word()
		if eqFoldASCIIUpper(next, "TABLE") {
			next = sc.word()
		}
		if eqFoldASCIIUpper(next, "IF") {
			_ = sc.word() // EXISTS
			next = sc.word()
		}
		return eqFoldASCIIUpper(next, "PG_TEMP") && sc.symbol('.')
	}
	return false
}

func runtimeKindIsDDL(kind sqlast.Kind) bool {
	switch kind {
	case sqlast.KindCreateTable, sqlast.KindCreateIndex, sqlast.KindAlterTable, sqlast.KindDropTable,
		sqlast.KindTruncate, sqlast.KindDropIndex,
		sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView,
		sqlast.KindAnalyze,
		sqlast.KindCreateRole, sqlast.KindAlterRole, sqlast.KindDropRole,
		sqlast.KindGrant, sqlast.KindRevoke,
		sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence,
		sqlast.KindCreateExtension, sqlast.KindDropExtension,
		sqlast.KindCreateFunction, sqlast.KindDropFunction, sqlast.KindCreateProcedure, sqlast.KindDropProcedure,
		sqlast.KindCreateTrigger, sqlast.KindDropTrigger,
		sqlast.KindComment, sqlast.KindAlterOwner,
		sqlast.KindCreatePropertyGraph, sqlast.KindDropPropertyGraph:
		return true
	default:
		return false
	}
}

func (s *session) executeRuntimeQuery(p *portal, limit int32) error {
	kind := p.stmt.runtime.Kind()
	switch p.state {
	case portalExhausted:
		if kind == sqlast.KindSelect {
			s.w.commandCompleteSelect(0)
		} else {
			s.w.commandCompleteRuntime(kind, 0, "")
		}
		return nil
	case portalInvalidated:
		return invalidatedPortalError()
	case portalBound:
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		p.execStart = time.Now()
		p.runtime.AllowStreaming(limit == 0)
		if err := s.startRuntime(p); err != nil {
			_ = s.takeCancel()
			return s.backendError(err, p.stmt.sql)
		}
		if s.takeCancel() {
			cancelPortal(p)
			return s.queryCanceledError()
		}
	case portalActiveRuntime:
		// Resuming a suspended runtime portal.
	}

	s.rows.reset(p.stmt.cols, p.formats)
	err := s.sendRuntimeRows(p, kind, limit)
	s.rows.release()
	return err
}

// sendRuntimeRows sends up to limit rows of p, or all of them. Rows are encoded
// into w.buf and leave when it is full. Until the first ones leave, an error or
// a cancel discards them, and before they do the rows after them are checked.
// So a result fails before its first row or not at all, except on the later
// pages of a streamed one.
func (s *session) sendRuntimeRows(p *portal, kind sqlast.Kind, limit int32) error {
	w, e := s.w, &s.rows
	w.buf = w.buf[:0]
	send := func() {
		p.rowsVerified = true
		if len(w.buf) != 0 {
			w.write(w.buf)
			w.buf = w.buf[:0]
		}
	}
	fail := func(err error) error {
		if p.rowsVerified {
			send()
		}
		w.buf = w.buf[:0]
		cancelPortal(p)
		return err
	}
	want := math.MaxInt
	if limit > 0 {
		want = int(limit)
	}
	for want != 0 && !e.last {
		n, err := p.runtime.nextRun(want, e)
		if err != nil {
			return fail(err)
		}
		if n == 0 {
			break
		}
		want -= n
		for at := 0; at < n; {
			if s.takeCancel() {
				return fail(s.queryCanceledError())
			}
			from := at
			w.buf, at, err = e.appendRows(w.buf, from, n, retainedBuffer)
			p.row += at - from
			if err != nil {
				return fail(err)
			}
			if at == n && want != 0 {
				break
			}
			// The buffer is full, or the portal has sent the rows asked for.
			if s.takeCancel() {
				return fail(s.queryCanceledError())
			}
			if !p.rowsVerified {
				if err := e.verify(at, n, p.runtime.Snapshot(), w.buf); err != nil {
					return fail(err)
				}
			}
			send()
		}
	}
	if want == 0 {
		w.portalSuspended()
		return nil
	}
	if s.takeCancel() {
		return fail(s.queryCanceledError())
	}
	p.state = portalExhausted
	if err := p.runtime.Close(); err != nil {
		if p.rowsVerified {
			send()
		}
		w.buf = w.buf[:0]
		return asPGErrorIn(err, p.stmt.sql)
	}
	send()
	s.server.recordStatementStat(s.database, s.user, p.stmt.sql, time.Since(p.execStart), int64(p.row))
	if kind == sqlast.KindSelect {
		s.w.commandCompleteSelect(p.row)
	} else {
		s.w.commandCompleteRuntime(kind, int64(p.row), "")
	}
	return nil
}

func (s *session) startRuntime(p *portal) error {
	s.invalidateRuntimePortals(p)
	if len(p.stmt.cols) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL protocol boundary")
	}
	if 2+4*len(p.stmt.cols) > maxDataRowBytes {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL message bound")
	}
	if err := p.stmt.runtime.QueryInto(p.operationContext(), p.args, &p.runtime); err != nil {
		return err
	}
	p.rowsVerified = false
	p.state = portalActiveRuntime
	return nil
}

func (s *session) invalidateRuntimePortals(current *portal) {
	for _, candidate := range s.portals {
		if candidate == current || candidate.state != portalActiveRuntime {
			continue
		}
		_ = candidate.runtime.Close()
		candidate.state = portalInvalidated
	}
}

// closeRuntimePortals applies PostgreSQL's non-holdable portal lifetime at a
// transaction boundary. Prepared statements survive; every bound runtime
// portal and its copied arguments, result formats, snapshot, and cursor do not.
func (s *session) closeRuntimePortals() {
	changed := false
	for name, candidate := range s.portals {
		if candidate.stmt == nil || candidate.stmt.runtime == nil {
			continue
		}
		delete(s.portals, name)
		s.portalBytes -= candidate.retainedBytes
		s.recyclePortal(candidate)
		changed = true
	}
	if changed {
		_ = s.syncConnMem()
	}
}

func invalidatedPortalError() *pgError {
	return newError(sqlstateObjectNotInPrereqState,
		"this suspended portal can no longer be resumed because another statement has "+
			"executed on the same connection").
		withHint("this server holds one result set per connection; read a portal to " +
			"completion before executing anything else on the same connection, or run " +
			"the statement without a row limit")
}

func (s *session) deallocateAllStatements(running *prepared) {
	for name, p := range s.portals {
		if p.stmt == running {
			continue
		}
		delete(s.portals, name)
		s.portalBytes -= p.retainedBytes
		s.recyclePortal(p)
	}
	for name, st := range s.statements {
		st.release()
		delete(s.statements, name)
	}
	s.statementBytes = 0
	s.statementBindBytes = 0
	_ = s.syncConnMem()
}

func (s *session) discardAll() {
	for name, p := range s.portals {
		delete(s.portals, name)
		s.recyclePortal(p)
	}
	s.portalBytes = 0
	for name, st := range s.statements {
		st.release()
		delete(s.statements, name)
	}
	s.clearSimpleCache()
	s.statementBytes = 0
	s.statementBindBytes = 0
	_ = s.syncConnMem()
	s.rowDescCat = nil
	s.rowDescEpoch = 0
	s.clearDirectPoolCaches()
	s.unlistenAll()
	if discarder, ok := s.sql.(BackendSessionTempDiscarder); ok {
		discarder.DiscardTemp()
	}
}

func (s *session) clearDirectPoolCaches() {
	if s.directPool == nil {
		return
	}
	n := len(s.directPool)
	for i := 0; i < n; i++ {
		select {
		case pooled := <-s.directPool:
			pooled.clearCache()
			s.directPool <- pooled
		default:
			return
		}
	}
}

// applySet assigns or resets a run-time parameter, announcing the change when
// the parameter is one clients cache.
func (s *session) applySet(cmd setCommand) error {
	if cmd.transaction != nil {
		return s.applySetTransaction(cmd.transaction)
	}
	inTx := s.sql != nil && s.sql.State() != sqldriver.SessionIdle
	if cmd.all {
		// RESET ALL names no parameter, so inside a transaction it is refused
		// only when it would actually move vibedb.read_policy or
		// vibedb.read_staleness; otherwise both are already at their defaults
		// and are left alone.
		if inTx && (s.readPolicy != ReadPolicyStrong || s.readStaleness != DefaultReadStaleness) {
			return readSettingInTransaction(readPolicyParameter + " and " + readStalenessParameter)
		}
		if !inTx {
			if err := s.resetReadSettings(); err != nil {
				return err
			}
		}
		for name, p := range parameters {
			if name == readPolicyParameter || name == readStalenessParameter || p.fixed {
				continue
			}
			s.saveTxParam(name, inTx, cmd.local)
			s.setParameter(name, p, s.initialParam(name, p))
		}
		for name := range s.params {
			if _, provided := parameters[name]; provided {
				continue
			}
			s.saveTxParam(name, inTx, cmd.local)
			s.setParameter(name, customParameter, "")
		}
		return nil
	}
	setting, err := resolveSettable(cmd.name)
	if err != nil {
		return err
	}
	if err := s.settingPrivilege(setting.p); err != nil {
		return err
	}
	canonical, p := setting.name, setting.p
	if cmd.args > 1 && (p.setting == nil || p.setting.Flags&settings.FlagListInput == 0) {
		if cmd.local && !inTx {
			s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
				"SET LOCAL can only be used in transaction blocks")
		}
		return newError(sqlstateInvalidParameterValue,
			fmt.Sprintf("SET %s takes only one argument", canonical))
	}
	if cmd.local && !inTx {
		// PostgreSQL warns and changes nothing: a SET LOCAL outside a block
		// would last only to the end of its own implicit transaction.
		s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
			"SET LOCAL can only be used in transaction blocks")
		return nil
	}
	value := cmd.value
	if cmd.reset {
		value = s.initialParam(canonical, p)
	} else if p.check != nil {
		if err := p.check(value); err != nil {
			return newError(sqlstateInvalidParameterValue, err.Error())
		}
	}
	if canonical == readPolicyParameter {
		if inTx {
			return readSettingInTransaction(readPolicyParameter)
		}
		policy, _ := parseReadPolicy(value)
		return s.setReadPolicy(policy)
	}
	if canonical == readStalenessParameter {
		if inTx {
			return readSettingInTransaction(readStalenessParameter)
		}
		return s.setReadStaleness(value)
	}
	s.saveTxParam(canonical, inTx, cmd.local)
	s.setParameter(canonical, p, value)
	return nil
}

func readSettingInTransaction(names string) *pgError {
	return newError(sqlstateActiveSQLTransaction,
		names+" cannot be changed inside a transaction block").
		withHint("set it before BEGIN; every statement inside a transaction block reads strong")
}

// setReadPolicy changes the session's vibedb.read_policy outside a
// transaction block. The backend accepts the policy before the parameter
// moves, so a refusal leaves both exactly as they were.
func (s *session) setReadPolicy(policy ReadPolicy) error {
	if err := s.applyReadPolicy(policy); err != nil {
		return err
	}
	s.readPolicy = policy
	s.setParameter(readPolicyParameter, parameters[readPolicyParameter], readPolicyName(policy))
	return nil
}

// setReadStaleness changes the session's vibedb.read_staleness, already
// checked as a positive duration, outside a transaction block. Like the
// policy, the backend accepts the bound before the parameter moves. SHOW
// echoes the text as given, as it does for statement_timeout.
func (s *session) setReadStaleness(value string) error {
	staleness, _ := parseReadStaleness(value)
	if err := s.applyReadStaleness(staleness); err != nil {
		return err
	}
	s.readStaleness = staleness
	s.setParameter(readStalenessParameter, parameters[readStalenessParameter], value)
	return nil
}

// resetReadSettings returns both read settings to their defaults outside a
// transaction block, for RESET ALL and DISCARD ALL. Strong and the default
// bound are what every backend starts with, so a backend without the hook
// always reaches them as a no-op.
func (s *session) resetReadSettings() error {
	if err := s.setReadPolicy(ReadPolicyStrong); err != nil {
		return err
	}
	return s.setReadStaleness(parameters[readStalenessParameter].initial)
}

// applyReadStaleness makes staleness the backend's bound. It is a no-op when
// nothing changes, so a session that keeps the default never reaches the
// backend hook. A refusal is the backend saying the bound is unservable,
// which is an invalid value rather than a missing feature.
func (s *session) applyReadStaleness(staleness time.Duration) error {
	if staleness == s.appliedReadStaleness {
		return nil
	}
	setter, ok := s.sql.(BackendSessionReadPolicySetter)
	if !ok {
		return newError(sqlstateFeatureNotSupported, fmt.Sprintf(
			"%s = %v is not supported by this server's execution backend", readStalenessParameter,
			staleness)).
			withHint("this backend serves no stale reads; only the default " +
				parameters[readStalenessParameter].initial + " is available here")
	}
	if err := setter.SetReadStaleness(staleness); err != nil {
		if pg, ok := err.(*pgError); ok {
			return pg
		}
		return newError(sqlstateInvalidParameterValue, fmt.Sprintf(
			"invalid value for parameter %q: %v: %v", readStalenessParameter, staleness, err)).withCause(err)
	}
	s.appliedReadStaleness = staleness
	return nil
}

// applyReadPolicy makes policy the backend's effective read policy. It is a
// no-op when nothing changes, so a session that never leaves strong never
// reaches the backend hook.
func (s *session) applyReadPolicy(policy ReadPolicy) error {
	if policy == s.appliedReadPolicy {
		return nil
	}
	setter, ok := s.sql.(BackendSessionReadPolicySetter)
	if !ok {
		return newError(sqlstateFeatureNotSupported, fmt.Sprintf(
			"%s = %s is not supported by this server's execution backend", readPolicyParameter,
			readPolicyName(policy))).
			withHint("only " + readPolicyParameter + " = strong is available here")
	}
	if err := setter.SetReadPolicy(policy); err != nil {
		if pg, ok := err.(*pgError); ok {
			return pg
		}
		return newError(sqlstateFeatureNotSupported, fmt.Sprintf(
			"%s = %s was refused by the execution backend: %v", readPolicyParameter,
			readPolicyName(policy), err)).withCause(err)
	}
	s.appliedReadPolicy = policy
	return nil
}

// syncTransactionReadPolicy re-derives the backend's effective policy after a
// transaction command: strong while an explicit block is open, the session
// value once the session is idle. Strong is always accepted, and a backend
// that later refuses a policy it accepted before is left strong with the
// parameter reset to match, the safe direction for both.
func (s *session) syncTransactionReadPolicy() {
	if s.readPolicy == ReadPolicyStrong && s.appliedReadPolicy == ReadPolicyStrong {
		return
	}
	want := s.readPolicy
	if s.sql.State() != sqldriver.SessionIdle {
		want = ReadPolicyStrong
	}
	if s.applyReadPolicy(want) != nil {
		_ = s.applyReadPolicy(ReadPolicyStrong)
		s.readPolicy = ReadPolicyStrong
		s.setParameter(readPolicyParameter, parameters[readPolicyParameter], readPolicyName(ReadPolicyStrong))
	}
}

// txParamUndo is one journaled parameter change: the value before it and
// whether, and with what value, SET LOCAL had saved the parameter.
type txParamUndo struct {
	name      string
	prev      string
	local     bool
	localPrev string
}

func (s *session) saveTxParam(name string, inTx, local bool) {
	if !inTx {
		return
	}
	localPrev, hadLocal := s.txLocalParams[name]
	s.txParamUndo = append(s.txParamUndo, txParamUndo{
		name: name, prev: s.params[name], local: hadLocal, localPrev: localPrev,
	})
	if s.txSavedParams == nil {
		s.txSavedParams = make(map[string]string)
	}
	if _, exists := s.txSavedParams[name]; !exists {
		s.txSavedParams[name] = s.params[name]
	}
	if local {
		if s.txLocalParams == nil {
			s.txLocalParams = make(map[string]string)
		}
		if _, exists := s.txLocalParams[name]; !exists {
			s.txLocalParams[name] = s.params[name]
		}
	} else if s.txLocalParams != nil {
		delete(s.txLocalParams, name)
	}
}

func (s *session) restoreTxParams(rollback bool) {
	restore := s.txLocalParams
	if rollback {
		restore = s.txSavedParams
	}
	for name, prev := range restore {
		p, ok := parameters[name]
		if !ok {
			// A custom placeholder outlives the transaction that created
			// it, as in PostgreSQL: rolled back, it reads as empty.
			p = customParameter
		}
		s.setParameter(name, p, prev)
	}
	clear(s.txSavedParams)
	clear(s.txLocalParams)
	clear(s.txParamUndo)
	s.txParamUndo = s.txParamUndo[:0]
}

// rollbackTxParams reverts, newest first, every parameter change journaled
// after mark: ROLLBACK TO undoes the SET, SET LOCAL and set_config calls made
// since its savepoint, as PostgreSQL does, and reports each restored value a
// client caches. A placeholder the savepoint created stays, reading empty.
func (s *session) rollbackTxParams(mark int) {
	for i := len(s.txParamUndo) - 1; i >= mark; i-- {
		undo := s.txParamUndo[i]
		p, ok := parameters[undo.name]
		if !ok {
			p = customParameter
		}
		s.setParameter(undo.name, p, undo.prev)
		if undo.local {
			if s.txLocalParams == nil {
				s.txLocalParams = make(map[string]string)
			}
			s.txLocalParams[undo.name] = undo.localPrev
		} else {
			delete(s.txLocalParams, undo.name)
		}
	}
	if mark < len(s.txParamUndo) {
		clear(s.txParamUndo[mark:])
		s.txParamUndo = s.txParamUndo[:mark]
	}
}

func (s *session) setParameter(name string, p *parameter, value string) {
	if current, ok := s.params[name]; ok && current == value {
		return
	}
	// SET text may borrow the current simple Query message. The session map
	// outlives that reader buffer, so this is the ownership boundary.
	s.params[name] = strings.Clone(value)
	s.updateCachedParam(name, value)
	if p.report {
		s.w.parameterStatus(name, value)
	}
}

// executeFixed serves rows from a result this package produced itself.
func (s *session) executeFixed(p *portal, limit int32) error {
	fixed := p.stmt.fixed
	if p.stmt.showTransaction != "" {
		var err error
		if fixed, err = s.showResult(p.stmt.showTransaction); err != nil {
			return err
		}
	}
	if fixed.eval != nil {
		if p.discoveryRows == nil {
			p.discoveryRows = &fixedResult{
				cols: fixed.cols,
				rows: fixed.eval(),
				tag:  fixed.tag,
			}
		}
		fixed = p.discoveryRows
	}
	if fixed.discovery != nil || fixed.liveJobs != nil {
		if p.discoveryRows == nil {
			var result *fixedResult
			var err error
			if fixed.liveJobs != nil {
				// Each bound portal sees current job state. Suspended portals
				// continue reading their own snapshot on subsequent Execute calls.
				var ok bool
				result, ok, err = s.virtualCatalogRows(*fixed.liveJobs, false)
				if err == nil && !ok {
					return newError(sqlstateInternalError, "job directory unavailable")
				}
			} else {
				result, err = s.executeDiscovery(fixed.discovery, p.args)
			}
			if err != nil {
				return err
			}
			charge := 24 * cap(result.rows)
			for _, row := range result.rows {
				charge += 24 * cap(row)
				for _, v := range row {
					if v != nil {
						charge += len(*v)
					}
				}
			}
			if charge > maxPortalBytes-s.portalBytes {
				return newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds the session portal budget")
			}
			if s.portals[p.name] == p {
				p.retainedBytes += charge
				s.portalBytes += charge
			}
			p.discoveryRows = result
		}
		fixed = p.discoveryRows
	}
	sent := 0
	for p.row < len(fixed.rows) {
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		if limit > 0 && int32(sent) >= limit {
			s.w.portalSuspended()
			return nil
		}
		if err := s.w.fixedRow(fixed.cols, fixed.rows[p.row], p.formats); err != nil {
			return err
		}
		p.row++
		sent++
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	s.w.commandComplete(fixed.tag)
	return nil
}

func queryCanceled() *pgError {
	return newError(sqlstateQueryCanceled,
		"canceling statement due to a cancel request").withCause(query.ErrCanceled)
}

func statementTimeoutCanceled() *pgError {
	return newError(sqlstateQueryCanceled,
		"canceling statement due to statement timeout").withCause(query.ErrCanceled)
}

func cancelPortal(p *portal) {
	p.release()
	p.state = portalExhausted
}

// applySetTransaction applies SET TRANSACTION, SET [LOCAL]
// transaction_isolation / transaction_read_only / transaction_deferrable, and
// SET SESSION CHARACTERISTICS AS TRANSACTION. The session form sets the
// default_transaction_* parameters later BEGINs read.
//
// The transaction forms pass PostgreSQL's checks (variable.c
// check_transaction_isolation, check_transaction_read_only and
// check_transaction_deferrable) against two facts of the open block:
// transactionUsed, set when a statement that takes a snapshot has run, and
// the savepoint stack, non-empty inside a subtransaction. A change the block
// has not yet observed begins it again with the merged modes, exactly as if
// BEGIN had named them. READ ONLY after a query or inside a savepoint is
// applied to the live transaction in place, so its work is kept.
func (s *session) applySetTransaction(cmd *setTransaction) error {
	if cmd.session {
		if cmd.isolation {
			value := isolationName(cmd.mode.isolation, cmd.mode.uncommitted)
			if err := s.applySet(setCommand{name: "default_transaction_isolation", value: value}); err != nil {
				return err
			}
		}
		if cmd.mode.deferrableSet {
			if err := s.applySet(setCommand{name: "default_transaction_deferrable", value: boolSetting(cmd.mode.deferrable)}); err != nil {
				return err
			}
		}
		if cmd.access {
			value := "off"
			if cmd.mode.readOnly {
				value = "on"
			}
			if err := s.applySet(setCommand{name: "default_transaction_read_only", value: value}); err != nil {
				return err
			}
		}
		return nil
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionInTransaction || s.implicitExtended {
		// PostgreSQL warns and changes nothing: the modes would apply to a
		// transaction that ends with this statement. The parameter spelling
		// is silent, except that SET LOCAL warns as it does for any
		// parameter.
		switch {
		case !cmd.parameter:
			s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
				"SET TRANSACTION can only be used in transaction blocks")
		case cmd.local:
			s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
				"SET LOCAL can only be used in transaction blocks")
		}
		return nil
	}
	subtransaction := len(s.txNotifySavepoints) > 0
	if cmd.isolation && (cmd.mode.uncommitted != s.transactionUncommitted || cmd.mode.isolation != s.transactionIsolation) {
		if s.transactionUsed {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION ISOLATION LEVEL must be called before any query")
		}
		if subtransaction {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction")
		}
	}
	if cmd.access && !cmd.mode.readOnly && s.transactionReadOnly {
		if subtransaction {
			return newError(sqlstateActiveSQLTransaction,
				"cannot set transaction read-write mode inside a read-only transaction")
		}
		if s.transactionUsed {
			return newError(sqlstateActiveSQLTransaction,
				"transaction read-write mode must be set before any query")
		}
	}
	if cmd.mode.deferrableSet {
		// PostgreSQL's check_transaction_deferrable refuses any change of
		// the mode, even to the value already in force, once the block has
		// a snapshot or inside a subtransaction.
		if subtransaction {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION [NOT] DEFERRABLE cannot be called within a subtransaction")
		}
		if s.transactionUsed {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION [NOT] DEFERRABLE must be called before any query")
		}
	}
	labels := [2]bool{s.transactionUncommitted, s.transactionDeferrable}
	if cmd.mode.deferrableSet {
		s.transactionDeferrable = cmd.mode.deferrable
	}
	if cmd.isolation {
		// READ UNCOMMITTED and READ COMMITTED run alike, so only the label
		// changes between them.
		s.transactionUncommitted = cmd.mode.uncommitted
	}
	previous := sqldriver.TxOptions{Isolation: s.transactionIsolation, ReadOnly: s.transactionReadOnly}
	next := previous
	if cmd.isolation {
		next.Isolation = cmd.mode.isolation
	}
	if cmd.access {
		next.ReadOnly = cmd.mode.readOnly
	}
	if next == previous {
		return nil
	}
	if s.transactionUsed || subtransaction {
		// The checks above leave only READ ONLY here: the block has run a
		// statement or holds a savepoint, so it must keep its work.
		return s.setTransactionReadOnly(true)
	}
	ctx := s.operationContext()
	if err := s.sql.Rollback(ctx); err != nil {
		s.transactionUncommitted, s.transactionDeferrable = labels[0], labels[1]
		return asPGError(err)
	}
	if err := s.sql.Begin(ctx, next); err != nil {
		s.transactionUncommitted, s.transactionDeferrable = labels[0], labels[1]
		if restoreErr := s.sql.Begin(ctx, previous); restoreErr != nil {
			return asPGError(errors.Join(err, restoreErr))
		}
		return asPGError(err)
	}
	s.transactionIsolation, s.transactionReadOnly = next.Isolation, next.ReadOnly
	return nil
}

// defaultTransactionMode is the mode a transaction gets from the session's
// default_transaction_isolation, _read_only and _deferrable.
func (s *session) defaultTransactionMode() transactionMode {
	level, uncommitted, _ := parseIsolationName(s.params["default_transaction_isolation"])
	if level == sqldriver.IsolationDefault {
		level = sqldriver.IsolationReadCommitted
	}
	return transactionMode{
		isolation:     level,
		uncommitted:   uncommitted,
		readOnly:      s.boolParam("default_transaction_read_only"),
		deferrableSet: true,
		deferrable:    s.boolParam("default_transaction_deferrable"),
	}
}

// beginImplicitTransaction opens the implicit transaction around a Query
// message or an extended-protocol batch, with the session's default modes
// as PostgreSQL gives every transaction BEGIN does not describe.
func (s *session) beginImplicitTransaction() error {
	mode := s.defaultTransactionMode()
	if err := s.sql.Begin(s.operationContext(), sqldriver.TxOptions{Isolation: mode.isolation, ReadOnly: mode.readOnly}); err != nil {
		return err
	}
	s.transactionIsolation = mode.isolation
	s.transactionUncommitted = mode.uncommitted
	s.transactionReadOnly = mode.readOnly
	s.transactionDeferrable = mode.deferrable
	s.transactionUsed = false
	return nil
}

// setTransactionReadOnly changes the live transaction's access mode in place.
func (s *session) setTransactionReadOnly(readOnly bool) error {
	setter, ok := s.sql.(BackendSessionTransactionAccessSetter)
	if !ok {
		return newError(sqlstateFeatureNotSupported,
			"this backend cannot change a transaction's access mode after its first query")
	}
	if err := setter.SetTransactionReadOnly(readOnly); err != nil {
		return asPGError(err)
	}
	s.transactionReadOnly = readOnly
	return nil
}

// restoreTransactionReadOnly returns the access mode to the one in force when
// a released or rolled-back-to savepoint was created.
func (s *session) restoreTransactionReadOnly(readOnly bool) error {
	if readOnly == s.transactionReadOnly {
		return nil
	}
	return s.setTransactionReadOnly(readOnly)
}
