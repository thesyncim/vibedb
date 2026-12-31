package pgwire

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/nodemem"
	"github.com/thesyncim/vibekit/settings"
)

// A session is one client connection.
type session struct {
	server *Server
	conn   net.Conn
	r      *reader
	w      *writer
	// sql is the shared typed SQL runtime used by both database/sql and this
	// protocol adapter.
	sql BackendSession

	// pid and secret are the backend key a cancel request names this session
	// by. See session.cancel.
	pid    int32
	secret int32

	user     string
	database string
	// params are the run-time settings in effect. It is keyed by the canonical
	// parameter spelling, never by whatever case the client used.
	params *bytemap.BytesTable

	sessionTransport
	sessionSettings
	sessionCancellation
	sessionActivityState
	sessionLimits
	sessionTransaction
	sessionObjects
	sessionNotifications
	sessionPipeline
	// msg is the decoded frontend message, reused so a session that serves a
	// million messages allocates one set of parameter slices.
	msg frontendMessage
	// rows is the per-row encoding scratch, retained for the same reason.
	rows         rowEncoder
	shape        simpleShape
	fusedFlusher fusedBESFlusher
}

type sessionTransport struct {
	// baseContext carries the immutable accepted-socket token and its dynamic
	// continuation provider. It is captured after pgwire admission and reused
	// for every backend operation, including an idle session's next query.
	baseContext context.Context
	// clockCtx is baseContext with the current statement's SQL clock
	// (sql_clock.go); baseContext points at it once the session is built.
	clockCtx           query.ClockContext
	clock              sessionClock
	endErr             error
	reactor            atomic.Pointer[reactorConn]
	readDeadlineSetAt  time.Time
	readDeadlineDur    time.Duration
	writeDeadlineSetAt time.Time
	writeDeadlineDur   time.Duration
	readDeadlineArmed  bool
	writeDeadlineArmed bool
	// A failed read leaves nobody to receive an error response.
	readFailed bool
	connSlot   uint32
	// terminated marks a clean client Terminate, which is not an error.
	terminated bool
	// directTLS marks a connection that completed PostgreSQL 17/18 direct TLS
	// startup (sslnegotiation=direct) before the startup packet.
	directTLS bool
	// binaryMode marks a VDB1 native binary wire session.
	binaryMode bool
	// handedOff marks ownership transferred to Server.reactors so serve/serveConn
	// skip releasing resources now owned by reactorConn.finalize().
	handedOff bool
	// preferredShardPlusOne records a SO_REUSEPORT listener's shard affinity
	// (shard index + 1); zero means round-robin reactor placement.
	preferredShardPlusOne int
}

type sessionSettings struct {
	// resetValues holds, per parameter, the value RESET restores when it is
	// not the built-in one: from the startup packet or a catalog default.
	// paramSources records each such value's source. Both stay nil for a
	// session with neither.
	resetValues  *bytemap.BytesTable
	paramSources *bytemap.Table[settings.Source]
	// appName caches params["application_name"] for activity updates.
	appName string
	// idleSessionTimeout and idleInTxTimeout cache idle_session_timeout and
	// idle_in_transaction_session_timeout so the message loop never parses a
	// setting per message.
	idleSessionTimeout time.Duration
	idleInTxTimeout    time.Duration
	// copyChunkRows > 0 commits autocommit COPY FROM in streaming chunks of
	// at most copyChunkRows rows. Controlled by SET vibedb.copy_chunk_rows = N.
	copyChunkRows int
	// roleAdmitted marks a session counted against its role's CONNECTION
	// LIMIT. It is written and read under the server's registry lock.
	roleAdmitted  bool
	activeRoleSet bool
	// typedResults controls whether plain column projections on declared tables
	// emit native PostgreSQL column OIDs (text, int8, float8, bool) instead of
	// json (OID 114). Controlled by SET vibedb.typed_results = on|off.
	typedResults bool
}

type sessionCancellation struct {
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
	cancelBackend     func()
	directCancel      context.CancelFunc
	directCtx         context.Context
	statementTimeout  time.Duration
	lockTimeout       time.Duration
	statementDeadline time.Time
	statementTimer    *time.Timer
	statementTimerFn  func()
	// transactionTimeout caches transaction_timeout. txDeadline is when the
	// current transaction, explicit or implicit, must end; zero outside a
	// transaction or with no timeout. timerIsTx marks the armed statement
	// timer as the transaction deadline, and txTimedOut records that it fired.
	// txTimedOut is guarded by cancelMu and survives endCancelable: the
	// message loop turns it into the FATAL.
	transactionTimeout time.Duration
	txDeadline         time.Time
	cancelActive       bool
	cancelShutdown     bool
	statementTimedOut  bool
	timerIsTx          bool
	txTimedOut         bool
	txTimeoutReported  bool
}

type sessionActivityState struct {
	// Activity telemetry read concurrently by pg_stat_activity under cancelMu.
	startedAt       time.Time
	clientAddr      string
	activityAppName string
	activityState   string
	activityQuery   string
}

type sessionLimits struct {
	// connMemShare/connMemReserved track enforced reservations against
	// nodemem.ShareConnections for this session's baseline and retained
	// prepared-statement/portal buffers.
	connMemShare    *nodemem.Share
	connMemReserved int64
	// rate is the role's shared bucket pair while either rate limit is set,
	// and nil otherwise; see rate_limit.go.
	rate     *roleRate
	stmtRate int64
	byteRate int64
	rateMark int64
	// txWriteKeys and txWriteBytes cache the per-transaction write limits
	// handed to the backend.
	txWriteKeys  int64
	txWriteBytes int64
	// tempFileLimit caches temp_file_limit in bytes, -1 for unlimited.
	tempFileLimit int64
	// resultRows and resultBytes cache vibedb.max_result_rows and
	// vibedb.max_result_bytes, 0 for unlimited.
	resultRows, resultBytes int64
}

type sessionTransaction struct {
	txSavedParams *bytemap.BytesTable
	txLocalParams *bytemap.BytesTable
	// txParamUndo journals every parameter change of the open block, oldest
	// first, so ROLLBACK TO can revert the changes made after its savepoint
	// (each savepoint records the journal length it was created at).
	txParamUndo  []txParamUndo
	txParamArena []byte
	// readStaleness is the session's vibedb.read_staleness and
	// appliedReadStaleness the bound the backend last accepted. Unlike the
	// policy it is not withdrawn for a transaction block: the strong policy
	// that block runs under ignores it, so the two never differ once a SET
	// returns.
	readStaleness        time.Duration
	appliedReadStaleness time.Duration
	// readPolicy is the session's vibedb.read_policy; appliedReadPolicy is
	// the policy the backend last accepted. They differ only inside an
	// explicit transaction block, whose reads run strong whatever the session
	// value says.
	readPolicy           ReadPolicy
	appliedReadPolicy    ReadPolicy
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
}

type sessionObjects struct {
	statements           protocolObjects[prepared]
	portals              protocolObjects[portal]
	holdCursors          *bytemap.Table[*holdCursor]
	holdCursorSerial     uint64
	holdCursorSavepoints []cursorSavepoint
	binaryStmts          []*prepared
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
	simpleCache *bytemap.Table[*prepared]
	simpleOrder []*prepared
	// parked are the unnamed statements that the session may take back, the
	// one parked longest ago first; see unnamed_cache.go.
	parked []*prepared
	// sharedUnnamed is one recycled shell for inline L2 sharedMeta executions
	// so unnamed Parse+Bind+Execute+Sync across thousands of distinct queries
	// preserves exact PostgreSQL unnamed-statement semantics with 0 allocs.
	sharedUnnamed *prepared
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
	// rowDescCat caches precomputed RowDescription table/view OIDs and O(1)
	// column attribute maps pinned to rowDescEpoch when the backend implements
	// BackendCatalogEpoch.
	rowDescCat   *rowDescCatalog
	rowDescEpoch uint64
	// catalogOIDs are session-local continuation tokens for psql's multi-query
	// \d exchange. They are assigned monotonically and never reused, so a table
	// created between name resolution and detail lookup cannot retarget an oid.
	catalogOIDs    []catalogOIDEntry
	nextCatalogOID uint32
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
	// failed marks the extended-protocol error state: after an error, every
	// message up to the next Sync is discarded. Losing this would let a client
	// that sent Parse/Bind/Execute/Sync as one batch have the Execute run
	// against a Bind that had already failed.
	failed bool
}

type sessionNotifications struct {
	// Asynchronous LISTEN / NOTIFY state. notifyMu protects notifyQueue,
	// notifyDropped, notifyWaiting, notifyWoken, and notifyClosed.
	notifyMu           sync.Mutex
	notifyQueue        []notification
	notifyDrain        []notification
	notifyDropped      uint64
	notifyListenCount  int
	txPendingNotifies  []queuedNotify
	txPendingListens   []txListenOp
	txNotifySavepoints []txNotifySavepoint
	notifyID           atomic.Uint64
	notifyPending      atomic.Bool
	notifyWaiting      bool
	notifyWoken        bool
	notifyClosed       bool
}

type sessionPipeline struct {
	// directPool lends independent backend sessions to pipelined single-shard
	// autocommit writes (see executeRuntimeExecAsync). Each borrowed session is
	// unrelated to s.sql, so several such writes can have their durable commit
	// in flight at once on one connection instead of serializing one at a time
	// behind the read loop. directCreated bounds total pool membership;
	// directPending is the ordered, not-yet-answered queue for this connection.
	directPool    chan *directPooledSession
	directCreated int
	directPending []pendingDirectExec
	// replyWaiter delays what the client sees until a committed change is in
	// force everywhere. Nil for backends without such changes.
	replyWaiter BackendReplyWaiter
}
