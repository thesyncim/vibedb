package pgwire

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
	// readFailed is set when reading from the client failed, so there is
	// nobody to send an error to. endErr is what ended a reactor session.
	readFailed bool
	endErr     error

	// pid and secret are the backend key a cancel request names this session
	// by. See session.cancel.
	pid    int32
	secret int32

	user     string
	database string
	// params are the run-time settings in effect. It is keyed by the canonical
	// parameter spelling, never by whatever case the client used.
	params *bytemap.BytesTable
	// resetValues holds, per parameter, the value RESET restores when it is
	// not the built-in one: from the startup packet or a catalog default.
	// paramSources records each such value's source. Both stay nil for a
	// session with neither.
	resetValues *bytemap.BytesTable
	// roleAdmitted marks a session counted against its role's CONNECTION
	// LIMIT. It is written and read under the server's registry lock.
	roleAdmitted bool
	paramSources *bytemap.Table[settings.Source]
	// appName caches params["application_name"] for activity updates.
	appName string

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

	unnamedStmt        *prepared
	unnamedPortal      *portal
	statements         map[string]*prepared
	portals            map[string]*portal
	readDeadlineArmed  bool
	writeDeadlineArmed bool
	readDeadlineSetAt  time.Time
	readDeadlineDur    time.Duration
	writeDeadlineSetAt time.Time
	writeDeadlineDur   time.Duration
	// Simple queries execute synchronously and never suspend a portal.
	// Allocate scratch only on first use and release all references after
	// each statement, including failures.
	simplePortal *portal
	// sparePortal caches one closed extended-protocol portal across Sync and
	// Close('P') so steady-state Bind/Execute/Sync loops avoid reallocating the
	// portal struct and its argument stores.
	sparePortal  *portal
	fusedFlusher fusedBESFlusher

	// simpleCache reuses lowered preparations across identical simple-query
	// texts; see simple_cache.go. It shares the prepared-input byte budget
	// with the named tables and dies with the session.
	simpleCache *bytemap.Table[*prepared]
	simpleOrder []*prepared
	// parked are the unnamed statements that the session may take back, the
	// one parked longest ago first; see unnamed_cache.go.
	parked []*prepared
	shape  simpleShape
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
	txSavedParams          *bytemap.BytesTable
	txLocalParams          *bytemap.BytesTable
	// txParamUndo journals every parameter change of the open block, oldest
	// first, so ROLLBACK TO can revert the changes made after its savepoint
	// (each savepoint records the journal length it was created at).
	txParamUndo  []txParamUndo
	txParamArena []byte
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
	// binaryMode marks a VDB1 native binary wire session.
	binaryMode  bool
	binaryStmts []*prepared
	// handedOff marks ownership transferred to Server.reactors so serve/serveConn
	// skip releasing resources now owned by reactorConn.finalize().
	handedOff bool
	reactor   atomic.Pointer[reactorConn]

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

func newSession(s *Server, conn net.Conn) *session {
	session := &session{
		server:      s,
		baseContext: serviceauthz.FrontendConnectionContextFromConn(context.Background(), conn),
		params:      bytemap.NewBytesTable(len(parameters)),
		// statements and portals allocate lazily on first named object write
		// via setStmt/setPortal to keep idle/simple-query connections lean.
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
	s.r = newReader(conn, 4<<10)
	s.w = newWriter(conn, writeFlushThreshold)
	// The accepted connection may carry a leftover startup/handshake deadline.
	s.readDeadlineArmed = true
	s.writeDeadlineArmed = true
	s.readDeadlineSetAt = time.Time{}
	s.readDeadlineDur = 0
	s.writeDeadlineSetAt = time.Time{}
	s.writeDeadlineDur = 0
	if s.server == nil || s.server.opts.WriteTimeout <= 0 {
		s.refreshWriteDeadline(conn, 0)
	}
	s.configureBeforeWrite(conn)
}

// configureBeforeWrite installs the pre-write deadline/reply-waiter hook only
// when either is active, avoiding a closure allocation and indirect call on the
// common fast path where WriteTimeout <= 0 and replyWaiter == nil.
func (s *session) configureBeforeWrite(conn net.Conn) {
	if s.replyWaiter == nil && (s.server == nil || s.server.opts.WriteTimeout <= 0) {
		s.w.beforeWrite = nil
		return
	}
	s.w.beforeWrite = func() {
		if s.replyWaiter != nil {
			s.replyWaiter.AwaitReply()
		}
		s.refreshWriteDeadline(conn, s.server.opts.WriteTimeout)
	}
}

// minDeadlineRefreshInterval is the minimum timeout duration eligible for
// horizon caching. Shorter timeouts always issue a fresh Set*Deadline syscall
// so tight deadlines and timeout tests remain exact.
const minDeadlineRefreshInterval = 200 * time.Millisecond

func (s *session) resetReadDeadlineState() {
	s.readDeadlineArmed = false
	s.readDeadlineSetAt = time.Time{}
	s.readDeadlineDur = 0
}

func (s *session) resetWriteDeadlineState() {
	s.writeDeadlineArmed = false
	s.writeDeadlineSetAt = time.Time{}
	s.writeDeadlineDur = 0
}

// refreshReadDeadline keeps the connection's read deadline ahead of wait
// without issuing a SetReadDeadline syscall on every message.
func (s *session) refreshReadDeadline(wait time.Duration) {
	if wait <= 0 {
		if s.readDeadlineArmed {
			s.resetReadDeadlineState()
			deadline(s.conn, s.conn.SetReadDeadline, 0)
		}
		return
	}
	if wait < minDeadlineRefreshInterval {
		s.readDeadlineArmed = true
		s.readDeadlineSetAt = time.Time{}
		s.readDeadlineDur = 0
		deadline(s.conn, s.conn.SetReadDeadline, wait)
		return
	}
	now := time.Now()
	margin := min(wait/4, time.Second)
	if !s.readDeadlineArmed || s.readDeadlineDur != wait || s.readDeadlineSetAt.IsZero() || now.Sub(s.readDeadlineSetAt) >= margin {
		s.readDeadlineArmed = true
		s.readDeadlineSetAt = now
		s.readDeadlineDur = wait
		_ = s.conn.SetReadDeadline(now.Add(wait))
	}
}

// refreshWriteDeadline keeps conn's write deadline ahead of wt without issuing
// a SetWriteDeadline syscall on every Sync or flush.
func (s *session) refreshWriteDeadline(conn net.Conn, wt time.Duration) {
	if wt <= 0 {
		if s.writeDeadlineArmed {
			s.resetWriteDeadlineState()
			deadline(conn, conn.SetWriteDeadline, 0)
		}
		return
	}
	if wt < minDeadlineRefreshInterval {
		s.writeDeadlineArmed = true
		s.writeDeadlineSetAt = time.Time{}
		s.writeDeadlineDur = 0
		deadline(conn, conn.SetWriteDeadline, wt)
		return
	}
	now := time.Now()
	margin := min(wt/4, time.Second)
	if !s.writeDeadlineArmed || s.writeDeadlineDur != wt || s.writeDeadlineSetAt.IsZero() || now.Sub(s.writeDeadlineSetAt) >= margin {
		s.writeDeadlineArmed = true
		s.writeDeadlineSetAt = now
		s.writeDeadlineDur = wt
		_ = conn.SetWriteDeadline(now.Add(wt))
	}
}

func (s *session) getStmt(name string) (*prepared, bool) {
	if name == "" {
		return s.unnamedStmt, s.unnamedStmt != nil
	}
	st, ok := s.statements[name]
	return st, ok
}

func (s *session) setStmt(name string, st *prepared) {
	if name == "" {
		s.unnamedStmt = st
		return
	}
	if s.statements == nil {
		s.statements = map[string]*prepared{}
	}
	s.statements[name] = st
}

func (s *session) deleteStmt(name string) {
	if name == "" {
		s.unnamedStmt = nil
		return
	}
	delete(s.statements, name)
}

func (s *session) getPortal(name string) (*portal, bool) {
	if name == "" {
		return s.unnamedPortal, s.unnamedPortal != nil
	}
	p, ok := s.portals[name]
	return p, ok
}

func (s *session) setPortal(name string, p *portal) {
	if name == "" {
		s.unnamedPortal = p
		return
	}
	if s.portals == nil {
		s.portals = map[string]*portal{}
	}
	s.portals[name] = p
}

func (s *session) deletePortal(name string) {
	if name == "" {
		s.unnamedPortal = nil
		return
	}
	delete(s.portals, name)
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
	state := s.idleActivityState()
	appName := s.appName
	s.cancelMu.Lock()
	if s.statementTimer != nil {
		s.statementTimer.Stop()
	}
	s.statementDeadline = time.Time{}
	s.statementTimedOut = false
	s.cancelActive = false
	s.activityState = state
	s.activityAppName = appName
	s.queryCancel.Reset()
	s.cancelMu.Unlock()
}

func (s *session) idleActivityState() string {
	switch s.transactionStatus() {
	case statusInTx:
		return "idle in transaction"
	case statusFailedT:
		return "idle in transaction (aborted)"
	default:
		return "idle"
	}
}

func (s *session) refreshIdleActivityState() {
	state := s.idleActivityState()
	appName := s.appName
	s.cancelMu.Lock()
	if !s.cancelActive {
		s.activityState = state
	}
	s.activityAppName = appName
	s.cancelMu.Unlock()
}

func (s *session) recordActivityQuery(sql string) {
	appName := s.appName
	s.cancelMu.Lock()
	s.activityQuery = sql
	s.activityAppName = appName
	s.cancelMu.Unlock()
}

// serve runs the whole session.
func (s *session) serve() error {
	defer func() {
		if !s.handedOff {
			s.release()
		}
	}()
	// Unregistering is deferred before startup rather than after it, because
	// startup can fail after the session has been admitted; a session that
	// returned while still in the registry would be a permanently occupied
	// connection slot and a cancel target that no longer exists. Unregistering
	// a session that was never registered is a no-op, since a backend PID is
	// assigned only on admission and is never zero.
	defer func() {
		if !s.handedOff {
			s.server.unregister(s)
		}
	}()
	if isBin, err := s.peekBinaryWireMagic(); err != nil {
		return err
	} else if isBin {
		if err := s.binaryStartup(); err != nil {
			return err
		}
		if s.server != nil && s.server.reactors != nil && s.server.reactors.handOff(s, s.conn) {
			return nil
		}
		return s.binaryLoop()
	}
	if err := s.startup(); err != nil {
		s.reportStartupFailure(err)
		return err
	}
	if s.terminated {
		return nil
	}
	if s.server != nil && s.server.reactors != nil && s.server.reactors.handOff(s, s.conn) {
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
	if p := s.unnamedPortal; p != nil {
		p.release()
		s.unnamedPortal = nil
	}
	if p := s.simplePortal; p != nil {
		p.release()
		s.simplePortal = nil
	}
	if p := s.sparePortal; p != nil {
		p.release()
		s.sparePortal = nil
	}
	for _, p := range s.portals {
		p.release()
	}
	s.portals = nil
	s.portalBytes = 0
	if st := s.unnamedStmt; st != nil {
		st.release()
		s.unnamedStmt = nil
	}
	for _, st := range s.statements {
		st.release()
	}
	s.statements = nil
	s.dropParked()
	s.parked = nil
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
	for i, st := range s.binaryStmts {
		if st != nil {
			st.release()
			s.binaryStmts[i] = nil
		}
	}
	s.binaryStmts = nil
	if s.sql != nil {
		_ = s.sql.Close()
		s.sql = nil
	}
}

// flush pushes buffered output, applying the write deadline.
func (s *session) flush() error {
	return s.w.flush()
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

// loop runs the message loop until the client terminates or the connection
// fails.
func (s *session) loop() error {
	for {
		if more, err := s.turn(); err != nil || !more {
			return err
		}
	}
}

// turn waits for one frontend message and handles it. It is shared by loop and
// the reactor's workers, so a session behaves the same on either. more is false
// once the session has ended; err is nil if the client ended it.
func (s *session) turn() (more bool, err error) {
	txStatus := s.transactionStatus()
	idleClean := txStatus == statusIdle && !s.failed && len(s.directPending) == 0 && s.w.buffered() == 0
	if idleClean && s.notifyPending.Load() {
		if err := s.flushNotifications(); err != nil {
			return false, s.endWith(err)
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
					return false, s.endWith(err)
				}
				continue
			}
			s.readDeadlineArmed = !idleDeadline.IsZero()
			s.readDeadlineSetAt = time.Time{}
			s.readDeadlineDur = 0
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
						return false, s.endWith(err)
					}
				}
				if !idleDeadline.IsZero() && !time.Now().Before(idleDeadline) {
					return false, s.die(s.timeoutError(waitKind))
				}
				if woken {
					continue
				}
			}
			if s.terminated || errors.Is(peekErr, io.EOF) {
				return false, nil
			}
			return false, peekErr
		}
	}
	tag, body, err := s.nextMessage(maxMessageBody, wait, waitKind)
	if err != nil {
		if s.terminated || errors.Is(err, io.EOF) {
			return false, nil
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
			return false, s.die(expired)
		}
		return false, s.endWith(err)
	}
	if err := s.dispatch(tag, body); err != nil {
		return false, s.endWith(err)
	}
	if s.terminated {
		return false, nil
	}
	if s.transactionTimeout > 0 && s.wasTransactionTimeout() {
		return false, s.endTimedOutTransaction()
	}
	return true, nil
}

// endWith ends the session with err and returns it. Unless the client already
// has the reason, or its socket is what failed, it is told with a FATAL
// ErrorResponse: a connection that just closes looks like a network fault.
func (s *session) endWith(err error) error {
	if s.terminated || s.readFailed || s.w.err != nil || s.w.fatalSent {
		return err
	}
	e := *s.backendError(err, "")
	e.severity = "FATAL"
	_ = s.die(&e)
	return err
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
		s.refreshReadDeadline(wait)
		if _, err := s.r.br.Peek(1); err != nil {
			if wait > 0 && isTimeout(err) {
				return 0, nil, s.timeoutError(kind)
			}
			s.readFailed = true
			return 0, nil, err
		}
	}
	if !s.r.hasCompleteMessage() {
		s.refreshReadDeadline(s.server.opts.MessageReadTimeout)
	}
	tag, body, err := s.r.next(max)
	if err != nil && isTimeout(err) {
		s.resetReadDeadlineState()
		deadline(s.conn, s.conn.SetReadDeadline, 0)
		return 0, nil, fatal(sqlstateProtocolViolation, fmt.Sprintf(
			"terminating connection: a frontend message did not arrive within %s of its first byte",
			s.server.opts.MessageReadTimeout))
	}
	if err == errBadLength || err == errMessageTooLarge {
		return 0, nil, fatal(sqlstateProtocolViolation, err.Error())
	}
	s.readFailed = err != nil
	return tag, body, err
}

// timeoutError is the FATAL for an expired wait. It clears the expired read
// deadline so nothing else on the connection inherits it.
func (s *session) timeoutError(kind waitKind) *pgError {
	s.resetReadDeadlineState()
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

// runOneReactorTurn runs one turn on an unpinned reactor worker. It returns
// false once the session has ended, leaving the reason in endErr.
func (s *session) runOneReactorTurn() bool {
	if s.binaryMode {
		return s.runOneBinaryTurn()
	}
	more, err := s.turn()
	s.endErr = err
	return more && err == nil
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
	if tag == msgBind && !s.failed && len(s.directPending) == 0 {
		s.stampMessage()
		handled, ferr := s.tryFusedBindExecuteSyncRaw(body)
		if !handled {
			handled, ferr = s.tryFusedWrites(body)
		}
		if handled {
			s.endImplicitTransaction()
			return ferr
		}
	}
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
		if s.w.buffered() > 0 {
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

func queryCanceled() *pgError {
	return newError(sqlstateQueryCanceled,
		"canceling statement due to a cancel request").withCause(query.ErrCanceled)
}

func statementTimeoutCanceled() *pgError {
	return newError(sqlstateQueryCanceled,
		"canceling statement due to statement timeout").withCause(query.ErrCanceled)
}
