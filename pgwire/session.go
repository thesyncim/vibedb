package pgwire

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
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

func (s *Server) newSession(conn net.Conn) *session {
	session := &session{
		server:           s,
		sessionTransport: sessionTransport{baseContext: FrontendConnectionContextFromConn(context.Background(), conn)},
		params:           bytemap.NewBytesTable(len(parameters)),
		// The backend starts at the default bound.
		sessionTransaction: sessionTransaction{
			readStaleness:        DefaultReadStaleness,
			appliedReadStaleness: DefaultReadStaleness,
		},
	}
	session.unnamedBind.init(&session.msg)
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

func (s *session) refreshDeadline(conn net.Conn, setFn func(time.Time) error, wait time.Duration, armed *bool, setAt *time.Time, dur *time.Duration) {
	if wait <= 0 {
		if *armed {
			*armed, *setAt, *dur = false, time.Time{}, 0
			deadline(conn, setFn, 0)
		}
		return
	}
	if wait < minDeadlineRefreshInterval {
		*armed, *setAt, *dur = true, time.Time{}, 0
		deadline(conn, setFn, wait)
		return
	}
	now := time.Now()
	margin := min(wait/4, time.Second)
	if !*armed || *dur != wait || setAt.IsZero() || now.Sub(*setAt) >= margin {
		*armed, *setAt, *dur = true, now, wait
		_ = setFn(now.Add(wait))
	}
}

func (s *session) refreshReadDeadline(wait time.Duration) {
	s.refreshDeadline(s.conn, s.conn.SetReadDeadline, wait, &s.readDeadlineArmed, &s.readDeadlineSetAt, &s.readDeadlineDur)
}

func (s *session) refreshWriteDeadline(conn net.Conn, wt time.Duration) {
	s.refreshDeadline(conn, conn.SetWriteDeadline, wt, &s.writeDeadlineArmed, &s.writeDeadlineSetAt, &s.writeDeadlineDur)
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
func (s *session) signalCancelLocked() {
	s.queryCancel.Cancel()
	if s.cancelBackend != nil {
		s.cancelBackend()
	}
	if s.directCancel != nil {
		s.directCancel()
	}
}

func (s *session) cancel() {
	s.cancelMu.Lock()
	defer s.cancelMu.Unlock()
	if !s.cancelActive {
		return
	}
	s.signalCancelLocked()
}

// shutdownCancel is stronger than a protocol CancelRequest: Close must also
// stop a command whose bytes were already read but whose cancellation window
// has not opened yet. Latching cancelShutdown makes a future beginCancelable
// re-arm the executor instead of clearing the shutdown signal.
func (s *session) shutdownCancel() {
	s.cancelMu.Lock()
	s.cancelShutdown = true
	s.signalCancelLocked()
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
	s.signalCancelLocked()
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

func (s *session) tryReactorHandOff() bool {
	if s.server == nil || s.server.reactors == nil {
		return false
	}
	if s.preferredShardPlusOne > 0 {
		return s.server.reactors.handOffToShard(s, s.conn, s.preferredShardPlusOne-1)
	}
	return s.server.reactors.handOff(s, s.conn)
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
	if isTLS, err := s.tryDirectTLS(); err != nil {
		return err
	} else if isTLS {
		s.directTLS = true
	} else if isBin, err := s.peekBinaryWireMagic(); err != nil {
		return err
	} else if isBin {
		if err := s.binaryStartup(); err != nil {
			return err
		}
		if s.tryReactorHandOff() {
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
	if s.tryReactorHandOff() {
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
	if p := s.portals.unnamed; p != nil {
		p.release()
		s.portals.unnamed = nil
	}
	if p := s.simplePortal; p != nil {
		p.release()
		s.simplePortal = nil
	}
	if p := s.sparePortal; p != nil {
		p.release()
		s.sparePortal = nil
	}
	for _, p := range s.portals.eachNamed {
		p.release()
	}
	s.portals.named = nil
	s.closeAllHoldCursors()
	s.portalBytes = 0
	s.releaseStatements()
	s.statements.named = nil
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
	s.unnamedBind = bindSlot{}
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
				s.rollbackHoldCursors()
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
	if err := s.msg.decode(tag, body); err != nil {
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
		// decode accepts it, and there is no exchange left for it to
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

// FrontendConnectionContextCarrier lets protocol servers preserve connection
// context across TLS and PostgreSQL startup without depending on cluster or
// authorization packages. The optional interface is intentionally structural
// so ordinary net.Conn users remain source compatible.
type FrontendConnectionContextCarrier interface {
	FrontendConnectionContext(context.Context) context.Context
}

// FrontendConnectionContextFromConn returns ctx, or the carrier-provided
// context when conn implements FrontendConnectionContextCarrier.
func FrontendConnectionContextFromConn(ctx context.Context, conn any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	carrier, ok := conn.(FrontendConnectionContextCarrier)
	if !ok || carrier == nil {
		return ctx
	}
	return carrier.FrontendConnectionContext(ctx)
}
