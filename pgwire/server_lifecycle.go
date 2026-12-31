package pgwire

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"runtime/debug"
	"sort"
	"time"

	"github.com/thesyncim/vibekit/reactor"
)

// serveAdmittedConnection runs an admitted connection and reports its terminal
// error only after every resource and shutdown-accounting entry has been
// released. The ordering is what makes OnError reentrant with Close: reporting
// while this connection still contributed to wg would make Close wait for the
// callback that was itself calling Close.
func (s *Server) serveAdmittedConnection(conn net.Conn, slot uint32) {
	s.serveAdmittedConnectionShard(conn, slot, -1)
}

func (s *Server) serveAdmittedConnectionShard(conn net.Conn, slot uint32, shardIdx int) {
	err := s.serveConnShard(conn, slot, shardIdx)
	if err != nil && s.opts.OnError != nil {
		s.opts.OnError(err)
	}
}

func (s *Server) serveConnShard(conn net.Conn, connSlot uint32, shardIdx int) (err error) {
	// Done was added by admitConnection. Declare it before the resource
	// defers so LIFO ordering removes and closes the connection first.
	defer s.wg.Done()
	var sess *session
	defer func() {
		if sess == nil || !sess.handedOff {
			s.releaseConnection(connSlot)
			_ = conn.Close()
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			stack := debug.Stack()
			err = fmt.Errorf("pgwire: panic in session: %v\n%s", r, stack)
			// Best-effort FATAL XX000 notification while conn is still open.
			// Run inside a nested recover so a broken writer/conn cannot re-panic.
			func() {
				defer func() { _ = recover() }()
				if sess != nil && sess.w != nil && sess.w.dst != nil && sess.w.err == nil {
					writeConn := sess.conn
					if writeConn == nil {
						writeConn = conn
					}
					writeTimeout := time.Second
					if s.opts.WriteTimeout > 0 && s.opts.WriteTimeout < writeTimeout {
						writeTimeout = s.opts.WriteTimeout
					}
					sess.w.beforeWrite = nil
					_ = writeConn.SetWriteDeadline(time.Now().Add(writeTimeout))
					sess.w.errorResponse(fatal(sqlstateInternalError, "internal server error"))
					_ = sess.w.flush()
				}
			}()
		}
	}()
	enableKeepAlive(conn)
	sess = s.newSession(conn)
	sess.connSlot = connSlot
	if shardIdx >= 0 {
		sess.preferredShardPlusOne = shardIdx + 1
	}
	return sess.serve()
}

// TCP keepalive is what detects a dead peer on a session that waits
// indefinitely for its next statement. With these values a peer that vanished
// without a FIN or RST is found after at most KeepAliveIdle + KeepAliveCount *
// KeepAliveInterval = 150 s. Setting it per connection makes the guarantee
// independent of how the caller built its listener.
const (
	KeepAliveIdle     = 15 * time.Second
	KeepAliveInterval = 15 * time.Second
	KeepAliveCount    = 9
)

func enableKeepAlive(conn net.Conn) {
	if tcp, ok := conn.(interface {
		SetKeepAliveConfig(net.KeepAliveConfig) error
	}); ok {
		_ = tcp.SetKeepAliveConfig(net.KeepAliveConfig{
			Enable: true, Idle: KeepAliveIdle, Interval: KeepAliveInterval, Count: KeepAliveCount,
		})
	}
}

// Close stops accepting, cancels every registered execution, closes every open
// connection, and waits for every session goroutine to return.
//
// Both signals are necessary. Cooperative cancellation reaches a session
// currently inside heap/durable scan, join, filtered DML, or spill work;
// closing its connection wakes a session blocked in Read or Write. The session
// slice is copied under the registry lock and signaled after unlock, avoiding
// any lock inversion with the unregister defers each exiting session runs.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.state == serverClosed {
		s.mu.Unlock()
		s.unsubscribeNotifications()
		s.wg.Wait()
		return nil
	}
	s.state = serverClosed
	s.notifyClosed.Store(true)
	listeners := make([]net.Listener, len(s.listeners))
	copy(listeners, s.listeners)
	conns := make([]net.Conn, 0, s.connCount)
	for _, conn := range s.connSlots {
		if conn != nil {
			conns = append(conns, conn)
		}
	}
	sessions := make([]*session, 0, s.sessions.len())
	s.sessions.forEach(func(sess *session) bool {
		sessions = append(sessions, sess)
		return true
	})
	s.mu.Unlock()

	var err error
	for _, l := range listeners {
		if closeErr := l.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}
	for _, sess := range sessions {
		sess.shutdownCancel()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	if s.reactors != nil {
		s.reactors.close()
	}
	if s.wireMeta != nil {
		s.wireMeta.clear()
	}
	s.unsubscribeNotifications()
	s.wg.Wait()
	return err
}

// admitConnection bounds sockets and goroutines before startup reads or SCRAM
// work begin. The small cushion gives CancelRequest, which arrives on a new
// connection by protocol design, a chance to reach a fully occupied server. It
// cannot be a dedicated reserve because the packet type is unknown until after
// admission and a startup read.
func (s *Server) allocConnSlotLocked(conn net.Conn) uint32 {
	var idx uint32
	if n := len(s.connFree); n > 0 {
		idx = s.connFree[n-1]
		s.connFree = s.connFree[:n-1]
		s.connSlots[idx] = conn
	} else {
		idx = uint32(len(s.connSlots))
		s.connSlots = append(s.connSlots, conn)
	}
	s.connCount++
	return idx + 1
}

func (s *Server) admitConnection(conn net.Conn) (uint32, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != serverRunning {
		return 0, false
	}
	if s.opts.MaxConnections != UnlimitedConnections &&
		s.connCount >= s.opts.MaxConnections+cancelRequestSlots {
		return 0, false
	}
	// Add while holding the same lock Close uses to cross into Wait. This
	// prevents a ServeConn admitted concurrently with shutdown from calling
	// WaitGroup.Add after Close has already begun waiting at a zero count.
	s.wg.Add(1)
	return s.allocConnSlotLocked(conn), true
}

func (s *Server) releaseConnection(slot uint32) {
	if slot == 0 {
		return
	}
	s.mu.Lock()
	idx := slot - 1
	if int(idx) < len(s.connSlots) && s.connSlots[idx] != nil {
		s.connSlots[idx] = nil
		s.connFree = append(s.connFree, idx)
		s.connCount--
	}
	s.mu.Unlock()
}

// transferConnToReactor atomically replaces sess's slot with rc, records
// sess.reactor, and takes a Server.wg reference so Server.Close() and
// pg_terminate_backend always see rc without racing sess.conn.
func (s *Server) transferConnToReactor(sess *session, rc net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != serverRunning {
		return false
	}
	sess.reactor.Store(rc.(*reactorConn))
	if sess.connSlot > 0 && int(sess.connSlot-1) < len(s.connSlots) {
		s.connSlots[sess.connSlot-1] = rc
	} else {
		sess.connSlot = s.allocConnSlotLocked(rc)
	}
	s.wg.Add(1)
	return true
}

func (s *Server) lifecycleState() serverLifecycleState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

func (s *Server) addListener(l net.Listener) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != serverRunning {
		return false
	}
	for _, existing := range s.listeners {
		if existing == l {
			return true
		}
	}
	s.listeners = append(s.listeners, l)
	return true
}

func (s *Server) removeListener(l net.Listener) {
	s.mu.Lock()
	for i, existing := range s.listeners {
		if existing == l {
			last := len(s.listeners) - 1
			s.listeners[i] = s.listeners[last]
			s.listeners[last] = nil
			s.listeners = s.listeners[:last]
			break
		}
	}
	s.mu.Unlock()
	_ = l.Close()
}

// register admits a session, assigning it the backend key a cancel request
// will name it by. It reports false when the server is closed or full.
func (s *Server) register(sess *session) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == serverClosed {
		return false
	}
	if s.opts.MaxConnections > 0 && s.live >= s.opts.MaxConnections {
		return false
	}
	// Backend PIDs are handed out in sequence, skipping zero and any value a
	// live session already holds. Both guards matter only after two billion
	// connections, but the cost of getting it wrong then is a cancel request
	// delivered to the wrong session, and zero is reserved so that unregister
	// can tell an admitted session from one that never was.
	for {
		s.nextPID++
		if s.nextPID <= 0 {
			s.nextPID = 1
		}
		if s.sessions.get(s.nextPID) == nil {
			break
		}
	}
	sess.pid = s.nextPID
	s.sessions.set(sess.pid, sess)
	s.live++
	return true
}

// admitRole marks sess as an authenticated session of its user and, when
// limit is not negative, refuses it if limit sessions of that user are
// already admitted. The scan runs under the registry lock, so two
// concurrent logins cannot both take the last slot; it runs only for a
// limited role, at connection time.
func (s *Server) admitRole(sess *session, limit int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit >= 0 {
		n := 0
		s.sessions.forEach(func(other *session) bool {
			if other != sess && other.roleAdmitted && other.user == sess.user {
				n++
			}
			return true
		})
		if n >= limit {
			return false
		}
	}
	sess.roleAdmitted = true
	return true
}

// unregister removes sess if it is the session currently holding its PID. The
// identity check rather than a bare delete is what keeps a late unregister from
// evicting a newer session that was given the same number.
func (s *Server) unregister(sess *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions.get(sess.pid) == sess {
		s.sessions.delete(sess.pid)
		s.live--
	}
}

// cancelRequest delivers an out-of-band cancel to the named session, if the
// secret matches. A mismatch is ignored silently, which is what the protocol
// requires: answering would turn the cancel port into an oracle for guessing
// backend keys.
func (s *Server) cancelRequest(pid, secret int32) {
	s.mu.Lock()
	sess := s.sessions.get(pid)
	s.mu.Unlock()
	if sess != nil && sess.secret == secret {
		sess.cancel()
	}
}

func (s *Server) canSignalSession(callerUser string, target *session) bool {
	if target == nil {
		return false
	}
	if target.user == callerUser {
		return true
	}
	// Under Trust auth (loopback dev), any session may signal any local session.
	// Under authenticated SCRAM, a user may only signal their own sessions.
	_, isTrust := s.opts.Auth.(trustAuth)
	return s.opts.Auth == nil || isTrust
}

func (s *Server) lookupSignalTarget(callerUser string, pid int32) *session {
	if s == nil || pid <= 0 {
		return nil
	}
	s.mu.Lock()
	target := s.sessions.get(pid)
	s.mu.Unlock()
	if !s.canSignalSession(callerUser, target) {
		return nil
	}
	return target
}

// cancelBackendByPID implements pg_cancel_backend(pid), returning true if an
// authorized target session was found and signaled.
func (s *Server) cancelBackendByPID(callerUser string, pid int32) bool {
	target := s.lookupSignalTarget(callerUser, pid)
	if target == nil {
		return false
	}
	target.cancel()
	return true
}

// terminateBackendByPID implements pg_terminate_backend(pid), canceling any
// active query and closing the target connection so open transactions roll back
// immediately.
func (s *Server) terminateBackendByPID(callerUser string, pid int32) bool {
	if s == nil || pid <= 0 {
		return false
	}
	s.mu.Lock()
	target := s.sessions.get(pid)
	if !s.canSignalSession(callerUser, target) {
		s.mu.Unlock()
		return false
	}
	var conn net.Conn
	if target.connSlot > 0 && int(target.connSlot-1) < len(s.connSlots) {
		conn = s.connSlots[target.connSlot-1]
	}
	s.mu.Unlock()
	target.shutdownCancel()
	if rc := target.reactor.Load(); rc != nil {
		rc.Shutdown()
	} else if conn != nil {
		_ = conn.Close()
	}
	return true
}

type sessionActivity struct {
	pid          int32
	datname      string
	usename      string
	appName      string
	clientAddr   string
	backendStart string
	state        string
	query        string
}

func (s *Server) activitySnapshot() []sessionActivity {
	s.mu.Lock()
	list := make([]*session, 0, s.sessions.len())
	s.sessions.forEach(func(sess *session) bool {
		list = append(list, sess)
		return true
	})
	s.mu.Unlock()

	out := make([]sessionActivity, 0, len(list))
	for _, sess := range list {
		sess.cancelMu.Lock()
		act := sessionActivity{
			pid:          sess.pid,
			datname:      sess.database,
			usename:      sess.user,
			appName:      sess.activityAppName,
			clientAddr:   sess.clientAddr,
			backendStart: sess.startedAt.Format(time.RFC3339),
			state:        sess.activityState,
			query:        sess.activityQuery,
		}
		sess.cancelMu.Unlock()
		if act.state == "" {
			act.state = "idle"
		}
		out = append(out, act)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].pid < out[j].pid })
	return out
}

// MetricsSnapshot is a point-in-time aggregate of live PostgreSQL wire sessions
// and pg_stat_statements counters suitable for Prometheus exposition.
type MetricsSnapshot struct {
	SessionsActive          uint64
	SessionsIdle            uint64
	SessionsIdleInTx        uint64
	SessionsIdleInTxAborted uint64
	StatementsTracked       uint64
	StatementCallsTotal     uint64
	StatementRowsTotal      uint64
	StatementExecNanosTotal uint64
}

// MetricsSnapshot returns live session state counts and lock-free cumulative
// statement execution aggregates for this Server.
func (s *Server) MetricsSnapshot() MetricsSnapshot {
	if s == nil {
		return MetricsSnapshot{}
	}
	var out MetricsSnapshot
	for _, a := range s.activitySnapshot() {
		switch a.state {
		case "active":
			out.SessionsActive++
		case "idle in transaction":
			out.SessionsIdleInTx++
		case "idle in transaction (aborted)":
			out.SessionsIdleInTxAborted++
		default:
			out.SessionsIdle++
		}
	}
	if s.stmtStats != nil {
		snaps := s.stmtStats.snapshot()
		out.StatementsTracked = uint64(len(snaps))
		for i := range snaps {
			out.StatementCallsTotal += snaps[i].calls
			if snaps[i].rows > 0 {
				out.StatementRowsTotal += uint64(snaps[i].rows)
			}
			out.StatementExecNanosTotal += snaps[i].totalNanos
		}
	}
	return out
}

func (s *Server) recordStatementStat(database, user, rawSQL string, dur time.Duration, rows int64) {
	if s == nil || s.stmtStats == nil {
		return
	}
	s.stmtStats.record(database, user, rawSQL, dur, rows)
}

func (s *Server) recordBorrowedStatementStat(database, user, rawSQL string, dur time.Duration, rows int64) {
	if s == nil || s.stmtStats == nil {
		return
	}
	s.stmtStats.recordBorrowed(database, user, rawSQL, dur, rows)
}

func (s *Server) recordStatementStatForPrepared(stmt *prepared, database, user string, dur time.Duration, rows int64) {
	if s == nil || s.stmtStats == nil {
		return
	}
	s.stmtStats.recordForPrepared(stmt, database, user, dur, rows)
}

func (s *Server) recordStatementStatForSharedMeta(meta *sharedWireMeta, database, user string, shardIdx uint64, dur time.Duration, rows int64) {
	if s == nil || s.stmtStats == nil {
		return
	}
	s.stmtStats.recordForSharedMeta(meta, database, user, shardIdx, dur, rows)
}

func (s *Server) resetStatementStats() {
	if s == nil || s.stmtStats == nil {
		return
	}
	s.stmtStats.reset()
}

func (s *Server) statementStatsSnapshot() []stmtStatsSnapshot {
	if s == nil || s.stmtStats == nil {
		return nil
	}
	return s.stmtStats.snapshot()
}

// randomKey returns the secret half of a backend key. It comes from
// crypto/rand because it is the only thing standing between a peer who can open
// a connection and the ability to cancel other people's queries.
func randomKey() (int32, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(b[:])), nil
}

// deadline applies a timeout to conn, or clears any existing one when d is
// zero.
func deadline(conn net.Conn, set func(time.Time) error, d time.Duration) {
	if d <= 0 {
		_ = set(time.Time{})
		return
	}
	_ = set(time.Now().Add(d))
}

const (
	defaultReactorRingCap     = 4 << 10
	maxRetainedReactorRingCap = 8 << 10
)

type reactorRing = reactor.Ring
