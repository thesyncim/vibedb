package pgwire

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/reactor"
)

// The listener, its configuration, and the registry a cancel request looks a
// session up in.
//
// # Concurrency
//
// One connection is one session, served by one goroutine, and a session owns
// everything that is single-consumer: its SQL runtime session, its prepared
// statements and cursors, its portals, and its read and write buffers.
// None of it is reachable from another goroutine, which is what makes the
// engine's single-consumer contract hold without a lock on the hot path.
//
// Exactly three things are shared, and each is shared deliberately. The SQL
// database opens one independently owned runtime session per connection. The
// [Options] are read-only after construction. And the session registry is a
// map guarded by a mutex, touched
// once when a session starts, once when it ends, and once per cancel request —
// never on a query path.
//
// A cancel request arrives on its own connection, which is the protocol's
// design and the reason the registry exists at all: the connection running the
// query is blocked reading or executing, so the only way to reach it is out of
// band. What this server does with one is described on [session.cancel].

// versionString is what version() and the server_version parameter report.
//
// The number is a compatibility claim and not a description. Client libraries
// parse server_version and several refuse to connect to something they cannot
// place, so a version has to be reported; what it means here is "the protocol
// and the parameter set of that era", not "the SQL surface of that release".
// The parenthetical says what this actually is, and doc.go says what it can and
// cannot do. Nothing about the SQL surface should be inferred from the number.
const (
	serverVersion    = "16.0"
	serverVersionNum = "160000"
	versionString    = "PostgreSQL " + serverVersion + " (vibedb pgwire)"
)

// Safe defaults selected for zero-valued resource fields.
const (
	DefaultMaxConnections     = 128
	DefaultReadTimeout        = 10 * time.Second
	DefaultWriteTimeout       = 30 * time.Second
	DefaultMessageReadTimeout = 5 * time.Minute
	// Results stream, so a materialized result is unlimited unless the
	// server or the session's vibedb.max_result_rows/bytes bounds it.
	DefaultMaxResultRows        = UnlimitedResults
	DefaultMaxResultBytes       = UnlimitedResults
	DefaultMaxIntermediateBytes = query.DefaultIntermediateBytes

	// UnlimitedConnections and UnlimitedResults are explicit opt-outs from the
	// corresponding finite defaults. A negative timeout explicitly disables
	// that deadline.
	UnlimitedConnections = -1
	UnlimitedResults     = -1

	// cancelRequestSlots are a bounded pre-startup admission cushion. They give
	// an out-of-band CancelRequest an opportunity to reach a server whose
	// ordinary session slots are full, but are not dedicated: the packet type is
	// unknowable until it is read, so slow ordinary startups can occupy them.
	// The finite default ReadTimeout plus the startup negotiation-attempt bound
	// keeps each such occupation finite.
	cancelRequestSlots = 8
)

// Options configure a [Server]. Authentication is intentionally the one field
// with no default: callers must choose [Trust] or [SCRAM] explicitly.
type Options struct {
	// GraphForSession grants an authenticated embedded login access to a
	// pinned reader. Custom backends manage their own graph permissions.
	GraphForSession func(SessionIdentity) query.GraphReader
	// Auth is the authentication mechanism. It is required. [Trust] accepts
	// every connection and must be written explicitly, which prevents a
	// forgotten production setting from silently disabling authentication.
	Auth Authenticator

	tlsOptions

	// RequireTLS rejects ordinary startup and cancellation packets received in
	// plaintext. It requires TLSConfig. Leave it false only when plaintext is an
	// intentional compatibility path, such as a loopback or unix-socket
	// listener inside a trust boundary.
	RequireTLS bool

	// Database, when non-empty, is the only database name a client may ask
	// for. An empty Database accepts any name, which is what a single-store
	// server usually wants: the name is a label here, because the Database is
	// already the whole SQL catalog this server can reach.
	Database string

	// DefaultTypedResults enables native PostgreSQL types on declared projections
	// at startup and on RESET. Clients can override it with vibedb.typed_results.
	DefaultTypedResults bool

	// ServerVersion overrides the advertised PostgreSQL version (major.minor,
	// for example "18.6" -> server_version_num "180006"). Empty defaults to
	// "16.0" ("160000"), which matches the verbatim psql 18.4 introspection
	// templates pinned in pgwire/catalog_shim.go and vibekit/settings.
	ServerVersion string

	// MaxConnections bounds authenticated and authenticating ordinary
	// sessions. Zero selects DefaultMaxConnections; UnlimitedConnections is the
	// explicit unbounded opt-out. The server additionally holds a fixed,
	// bounded pre-startup cushion so a CancelRequest can contend when the
	// ordinary limit is full; see the ReadTimeout caveat below.
	MaxConnections int

	// ReadTimeout bounds reading the startup packet, a negotiated TLS handshake,
	// and each authentication reply — the phase before the peer is known to be
	// anything at all, and the one where a connection that opens, sends half a
	// message, and stops would otherwise hold a goroutine forever. Zero selects
	// DefaultReadTimeout; a negative value explicitly disables the deadline.
	ReadTimeout time.Duration

	// WriteTimeout bounds how long any underlying socket write may block. Zero
	// selects DefaultWriteTimeout; a negative value explicitly disables it.
	// It matters because a client that stops reading while a large result set
	// is being written will otherwise block the session's goroutine
	// indefinitely.
	WriteTimeout time.Duration

	// IdleSessionTimeout is the server default of the idle_session_timeout
	// session parameter: how long a session outside a transaction block may
	// wait for its next message before it is terminated with FATAL 57P05.
	// Zero, the default, never closes an idle session, as in PostgreSQL; a
	// dead peer on an idle session is found by TCP keepalive instead. A
	// session can change its own value with SET.
	IdleSessionTimeout time.Duration

	// IdleInTransactionSessionTimeout is the server default of the
	// idle_in_transaction_session_timeout session parameter: how long a
	// session inside a transaction block may wait for its next message before
	// its open transaction is rolled back and the session is terminated with
	// FATAL 25P03. Zero, the default, disables the per-session idle limit, as
	// in PostgreSQL. A session can change its own value with SET.
	IdleInTransactionSessionTimeout time.Duration

	// StatementTimeout is the server default of the statement_timeout session
	// parameter: how long a single statement may run before it is canceled
	// with SQLSTATE 57014. Zero, the default, imposes no statement deadline,
	// as in PostgreSQL. A session can change its own value with SET.
	StatementTimeout time.Duration

	// MessageReadTimeout bounds the transfer of one frontend message once its
	// first byte has arrived, and the wait for the next message inside a COPY
	// FROM STDIN stream. It is what cuts off a client that sends half a
	// message and stops; it never applies to the wait between statements. It
	// must cover the slowest legitimate transfer of a maximum-size (16 MiB)
	// message such as a large Bind or CopyData. Zero selects
	// DefaultMessageReadTimeout.
	MessageReadTimeout time.Duration

	// MaxResultRows and MaxResultBytes bound one materialized SELECT result
	// before pgwire begins encoding it. Zero and UnlimitedResults
	// leave them unbounded.
	MaxResultRows  int
	MaxResultBytes int64

	// MaxIntermediateBytes bounds statement-wide logical storage retained by
	// derived tables, predicate subqueries, CTE materializations, and other
	// relation-valued subplans. Zero and UnlimitedResults (-1)
	// leave them unbounded. Caller-visible
	// result rows and bytes remain governed independently above.
	MaxIntermediateBytes int64

	// MaxStatementStats bounds the number of distinct normalized SQL
	// fingerprints retained by the live pg_stat_statements virtual table.
	// Zero selects DefaultMaxStatementStats; DisableStatementStats (-1)
	// disables statement statistics collection.
	MaxStatementStats int

	// OnError is called with every session-terminating error, including the
	// ordinary ones (a client that closed its connection). It is the only
	// logging hook, and it is a function rather than an interface so that a
	// caller wiring it to log/slog does not have to implement anything. The
	// session and connection are fully released before the hook runs, so the
	// hook may synchronously call Close.
	OnError func(err error)

	// NotificationBroker optionally distributes committed LISTEN / UNLISTEN /
	// NOTIFY / pg_notify() notifications across multiple Server instances (for
	// example, gateways in a cluster). When nil, Server checks whether Backend
	// implements BackendNotificationBroker; if neither provides one,
	// notifications remain purely local to this Server with zero overhead.
	NotificationBroker NotificationBroker

	// PinReactorCores locks each reactor shard loop to an OS thread and pins
	// it to its corresponding CPU core on Linux via runtimeopt.PinCore.
	PinReactorCores bool

	// UseIOUringReactor enables the io_uring reactor poller backend on
	// supported Linux architectures (amd64, arm64, riscv64, loong64) with
	// automatic seamless fallback to epoll when unavailable or unsupported.
	// It defaults to false for conservative compatibility; callers opting into
	// thread-per-core io_uring multiplexing set it to true.
	UseIOUringReactor bool
}

type serverLifecycleState uint8

const (
	serverRunning serverLifecycleState = iota
	// serverDraining closes only listener admission while existing sockets and
	// sessions remain alive until peers disconnect or Close is called.
	serverDraining
	serverAdmissionDrained
	serverClosed
)

// A Server is an experimental PostgreSQL wire-protocol endpoint supporting a documented SQL subset over one database.
type Server struct {
	// roleRates holds the shared rate buckets of roles with a rate limit set
	// (rate_limit.go); guarded by mu.
	roleRates bytemap.Table[*roleRate]
	// Cold-path metadata identities are shared by IDE discovery connections.
	catalogMu         sync.Mutex
	catalogIDs        bytemap.Table[uint32]
	catalogNext       uint32
	catalogNameBytes  int
	started           time.Time
	db                *sqldriver.Database
	backend           Backend
	opts              Options
	stmtStats         *stmtStatsRegistry
	notifyHub         *notifyHub
	notifyBroker      NotificationBroker
	notifyOrigin      string
	notifyUnsubscribe func()
	notifyUnsubOnce   sync.Once
	notifyClosed      atomic.Bool
	catalogMeta       *catalogMetadataRegistry
	serverVersion     string
	serverVersionNum  string
	versionString     string

	mu            sync.Mutex
	sessions      pidSessionTable
	connSlots     []net.Conn
	connFree      []uint32
	connCount     int
	listeners     []net.Listener
	state         serverLifecycleState
	drainRevision uint64
	nextPID       int32
	live          int
	reactors      *reactorPool

	// wg tracks in-flight sessions so Close can wait for them. Waiting is what
	// makes Close a usable shutdown: a caller that closes the server and then
	// closes the store underneath it must know no session is still reading.
	wg sync.WaitGroup
}

// NewServer builds a server over db. The Database is borrowed and remains the
// caller's responsibility. Each authenticated connection owns one independent
// SQL session, which the server closes on every disconnect path. NewServer
// rejects an implicit authentication
// policy and malformed resource settings before any listener is accepted.
func NewServer(db *sqldriver.Database, opts Options) (*Server, error) {
	if db == nil {
		return nil, errors.New("pgwire: a non-nil SQL database is required")
	}
	server, err := NewServerWithBackend(embeddedBackend{database: db, graph: opts.GraphForSession}, opts)
	if server != nil {
		server.db = db
	}
	return server, err
}

// NewServerWithBackend uses an authenticated execution backend instead of an
// embedded database. All protocol, authentication, cancellation, and resource
// admission rules are identical to NewServer. The backend remains caller-owned.
func NewServerWithBackend(backend Backend, opts Options) (*Server, error) {
	if backend == nil {
		return nil, errors.New("pgwire: a non-nil execution backend is required")
	}
	if opts.Auth == nil {
		return nil, errors.New(
			"pgwire: Options.Auth is required; choose Trust() or SCRAM(...) explicitly")
	}
	if err := opts.Auth.validate(); err != nil {
		return nil, err
	}
	if err := opts.validateTLS(); err != nil {
		return nil, err
	}
	sv, svNum, svFull, err := parseServerVersion(opts.ServerVersion)
	if err != nil {
		return nil, err
	}
	if opts.MaxConnections < UnlimitedConnections {
		return nil, fmt.Errorf("pgwire: MaxConnections must be >= %d", UnlimitedConnections)
	}
	if opts.MaxConnections > int(^uint(0)>>1)-cancelRequestSlots {
		return nil, errors.New("pgwire: MaxConnections is too large")
	}
	if opts.MaxResultRows < UnlimitedResults {
		return nil, fmt.Errorf("pgwire: MaxResultRows must be >= %d", UnlimitedResults)
	}
	if opts.MaxResultBytes < UnlimitedResults {
		return nil, fmt.Errorf("pgwire: MaxResultBytes must be >= %d", UnlimitedResults)
	}
	if opts.MaxIntermediateBytes < UnlimitedResults {
		return nil, fmt.Errorf(
			"pgwire: MaxIntermediateBytes must be >= %d", UnlimitedResults)
	}
	if opts.MaxStatementStats < DisableStatementStats {
		return nil, fmt.Errorf(
			"pgwire: MaxStatementStats must be >= %d", DisableStatementStats)
	}
	if opts.MaxConnections == 0 {
		opts.MaxConnections = DefaultMaxConnections
	}
	if opts.ReadTimeout == 0 {
		opts.ReadTimeout = DefaultReadTimeout
	} else if opts.ReadTimeout < 0 {
		opts.ReadTimeout = 0
	}
	if opts.WriteTimeout == 0 {
		opts.WriteTimeout = DefaultWriteTimeout
	} else if opts.WriteTimeout < 0 {
		opts.WriteTimeout = 0
	}
	if opts.IdleSessionTimeout < 0 {
		return nil, errors.New("pgwire: IdleSessionTimeout must be >= 0")
	}
	if opts.IdleInTransactionSessionTimeout < 0 {
		return nil, errors.New("pgwire: IdleInTransactionSessionTimeout must be >= 0")
	}
	if opts.StatementTimeout < 0 {
		return nil, errors.New("pgwire: StatementTimeout must be >= 0")
	}
	if opts.MessageReadTimeout < 0 {
		return nil, errors.New("pgwire: MessageReadTimeout must be >= 0")
	}
	if opts.MessageReadTimeout == 0 {
		opts.MessageReadTimeout = DefaultMessageReadTimeout
	}
	if opts.MaxResultRows == 0 {
		opts.MaxResultRows = DefaultMaxResultRows
	}
	if opts.MaxResultBytes == 0 {
		opts.MaxResultBytes = DefaultMaxResultBytes
	}
	if opts.MaxIntermediateBytes == 0 {
		opts.MaxIntermediateBytes = DefaultMaxIntermediateBytes
	}
	if opts.MaxStatementStats == 0 {
		opts.MaxStatementStats = DefaultMaxStatementStats
	} else if opts.MaxStatementStats < 0 {
		opts.MaxStatementStats = 0
	}
	broker := opts.NotificationBroker
	if broker == nil {
		if provider, ok := backend.(BackendNotificationBroker); ok {
			broker = provider.NotificationBroker()
		}
	}
	var origin string
	if broker != nil {
		var err error
		origin, err = newNotifyOrigin()
		if err != nil {
			return nil, err
		}
	}
	srv := &Server{
		started:          time.Now(),
		backend:          backend,
		opts:             opts,
		serverVersion:    sv,
		serverVersionNum: svNum,
		versionString:    svFull,
		stmtStats:        newStmtStatsRegistry(opts.MaxStatementStats),
		notifyHub:        newNotifyHub(),
		notifyBroker:     broker,
		notifyOrigin:     origin,
		catalogMeta:      newCatalogMetadataRegistry(),
		reactors:         newReactorPool(defaultReactorShards(), opts.PinReactorCores, opts.UseIOUringReactor),
	}
	if broker != nil {
		srv.notifyUnsubscribe = broker.Subscribe(srv.deliverExternalNotification)
	}
	return srv, nil
}

var (
	// ErrServerClosed is returned by [Server.Serve] after [Server.Close].
	ErrServerClosed = errors.New("pgwire: server closed")
	// ErrServerDraining is returned by [Server.Serve] after BeginDrain closes
	// listener admission. It is an expected lifecycle result, not a runtime
	// failure and must not cancel the owning frontend.
	ErrServerDraining = errors.New("pgwire: server admission drained")
	errNilListener    = errors.New("pgwire: Serve requires a non-nil listener")
	errNilConnection  = errors.New(
		"pgwire: ServeConn requires a non-nil connection",
	)
)

func (s *Server) acceptStateError(fallback error) error {
	switch s.lifecycleState() {
	case serverClosed:
		return ErrServerClosed
	case serverDraining, serverAdmissionDrained:
		return ErrServerDraining
	default:
		return fallback
	}
}

func parseServerVersion(raw string) (ver, num, full string, err error) {
	if raw == "" {
		return serverVersion, serverVersionNum, versionString, nil
	}
	majorStr, minorStr, ok := strings.Cut(raw, ".")
	if !ok || strings.Contains(minorStr, ".") || majorStr == "" || minorStr == "" {
		return "", "", "", fmt.Errorf("pgwire: ServerVersion %q must have format major.minor", raw)
	}
	major, err := strconv.Atoi(majorStr)
	if err != nil || major < 10 || major > 999 || strconv.Itoa(major) != majorStr {
		return "", "", "", fmt.Errorf("pgwire: invalid ServerVersion major in %q", raw)
	}
	minor, err := strconv.Atoi(minorStr)
	if err != nil || minor < 0 || minor > 9999 || strconv.Itoa(minor) != minorStr {
		return "", "", "", fmt.Errorf("pgwire: invalid ServerVersion minor in %q", raw)
	}
	num = fmt.Sprintf("%d%04d", major, minor)
	return raw, num, "PostgreSQL " + raw + " (vibedb pgwire)", nil
}

func (s *Server) effectiveServerVersion() string {
	if s != nil && s.serverVersion != "" {
		return s.serverVersion
	}
	return serverVersion
}

func (s *Server) effectiveServerVersionNum() string {
	if s != nil && s.serverVersionNum != "" {
		return s.serverVersionNum
	}
	return serverVersionNum
}

func (s *Server) effectiveVersionString() string {
	if s != nil && s.versionString != "" {
		return s.versionString
	}
	return versionString
}

// Serve accepts connections on l until l fails or the server is closed. It
// takes ownership of l and closes it on return.
func (s *Server) Serve(l net.Listener) error {
	if l == nil {
		return errNilListener
	}
	if !s.addListener(l) {
		_ = l.Close()
		return s.acceptStateError(ErrServerClosed)
	}
	defer s.removeListener(l)
	for {
		conn, err := l.Accept()
		if err != nil {
			return s.acceptStateError(err)
		}
		slot, ok := s.admitConnection(conn)
		if !ok {
			_ = conn.Close()
			continue
		}
		go s.serveAdmittedConnection(conn, slot)
	}
}

// AdmissionDrainState is an exact point-in-time view of frontend admission.
// ActiveConnections includes authenticated, authenticating, and startup
// sockets; ActiveSessions counts sessions that completed startup and received
// a backend PID. A drain acknowledgement is therefore conservative while a
// handshake is still in flight and becomes safe only after both counts reach
// zero.
type AdmissionDrainState struct {
	Draining          bool
	AdmissionDrained  bool
	ActiveConnections uint32
	ActiveSessions    uint32
	Revision          uint64
}

// SafeToStop reports whether this PostgreSQL listener has acknowledged the
// admission fence and no accepted socket or SQL session remains. It never
// closes a connection and therefore remains false for a held idle or active
// transaction session.
func (state AdmissionDrainState) SafeToStop() bool {
	return state.AdmissionDrained && state.ActiveConnections == 0 && state.ActiveSessions == 0
}

// AdmissionState returns a mutex-consistent admission and live-session cut.
// It does not close anything and is safe to call from a decommission status
// reader while sessions are running.
func (s *Server) AdmissionState() AdmissionDrainState {
	if s == nil {
		return AdmissionDrainState{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.admissionStateLocked()
}

// BeginDrain closes every listener currently owned by the server while
// preserving every already-admitted connection and SQL session. It is
// idempotent: retries return the same monotonic revision and current counts.
// Listener close errors are intentionally not returned here because net.Listener
// implementations commonly report an already-closed handle while still
// providing the required admission fence. Callers that need a cleanup error
// should use Close after the frontend is safe to stop.
func (s *Server) BeginDrain() AdmissionDrainState {
	if s == nil {
		return AdmissionDrainState{}
	}
	s.mu.Lock()
	if s.state == serverRunning {
		s.state = serverDraining
		s.drainRevision++
	}
	listeners := make([]net.Listener, len(s.listeners))
	copy(listeners, s.listeners)
	s.mu.Unlock()
	for _, listener := range listeners {
		_ = listener.Close()
	}
	// Publish the acknowledgement only after every listener close has been
	// issued. The accept loops observe draining and return ErrServerDraining;
	// no new connection can pass admitConnection after the first locked cut.
	s.mu.Lock()
	if s.state == serverDraining {
		s.state = serverAdmissionDrained
	}
	state := s.admissionStateLocked()
	s.mu.Unlock()
	return state
}

func (s *Server) admissionStateLocked() AdmissionDrainState {
	return AdmissionDrainState{
		Draining:          s.state >= serverDraining,
		AdmissionDrained:  s.state >= serverAdmissionDrained,
		ActiveConnections: uint32(s.connCount),
		ActiveSessions:    uint32(s.sessions.len()),
		Revision:          s.drainRevision,
	}
}

// ServeConn serves one already-accepted connection and returns when the session
// ends. It takes ownership of conn and closes it.
//
// It is exported because it is what makes an in-process test over net.Pipe
// possible without binding a port, and because a caller that accepts its own
// connections — over a unix socket with peer credentials checked, say — should
// not have to give the listener away to use this package.
func (s *Server) ServeConn(conn net.Conn) {
	if conn == nil {
		if s.opts.OnError != nil {
			s.opts.OnError(errNilConnection)
		}
		return
	}
	slot, ok := s.admitConnection(conn)
	if !ok {
		_ = conn.Close()
		return
	}
	s.serveAdmittedConnection(conn, slot)
}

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
	target := s.lookupSignalTarget(callerUser, pid)
	if target == nil {
		return false
	}
	target.shutdownCancel()
	if rc := target.reactor.Load(); rc != nil {
		rc.Shutdown()
	} else if target.conn != nil {
		_ = target.conn.Close()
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
