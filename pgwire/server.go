package pgwire

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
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
const (
	serverVersion    = "16.0"
	serverVersionNum = "160000"
	versionString    = "PostgreSQL " + serverVersion + " (vibedb pgwire)"
)

// Safe defaults selected for zero-valued resource fields.
const (
	DefaultMaxConnections       = 128
	DefaultReadTimeout          = 10 * time.Second
	DefaultWriteTimeout         = 30 * time.Second
	DefaultMessageReadTimeout   = 5 * time.Minute
	DefaultMaxResultRows        = UnlimitedResults
	DefaultMaxResultBytes       = UnlimitedResults
	DefaultMaxIntermediateBytes = query.DefaultIntermediateBytes
	UnlimitedConnections        = -1
	UnlimitedResults            = -1
	cancelRequestSlots          = 8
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
	// and each authentication reply. Zero selects DefaultReadTimeout; a
	// negative value explicitly disables the deadline.
	ReadTimeout time.Duration

	// WriteTimeout bounds how long any underlying socket write may block. Zero
	// selects DefaultWriteTimeout; a negative value explicitly disables it.
	WriteTimeout time.Duration

	// IdleSessionTimeout is the server default of the idle_session_timeout
	// session parameter (FATAL 57P05). Zero disables it.
	IdleSessionTimeout time.Duration

	// IdleInTransactionSessionTimeout is the server default of the
	// idle_in_transaction_session_timeout session parameter (FATAL 25P03).
	// Zero disables it.
	IdleInTransactionSessionTimeout time.Duration

	// StatementTimeout is the server default of the statement_timeout session
	// parameter (SQLSTATE 57014). Zero disables it.
	StatementTimeout time.Duration

	// MessageReadTimeout bounds the transfer of one frontend message once its
	// first byte has arrived, and the wait for the next message inside a COPY
	// FROM STDIN stream. Zero selects DefaultMessageReadTimeout.
	MessageReadTimeout time.Duration

	// MaxResultRows and MaxResultBytes bound one materialized SELECT result
	// before pgwire begins encoding it. Zero and UnlimitedResults
	// leave them unbounded.
	MaxResultRows  int
	MaxResultBytes int64

	// MaxIntermediateBytes bounds statement-wide logical storage retained by
	// derived tables, predicate subqueries, CTE materializations, and other
	// relation-valued subplans. Zero and UnlimitedResults (-1)
	// leave them unbounded.
	MaxIntermediateBytes int64

	// MaxStatementStats bounds the number of distinct normalized SQL
	// fingerprints retained by the live pg_stat_statements virtual table.
	// Zero selects DefaultMaxStatementStats; DisableStatementStats (-1)
	// disables statement statistics collection.
	MaxStatementStats int

	// OnError is called with every session-terminating error, including the
	// ordinary ones (a client that closed its connection). The session and
	// connection are fully released before the hook runs, so the hook may
	// synchronously call Close.
	OnError func(err error)

	// NotificationBroker optionally distributes committed LISTEN / UNLISTEN /
	// NOTIFY / pg_notify() notifications across multiple Server instances.
	NotificationBroker NotificationBroker

	// PinReactorCores locks each reactor shard loop to an OS thread and pins
	// it to its corresponding CPU core on Linux via runtimeopt.PinCore.
	PinReactorCores bool

	// UseIOUringReactor enables the io_uring reactor poller backend on
	// supported Linux architectures with automatic fallback to epoll.
	UseIOUringReactor bool
}

type serverLifecycleState uint8

const (
	serverRunning serverLifecycleState = iota
	serverDraining
	serverAdmissionDrained
	serverClosed
)

// A Server is an experimental PostgreSQL wire-protocol endpoint supporting a documented SQL subset over one database.
type Server struct {
	roleRates         bytemap.Table[*roleRate]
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
	wireMeta          *wireMetaCache
	shapeFreq         shapeFreqTable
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
	wg            sync.WaitGroup
}

// NewServer builds a server over db. The Database is borrowed and remains the
// caller's responsibility. Each authenticated connection owns one independent
// SQL session, which the server closes on every disconnect path.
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
	if err := normalizeServerOptions(&opts); err != nil {
		return nil, err
	}
	broker := opts.NotificationBroker
	if broker == nil {
		if provider, ok := backend.(BackendNotificationBroker); ok {
			broker = provider.NotificationBroker()
		}
	}
	var origin string
	if broker != nil {
		if origin, err = newNotifyOrigin(); err != nil {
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
		wireMeta:         newWireMetaCache(defaultWireMetaCacheBytes),
		reactors:         newReactorPool(defaultReactorShards(), opts.PinReactorCores, opts.UseIOUringReactor),
	}
	if broker != nil {
		srv.notifyUnsubscribe = broker.Subscribe(srv.deliverExternalNotification)
	}
	return srv, nil
}

func normalizeServerOptions(opts *Options) error {
	for _, lim := range []struct {
		name string
		val  int64
		min  int64
	}{
		{"MaxConnections", int64(opts.MaxConnections), UnlimitedConnections},
		{"MaxResultRows", int64(opts.MaxResultRows), UnlimitedResults},
		{"MaxResultBytes", opts.MaxResultBytes, UnlimitedResults},
		{"MaxIntermediateBytes", opts.MaxIntermediateBytes, UnlimitedResults},
		{"MaxStatementStats", int64(opts.MaxStatementStats), DisableStatementStats},
	} {
		if lim.val < lim.min {
			return fmt.Errorf("pgwire: %s must be >= %d", lim.name, lim.min)
		}
	}
	if opts.MaxConnections > int(^uint(0)>>1)-cancelRequestSlots {
		return errors.New("pgwire: MaxConnections is too large")
	}
	for _, d := range []struct {
		name string
		val  time.Duration
	}{
		{"IdleSessionTimeout", opts.IdleSessionTimeout},
		{"IdleInTransactionSessionTimeout", opts.IdleInTransactionSessionTimeout},
		{"StatementTimeout", opts.StatementTimeout},
		{"MessageReadTimeout", opts.MessageReadTimeout},
	} {
		if d.val < 0 {
			return fmt.Errorf("pgwire: %s must be >= 0", d.name)
		}
	}
	if opts.MaxConnections == 0 {
		opts.MaxConnections = DefaultMaxConnections
	}
	for _, t := range []struct {
		dst *time.Duration
		def time.Duration
	}{
		{&opts.ReadTimeout, DefaultReadTimeout},
		{&opts.WriteTimeout, DefaultWriteTimeout},
	} {
		if *t.dst == 0 {
			*t.dst = t.def
		} else if *t.dst < 0 {
			*t.dst = 0
		}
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
	return nil
}

var (
	// ErrServerClosed is returned by [Server.Serve] after [Server.Close].
	ErrServerClosed = errors.New("pgwire: server closed")
	// ErrServerDraining is returned by [Server.Serve] after BeginDrain closes
	// listener admission.
	ErrServerDraining = errors.New("pgwire: server admission drained")
	errNilListener    = errors.New("pgwire: Serve requires a non-nil listener")
	errNilConnection  = errors.New("pgwire: ServeConn requires a non-nil connection")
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
type AdmissionDrainState struct {
	Draining          bool
	AdmissionDrained  bool
	ActiveConnections uint32
	ActiveSessions    uint32
	Revision          uint64
}

// SafeToStop reports whether this PostgreSQL listener has acknowledged the
// admission fence and no accepted socket or SQL session remains.
func (state AdmissionDrainState) SafeToStop() bool {
	return state.AdmissionDrained && state.ActiveConnections == 0 && state.ActiveSessions == 0
}

// AdmissionState returns a mutex-consistent admission and live-session cut.
func (s *Server) AdmissionState() AdmissionDrainState {
	if s == nil {
		return AdmissionDrainState{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.admissionStateLocked()
}

// BeginDrain closes every listener currently owned by the server while
// preserving every already-admitted connection and SQL session.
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
