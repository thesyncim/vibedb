package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	maxPostgresReadCacheSQLBytes   = 4 << 10
	maxPostgresReadCacheParameters = 256
)

// The PostgreSQL class of a failed statement rests on what is proven about
// its effects: 40001 means proven not applied, so the client may retry the
// same statement unchanged; 40003 means it may have applied, so the client
// must check before retrying.

// postgresReadFailure classifies a failed read. A read applies nothing, so
// once the gateway's own retries are spent a stale catalog generation or an
// unavailable replica group (no reachable leader, a stale serving fence, a
// replica below the requested applied index) is 40001. A read whose own
// statement context ended keeps its cancellation or timeout class.
func postgresReadFailure(ctx context.Context, err error) error {
	if ctx.Err() == nil && (errors.Is(err, ErrStaleGeneration) || replicatedUnavailable(err) ||
		replicatedTopologyRace(err)) {
		return errors.Join(driver.ErrTransactionConflict, err)
	}
	return err
}

// postgresWriteFailure classifies a failed write whose error carries neither
// an unknown outcome nor a durable abort; the caller has already returned
// those. An unavailable replica group, or a route that a topology change
// moved under the request, is 40001 only with positive proof that nothing
// was admitted: notAdmitted reports that the error comes from one durable
// request whose source tagged it ErrDurableSQLNotAdmitted. Without that
// proof the write may have applied, so it is 40003. A request conflict
// (such as a catalog generation that differs from the ledger's topology) is
// 40001 with that proof; every other error keeps its own class.
func postgresWriteFailure(ctx context.Context, err error, notAdmitted bool) error {
	proven := notAdmitted && errors.Is(err, ErrDurableSQLNotAdmitted)
	if !replicatedUnavailable(err) && !replicatedTopologyRace(err) &&
		!(proven && errors.Is(err, ErrDurableRequestConflict)) {
		return err
	}
	if proven {
		if ctx.Err() != nil {
			// Nothing was admitted, so the cancellation or timeout is true.
			return err
		}
		return errors.Join(driver.ErrTransactionConflict, err)
	}
	return errors.Join(durable.ErrCommitOutcomeUnknown, err)
}

// transactionCommitFailure classifies a failed COMMIT of a distributed
// transaction. The coordinator marks an outcome it does not know, and a
// conflict it knows it aborted for. An unavailable group or a stale route
// without either mark is not proof that nothing was admitted, so it is 40003.
func transactionCommitFailure(err error) error {
	if errors.Is(err, durable.ErrCommitOutcomeUnknown) || errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) ||
		errors.Is(err, driver.ErrTransactionConflict) {
		return err
	}
	if errors.Is(err, ErrStaleGeneration) || replicatedUnavailable(err) || replicatedTopologyRace(err) {
		return errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	return err
}

// replicatedTopologyRace reports a failure caused by a route that no longer
// names the request's group or allocation: a split, move or catalog step
// that raced the request.
func replicatedTopologyRace(err error) bool {
	return errors.Is(err, ErrReplicatedRoute) || errors.Is(err, ErrDurableRequestRouteMismatch)
}

// replicatedUnavailable reports a failure caused by a replica group that had
// no reachable leader, refused the request's serving fence, or was draining
// writes for a schema or topology step.
func replicatedUnavailable(err error) bool {
	return errors.Is(err, ErrReplicatedLeader) || errors.Is(err, errReplicatedLeaderUnobserved) ||
		errors.Is(err, raftservice.ErrServingFence) || errors.Is(err, ErrReplicatedReadBehind) ||
		errors.Is(err, ErrReplicatedRouteGateDraining)
}

// PostgreSQLBackend exposes distributed reads and optional durable autocommit
// writes, never an embedded database or a replica-local mutation path.
type PostgreSQLBackend struct {
	jobs dbjob.Registry
	// GraphForSession may grant the authenticated identity read access to a
	// pinned graph. Nil denies access. The caller owns the reader lifetime.
	GraphForSession func(pgwire.SessionIdentity) query.GraphReader
	Executor        *Executor
	Authorize       func(pgwire.SessionIdentity) (serviceauthz.Authority, error)
	// AuthorizeCapabilities optionally resolves both the backing Authority and
	// the explicit SQL capability subset (CapabilityDataRead,
	// CapabilityDataWrite, CapabilitySchema) granted to this PostgreSQL user.
	// When non-nil it takes precedence over Authorize.
	AuthorizeCapabilities func(pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error)
	Write                 func(context.Context, serviceauthz.Authority, Query) (*Result, error)
	WriteBatch            func(context.Context, serviceauthz.Authority, []Query) (*Result, error)
	// DistributedTxn optionally enables interactive multi-shard ACID
	// transactions (BEGIN / SAVEPOINT / ROLLBACK TO / RELEASE / COMMIT /
	// ROLLBACK) with HLC global MVCC ReadCut, 1PC fast path, and atomic 2PC.
	DistributedTxn *distributedtxn.InteractiveCoordinator
	// DDL must call SealSchemaJob(ctx) and check its result before its
	// first persistent side effect. Return success only after the serving
	// catalog is durable.
	DDL func(context.Context, serviceauthz.Authority, string) error
	// RBACPublish replaces the replicated role catalog at generation
	// expected with payload, through the DDL owner, on a cluster gateway.
	// ErrRBACCatalogConflict (or SQLSTATE 40001) means another change won.
	// Nil publishes through this gateway's own catalog authority.
	RBACPublish func(ctx context.Context, actor serviceauthz.Authority, expected uint64, payload []byte) error
	// CatalogObjectPublish applies view or statistics object changes
	// through the DDL owner on a cluster gateway. Nil applies them through
	// this gateway's own catalog authority.
	CatalogObjectPublish func(ctx context.Context, actor serviceauthz.Authority, kind string, changes []CatalogObjectChange) error
	// ProcedureStore is the shared catalog used by distributed CREATE, DROP and CALL.
	ProcedureStore DistributedProcedureStore
	// DDLBatch executes an ordered transactional DDL batch serialized under the
	// DDL owner lock with catalog-generation CAS conflict detection (40001).
	DDLBatch func(ctx context.Context, actor serviceauthz.Authority, expectedCatalogGen uint64, statements []string) error
	// ViewStore publishes views to the cluster catalog. A gateway without one
	// refuses CREATE VIEW.
	ViewStore DistributedViewStore
	// StatsStore optionally persists ANALYZE statistics durably across gateway
	// restarts.
	StatsStore DistributedStatisticsStore
	// NotificationBus optionally distributes LISTEN / UNLISTEN / NOTIFY /
	// pg_notify() notifications across multiple gateways in a cluster. When
	// nil, pgwire delivers notifications purely within the local Server with
	// zero additional overhead.
	NotificationBus pgwire.NotificationBroker
	// RBACStore optionally persists SQL roles, memberships, and object grants
	// durably across gateway restarts and shares them across multiple gateways
	// via linearizable CAS.
	RBACStore driver.RBACStore
	// ExtensionStore optionally persists CREATE EXTENSION / DROP EXTENSION
	// state durably across gateway restarts.
	ExtensionStore DistributedExtensionStore
	// Extensions optionally supplies a pre-configured ext.Manager (for example
	// with a custom registry or bound statstatements.Registry).
	Extensions *ext.Manager

	viewsOnce      sync.Once
	views          *distributedViewRegistry
	sequencesOnce  sync.Once
	sequences      *clusterSequences
	extensionsOnce sync.Once
	extensions     *clusterExtensionManager
	// extensionCatalog is set on a cluster gateway: enabled extensions are
	// then replicated catalog state rather than this process's Manager.
	extensionCatalog     *ReplicatedCatalogAuthority
	propertyGraphCatalog *ReplicatedCatalogAuthority
	// objects follows the views and statistics the catalog head lists.
	objects catalogObjectFollower
	// lease bounds how long the roles and views held here may be used.
	lease     stateLease
	statsOnce sync.Once
	rbacOnce  sync.Once
	rbac      *clusterRBACManager
}

// NotificationBroker implements pgwire.BackendNotificationBroker so
// pgwire.NewServerWithBackend automatically attaches NotificationBus when
// configured on PostgreSQLBackend.
func (b *PostgreSQLBackend) NotificationBroker() pgwire.NotificationBroker {
	if b == nil {
		return nil
	}
	return b.NotificationBus
}

func (b *PostgreSQLBackend) NewSession(ctx context.Context, identity pgwire.SessionIdentity) (pgwire.BackendSession, error) {
	if b == nil || ctx == nil || b.Executor == nil || b.Executor.catalog == nil || b.Executor.catalog.Current() == nil ||
		(b.Authorize == nil && b.AuthorizeCapabilities == nil) {
		return nil, ErrReplicatedUnauthorized
	}
	var (
		authority    serviceauthz.Authority
		capabilities serviceauthz.Capability
		err          error
	)
	if b.AuthorizeCapabilities != nil {
		authority, capabilities, err = b.AuthorizeCapabilities(identity)
	} else {
		authority, err = b.Authorize(identity)
	}
	if err != nil {
		return nil, err
	}
	if _, err := serviceauthz.WithAuthority(ctx, authority); err != nil {
		return nil, err
	}
	// DEFAULT nextval must resolve for statements that run without a session.
	b.clusterSequences()
	b.loadPersistedStatistics()
	b.syncCatalogObjects()
	loginRole, activeRole, rbacErr := b.initSessionRole(ctx, identity.User)
	if rbacErr != nil {
		return nil, rbacErr
	}
	session := &postgresSession{
		backend:      b,
		authority:    authority,
		capabilities: capabilities,
		database:     identity.Database,
		sessionUser:  identity.User,
		loginRole:    loginRole,
		activeRole:   activeRole,
		state:        driver.SessionIdle,
		statements:   make(map[pgwire.BackendStatement]struct{}),
		// Unlimited until pgwire pushes the server's and the session's
		// result limits.
		rows:  -1,
		bytes: -1,
		// pgwire starts every session here without a SetReadStaleness call.
		staleness: pgwire.DefaultReadStaleness,
	}
	if b.GraphForSession != nil {
		session.graph = b.GraphForSession(identity)
	}
	session.materializedRelease = session.releaseMaterialized
	return session, nil
}

func (s *postgresSession) requireCapability(required serviceauthz.Capability) error {
	if s == nil {
		return ErrReplicatedUnauthorized
	}
	if s.capabilities != 0 && s.capabilities&required != required {
		return ErrReplicatedUnauthorized
	}
	return nil
}

type postgresSavepoint struct {
	name       string
	writeCount int
}

const maxPostgresSavepoints = 64

// A release or rollback can truncate a stack without shrinking its backing
// array. Drop all names and cloned DDL states before reusing a small stack.
func resetSavepointStack[T any](stack []T) []T {
	if cap(stack) > 8 {
		return nil
	}
	clear(stack[:cap(stack)])
	return stack[:0]
}

type postgresSession struct {
	idleStream   *distributedRowStream
	otherStreams [3]*distributedRowStream
	portals      driver.PortalRegistry
	// An explicit transaction may overlap internal reads or DDL replay.
	// Allocate each workspace only when the connection first needs it.
	explicitTx, autocommitTx *DistributedTxWorkspace
	// Native clients enforce one open cursor, so a scalar execution can
	// borrow this session's buffers. Wire portals retain separate lifetimes.
	exclusive    bool
	scalarExec   *query.Exec
	scalarGraph  query.GraphBinding
	liveGraphs   *liveGraphCatalog
	graph        query.GraphReader
	backend      *PostgreSQLBackend
	authority    serviceauthz.Authority
	capabilities serviceauthz.Capability
	database     string
	sessionUser  string
	// txWriteKeys and txWriteBytes are the session's per-transaction write
	// limits; zero is unlimited.
	txWriteKeys  int64
	txWriteBytes int64
	loginRole    string
	activeRole   string
	// usedViews reports that the statement being prepared named a view.
	usedViews bool
	// replyAfter is when the reply may be sent, see endOldLeases.
	replyAfter          time.Time
	repliesDeferred     bool
	state               driver.SessionState
	flag                *query.CancelFlag
	rows                int
	bytes               int64
	intermediate        int64
	tempFileLimit       int64 // temp_file_limit in bytes, -1 unlimited
	statements          map[pgwire.BackendStatement]struct{}
	readCache           postgresReadCache
	readCacheExtra      [15]postgresReadCache
	writeScratch        *postgresWriteScratch
	writeCache          postgresWriteCache
	writeCacheExtra     [15]postgresWriteCache
	params              []shardservice.Param
	paramTextBuf        []byte
	materialized        query.Result
	materializedArena   []byte
	materializedRelease func() error
	// materializedShared marks columns that belong to a Result, not to the
	// session's reusable storage.
	materializedShared bool
	directTarget       shardservice.DirectSQLTarget
	rawColwire         shardservice.RawColwireTarget
	colwireDec         colwire.Decoder
	colwireStream      gatewayColwireStream
	copyBatchArgs      []any
	copyBatchSlots     []clusterCopyValueSlot
	copyBatchStmt      pgwire.BackendStatement
	copyBatchSQL       string
	copyBatchEpoch     uint64
	cancelMu           sync.Mutex
	cancel             context.CancelFunc
	stmtCtx            *statementContext
	stmtCtxActive      bool
	txWrites           []Query
	txReadOnly         bool
	txBeganReadOnly    bool
	savepoints         []postgresSavepoint
	distTx             *DistributedTxSession
	txDDL              *sessionDDLState
	ddlSavepoints      []sessionDDLSavepoint
	sequences          sessionSequences
	kept               keptInsertRows
	tempSession        *driver.Session
	tempSavepointNames []string
	clock              sessionClock
	// readPolicy is the session's pgwire read policy, ReadStrong, ReadFollower,
	// or ReadStale, and staleness its vibedb.read_staleness. They reach only
	// the per-execute profile of a standalone SELECT, never a shared Executor
	// profile or a write; pgwire withdraws the policy for every explicit
	// transaction. Neither is captured by a cached or prepared statement.
	readPolicy  shardservice.ReadPolicy
	staleness   time.Duration
	lockTimeout time.Duration
	// mutationReads keeps reads on the leader, as a write's own reads are.
	mutationReads bool
	// memory is the current statement's reservation against the node query
	// share; active between beginStatement and endStatement when the process
	// installed a node memory ledger.
	memory nodemem.Reservation
}

func (s *postgresSession) releaseMaterialized() error {
	if s.materializedShared {
		s.materializedShared = false
		clear(s.materialized.Columns)
	}
	for i := range s.materialized.Columns {
		clear(s.materialized.Columns[i].Cells)
		s.materialized.Columns[i].Cells = s.materialized.Columns[i].Cells[:0]
	}
	s.materialized.RowCount = 0
	if cap(s.materializedArena) > 1<<20 {
		s.materializedArena = nil
	} else {
		s.materializedArena = s.materializedArena[:0]
	}
	return nil
}

// postgresReadCache owns one recently closed distributed SELECT. PostgreSQL's
// extended unnamed protocol closes that backend statement before parsing the
// next one, so a single exact entry covers the steady state without retaining
// an unbounded SQL-keyed map per connection.
type postgresReadCache struct {
	text              string
	parameterTypes    []driver.ParamType
	compiled          *query.Statement
	tree              *sqlast.SelectStmt
	explain           bool
	analyze           bool
	resultParamTypes  []driver.ParamType
	columnTypes       []sqlast.SQLType
	catalogGeneration uint64
	statsEpoch        uint64
	viewGeneration    uint64
	usedViews         bool
	rbacChecks        []driver.RBACRequirement
	execution         preparedQueryExecution
}

type postgresWriteCache struct {
	text                    string
	kind                    sqlast.Kind
	table                   string
	params                  int
	catalogGeneration       uint64
	distributedTxCompatible bool
	foreignKeyTx            bool
}

func (s *postgresSession) State() driver.SessionState { return s.state }

// CheckTransaction implements pgwire.BackendSessionTransactionChecker so an
// interactive distributed transaction that expired after its idle timeout is
// settled and surfaced immediately (SQLSTATE 25P03) even for pgwire-handled commands such
// as SELECT 1 or SHOW.
func (s *postgresSession) CheckTransaction(ctx context.Context) error {
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	return nil
}
func (s *postgresSession) AutocommitWrites() bool {
	if s.backend != nil && (s.backend.DistributedTxn != nil || s.backend.WriteBatch != nil) {
		return false
	}
	return s.backend != nil && (s.backend.Write != nil || s.backend.DDL != nil)
}
func (s *postgresSession) DirectAutocommit() bool {
	return s.backend != nil && s.backend.DistributedTxn != nil && s.backend.Write != nil
}

// SetReadPolicy implements pgwire.BackendSessionReadPolicySetter. Follower
// and stale reads both need RF3 replicas (the barrier, and the stale
// fallback's barrier), so a single-copy transport, which would fail every
// such read, refuses them; so does a backend whose standalone SELECTs all run
// inside an ephemeral distributed transaction, which never consults the
// profile and would silently stay strong.
func (s *postgresSession) SetReadPolicy(policy pgwire.ReadPolicy) error {
	var read shardservice.ReadPolicy
	switch policy {
	case pgwire.ReadPolicyStrong:
		s.readPolicy = shardservice.ReadStrong
		return nil
	case pgwire.ReadPolicyFollower:
		read = shardservice.ReadFollower
	case pgwire.ReadPolicyStale:
		read = shardservice.ReadStale
	default:
		return fmt.Errorf("%w: read policy %d", ErrReadPolicyUnsupported, policy)
	}
	if s.backend == nil || s.backend.Executor == nil {
		return ErrReadPolicyUnsupported
	}
	if _, replicated := s.backend.Executor.client.(*ReplicatedSQLTransport); !replicated {
		return fmt.Errorf("%w: %s reads require an RF3 replicated transport", ErrReadPolicyUnsupported, read)
	}
	if s.backend.DistributedTxn != nil && s.backend.Write == nil {
		return fmt.Errorf("%w: every read of this backend runs in a distributed transaction snapshot", ErrReadPolicyUnsupported)
	}
	s.readPolicy = read
	return nil
}

// SetReadStaleness implements pgwire.BackendSessionReadPolicySetter with the
// same bound a ReadStale profile is validated against, so a session cannot
// hold a bound every stale read would refuse.
func (s *postgresSession) SetReadStaleness(staleness time.Duration) error {
	if staleness < MinReadStaleness {
		return fmt.Errorf("%w: %v; the bound must be at least %v", ErrReadStaleness, staleness, MinReadStaleness)
	}
	s.staleness = staleness
	return nil
}

// SetLockTimeout implements pgwire.BackendSessionLockTimeoutSetter, bounding
// pessimistic row-lock waits (SELECT ... FOR UPDATE/SHARE) on this session.
func (s *postgresSession) SetLockTimeout(d time.Duration) error {
	if d < 0 {
		d = 0
	}
	s.lockTimeout = d
	if s.distTx != nil {
		s.distTx.SetLockTimeout(d)
	}
	return nil
}

var _ pgwire.BackendSessionLockTimeoutSetter = (*postgresSession)(nil)

func (s *postgresSession) MarkFailed() {
	if s.state == driver.SessionInTransaction {
		s.state = driver.SessionFailedTransaction
	}
}
func (s *postgresSession) SetCancelFlag(flag *query.CancelFlag) error { s.flag = flag; return nil }

// statementDeadline is the execution budget of a routed read: what remains
// of the statement's own deadline (statement_timeout), or none. A streamed
// result runs as long as its client keeps reading; no fixed age cuts it.
func statementDeadline(ctx context.Context) (global, perShard time.Duration) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return unboundedStatementDeadline, unboundedStatementDeadline
	}
	remaining := max(time.Until(deadline), time.Nanosecond)
	return remaining, remaining
}

// unboundedStatementDeadline stands for "no deadline" in a profile, whose
// zero selects a default: about 146 years, far from overflowing time.Time.
const unboundedStatementDeadline = time.Duration(1 << 62)

func (s *postgresSession) SetResultLimits(rows int, bytes int64) error {
	if (rows != -1 && rows <= 0) || (bytes != -1 && bytes <= 0) {
		return ErrResultLimit
	}
	s.rows, s.bytes = rows, bytes
	return nil
}

// SetTempFileLimit implements pgwire.BackendSessionTempFileLimit.
func (s *postgresSession) SetTempFileLimit(bytes int64) error {
	s.tempFileLimit = bytes
	return nil
}

func (s *postgresSession) SetIntermediateLimit(bytes int64) error {
	if bytes != -1 && bytes <= 0 {
		return ErrResultLimit
	}
	s.intermediate = bytes
	return nil
}
func (s *postgresSession) beginStatement(parent context.Context) (context.Context, error) {
	s.backend.syncCatalogObjects()
	if s.stmtCtx == nil {
		s.stmtCtx = &statementContext{}
	}
	s.stmtCtx.clock = s.stampStatementClock(parent)
	s.stmtCtx.sequences = s.sequenceSession()
	s.stmtCtx.kept = &s.kept
	ctx, err := s.stmtCtx.arm(parent, s.authority, s.flag)
	if err != nil {
		return nil, err
	}
	s.cancelMu.Lock()
	s.stmtCtxActive = true
	if s.flag != nil && s.flag.Canceled() {
		s.stmtCtx.cancel(context.Canceled)
	}
	s.cancelMu.Unlock()
	s.memory.Begin(nodemem.Installed())
	if s.memory.Active() && s.flag != nil {
		s.flag.BindShed(s.memory.ShedSignal())
	}
	return ctx, nil
}

func (s *postgresSession) endStatement() {
	s.sequences.Settle()
	s.cancelMu.Lock()
	s.stmtCtxActive = false
	s.stmtCtx = s.stmtCtx.disarm()
	s.cancelMu.Unlock()
	// Unbind before pgwire inspects the session flag again: a shed statement
	// must not read as a client cancellation (57014) afterwards.
	if s.memory.Active() && s.flag != nil {
		s.flag.BindShed(nil)
	}
	s.memory.Release()
}

// statementMemory is the ExecOptions.Memory of the current statement, or nil
// when the node has no memory plan.
func (s *postgresSession) statementMemory() *nodemem.Reservation {
	if s.memory.Active() {
		return &s.memory
	}
	return nil
}

// statementError reports a statement the node shed for memory as
// nodemem.ErrQueryShed (SQLSTATE 53200) instead of a cancellation.
func (s *postgresSession) statementError(err error) error {
	// The statement context is armed with the session flag, so a shed can
	// also surface as the context's cancellation.
	if err != nil && s.memory.Shed() && (errors.Is(err, query.ErrCanceled) || errors.Is(err, context.Canceled)) {
		return nodemem.ErrQueryShed
	}
	return err
}

func (s *postgresSession) Cancel() {
	s.cancelMu.Lock()
	defer s.cancelMu.Unlock()
	if s.stmtCtxActive {
		s.stmtCtx.cancel(context.Canceled)
	}
	if s.cancel != nil {
		s.cancel()
	}
}

// A statement borrows this workspace through its synchronous commit or
// rollback. Materialized query cursors have their own execution buffers.
func (s *postgresSession) beginStandaloneTx(ctx context.Context, opts driver.TxOptions) (*DistributedTxSession, error) {
	if s.autocommitTx == nil {
		s.autocommitTx = new(DistributedTxWorkspace)
	}
	s.applyWriteLimits(&opts)
	return s.backend.Executor.BeginDistributedTxInto(ctx, s.backend.DistributedTxn, opts, s.autocommitTx)
}

func (s *postgresSession) Begin(ctx context.Context, options driver.TxOptions) error {
	if s.state != driver.SessionIdle {
		return fmt.Errorf("%w: gateway transaction already active", driver.ErrTransactionActive)
	}
	if s.backend != nil && s.backend.DistributedTxn != nil {
		if s.explicitTx == nil {
			s.explicitTx = new(DistributedTxWorkspace)
		}
		s.applyWriteLimits(&options)
		dtx, err := s.backend.Executor.BeginDistributedTxInto(ctx, s.backend.DistributedTxn, options, s.explicitTx)
		if err != nil {
			return err
		}
		dtx.SetLockTimeout(s.lockTimeout)
		s.distTx = dtx
		s.beginTransactionClock()
		s.txReadOnly, s.txBeganReadOnly = options.ReadOnly, options.ReadOnly
		s.txWrites = s.txWrites[:0]
		s.savepoints = s.savepoints[:0]
		s.txDDL = nil
		s.ddlSavepoints = s.ddlSavepoints[:0]
		if err := s.beginTempTx(ctx, options); err != nil {
			_ = dtx.Rollback(ctx)
			s.distTx = nil
			return err
		}
		s.state = driver.SessionInTransaction
		return nil
	}
	if options.Isolation != driver.IsolationDefault && options.Isolation != driver.IsolationReadCommitted {
		return fmt.Errorf("%w: gateway RF3 PostgreSQL supports per-statement quorum reads, not repeatable-read or serializable snapshots", driver.ErrUnsupportedIsolation)
	}
	s.txReadOnly, s.txBeganReadOnly = options.ReadOnly, options.ReadOnly
	s.txWrites = s.txWrites[:0]
	s.savepoints = s.savepoints[:0]
	s.txDDL = nil
	s.ddlSavepoints = s.ddlSavepoints[:0]
	if err := s.beginTempTx(ctx, options); err != nil {
		return err
	}
	s.beginTransactionClock()
	s.state = driver.SessionInTransaction
	return nil
}
func (s *postgresSession) Commit(ctx context.Context) (err error) {
	s.portals.Reset()
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	txDDL := s.txDDL
	s.txDDL = nil
	s.ddlSavepoints = resetSavepointStack(s.ddlSavepoints)
	if s.distTx != nil {
		dtx := s.distTx
		s.distTx = nil
		failed := s.state == driver.SessionFailedTransaction
		s.txReadOnly = false
		s.txWrites = nil
		s.savepoints = resetSavepointStack(s.savepoints)
		s.state = driver.SessionIdle
		if failed {
			if authCtx, authErr := serviceauthz.WithAuthority(ctx, s.authority); authErr == nil {
				ctx = authCtx
			}
			_ = dtx.Rollback(ctx)
			s.rollbackTempTx(ctx)
			return driver.ErrTransactionFailed
		}
		stmtCtx, stmtErr := s.beginStatement(ctx)
		if stmtErr != nil {
			_ = dtx.Rollback(ctx)
			s.rollbackTempTx(ctx)
			return stmtErr
		}
		defer func() {
			err = s.statementError(err)
			s.endStatement()
		}()
		if txDDL != nil {
			err = s.commitTxDDL(stmtCtx, txDDL, dtx, nil)
			if err != nil {
				s.rollbackTempTx(ctx)
			} else {
				s.commitTempTx(ctx)
			}
			return err
		}
		_, err = dtx.Commit(stmtCtx)
		if err != nil {
			// Ensure an early ctx.Err() return from Commit cannot strand an
			// active transaction in InteractiveCoordinator.activeTxns.
			_ = dtx.Rollback(context.WithoutCancel(stmtCtx))
			s.rollbackTempTx(ctx)
			err = transactionCommitFailure(err)
		} else {
			s.commitTempTx(ctx)
		}
		return err
	}
	failed := s.state == driver.SessionFailedTransaction
	pending := s.txWrites
	s.txReadOnly = false
	s.txWrites = nil
	s.savepoints = resetSavepointStack(s.savepoints)
	s.state = driver.SessionIdle
	if failed {
		s.rollbackTempTx(ctx)
		return driver.ErrTransactionFailed
	}
	if txDDL == nil && len(pending) == 0 {
		s.commitTempTx(ctx)
		return nil
	}
	stmtCtx, stmtErr := s.beginStatement(ctx)
	if stmtErr != nil {
		s.rollbackTempTx(ctx)
		return stmtErr
	}
	defer func() {
		err = s.statementError(err)
		s.endStatement()
	}()
	if txDDL != nil {
		err = s.commitTxDDL(stmtCtx, txDDL, nil, pending)
		if err != nil {
			s.rollbackTempTx(ctx)
		} else {
			s.commitTempTx(ctx)
		}
		return err
	}
	// A block's buffered writes are sent at COMMIT, several requests for one
	// block, so no failure proves the block applied nothing: an unavailable
	// group here is an unknown outcome.
	if s.backend != nil && s.backend.WriteBatch != nil {
		_, err = s.backend.WriteBatch(stmtCtx, s.authority, pending)
		if err != nil {
			s.rollbackTempTx(ctx)
			return commitWriteFailure(stmtCtx, err)
		}
		s.commitTempTx(ctx)
		return nil
	}
	if s.backend != nil && s.backend.Write != nil {
		for _, q := range pending {
			if _, err = s.backend.Write(stmtCtx, s.authority, q); err != nil {
				s.rollbackTempTx(ctx)
				return commitWriteFailure(stmtCtx, err)
			}
		}
	}
	s.commitTempTx(ctx)
	return nil
}

func commitWriteFailure(ctx context.Context, err error) error {
	if err == nil || errors.Is(err, durable.ErrCommitOutcomeUnknown) || errors.Is(err, ErrDurableSQLAborted) {
		return err
	}
	return postgresWriteFailure(ctx, err, false)
}
func (s *postgresSession) Rollback(ctx context.Context) error {
	s.portals.Reset()
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	s.txDDL = nil
	s.ddlSavepoints = resetSavepointStack(s.ddlSavepoints)
	if s.distTx != nil {
		dtx := s.distTx
		s.distTx = nil
		s.txReadOnly = false
		s.txWrites = nil
		s.savepoints = resetSavepointStack(s.savepoints)
		s.state = driver.SessionIdle
		// Rollback is local unless the transaction must release remote row
		// locks. The session owns this transaction until rollback completes.
		if dtx.txn.HasRowLocks() {
			if authCtx, authErr := serviceauthz.WithAuthority(ctx, s.authority); authErr == nil {
				ctx = authCtx
			}
		}
		s.rollbackTempTx(ctx)
		return dtx.Rollback(ctx)
	}
	s.txReadOnly = false
	s.txWrites = nil
	s.savepoints = resetSavepointStack(s.savepoints)
	s.state = driver.SessionIdle
	s.rollbackTempTx(ctx)
	return nil
}

// SetTransactionReadOnly changes the open transaction's access mode in place
// for SET TRANSACTION READ ONLY after a query or inside a savepoint, and for
// the return to read-write when that savepoint ends. Every layer that refuses
// writes moves together: the session, the distributed transaction, and the
// temporary-table session when one is open.
func (s *postgresSession) SetTransactionReadOnly(readOnly bool) error {
	if s.state != driver.SessionInTransaction {
		return driver.ErrNoTransaction
	}
	if !readOnly && s.txBeganReadOnly {
		return fmt.Errorf("%w: a transaction that began read-only cannot become read-write",
			driver.ErrReadOnlyTransaction)
	}
	if s.tempSession != nil && s.tempSession.State() == driver.SessionInTransaction {
		if err := s.tempSession.SetTransactionReadOnly(readOnly); err != nil {
			return err
		}
	}
	if s.distTx != nil {
		s.distTx.readOnly = readOnly
	}
	s.txReadOnly = readOnly
	return nil
}

func (s *postgresSession) Savepoint(ctx context.Context, name string) error {
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if s.state != driver.SessionInTransaction {
		return driver.ErrNoTransaction
	}
	if s.distTx != nil {
		if err := s.distTx.Savepoint(ctx, name); err != nil {
			return err
		}
		if err := s.savepointTempTx(ctx, name); err != nil {
			return err
		}
		s.ddlSavepoints = append(s.ddlSavepoints, sessionDDLSavepoint{
			portalMark: s.portals.Mark(),
			name:       name,
			state:      s.txDDL.clone(),
		})
		return nil
	}
	if len(s.savepoints) >= maxPostgresSavepoints {
		return driver.ErrTooManySavepoints
	}
	s.savepoints = append(s.savepoints, postgresSavepoint{
		name:       name,
		writeCount: len(s.txWrites),
	})
	if err := s.savepointTempTx(ctx, name); err != nil {
		s.savepoints = s.savepoints[:len(s.savepoints)-1]
		return err
	}
	s.ddlSavepoints = append(s.ddlSavepoints, sessionDDLSavepoint{
		portalMark: s.portals.Mark(),
		name:       name,
		state:      s.txDDL.clone(),
	})
	return nil
}
func (s *postgresSession) ReleaseSavepoint(ctx context.Context, name string) error {
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if s.state != driver.SessionInTransaction {
		return driver.ErrNoTransaction
	}
	if s.distTx != nil {
		if err := s.distTx.ReleaseSavepoint(ctx, name); err != nil {
			return err
		}
		s.releaseSavepointTempTx(ctx, name)
		for i := len(s.ddlSavepoints) - 1; i >= 0; i-- {
			if s.ddlSavepoints[i].name == name {
				s.ddlSavepoints = s.ddlSavepoints[:i]
				break
			}
		}
		return nil
	}
	for i := len(s.savepoints) - 1; i >= 0; i-- {
		if s.savepoints[i].name == name {
			s.savepoints = s.savepoints[:i]
			s.releaseSavepointTempTx(ctx, name)
			for j := len(s.ddlSavepoints) - 1; j >= 0; j-- {
				if s.ddlSavepoints[j].name == name {
					s.ddlSavepoints = s.ddlSavepoints[:j]
					break
				}
			}
			return nil
		}
	}
	return fmt.Errorf("%w: %q", driver.ErrSavepointNotFound, name)
}
func (s *postgresSession) RollbackTo(ctx context.Context, name string) error {
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state != driver.SessionInTransaction && s.state != driver.SessionFailedTransaction {
		return driver.ErrNoTransaction
	}
	restoreDDL := func() {
		for j := len(s.ddlSavepoints) - 1; j >= 0; j-- {
			if s.ddlSavepoints[j].name == name {
				s.portals.RollbackTo(s.ddlSavepoints[j].portalMark)
				s.txDDL = s.ddlSavepoints[j].state.clone()
				if s.txDDL != nil {
					s.txDDL.epoch++
				}
				s.ddlSavepoints = s.ddlSavepoints[:j+1]
				return
			}
		}
	}
	if s.distTx != nil {
		if err := s.distTx.RollbackTo(ctx, name); err != nil {
			return err
		}
		s.rollbackToTempTx(ctx, name)
		restoreDDL()
		s.state = driver.SessionInTransaction
		return nil
	}
	for i := len(s.savepoints) - 1; i >= 0; i-- {
		if s.savepoints[i].name == name {
			s.txWrites = s.txWrites[:s.savepoints[i].writeCount]
			s.savepoints = s.savepoints[:i+1]
			s.rollbackToTempTx(ctx, name)
			restoreDDL()
			s.state = driver.SessionInTransaction
			return nil
		}
	}
	return fmt.Errorf("%w: %q", driver.ErrSavepointNotFound, name)
}
func (s *postgresSession) Close() error {
	s.portals.Reset()
	s.Cancel()
	s.liveGraphs.close()
	s.liveGraphs = nil
	s.txDDL = nil
	s.ddlSavepoints = nil
	if s.stmtCtx != nil {
		s.stmtCtx.close()
	}
	if s.distTx != nil {
		rollbackCtx := context.Background()
		if authCtx, authErr := serviceauthz.WithAuthority(rollbackCtx, s.authority); authErr == nil {
			rollbackCtx = authCtx
		}
		_ = s.distTx.Rollback(rollbackCtx)
		s.distTx = nil
	}
	s.state = driver.SessionClosed
	for statement := range s.statements {
		_ = statement.Close()
	}
	s.closeTempSession()
	s.releaseReadCache()
	s.writeScratch = nil
	s.writeCache = postgresWriteCache{}
	s.writeCacheExtra = [15]postgresWriteCache{}
	s.params = nil
	s.materialized.Release()
	if s.scalarExec != nil {
		s.scalarExec.Release()
		s.scalarExec = nil
	}
	s.materializedArena = nil
	s.copyBatchArgs = nil
	s.copyBatchSlots = nil
	s.copyBatchStmt = nil
	s.copyBatchSQL = ""
	s.copyBatchEpoch = 0
	return nil
}

func (s *postgresSession) releaseReadCache() {
	if s.readCache.compiled != nil {
		s.readCache.compiled.Release()
	}
	s.readCache = postgresReadCache{}
	for i := range s.readCacheExtra {
		if s.readCacheExtra[i].compiled != nil {
			s.readCacheExtra[i].compiled.Release()
		}
		s.readCacheExtra[i] = postgresReadCache{}
	}
}

func (s *postgresSession) takeCachedRead(
	text string,
	parameterTypes []driver.ParamType,
) *postgresStatement {
	if s.txDDL != nil || s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return nil
	}
	gen := snapshot.Generation()
	statsEpoch := snapshot.StatsEpoch()
	viewGen := s.backend.viewRegistry().currentGeneration()
	matches := func(c *postgresReadCache) bool {
		return c.compiled != nil && c.catalogGeneration == gen && c.statsEpoch == statsEpoch && c.viewGeneration == viewGen &&
			c.text == text && slices.Equal(c.parameterTypes, parameterTypes)
	}
	materialize := func(c *postgresReadCache) *postgresStatement {
		statement := &postgresStatement{
			session: s, compiled: c.compiled, tree: c.tree, cacheText: c.text,
			explain:             c.explain,
			analyze:             c.analyze,
			paramTypes:          c.resultParamTypes,
			columnTypes:         c.columnTypes,
			cacheParameterTypes: c.parameterTypes,
			catalogGeneration:   c.catalogGeneration,
			statsEpoch:          c.statsEpoch,
			viewGeneration:      c.viewGeneration,
			usedViews:           c.usedViews,
			rbacChecks:          c.rbacChecks,
			tempEpoch:           s.tempCatalogEpoch(),
			execution:           c.execution,
		}
		*c = postgresReadCache{}
		s.statements[statement] = struct{}{}
		return statement
	}
	if matches(&s.readCache) {
		return materialize(&s.readCache)
	}
	for i := range s.readCacheExtra {
		if matches(&s.readCacheExtra[i]) {
			return materialize(&s.readCacheExtra[i])
		}
	}
	return nil
}

func (s *postgresSession) retainRead(statement *postgresStatement) bool {
	if s == nil || s.txDDL != nil || s.state == driver.SessionClosed || statement == nil ||
		statement.compiled == nil || statement.local || statement.clockBound || statement.txDDLLocal || len(statement.virtualCatalogDeps) != 0 ||
		len(statement.compiled.SQL()) > maxPostgresReadCacheSQLBytes || len(statement.cacheText) > maxPostgresReadCacheSQLBytes ||
		statement.compiled.NumParams() > maxPostgresReadCacheParameters {
		return false
	}
	if s.readCache.compiled != nil {
		// Evict the oldest extra entry if full, then shift MRU slot 0 into extra[0].
		last := len(s.readCacheExtra) - 1
		if s.readCacheExtra[last].compiled != nil {
			s.readCacheExtra[last].compiled.Release()
		}
		copy(s.readCacheExtra[1:], s.readCacheExtra[:last])
		s.readCacheExtra[0] = s.readCache
	}
	s.readCache = postgresReadCache{
		text:              statement.cacheText,
		parameterTypes:    statement.cacheParameterTypes,
		compiled:          statement.compiled,
		tree:              statement.tree,
		explain:           statement.explain,
		analyze:           statement.analyze,
		resultParamTypes:  statement.paramTypes,
		columnTypes:       statement.columnTypes,
		catalogGeneration: statement.catalogGeneration,
		statsEpoch:        statement.statsEpoch,
		viewGeneration:    statement.viewGeneration,
		usedViews:         statement.usedViews,
		rbacChecks:        statement.rbacChecks,
		execution:         statement.execution,
	}
	statement.compiled = nil
	statement.tree = nil
	statement.paramTypes = nil
	statement.cacheParameterTypes = nil
	return true
}
func (s *postgresSession) Tables(ctx context.Context) ([]driver.TableInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.txDDL != nil {
		return s.mergeTempTableInfos(ctx, s.txDDL.tableInfos()), nil
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return nil, ErrNoCatalog
	}
	profiles := snapshot.ReplicatedTableProfiles()
	perm := s.attachMatViewTableInfos(snapshot, replicatedTableInfos(snapshot, profiles))
	return s.mergeTempTableInfos(ctx, perm), nil
}

// CatalogEpoch implements pgwire.BackendCatalogEpoch by combining the current
// distributed catalog generation with the distributed view/matview registry
// generation into a non-zero 64-bit epoch.
func (s *postgresSession) CatalogEpoch() uint64 {
	if s == nil || s.state == driver.SessionClosed || s.backend == nil ||
		s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return 0
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return 0
	}
	catGen := snapshot.Generation()
	viewGen := s.backend.viewRegistry().currentGeneration()
	tempGen := s.tempCatalogEpoch()
	epoch := (catGen+1)*0x9e3779b97f4a7c15 ^ ((viewGen + 1) * 0xbf58476d1ce4e5b9) ^ ((tempGen + 1) * 0x94d049bb133111eb)
	if s.txDDL != nil {
		epoch ^= (s.txDDL.epoch + 1) * 0x517cc1b727220a95
	}
	if epoch == 0 {
		epoch = 1
	}
	return epoch
}

func replicatedTableInfos(snapshot *Snapshot, profiles []ReplicatedTableProfile) []driver.TableInfo {
	profiles = filterGlobalIndexShadowProfiles(snapshot, profiles)
	tables := make([]driver.TableInfo, len(profiles))
	for i, p := range profiles {
		pk := ""
		if len(p.PrimaryKeys) > 0 {
			pk = p.PrimaryKeys[0]
		}
		tables[i] = driver.TableInfo{Name: p.Table, PrimaryKey: pk, PrimaryKeys: slices.Clone(p.PrimaryKeys)}
		if declared, ok := snapshot.declaredTableInfo(p.Table); ok {
			tables[i] = declared
		}
		indexes := snapshot.Indexes(p.Table)
		for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
			index, ok := indexes.At(ordinal)
			if !ok || !index.Ready() {
				continue
			}
			paths := make([]string, int(index.PathCount))
			copy(paths, index.Paths[:index.PathCount])
			method := ""
			if index.Flags&IndexTin != 0 {
				method = "tin"
			}
			tables[i].Indexes = append(tables[i].Indexes, driver.IndexInfo{Method: method,
				Name: index.Name, Unique: index.Flags&IndexUnique != 0, Paths: paths,
			})
		}
	}
	return tables
}
func (s *postgresSession) Prepare(ctx context.Context, text string) (pgwire.BackendStatement, error) {
	return s.prepare(ctx, text, nil)
}

// prepareFollowingCatalog prepares against the views and statistics the
// current catalog head lists. A relation another gateway just created as a
// view is a catalog miss: refresh once and prepare again.
func (s *postgresSession) prepareFollowingCatalog(ctx context.Context, text string, parameterTypes []driver.ParamType) (pgwire.BackendStatement, error) {
	b := s.backend
	b.syncCatalogObjects()
	stmt, err := s.prepareCurrentViews(ctx, text, parameterTypes)
	if err == nil || !b.catalogObjectsFollowed() || !undefinedRelation(err) {
		return stmt, err
	}
	before := b.viewRegistry().currentGeneration()
	b.refreshCatalogObjects(ctx)
	if b.viewRegistry().currentGeneration() == before {
		return stmt, err
	}
	return s.prepareCurrentViews(ctx, text, parameterTypes)
}

func undefinedRelation(err error) bool {
	if errors.Is(err, ErrTableNotPlaced) {
		return true
	}
	var coded interface{ SQLState() string }
	return errors.As(err, &coded) && coded.SQLState() == "42P01"
}

func (s *postgresSession) PrepareWithParameterTypes(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	return s.prepare(ctx, text, parameterTypes)
}

func (s *postgresSession) prepare(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	return s.prepareFollowingCatalog(ctx, text, parameterTypes)
}

func (s *postgresSession) prepareStatement(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if s.state == driver.SessionClosed {
		return nil, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return nil, driver.ErrTransactionFailed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.hasActiveTempTables() {
		if cached := s.takeCachedRead(text, parameterTypes); cached != nil {
			s.usedViews = cached.usedViews
			return cached, nil
		}
		if !s.backend.rbacEnabled() {
			if cached := s.takeCachedWrite(text, parameterTypes); cached != nil {
				return cached, nil
			}
		}
	}
	// Wire request storage may be reused after this call. The compiled tree and
	// retained routing must share an owned, immutable SQL identity. Cache hits
	// above already own their text and need no additional copy.
	text = strings.Clone(text)
	if cmd, ok, err := driver.ParsePortalCommand(text); err != nil {
		return nil, err
	} else if ok {
		return s.preparePortal(cmd)
	}
	cacheText := text
	if rewritten, ok := rewriteInfoSchemaSequencesSQL(text); ok {
		text = rewritten
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	var snapshot *Snapshot
	if s.txDDL == nil && !s.hasActiveTempTables() && s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		snapshot = s.backend.Executor.catalog.Current()
	}
	snapshot, err := s.parseStatement(ctx, &parser, &parsed, text, snapshot)
	if err != nil {
		return nil, err
	}
	queryParameterTypes, err := postgresQueryParameterTypes(parameterTypes, parsed.Params())
	if err != nil {
		return nil, err
	}
	if parsed.Kind == sqlast.KindCall {
		return s.prepareProcedureCall(ctx, parsed.Call)
	}
	if isClusterRBACStatementKind(parsed.Kind) {
		return s.prepareRBAC(ctx, text, &parsed)
	}
	if s.liveGraphDDL(&parsed) {
		return &liveGraphStatement{s: s, tree: &parsed}, nil
	}
	rbacPlan := driver.ExtractStatementRBAC(&parsed)
	refusal := joinedReturningRefusal(&parsed, text)
	if rbacPlan.WritesInWith {
		refusal = sqlast.NewFeatureNotSupportedError(text, 0, sqlast.WriteInWithReason)
	}
	if refusal != nil {
		if err := s.checkPlanRBAC(ctx, rbacPlan); err != nil {
			return nil, err
		}
		return nil, refusal
	}
	columns := gatewayColumnResolver{snapshot: snapshot, session: s}
	if snapshot == nil && s.txDDL == nil && s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		columns.snapshot = s.backend.Executor.catalog.Current()
	}
	columnTypes := parameterColumnTypes(parsed.Params(), queryParameterTypes)
	if err := columns.bindTypes(ctx, &parsed, columnTypes); err != nil {
		return nil, err
	}
	boundText := text
	if tempStmt, handled, tempErr := s.tryPrepareTemp(ctx, text, &parsed, parameterTypes, queryParameterTypes, columnTypes); handled {
		return tempStmt, tempErr
	}
	if parsed.Kind == sqlast.KindAnalyze {
		stmt, analyzeErr := s.prepareAnalyze(ctx, text, parsed.AnalyzeStmt)
		if analyzeErr != nil {
			return nil, analyzeErr
		}
		return s.wrapRBACStatement(stmt, &parsed, rbacPlan), nil
	}
	if parsed.Kind != sqlast.KindSelect {
		stmt, writeErr := s.prepareWrite(ctx, text, &parsed, queryParameterTypes)
		if writeErr != nil {
			return nil, writeErr
		}
		return s.wrapRBACStatement(stmt, &parsed, rbacPlan), nil
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	var viewGeneration uint64
	if s.txDDL == nil && s.backend != nil {
		viewGeneration = s.backend.viewRegistry().currentGeneration()
	}
	explain := explainPrefix(&parsed)
	expanded, viewed, err := s.expandViews(parsed.Select)
	if err != nil {
		return nil, err
	}
	if viewed {
		text = explain + expanded
		var expandedParser sqlast.Parser
		if err := snapshot.parseSQL(ctx, &expandedParser, &parsed, text); err != nil {
			return nil, err
		}
	}
	if projected, ok := snapshot.documentProjection(text, &parsed); ok {
		var projectedParser sqlast.Parser
		if err := snapshot.parseSQL(ctx, &projectedParser, &parsed, projected); err != nil {
			return nil, err
		}
		text = projected
	}
	if text != boundText {
		// View and document expansion replaced the tree.
		if err := columns.bindTypes(ctx, &parsed, columnTypes); err != nil {
			return nil, err
		}
	}
	columnTypes = inferredParameterTypes(columnTypes)
	tree := parsed.Select
	var compiled *query.Statement
	if len(queryParameterTypes) == 0 {
		compiled, err = query.PrepareParsedStatement(text, tree)
	} else {
		compiled, err = query.PrepareParsedStatementWithParameterTypes(
			text, tree, queryParameterTypes,
		)
	}
	if err != nil {
		return nil, err
	}
	local := !coordinatorHasPhysicalReferences(tree)
	if !local && s.txDDL != nil {
		if _, localNeeded, ddlErr := s.txDDLQueryTables(tree); ddlErr != nil {
			compiled.Release()
			return nil, ddlErr
		} else if localNeeded {
			statement := &postgresStatement{
				session:    s,
				compiled:   compiled,
				tree:       tree,
				txDDLLocal: true,
				explain:    parsed.Explain,
				analyze:    parsed.Analyze,
				paramTypes: postgresSelectParameterTypes(compiled),

				columnTypes: columnTypes,
			}
			s.statements[statement] = struct{}{}
			return statement, nil
		}
	}
	var catalogGeneration uint64
	var statsEpoch uint64
	var execution preparedQueryExecution
	if !local {
		// Snapshot.Prepare is the catalog-pinned physical routing compiler. It
		// parses placement, constraints, ordering, and aggregate shape but never
		// performs scalar/common-type analysis; compiled above is therefore the
		// sole semantic prepare and already consumed the declared type hints.
		generation, routing, prepareErr := s.backend.Executor.prepareCatalogWithRefresh(ctx, text)
		if prepareErr != nil {
			if virtualDeps, ok := virtualPGCatalogDeps(tree); ok {
				if expandedMat, changedMat := expandVirtualPGMatviewsStar(text, tree); changedMat {
					var matParser sqlast.Parser
					var matParsed sqlast.Statement
					if matParseErr := matParser.ParseStatement(&matParsed, expandedMat); matParseErr == nil && matParsed.Kind == sqlast.KindSelect && matParsed.Select != nil {
						var matCompiled *query.Statement
						var matCompErr error
						if len(queryParameterTypes) == 0 {
							matCompiled, matCompErr = query.PrepareParsedStatement(expandedMat, matParsed.Select)
						} else {
							matCompiled, matCompErr = query.PrepareParsedStatementWithParameterTypes(
								expandedMat, matParsed.Select, queryParameterTypes,
							)
						}
						if matCompErr == nil {
							compiled.Release()
							compiled = matCompiled
							tree = matParsed.Select
						}
					}
				} else if expandedRoles, changedRoles := driver.ExpandVirtualPGRolesStar(text, tree); changedRoles {
					var roleParser sqlast.Parser
					var roleParsed sqlast.Statement
					if roleParseErr := roleParser.ParseStatement(&roleParsed, expandedRoles); roleParseErr == nil && roleParsed.Kind == sqlast.KindSelect && roleParsed.Select != nil {
						var roleCompiled *query.Statement
						var roleCompErr error
						if len(queryParameterTypes) == 0 {
							roleCompiled, roleCompErr = query.PrepareParsedStatement(expandedRoles, roleParsed.Select)
						} else {
							roleCompiled, roleCompErr = query.PrepareParsedStatementWithParameterTypes(
								expandedRoles, roleParsed.Select, queryParameterTypes,
							)
						}
						if roleCompErr == nil {
							compiled.Release()
							compiled = roleCompiled
							tree = roleParsed.Select
						}
					}
				}
				statement := &postgresStatement{
					session:            s,
					compiled:           compiled,
					tree:               tree,
					virtualCatalogDeps: virtualDeps,
					explain:            parsed.Explain,
					analyze:            parsed.Analyze,
					paramTypes:         postgresSelectParameterTypes(compiled),
					columnTypes:        columnTypes,
					viewGeneration:     viewGeneration,
					rbacChecks:         selectRBACRequirements(rbacPlan),
					tempEpoch:          s.tempCatalogEpoch(),
				}
				s.statements[statement] = struct{}{}
				return statement, nil
			}
			compiled.Release()
			return nil, prepareErr
		}
		catalogGeneration = generation
		if curSnap := s.backend.Executor.catalog.Current(); curSnap != nil {
			statsEpoch = curSnap.StatsEpoch()
		}
		execution = preparedQueryExecution{
			generation: catalogGeneration, statsEpoch: statsEpoch, prepared: routing,
		}
	}
	var referencesGraph bool
	var singleGraphName string
	if local {
		referencesGraph, singleGraphName = extractStatementGraphRef(compiled)
	}
	statement := &postgresStatement{
		session: s, compiled: compiled, tree: tree, local: local, cacheText: cacheText,
		columnTypes: columnTypes, clockBound: parsed.ClockBound,
		referencesGraph:   referencesGraph,
		singleGraphName:   singleGraphName,
		explain:           parsed.Explain,
		analyze:           parsed.Analyze,
		paramTypes:        postgresSelectParameterTypes(compiled),
		catalogGeneration: catalogGeneration,
		statsEpoch:        statsEpoch,
		viewGeneration:    viewGeneration,
		usedViews:         s.usedViews,
		rbacChecks:        selectRBACRequirements(rbacPlan),
		tempEpoch:         s.tempCatalogEpoch(),
		execution:         execution,
	}
	if !local && len(text) <= maxPostgresReadCacheSQLBytes &&
		len(parameterTypes) <= maxPostgresReadCacheParameters {
		statement.cacheParameterTypes = slices.Clone(parameterTypes)
	}
	s.statements[statement] = struct{}{}
	return statement, nil
}

func postgresQueryParameterTypes(
	parameterTypes []driver.ParamType,
	params int,
) ([]query.ParameterType, error) {
	if len(parameterTypes) == 0 {
		return nil, nil
	}
	if len(parameterTypes) > params {
		return nil, fmt.Errorf(
			"gateway: %d parameter type hints exceed %d placeholders",
			len(parameterTypes), params,
		)
	}
	hasType := false
	for _, parameterType := range parameterTypes {
		if parameterType >= driver.ParamTypeInvalid {
			return nil, fmt.Errorf(
				"gateway: invalid parameter type hint %d", parameterType,
			)
		}
		hasType = hasType || parameterType != driver.ParamTypeUnspecified
	}
	if !hasType {
		return nil, nil
	}
	resolved := make([]query.ParameterType, len(parameterTypes))
	for index, parameterType := range parameterTypes {
		switch parameterType {
		case driver.ParamTypeBool:
			resolved[index] = query.ParameterTypeBool
		case driver.ParamTypeText:
			resolved[index] = query.ParameterTypeText
		case driver.ParamTypeVarchar:
			resolved[index] = query.ParameterTypeVarchar
		case driver.ParamTypeName:
			resolved[index] = query.ParameterTypeName
		case driver.ParamTypeBPChar:
			resolved[index] = query.ParameterTypeBPChar
		case driver.ParamTypeOther:
			resolved[index] = query.ParameterTypeOther
		}
	}
	return resolved, nil
}

func postgresParameterType(parameterType query.ParameterType) driver.ParamType {
	switch parameterType {
	case query.ParameterTypeUnspecified:
		return driver.ParamTypeUnspecified
	case query.ParameterTypeBool:
		return driver.ParamTypeBool
	case query.ParameterTypeText:
		return driver.ParamTypeText
	case query.ParameterTypeVarchar:
		return driver.ParamTypeVarchar
	case query.ParameterTypeName:
		return driver.ParamTypeName
	case query.ParameterTypeBPChar:
		return driver.ParamTypeBPChar
	case query.ParameterTypeOther:
		return driver.ParamTypeOther
	default:
		return driver.ParamTypeInvalid
	}
}

func postgresSelectParameterTypes(statement *query.Statement) []driver.ParamType {
	if statement == nil {
		return nil
	}
	var parameterTypes []driver.ParamType
	for index := 0; index < statement.NumParams(); index++ {
		parameterType := postgresParameterType(statement.ParameterType(index))
		if parameterType == driver.ParamTypeUnspecified {
			continue
		}
		if parameterTypes == nil {
			parameterTypes = make([]driver.ParamType, statement.NumParams())
		}
		parameterTypes[index] = parameterType
	}
	return parameterTypes
}

type postgresStatement struct {
	// Cache under the client's SQL even when a view or document read rewrites the dispatched text.
	cacheText          string
	session            *postgresSession
	compiled           *query.Statement
	tree               *sqlast.SelectStmt
	local              bool
	referencesGraph    bool
	singleGraphName    string
	txDDLLocal         bool
	virtualCatalogDeps []string
	explain            bool
	analyze            bool
	// paramTypes is absent on the ordinary schemaless path. Distributed
	// execution forwards a present vector so the shard's independent prepare
	// observes the same analyzed input domains as this gateway prepare.
	paramTypes []driver.ParamType
	// columnTypes reads each untyped parameter's text as the type its use in
	// the statement gives it; nil when none needs it.
	columnTypes []sqlast.SQLType
	// clockBound keeps a plan holding a literal such as 'today' out of the
	// session cache.
	clockBound bool
	// cacheParameterTypes is the exact input-hint vector for an eligible
	// distributed SELECT. It moves with compiled into the session's one-entry
	// cache and is reused without allocating on an exact hit.
	cacheParameterTypes []driver.ParamType
	catalogGeneration   uint64
	statsEpoch          uint64
	viewGeneration      uint64
	usedViews           bool
	rbacChecks          []driver.RBACRequirement
	tempEpoch           uint64
	execution           preparedQueryExecution
}

func (p *postgresStatement) Kind() sqlast.Kind { return sqlast.KindSelect }
func (p *postgresStatement) ReturnsRows() bool { return true }
func (p *postgresStatement) NumParams() int    { return p.compiled.NumParams() }
func (p *postgresStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.NumParams() {
		return driver.ParamInvalid
	}
	return driver.ParamScalar
}
func (p *postgresStatement) ParamPosition(int) int { return 0 }
func (p *postgresStatement) ParamType(i int) driver.ParamType {
	if p == nil || p.compiled == nil || i < 0 || i >= p.NumParams() {
		return driver.ParamTypeInvalid
	}
	if i >= len(p.paramTypes) {
		return driver.ParamTypeUnspecified
	}
	return p.paramTypes[i]
}
func (p *postgresStatement) ParamTypePosition(i int) int {
	if p == nil || p.compiled == nil {
		return -1
	}
	return p.compiled.ParameterTypePosition(i)
}
func (p *postgresStatement) ParamTypeTargetDefault(i int) bool {
	return p != nil && p.compiled != nil &&
		p.compiled.ParameterTypeTargetDefault(i)
}
func (p *postgresStatement) ReusableForParse() bool {
	if p == nil || p.session == nil || p.compiled == nil || p.local || p.clockBound || p.txDDLLocal ||
		p.session.txDDL != nil ||
		p.session.state == driver.SessionClosed ||
		p.session.state == driver.SessionFailedTransaction {
		return false
	}
	snapshot := p.session.backend.Executor.catalog.Current()
	return snapshot != nil && snapshot.Generation() == p.catalogGeneration &&
		snapshot.StatsEpoch() == p.statsEpoch &&
		p.session.backend.viewRegistry().currentGeneration() == p.viewGeneration &&
		p.session.tempCatalogEpoch() == p.tempEpoch
}
func (p *postgresStatement) Columns() []string {
	if p.explain {
		return []string{"QUERY PLAN"}
	}
	return p.compiled.Columns()
}
func (p *postgresStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.explain {
		return append(dst, query.OutputColumn{
			Header:         "QUERY PLAN",
			Type:           query.TypeString,
			Representation: query.OutputSQLText,
		})
	}
	base := len(dst)
	out := p.compiled.AppendSchema(dst)
	if len(p.virtualCatalogDeps) != 0 {
		driver.ApplyVirtualPGCatalogOutputSchema(p.tree, out[base:])
	}
	return out
}
func (p *postgresStatement) Close() error {
	if idle := p.session.idleStream; idle != nil && idle.stmt == p {
		idle.exec.Release()
		p.session.idleStream = nil
	}
	for i, idle := range p.session.otherStreams {
		if idle != nil && idle.stmt == p {
			idle.exec.Release()
			p.session.otherStreams[i] = nil
		}
	}
	if p.compiled != nil && !p.session.retainRead(p) {
		p.compiled.Release()
		p.compiled = nil
	}
	p.paramTypes = nil
	p.cacheParameterTypes = nil
	p.cacheText = ""
	delete(p.session.statements, p)
	return nil
}

func (s *postgresSession) graphBinding(ctx context.Context) *query.GraphBinding {
	if s.graph == nil {
		return nil
	}
	return &query.GraphBinding{Reader: s.graph, Context: ctx}
}

func (p *postgresStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) (err error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if s.flag.Canceled() {
		return query.ErrCanceled
	}
	if err := s.checkSelectRBAC(ctx, p.rbacChecks); err != nil {
		return err
	}
	if args, err = coerceStatementArgs(ctx, args, p.columnTypes); err != nil {
		return err
	}
	statementCtx := ctx
	extensionCatalog, _ := s.backend.extensionCatalogSnapshot()
	var beforeGraphGen uint64
	if p.local && p.referencesGraph && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		if snap := s.backend.Executor.catalog.Current(); snap != nil {
			beforeGraphGen = snap.Generation()
		}
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return err
	}
	streaming := false
	retried := false
	defer func() {
		if streaming || retried {
			return
		}
		if extensionCatalog != nil && undefinedExtensionFunction(err) &&
			s.backend.refreshExtensionCatalog(statementCtx, extensionCatalog.Generation()) {
			// Another gateway enabled the extension in a newer catalog
			// generation: a catalog miss, as an unknown table is. The failed
			// attempt returned no rows and applied nothing; run the
			// statement once against the newer generation.
			s.endStatement()
			retried = true
			err = p.QueryInto(statementCtx, args, rows)
			return
		}
		if beforeGraphGen > 0 && errors.Is(err, query.ErrUnknownGraph) &&
			s.backend.refreshPropertyGraphCatalog(statementCtx, beforeGraphGen) {
			s.endStatement()
			retried = true
			err = p.QueryInto(statementCtx, args, rows)
			return
		}

		err = s.statementError(err)
		s.endStatement()
	}()
	if p.txDDLLocal {
		if s.txDDL == nil {
			return driver.ErrTransactionFailed
		}
		return s.queryTxDDLLocalInto(ctx, p, args, rows)
	}
	if len(p.virtualCatalogDeps) != 0 {
		tables, tErr := s.Tables(ctx)
		if tErr != nil {
			return tErr
		}
		views, _ := s.Views(ctx)
		sequences, seqErr := s.Sequences(ctx)
		if seqErr != nil {
			return seqErr
		}
		roles, roleErr := s.Roles(ctx)
		if roleErr != nil {
			return roleErr
		}
		virtualDB, catalogFuncs, dbErr := driver.BuildVirtualPGCatalogWithExtensionsAndGraphs(tables, views, sequences, roles, s.PropertyGraphs(ctx), s.queryExtensions(), p.virtualCatalogDeps, "", "")
		if dbErr != nil {
			return dbErr
		}
		driving := p.compiled.Table()
		if driving == "" {
			driving = p.virtualCatalogDeps[0]
		}
		if p.explain && !p.analyze {
			plan, planErr := p.compiled.ExplainBoundWith(args, query.ExplainOptions{})
			if planErr != nil {
				return planErr
			}
			return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
		}
		started := time.Now()
		exec := &query.Exec{Options: query.ExecOptions{Clock: p.session.clock.current, Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Graph: s.graphBinding(ctx), Sequences: s.sequenceSession(), Extensions: s.queryExtensions(), CatalogFuncs: catalogFuncs}}
		cursor, runErr := p.compiled.RunInto(exec, query.FromDatabase(virtualDB.Snapshot(), driving), args)
		if runErr != nil {
			exec.Release()
			return runErr
		}
		if p.explain && p.analyze {
			returned := 0
			for cursor.Next() {
				returned++
			}
			stats := exec.Stats
			exec.Release()
			plan, planErr := p.compiled.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
				ElapsedNanoseconds: time.Since(started).Nanoseconds(),
				Rows:               returned,
				ActualAccessPath:   "virtual-catalog",
				Stats:              stats,
			})
			if planErr != nil {
				return planErr
			}
			return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
		}
		if setErr := rows.SetMaterialized(cursor, func() error { exec.Release(); return nil }); setErr != nil {
			exec.Release()
			return setErr
		}
		return nil
	}
	if p.local {
		if p.referencesGraph && s.liveGraphs == nil {
			s.ensureLiveGraphs()
		}
		if p.explain && !p.analyze {
			plan, err := p.compiled.ExplainBoundWith(args, query.ExplainOptions{})
			if err != nil {
				return err
			}
			return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
		}
		if s.exclusive && !p.explain {
			if s.scalarExec == nil {
				s.scalarExec = new(query.Exec)
			}
			exec := s.scalarExec
			exec.Options = query.ExecOptions{Clock: p.session.clock.current, Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Sequences: s.sequenceSession(), Extensions: s.queryExtensions()}
			if s.graph != nil || s.liveGraphs != nil {
				s.scalarGraph = query.GraphBinding{Reader: s.graph, Context: ctx}
				if s.liveGraphs != nil {
					s.scalarGraph.Catalog = s.liveGraphs
				}
				exec.Options.Graph = &s.scalarGraph
			}
			defer func() { exec.Options = query.ExecOptions{}; s.scalarGraph = query.GraphBinding{} }()
			cursor, err := p.runScalar(ctx, exec, args)
			if err != nil {
				return err
			}
			return rows.SetMaterialized(cursor, nil)
		}
		started := time.Now()
		exec := &query.Exec{Options: query.ExecOptions{Clock: p.session.clock.current, Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Graph: s.graphBinding(ctx), Sequences: s.sequenceSession(), Extensions: s.queryExtensions()}}
		if s.liveGraphs != nil {
			exec.Options.Graph = &query.GraphBinding{Reader: s.graph, Catalog: s.liveGraphs, Context: ctx}
		}
		cursor, err := p.runScalar(ctx, exec, args)
		if err != nil {
			exec.Release()
			return err
		}
		if p.explain && p.analyze {
			returned := 0
			for cursor.Next() {
				returned++
			}
			stats := exec.Stats
			exec.Release()
			plan, err := p.compiled.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
				ElapsedNanoseconds: time.Since(started).Nanoseconds(),
				Rows:               returned,
				ActualAccessPath:   "local-scalar",
				Stats:              stats,
			})
			if err != nil {
				return err
			}
			return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
		}
		if err := rows.SetMaterialized(cursor, func() error { exec.Release(); return nil }); err != nil {
			exec.Release()
			return err
		}
		return nil
	}
	isLocking := p.tree != nil && p.tree.LockMode != sqlast.RowLockNone
	if (!p.explain || p.analyze) && (s.distTx != nil || (s.backend != nil && s.backend.DistributedTxn != nil && (s.backend.Write == nil || isLocking))) {
		dtx := s.distTx
		ephemeral := false
		if dtx == nil {
			var beginErr error
			dtx, beginErr = s.beginStandaloneTx(ctx, driver.TxOptions{ReadOnly: !isLocking})
			if beginErr != nil {
				return beginErr
			}
			dtx.SetLockTimeout(s.lockTimeout)
			ephemeral = true
		}
		execOpts := query.ExecOptions{
			Clock:             p.session.clock.current,
			Cancel:            s.flag,
			Memory:            s.statementMemory(),
			ResultRows:        s.rows,
			ResultBytes:       s.bytes,
			IntermediateBytes: s.intermediate,
			SpillBytes:        s.tempFileLimit,
			Graph:             s.graphBinding(ctx), Sequences: s.sequenceSession(), Extensions: s.queryExtensions(),
		}
		if p.explain && p.analyze {
			analyzed, execStats, pointLookup, queryErr := dtx.ExplainAnalyzePrepared(ctx, p.compiled, p.tree, args, execOpts)
			if ephemeral {
				_ = dtx.Rollback(ctx)
			}
			if queryErr != nil {
				return queryErr
			}
			params, paramErr := s.encodeQueryParams(args)
			if paramErr != nil {
				return paramErr
			}
			defer clear(s.params)
			var (
				snap       *Snapshot
				exp        *Explanation
				explainErr error
			)
			if s.backend != nil && s.backend.Executor != nil {
				if s.backend.Executor.catalog != nil {
					snap = s.backend.Executor.catalog.Current()
				}
				exp, explainErr = s.backend.Executor.Explain(ctx, Query{
					SQL:        p.compiled.SQL(),
					Params:     params,
					ParamTypes: p.paramTypes,
					Class:      ClassBatch,
				})
			}
			if explainErr == nil && exp != nil && snap != nil {
				return s.materializeGatewayResult(formatExplainResult(snap, exp, &analyzed), rows)
			}
			accessPath := "distributed-tx-scan"
			if pointLookup {
				accessPath = "distributed-tx-point"
			}
			plan, planErr := p.compiled.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
				ElapsedNanoseconds: analyzed.Elapsed.Nanoseconds(),
				Rows:               analyzed.Rows,
				ActualAccessPath:   accessPath,
				Stats:              execStats,
			})
			if planErr != nil {
				return planErr
			}
			return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
		}
		if handled, err := dtx.tryPointRows(ctx, p.compiled, p.tree, args, execOpts, rows); handled {
			if ephemeral {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
			}
			return err
		}
		if rows.StreamingAllowed() && dtx.txn.SupportsKeyPages() && streamSelectEligible(p.tree, p.compiled) {
			stream, openErr := p.newRowStream(ctx, dtx, ephemeral, args, execOpts)
			if openErr == nil {
				openErr = rows.SetStream(stream)
			}
			if openErr != nil {
				if ephemeral {
					_ = dtx.Rollback(context.WithoutCancel(ctx))
				}
				return openErr
			}
			streaming = true
			return nil
		}
		cursor, release, queryErr := dtx.QueryPrepared(ctx, p.compiled, p.tree, args, execOpts)
		if ephemeral {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		if queryErr != nil {
			return queryErr
		}
		if err := rows.SetMaterialized(cursor, release); err != nil {
			if release != nil {
				_ = release()
			}
			return err
		}
		return nil
	}
	params, paramErr := s.encodeQueryParams(args)
	if paramErr != nil {
		return paramErr
	}
	defer clear(s.params)
	profile := s.backend.Executor.profileFor(ClassBatch)
	if s.readPolicy != shardservice.ReadStrong && !isLocking {
		// profileFor returned this execution's copy; the shared profile and
		// every other session on the Executor are untouched. A locking SELECT
		// always routes ReadStrong to the shard leader even when the session
		// uses follower or stale reads.
		profile.ReadPolicy, profile.Staleness = s.readPolicy, s.staleness
	}
	if s.mutationReads {
		profile.ReadPolicy = profile.mutationReadPolicy()
	}
	profile.MaxConcurrency = min(profile.MaxConcurrency, 16)
	profile.WorkMemBytes, profile.TempFileLimitBytes = max(s.intermediate, -1), max(s.tempFileLimit, -1)
	profile.GlobalDeadline, profile.PerShardDeadline = statementDeadline(ctx)
	if s.rows > 0 {
		profile.MaxAggregateRows = min(profile.MaxAggregateRows, uint64(s.rows))
		profile.PerShardRows = min(profile.PerShardRows, profile.MaxAggregateRows)
	}
	if s.bytes > 0 {
		profile.MaxAggregateBytes = min(profile.MaxAggregateBytes, uint64(s.bytes))
		profile.PerShardBytes = min(profile.PerShardBytes, profile.MaxAggregateBytes)
	}
	s.rawColwire.Populated = false
	s.rawColwire.IsCWPT = false
	s.rawColwire.Buf = s.rawColwire.Buf[:0]
	var rawTarget *shardservice.RawColwireTarget
	if rows.WireDirectAllowed() {
		rawTarget = &s.rawColwire
	}
	s.directTarget = shardservice.DirectSQLTarget{
		Result:     &s.materialized,
		Arena:      &s.materializedArena,
		RawColwire: rawTarget,
	}
	queryCtx := ctx
	if rows.StreamingAllowed() && !p.explain {
		// An eligible routed read streams its merged shard cursor pages
		// to the client instead of materializing under the result caps.
		queryCtx = withSQLStreamRequest(ctx)
	}
	result, err := s.backend.Executor.queryPreparedWithProfileInto(queryCtx, Query{
		SQL: p.compiled.SQL(), Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
	}, profile, p.compiled.NumParams(), &p.execution, &s.directTarget)
	if err != nil {
		// A failed read exposes no rows or effects.
		if s.rawColwire.Populated {
			_ = s.releaseRawColwire()
		}
		if s.directTarget.Populated {
			_ = s.releaseMaterialized()
		}
		if materializedReadBound(err) {
			if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
				streaming = streamErr == nil
				return streamErr
			}
		}
		s.backend.Executor.noteSchemaRefusal(err)
		return postgresReadFailure(ctx, err)
	}
	if result != nil && result.stream != nil {
		if s.directTarget.Populated {
			_ = s.releaseMaterialized()
		}
		if err := rows.SetStream(result.stream); err != nil {
			_ = result.stream.Close()
			return err
		}
		result.stream.session = s
		streaming = true
		return nil
	}
	if s.rawColwire.Populated {
		if s.directTarget.Populated {
			_ = s.releaseMaterialized()
		}
		raw := &s.rawColwire
		if s.rows > 0 && raw.RowCount > s.rows ||
			s.bytes > 0 && retainedResultBytes(raw.RowCount, raw.Columns, raw.WireBytes) > s.bytes {
			_ = s.releaseRawColwire()
			if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
				streaming = streamErr == nil
				return streamErr
			}
			return ErrResultLimit
		}
		if raw.RowCount == 0 {
			_ = s.releaseRawColwire()
			return rows.SetMaterialized(query.Cursor{}, nil)
		}
		if raw.IsCWPT {
			if err := rows.SetCWPTStream(raw.Buf, s.releaseRawColwire); err != nil {
				_ = s.releaseRawColwire()
				return err
			}
			return nil
		}
		s.colwireDec.MaxRows = raw.Limits.Rows
		s.colwireDec.MaxBytes = raw.Limits.Bytes
		rest, decErr := s.colwireDec.Decode(raw.Buf)
		if decErr != nil {
			_ = s.releaseRawColwire()
			return decErr
		}
		if len(rest) == 0 {
			if err := rows.SetColwireBatch(&s.colwireDec, s.releaseRawColwire); err != nil {
				_ = s.releaseRawColwire()
				return err
			}
			return nil
		}
		if rows.StreamingAllowed() {
			s.colwireStream = gatewayColwireStream{
				dec:     &s.colwireDec,
				rest:    rest,
				first:   true,
				release: s.releaseRawColwire,
				session: s,
			}
			if err := rows.SetColwireStream(&s.colwireStream); err != nil {
				_ = s.releaseRawColwire()
				return err
			}
			streaming = true
			return nil
		}
		// Multi-batch reply when caller disallowed streaming: fall back to materialized.
		var cwRows colwire.Rows
		if _, err := s.colwireDec.ReadRows(&cwRows, raw.Buf, raw.Limits); err != nil {
			_ = s.releaseRawColwire()
			return err
		}
		s.materializedShared = true
		materialized := &s.materialized
		if cap(materialized.Columns) < raw.Columns {
			materialized.Columns = make([]query.ResultColumn, raw.Columns)
		}
		clear(materialized.Columns[:cap(materialized.Columns)])
		materialized.Columns = materialized.Columns[:raw.Columns]
		materialized.RowCount = cwRows.Len()
		for i := range raw.Columns {
			name := ""
			if i < len(result.Columns) {
				name = result.Columns[i].Name
			}
			materialized.Columns[i] = query.ResultColumn{Header: name, Cells: cwRows.Column(i)}
		}
		cursor, err := query.NewResultCursor(materialized)
		if err != nil {
			_ = s.releaseRawColwire()
			_ = s.releaseMaterialized()
			return err
		}
		if err := rows.SetMaterialized(cursor, func() error {
			_ = s.releaseRawColwire()
			return s.materializedRelease()
		}); err != nil {
			_ = s.releaseRawColwire()
			_ = s.releaseMaterialized()
			return err
		}
		return nil
	}
	materialized := &s.materialized
	installed := false
	defer func() {
		if !installed {
			_ = s.releaseMaterialized()
		}
	}()
	if s.directTarget.Populated {
		if s.rows > 0 && s.directTarget.RowCount > s.rows ||
			s.bytes > 0 && retainedResultBytes(s.directTarget.RowCount, len(materialized.Columns),
				s.directTarget.PayloadBytes) > s.bytes {
			_ = s.releaseMaterialized()
			installed = true
			if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
				streaming = streamErr == nil
				return streamErr
			}
			return ErrResultLimit
		}
		cursor, err := query.NewResultCursor(materialized)
		if err != nil {
			return err
		}
		if err := rows.SetMaterialized(cursor, s.materializedRelease); err != nil {
			return err
		}
		installed = true
		return nil
	}
	if err := s.materializeGatewayResult(result, rows); err != nil {
		if materializedReadBound(err) {
			_ = s.releaseMaterialized()
			installed = true
			if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
				streaming = streamErr == nil
				return streamErr
			}
		}
		return err
	}
	installed = true
	return nil
}

// materializedReadBound reports that the pushed-down plan refused to
// materialize its result or intermediate state within a fixed reply or
// session bound (54000). No row has reached the client at that point.
func materializedReadBound(err error) bool {
	if errors.Is(err, ErrResultLimit) || errors.Is(err, query.ErrResultBudget) ||
		errors.Is(err, query.ErrIntermediateBudget) {
		return true
	}
	var coded interface{ SQLState() string }
	return errors.As(err, &coded) && coded.SQLState() == "54000"
}

// streamAfterBound continues an autocommit SELECT whose pushed-down plan
// could not materialize its result on the snapshot stream: a read-only
// transaction at one cluster-wide read cut that pages rows from every shard,
// spills sorts, groups and join replays, and retains only the current page.
// handled is false when the statement has no streaming form; the caller
// then reports the original bound.
func (s *postgresSession) streamAfterBound(ctx context.Context, p *postgresStatement, args []any, rows *pgwire.BackendRows) (bool, error) {
	if s.backend == nil || s.backend.DistributedTxn == nil || s.distTx != nil || p.explain ||
		!rows.StreamingAllowed() || !streamSelectEligible(p.tree, p.compiled) {
		return false, nil
	}
	dtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{ReadOnly: true})
	if err != nil {
		return true, err
	}
	if !dtx.txn.SupportsKeyPages() {
		_ = dtx.Rollback(context.WithoutCancel(ctx))
		return false, nil
	}
	dtx.SetLockTimeout(s.lockTimeout)
	stream, err := p.newRowStream(ctx, dtx, true, args, query.ExecOptions{
		Clock:             s.clock.current,
		Cancel:            s.flag,
		Memory:            s.statementMemory(),
		IntermediateBytes: s.intermediate,
		SpillBytes:        s.tempFileLimit,
		Graph:             s.graphBinding(ctx), Sequences: s.sequenceSession(), Extensions: s.queryExtensions(),
	})
	if err == nil {
		err = rows.SetStream(stream)
		if err != nil {
			_ = stream.Close()
			return true, err
		}
		return true, nil
	}
	_ = dtx.Rollback(context.WithoutCancel(ctx))
	return true, err
}

func (s *postgresSession) encodeQueryParams(args []any) ([]shardservice.Param, error) {
	params := slices.Grow(s.params[:0], len(args))[:len(args)]
	clear(params)
	s.params = params
	s.paramTextBuf = s.paramTextBuf[:0]
	for i, value := range args {
		switch v := value.(type) {
		case *string:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *[]byte:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *int64:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *float64:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *bool:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *query.Number:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		}
		switch v := value.(type) {
		case nil:
			params[i] = shardservice.NullParam()
		case bool:
			params[i] = shardservice.BoolParam(v)
		case string:
			params[i] = shardservice.StringParam(v)
		case []byte:
			params[i] = shardservice.StringBytesParam(v)
		case int:
			start := len(s.paramTextBuf)
			s.paramTextBuf = strconv.AppendInt(s.paramTextBuf, int64(v), 10)
			params[i] = shardservice.NumberBytesParam(s.paramTextBuf[start:])
		case int64:
			start := len(s.paramTextBuf)
			s.paramTextBuf = strconv.AppendInt(s.paramTextBuf, v, 10)
			params[i] = shardservice.NumberBytesParam(s.paramTextBuf[start:])
		case float64:
			start := len(s.paramTextBuf)
			s.paramTextBuf = strconv.AppendFloat(s.paramTextBuf, v, 'g', -1, 64)
			params[i] = shardservice.NumberBytesParam(s.paramTextBuf[start:])
		case query.Number:
			params[i] = shardservice.NumberParam(string(v))
		default:
			return nil, fmt.Errorf("gateway: unsupported PostgreSQL parameter %T", v)
		}
	}
	return params, nil
}

func (s *postgresSession) materializeGatewayResult(result *Result, rows *pgwire.BackendRows) error {
	materialized := &s.materialized
	installed := false
	defer func() {
		if !installed {
			_ = s.releaseMaterialized()
		}
	}()
	if s.rows > 0 && result.Rows.Len() > s.rows {
		return ErrResultLimit
	}
	if s.bytes > 0 {
		if retainedResultBytes(result.Rows.Len(), len(result.Columns), result.Rows.PayloadBytes()) > s.bytes {
			return ErrResultLimit
		}
	}
	if result.Rows.Len() != 0 && result.Rows.Columns() != len(result.Columns) {
		return ErrMergeSchema
	}
	// The result's own columns serve the client: no cell is copied.
	s.materializedShared = true
	if cap(materialized.Columns) < len(result.Columns) {
		materialized.Columns = make([]query.ResultColumn, len(result.Columns))
	}
	clear(materialized.Columns[:cap(materialized.Columns)])
	materialized.Columns = materialized.Columns[:len(result.Columns)]
	materialized.RowCount = result.Rows.Len()
	for i, column := range result.Columns {
		materialized.Columns[i] = query.ResultColumn{Header: column.Name, Cells: result.Rows.Column(i)}
	}
	cursor, err := query.NewResultCursor(materialized)
	if err != nil {
		return err
	}
	if err := rows.SetMaterialized(cursor, s.materializedRelease); err != nil {
		return err
	}
	installed = true
	return nil
}

// retainedResultBytes is the session's estimate of a materialized result it
// will hold until the client has read it: a fixed cost per cell plus twice
// the cells' wire payload. Both delivery paths (a socket reply's decoded
// cells, an in-process reply materialized straight into the session) measure
// the same payload, so one statement gets one verdict whichever replica
// served it.
func retainedResultBytes(rows, columns int, payload uint64) int64 {
	return int64(rows)*int64(columns)*64 + 2*int64(min(payload, uint64(math.MaxInt64/4)))
}

type gatewayColwireStream struct {
	dec     *colwire.Decoder
	rest    []byte
	first   bool
	release func() error
	session *postgresSession
	err     error
}

func (s *gatewayColwireStream) NextColwireBatch() (*colwire.Decoder, bool, error) {
	if s.err != nil {
		return nil, false, s.err
	}
	if s.first {
		s.first = false
		return s.dec, true, nil
	}
	if len(s.rest) == 0 {
		return nil, false, nil
	}
	rest, err := s.dec.Decode(s.rest)
	if err != nil {
		s.err = err
		return nil, false, err
	}
	s.rest = rest
	return s.dec, true, nil
}

func (s *gatewayColwireStream) Close() error {
	s.rest = nil
	s.first = false
	var err error
	if s.release != nil {
		rel := s.release
		s.release = nil
		err = rel()
	}
	if s.session != nil {
		sess := s.session
		s.session = nil
		sess.endStatement()
	}
	return err
}

func (s *postgresSession) releaseRawColwire() error {
	s.colwireDec.Release()
	s.colwireStream = gatewayColwireStream{}
	s.rawColwire.Populated = false
	s.rawColwire.IsCWPT = false
	if cap(s.rawColwire.Buf) > 1<<20 {
		s.rawColwire.Buf = nil
	} else {
		s.rawColwire.Buf = s.rawColwire.Buf[:0]
	}
	return nil
}

const clusterCopyBatchSavepoint = "__vibedb_copy_batch"

var _ pgwire.BackendCopyColumnarConsumer = (*postgresSession)(nil)

// BeginCopyColumnar implements pgwire.BackendCopyColumnarConsumer so
// distributed COPY FROM STDIN (TEXT, CSV, BINARY) streams through
// CopyColumnarStage SWAR decoding while preserving atomic savepoint rollback
// and exact `COPY <table>, line N` diagnostics.
func (s *postgresSession) BeginCopyColumnar(
	ctx context.Context,
	schema, table string,
	cols []string,
	colInfos []driver.ColumnInfo,
	stmt1 pgwire.BackendStatement,
) (pgwire.BackendCopyColumnarWriter, bool, error) {
	if s == nil || s.distTx == nil || s.txDDL != nil || s.txReadOnly || stmt1 == nil ||
		len(cols) == 0 || len(cols) != len(colInfos) {
		return nil, false, nil
	}
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil, false, nil
	}
	if s.tempTableExists(table) {
		return nil, false, nil
	}
	for i := range colInfos {
		info := colInfos[i]
		sqlType := strings.ToLower(strings.TrimSpace(info.SQLType))
		if sqlType != "" {
			if idx := strings.IndexByte(sqlType, '('); idx >= 0 {
				sqlType = strings.TrimSpace(sqlType[:idx])
			}
			switch sqlType {
			case "smallint", "int2", "integer", "int", "int4", "bigint", "int8",
				"real", "float4", "double precision", "float8",
				"boolean", "bool",
				"text", "varchar", "character varying", "char", "character", "bpchar", "name":
			default:
				return nil, false, nil
			}
		} else {
			base := info.Types &^ sqlast.TypeNull
			switch base {
			case 0, sqlast.TypeInteger, sqlast.TypeNumber, sqlast.TypeInteger | sqlast.TypeNumber,
				sqlast.TypeBool, sqlast.TypeString:
			default:
				return nil, false, nil
			}
		}
	}
	return &clusterCopyColumnarWriter{
		session: s,
		schema:  schema,
		table:   table,
		cols:    cols,
		stmt1:   stmt1,
	}, true, nil
}

func (s *postgresSession) tempTableExists(name string) bool {
	if s.tempSession == nil {
		return false
	}
	tables, err := s.tempSession.Tables(context.Background())
	if err != nil {
		return false
	}
	for i := range tables {
		if strings.EqualFold(tables[i].Name, name) {
			return true
		}
	}
	return false
}

type clusterCopyValueSlot struct {
	i64     int64
	f64     float64
	boolean bool
	str     string
}

type clusterCopyColumnarWriter struct {
	session *postgresSession
	schema  string
	table   string
	cols    []string
	stmt1   pgwire.BackendStatement
}

func (w *clusterCopyColumnarWriter) WriteBatch(ctx context.Context, cols []pgwire.CopyColumnSlab, rows int, firstLine int64) error {
	if w == nil || rows <= 0 {
		return nil
	}
	s := w.session
	numCols := len(w.cols)
	if len(cols) != numCols {
		return fmt.Errorf("gateway: COPY columnar batch column mismatch: got %d, want %d", len(cols), numCols)
	}
	totalArgs := rows * numCols
	if cap(s.copyBatchArgs) < totalArgs {
		s.copyBatchArgs = make([]any, totalArgs)
	}
	if cap(s.copyBatchSlots) < totalArgs {
		s.copyBatchSlots = make([]clusterCopyValueSlot, totalArgs)
	}
	args := s.copyBatchArgs[:totalArgs]
	slots := s.copyBatchSlots[:totalArgs]
	defer func() {
		clear(args)
		clear(slots)
	}()
	for i := range numCols {
		slab := &cols[i]
		hasNulls := slab.NullCount > 0
		switch slab.Kind {
		case pgwire.CopyStageInt64:
			ints := slab.Ints
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].i64 = ints[r]
					args[idx] = &slots[idx].i64
				}
			}
		case pgwire.CopyStageFloat64:
			floats := slab.Floats
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].f64 = floats[r]
					args[idx] = &slots[idx].f64
				}
			}
		case pgwire.CopyStageBool:
			bools := slab.Bools
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].boolean = bools[r]
					args[idx] = &slots[idx].boolean
				}
			}
		case pgwire.CopyStageBytes:
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].str = byteview.String(slab.BytesAt(r))
					args[idx] = &slots[idx].str
				}
			}
		default:
			return fmt.Errorf("gateway: unsupported COPY columnar slab kind %d", slab.Kind)
		}
	}

	if rows == 1 {
		if _, err := w.stmt1.Exec(ctx, args[:numCols]); err != nil {
			return &ClusterCopyDiagnosticError{Table: w.table, Line: firstLine, Err: err}
		}
		return nil
	}

	execStmt, err := s.acquireClusterCopyBatchStmt(ctx, w.schema, w.table, w.cols, rows)
	if err != nil {
		return err
	}

	saved := false
	if s.State() == driver.SessionInTransaction {
		if spErr := s.Savepoint(ctx, clusterCopyBatchSavepoint); spErr == nil {
			saved = true
		} else {
			if s.State() != driver.SessionInTransaction {
				return spErr
			}
			for r := range rows {
				if _, rowErr := w.stmt1.Exec(ctx, args[r*numCols:(r+1)*numCols]); rowErr != nil {
					return &ClusterCopyDiagnosticError{Table: w.table, Line: firstLine + int64(r), Err: rowErr}
				}
			}
			return nil
		}
	}

	_, execErr := execStmt.Exec(ctx, args)
	if execErr == nil {
		if saved {
			if relErr := s.ReleaseSavepoint(ctx, clusterCopyBatchSavepoint); relErr != nil {
				return relErr
			}
		}
		return nil
	}
	if !saved || ctx.Err() != nil {
		return execErr
	}
	if rbErr := s.RollbackTo(ctx, clusterCopyBatchSavepoint); rbErr != nil {
		return execErr
	}
	var diagErr error
	for r := range rows {
		if _, rowErr := w.stmt1.Exec(ctx, args[r*numCols:(r+1)*numCols]); rowErr != nil {
			diagErr = &ClusterCopyDiagnosticError{Table: w.table, Line: firstLine + int64(r), Err: rowErr}
			break
		}
	}
	_ = s.RollbackTo(ctx, clusterCopyBatchSavepoint)
	_ = s.ReleaseSavepoint(ctx, clusterCopyBatchSavepoint)
	if diagErr != nil {
		return diagErr
	}
	return execErr
}

func (w *clusterCopyColumnarWriter) Close() {}

func (s *postgresSession) acquireClusterCopyBatchStmt(
	ctx context.Context,
	schema, table string,
	cols []string,
	rows int,
) (pgwire.BackendStatement, error) {
	sqlText := buildClusterCopyInsertSQL(schema, table, cols, rows)
	epoch := s.CatalogEpoch()
	if s.copyBatchStmt != nil && s.copyBatchSQL == sqlText && s.copyBatchEpoch == epoch {
		return s.copyBatchStmt, nil
	}
	stmt, err := s.Prepare(ctx, sqlText)
	if err != nil {
		return nil, err
	}
	if s.copyBatchStmt != nil {
		_ = s.copyBatchStmt.Close()
	}
	s.copyBatchStmt = stmt
	s.copyBatchSQL = sqlText
	s.copyBatchEpoch = epoch
	return stmt, nil
}

func buildClusterCopyInsertSQL(schema, table string, cols []string, rows int) string {
	var sb strings.Builder
	sb.Grow(len(table) + len(cols)*16 + rows*(len(cols)*3+4) + 32)
	sb.WriteString("INSERT INTO ")
	if schema != "" {
		writeQuotedClusterIdent(&sb, schema)
		sb.WriteByte('.')
	}
	writeQuotedClusterIdent(&sb, table)
	sb.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			sb.WriteString(", ")
		}
		writeQuotedClusterIdent(&sb, c)
	}
	sb.WriteString(") VALUES ")
	for r := range rows {
		if r > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		for i := range cols {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('?')
		}
		sb.WriteByte(')')
	}
	return sb.String()
}

func writeQuotedClusterIdent(sb *strings.Builder, ident string) {
	sb.WriteByte('"')
	for i := range len(ident) {
		if ident[i] == '"' {
			sb.WriteByte('"')
		}
		sb.WriteByte(ident[i])
	}
	sb.WriteByte('"')
}
