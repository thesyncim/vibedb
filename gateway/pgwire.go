package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/pgwirecluster"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/nodemem"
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
	inlineStmt          postgresStatement
	inlineStmtUsed      bool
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
	colwireSource      pgwirecluster.ColwireSource
	cwptSource         pgwirecluster.CWPTSource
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
	// settings forwards current_setting() / set_config() inside arbitrary SQL
	// expressions to pgwire's per-session parameter registry.
	settings query.SessionSettingProvider
	// virtualStats materializes pg_stat_activity and pg_stat_statements rows
	// for arbitrary SQL queries prepared via PrepareVirtualStats.
	virtualStats func(canonical string, col *store.Table) error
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

func (s *postgresSession) Close() error {
	s.portals.Reset()
	s.Cancel()
	if s.memory.Active() && s.flag != nil {
		s.flag.BindShed(nil)
	}
	s.memory.Release()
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
	if s.inlineStmtUsed {
		_ = s.inlineStmt.Close()
	}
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
	s.settings = nil
	s.virtualStats = nil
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
		var statement *postgresStatement
		if !s.inlineStmtUsed {
			s.inlineStmtUsed = true
			statement = &s.inlineStmt
		} else {
			statement = new(postgresStatement)
			s.statements[statement] = struct{}{}
		}
		*statement = postgresStatement{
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
		// Find the first empty extra slot so we only shift populated entries.
		evict := len(s.readCacheExtra) - 1
		for i := range s.readCacheExtra {
			if s.readCacheExtra[i].compiled == nil {
				evict = i
				break
			}
		}
		if s.readCacheExtra[evict].compiled != nil {
			s.readCacheExtra[evict].compiled.Release()
		}
		if evict > 0 {
			copy(s.readCacheExtra[1:evict+1], s.readCacheExtra[:evict])
		}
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
	perm := s.attachMatViewTableInfos(snapshot, snapshot.replicatedTableInfos(profiles))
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

func (snapshot *Snapshot) replicatedTableInfos(profiles []ReplicatedTableProfile) []driver.TableInfo {
	profiles = snapshot.filterGlobalIndexShadowProfiles(profiles)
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
