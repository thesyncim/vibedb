package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// The bounded fan-out executor: it pins one catalog generation, routes, and
// dispatches the per-shard requests through a bounded worker pool under a global
// and per-shard deadline, enforcing an aggregate row and byte cap and cancelling
// outstanding shards on a hard failure or once the cap is hit. A stale routing
// version or ownership epoch reported by any shard triggers a bounded retry, but
// only after refreshing to a strictly newer catalog generation — one attempt
// never mixes generations. The partial-result policy is fail-closed: any shard
// failure fails the whole operation.

// ErrNoCatalog reports that no catalog generation has been published, so no
// operation can be routed.
var ErrNoCatalog = errors.New("gateway: no catalog generation is published")

// ErrWriteNotSupported reports a mutating statement submitted to the
// distributed read executor. Cross-shard writes require a separate protocol
// with durable command identity and completion semantics; Query refuses them
// before routing or network I/O so a fan-out can never partially commit.
var ErrWriteNotSupported = errors.New("gateway: distributed writes are not supported")

// WriteNotSupportedError identifies the statement kind refused by Query. It
// wraps ErrWriteNotSupported so callers can use errors.Is without parsing the
// diagnostic string.
type WriteNotSupportedError struct {
	Kind sqlast.Kind
}

func (e *WriteNotSupportedError) Error() string {
	return fmt.Sprintf("gateway: %s is not supported by the distributed read executor", e.Kind)
}

func (e *WriteNotSupportedError) Unwrap() error { return ErrWriteNotSupported }

// ErrStaleGeneration reports that a shard rejected the pinned generation and no
// strictly newer compatible generation was available to retry against, so the
// operation fails closed rather than routing against stale metadata.
var ErrStaleGeneration = errors.New("gateway: pinned catalog generation is stale and no newer generation is available")

// RefreshFunc obtains a catalog generation strictly newer than staleGen after a
// shard reports the pinned generation is stale. It must return a snapshot whose
// generation exceeds staleGen, or an error. The executor validates and
// publishes the result before leasing it, so refresh cannot bypass catalog
// lineage or generation-drain fences. A nil RefreshFunc re-reads the executor's
// catalog holder.
type RefreshFunc func(ctx context.Context, staleGen uint64) (*Snapshot, error)

// Options configure an [Executor]. The zero value is usable: the default
// operational profiles, a small retry budget, and the catalog holder as the
// refresh source.
type Options struct {
	// Profiles overrides the per-class operational profiles. A class absent from
	// the map keeps its DefaultProfiles entry.
	Profiles map[OperationClass]Profile
	// MaxRetries bounds stale-generation retries. Zero selects a conservative
	// default; a negative value disables retry.
	MaxRetries int
	// Refresh supplies a newer generation on a stale-generation retry. Nil
	// re-reads the catalog holder.
	Refresh RefreshFunc
	// InternalAuthority is the gateway service principal used only by the
	// autonomous transaction-recovery loop. It must be explicitly configured
	// by authenticated production startup; the zero value cannot forward.
	InternalAuthority serviceauthz.Authority
	// Pressure receives bounded, catalog-fenced routing samples for autonomous
	// hot-shard scheduling. It is advisory and never grants serving authority.
	Pressure PressureObserver
	// ResourceGuard optionally enforces hard process memory and disk free-space
	// watermarks before admitting reads or writes. Nil disables watermark checks.
	ResourceGuard ResourceAdmissionGuard
	// SlowQueryThreshold and SlowQueryObserver optionally emit a SlowQueryEvent
	// whenever a gateway read or write takes at least SlowQueryThreshold.
	// Disabled (zero overhead) when SlowQueryThreshold <= 0 or observer is nil.
	SlowQueryThreshold time.Duration
	SlowQueryObserver  SlowQueryObserver
	// Clock is an optional Hybrid Logical Clock used to mint shared ReadCut
	// timestamps across multi-group scatter-gather reads and to causally track
	// observed shard timestamps. Nil initializes a default clock with
	// hlc.DefaultMaxOffset.
	Clock *hlc.Clock
}

// ResourceAdmissionGuard enforces process-level memory and disk free-space
// watermarks before admitting gateway operations.
type ResourceAdmissionGuard interface {
	AdmitRead() error
	AdmitWrite() error
}

// defaultMaxRetries bounds stale-generation retries when Options leaves it zero.
const defaultMaxRetries = 2

// Executor routes and dispatches bounded distributed reads over a pinned catalog
// generation. It is safe for concurrent use.
type Executor struct {
	// wholeDocuments makes coordinator statements read whole documents. Tests
	// compare their results with those from columns.
	wholeDocuments bool

	client             ShardTransport
	catalog            *CatalogHolder
	profiles           map[OperationClass]Profile
	refresh            RefreshFunc
	maxRetry           int
	routers            *routerPool
	metrics            Metrics
	internalAuthority  serviceauthz.Authority
	pressure           PressureObserver
	resourceGuard      ResourceAdmissionGuard
	slowQueryThreshold time.Duration
	slowQueryObserver  SlowQueryObserver
	schemaRefusal      func()
	clock              atomic.Pointer[hlc.Clock]
	idGen              atomic.Pointer[sqldriver.ClusterIDGenerator]
	// planSnap serves lock-free concurrent reads from an immutable COW map
	// snapshot; planMu serializes cold publications and evictions only.
	planSnap  atomic.Pointer[executorPlanSnapshot]
	planMu    sync.Mutex
	planCache map[string]executorPlanEntry
	planOrder []string
	// legacyRecovery runs legacy-journal recovery passes in the
	// foreground: at start and from conflicts.
	legacyRecovery legacyRecoveryGate
}

// NewExecutor returns an executor that dispatches through client and pins
// generations from catalog. Both are required.
func NewExecutor(client ShardTransport, catalog *CatalogHolder, opts Options) *Executor {
	profiles := DefaultProfiles()
	for class, p := range opts.Profiles {
		profiles[class] = p
	}
	for class, p := range profiles {
		profiles[class] = p.withDefaults()
	}
	maxRetry := opts.MaxRetries
	if maxRetry == 0 {
		maxRetry = defaultMaxRetries
	}
	if maxRetry < 0 {
		maxRetry = 0
	}
	exec := &Executor{
		client:             client,
		catalog:            catalog,
		profiles:           profiles,
		refresh:            opts.Refresh,
		maxRetry:           maxRetry,
		routers:            newRouterPool(),
		internalAuthority:  opts.InternalAuthority,
		pressure:           opts.Pressure,
		resourceGuard:      opts.ResourceGuard,
		slowQueryThreshold: opts.SlowQueryThreshold,
		slowQueryObserver:  opts.SlowQueryObserver,
	}
	if opts.Clock != nil {
		exec.clock.Store(opts.Clock)
	} else {
		exec.clock.Store(hlc.NewClock(nil, hlc.DefaultMaxOffset))
	}
	return exec
}

// HLCClock returns the executor's lock-free Hybrid Logical Clock, initializing
// a default clock lazily if the executor was zero-constructed.
func (e *Executor) HLCClock() *hlc.Clock {
	return e.hlcClock()
}

func (e *Executor) hlcClock() *hlc.Clock {
	if c := e.clock.Load(); c != nil {
		return c
	}
	fresh := hlc.NewClock(nil, hlc.DefaultMaxOffset)
	if e.clock.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return e.clock.Load()
}

func clusterWorkerIDForAuthority(authority serviceauthz.Authority) int64 {
	var zero [16]byte
	if authority.Node == zero {
		return -1
	}
	sum := sha256.Sum256(authority.Node[:])
	return int64(binary.BigEndian.Uint16(sum[:2]) & 0x3ff)
}

func (e *Executor) clusterIDGen() *sqldriver.ClusterIDGenerator {
	if g := e.idGen.Load(); g != nil {
		return g
	}
	fresh := sqldriver.NewClusterIDGenerator(clusterWorkerIDForAuthority(e.internalAuthority))
	if e.idGen.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return e.idGen.Load()
}

func (e *Executor) observeShardTimestamp(ts hlc.Timestamp) {
	if ts.IsEmpty() {
		return
	}
	_, _ = e.hlcClock().Update(ts)
}

// Metrics returns a snapshot of the executor's route and fan-out counters.
func (e *Executor) Metrics() MetricsSnapshot { return e.metrics.Snapshot() }

// Query is one bounded distributed read. SQL and its typed parameters are the
// only semantic inputs; the pinned catalog and shared SQL routing compiler
// derive the distribution, shard constraints, merge order, and global limit.
type Query struct {
	SQL    string
	Params []shardservice.Param
	// ParamTypes is absent for schemaless SQL. A present vector carries the
	// gateway's analyzed SQL input domains through the shard protocol so an
	// independently prepared shard plan cannot resolve the same placeholders to a
	// different common type.
	ParamTypes []sqldriver.ParamType `json:",omitempty"`

	Class OperationClass

	// ReadCut optionally pins an explicit HLC read cut for session or
	// closed-timestamp follower reads. When zero, multi-group scatter-gather
	// reads mint a single shared ReadCut from the executor's HLC clock.
	ReadCut hlc.Timestamp `json:",omitzero"`

	// ReadCutPinned marks ReadCut as an exact historical snapshot cut (e.g.
	// from AS OF SYSTEM TIME or a coordinator-level ReadStale cut) that must
	// not be re-minted or advanced to now - Staleness during per-shard routing.
	ReadCutPinned bool `json:",omitempty"`

	// ReadAsOf marks an explicit AS OF SYSTEM TIME historical snapshot read
	// that must arm/use the replica's before-image window and fail closed
	// rather than falling back to latest applied state.
	ReadAsOf bool `json:",omitempty"`
}

// Result is a distributed read's merged outcome plus the routing metadata a
// caller reads for observability. Kind is ResponseRows for the read path;
// RowsAffected is meaningful only for a single-shard completion passthrough.
type Result struct {
	// Observations records independent RF3 group cuts, not a global MVCC timestamp.
	Observations []ReplicatedGroupReadObservation
	// ReadCut is the shared HLC read cut propagated to target shards (when set).
	ReadCut hlc.Timestamp
	// ObservedTimestamp is the highest HLC timestamp observed from target shards.
	ObservedTimestamp hlc.Timestamp
	Kind              shardservice.ResponseKind
	Columns           []shardservice.Column
	Rows              colwire.Rows
	// parts, when set, holds the rows instead of Rows, by shard (plan.apart).
	parts []colwire.Rows
	// stream, when set, carries the rows instead of Rows: a read the
	// caller asked to stream (withSQLStreamRequest). The caller closes it.
	stream        *cursorStream
	ReturningDocs [][]byte
	RowsAffected  int64
	// TransactionID is nonzero for an RF3 multi-group write. It lets the shipped
	// boundary report a typed durable identity rather than reducing recovery
	// state to an error string.
	TransactionID replication.ID128

	RouteKind     distribution.RouteKind
	Generation    uint64
	ShardsFanned  int
	Retries       int
	ScatterReason ScatterReason

	// PlanFingerprint and Planning expose deterministic physical-plan identity
	// and bounded search/space counters without retaining the memo or AST.
	PlanFingerprint string
	Planning        queryplanner.OptimizerStatistics
}

// Explanation is a no-dispatch distributed physical plan. It includes the
// selected topology shape, multidimensional cost, and bounded search/space
// counters. PhysicalPlan contains operator/private IDs, never SQL literals.
type Explanation struct {
	PhysicalPlan    string
	PlanFingerprint string
	Cost            queryplanner.Cost
	Planning        queryplanner.OptimizerStatistics
	RouteKind       distribution.RouteKind
	Generation      uint64
	Shards          int
	ScatterReason   ScatterReason
}

// preparedQueryExecution is the session-local physical planning cache behind
// the pgwire prepared-statement path. PreparedPlan and planner.Plan are
// immutable; the remaining fields certify the catalog generation, exact route
// targets, and effective optimizer memory cap for which the physical tree was
// selected.
type preparedQueryExecution struct {
	generation        uint64
	statsEpoch        uint64
	prepared          *PreparedPlan
	routeKind         distribution.RouteKind
	targets           []distribution.Target
	maxAggregateBytes uint64
	physical          *queryplanner.Plan
	planning          queryplanner.OptimizerStatistics
}

// Query routes and dispatches q, retrying against a refreshed generation when a
// shard reports the pinned generation is stale. It pins one generation per
// attempt and never mixes generations within an attempt.
func (e *Executor) Query(ctx context.Context, q Query) (*Result, error) {
	return e.queryWithProfile(ctx, q, e.profileFor(q.Class))
}

// queryForMutation is Query for a read a write issues on its own behalf: the
// matched rows of an UPDATE or DELETE, or the source of INSERT ... SELECT and
// CREATE TABLE AS. It carries mutationReadPolicy, so that read stays on the
// leader even when the class's standalone reads are configured for followers.
func (e *Executor) queryForMutation(ctx context.Context, q Query) (*Result, error) {
	profile := e.profileFor(q.Class)
	profile.ReadPolicy = profile.mutationReadPolicy()
	return e.queryWithProfile(ctx, q, profile)
}

func (e *Executor) queryWithProfile(ctx context.Context, q Query, profile Profile) (*Result, error) {
	return e.queryWithProfileValidation(ctx, q, profile, -1, nil)
}

// queryPreparedWithProfile is the pgwire read path. postgresStatement already
// performed the full typed semantic prepare and retains that compiled statement,
// so execution only needs to validate the bound transport values and arity.
// Keeping this entry point private prevents general Executor callers from
// bypassing validateTypedQuery.
func (e *Executor) queryPreparedWithProfile(
	ctx context.Context,
	q Query,
	profile Profile,
	preparedParams int,
	cache *preparedQueryExecution,
) (*Result, error) {
	return e.queryWithProfileValidation(ctx, q, profile, preparedParams, nil, cache)
}

func (e *Executor) queryPreparedWithProfileInto(
	ctx context.Context,
	q Query,
	profile Profile,
	preparedParams int,
	cache *preparedQueryExecution,
	directTarget *shardservice.DirectSQLTarget,
) (*Result, error) {
	return e.queryWithProfileValidation(ctx, q, profile, preparedParams, directTarget, cache)
}

func (e *Executor) queryWithProfileValidation(
	ctx context.Context,
	q Query,
	profile Profile,
	preparedParams int,
	directTarget *shardservice.DirectSQLTarget,
	preparedCache ...*preparedQueryExecution,
) (res *Result, err error) {
	// Only this statement's own routed read may stream. Nested reads (the
	// coordinator's inputs, subqueries) must return their rows.
	streamRequest, _ := ctx.Value(sqlStreamRequestKey{}).(*sqlStreamRequest)
	if streamRequest != nil {
		ctx = context.WithValue(ctx, sqlStreamRequestKey{}, noSQLStream{})
	}
	started := time.Now()
	defer func() {
		dur := time.Since(started)
		if err == nil {
			e.metrics.ObserveReadLatency(dur)
		}
		e.observeSlowQuery("read", q.SQL, dur, res, err)
	}()
	if ctx == nil {
		ctx = context.Background()
	}
	if e.resourceGuard != nil {
		if err := e.resourceGuard.AdmitRead(); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if preparedParams >= 0 {
		if err := validatePreparedQueryParameters(&q, preparedParams); err != nil {
			return nil, err
		}
	} else {
		if err := validateTypedQuery(ctx, &q); err != nil {
			return nil, err
		}
	}
	opctx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	var args []any
	var bindScratch *planBindScratch
	if sc, ok := statementContextOf(opctx); ok && sc.isExclusive() {
		ws := sc.ws
		args, ws.argsBuf, ws.numArgsBuf, ws.strArgsBuf, err = queryRuntimeArgsRefInto(
			q.Params, ws.argsBuf, ws.numArgsBuf, ws.strArgsBuf,
		)
		bindScratch = &ws.bindScratch
	} else {
		var argsBuf [8]any
		var numBuf [8]query.Number
		var strBuf [8]string
		args, _, _, _, err = queryRuntimeArgsRefInto(q.Params, argsBuf[:0], numBuf[:0], strBuf[:0])
		pooledScratch := planBindScratchPool.Get().(*planBindScratch)
		defer planBindScratchPool.Put(pooledScratch)
		bindScratch = pooledScratch
	}
	if err != nil {
		return nil, err
	}
	var leases catalogLeaseSet
	defer leases.release()

	var staleGen uint64
	refreshedMiss := false
	for attempt := 0; ; {
		if err := opctx.Err(); err != nil {
			return nil, err
		}
		snap, lease, err := e.pin(opctx, attempt, staleGen)
		if err != nil {
			return nil, err
		}
		leases.add(lease)
		attemptContext := opctx
		var nativeAttempt *replicatedSQLAttempt
		if _, native := e.client.(*ReplicatedSQLTransport); native {
			if sc, ok := statementContextOf(opctx); ok {
				nativeAttempt = sc.setAttempt(snap, preparedParams >= 0)
			} else {
				nativeAttempt = &replicatedSQLAttempt{snapshot: snap, skipObservations: preparedParams >= 0}
				attemptContext = context.WithValue(opctx, replicatedSQLSnapshotKey{}, nativeAttempt)
			}
		}
		var cache *preparedQueryExecution
		shared := false
		if len(preparedCache) != 0 {
			cache = preparedCache[0]
		} else if len(q.SQL) <= maxCachedSQLBytes {
			// The plain path carries no session cache. Plan against a
			// per-call working copy backed by the shared physical-plan
			// cache instead of re-optimizing every identical query.
			shared = true
			cache = &preparedQueryExecution{}
		}
		prepared := (*PreparedPlan)(nil)
		if cache != nil && cache.generation == snap.Generation() && cache.statsEpoch == snap.StatsEpoch() {
			prepared = cache.prepared
		}
		if prepared == nil {
			prepared, err = snap.Prepare(opctx, q.SQL)
			if err != nil {
				if errors.Is(err, ErrTableNotPlaced) && !refreshedMiss {
					refreshedMiss = true
					leases.releaseLast()
					if refreshErr := e.refreshAfterCatalogMiss(opctx, snap.Generation()); refreshErr != nil {
						return nil, preserveCatalogMiss(err, refreshErr)
					}
					staleGen = 0
					continue
				}
				return nil, err
			}
			if cache != nil {
				*cache = preparedQueryExecution{
					generation: snap.Generation(), statsEpoch: snap.StatsEpoch(), prepared: prepared,
				}
			}
		}
		if prepared.statement.Kind != sqlast.KindSelect {
			// Query is the read path: it fans out and merges, so it must never
			// partially commit a mutation. Writes dispatch through Exec instead.
			return nil, &WriteNotSupportedError{Kind: prepared.statement.Kind}
		}
		if asOf := prepared.statement.Select.AsOfSystemTimeClause(); asOf != nil {
			if err := applyAsOfSystemTime(asOf, e.hlcClock(), &q, &profile); err != nil {
				return nil, err
			}
		}
		if prepared.statement.Explain {
			res, explainErr := e.executeExplain(attemptContext, snap, q, prepared, profile, args)
			if explainErr == nil {
				res.Retries = attempt
				if nativeAttempt != nil {
					res.Observations = nativeAttempt.resultObservations()
				}
				return res, nil
			}
			if isStaleErr(explainErr) && attempt < e.maxRetry {
				staleGen = snap.Generation()
				attempt++
				e.metrics.observeRetry()
				continue
			}
			return nil, explainErr
		}
		if prepared.manifest == nil {
			res, coordinatorErr := e.queryCoordinator(attemptContext, snap, q, prepared, profile, args)
			if coordinatorErr == nil {
				res.Retries = attempt
				if nativeAttempt != nil {
					res.Observations = nativeAttempt.resultObservations()
				}
				return res, nil
			}
			if isStaleErr(coordinatorErr) && attempt < e.maxRetry {
				staleGen = snap.Generation()
				attempt++
				e.metrics.observeRetry()
				continue
			}
			return nil, coordinatorErr
		}
		var boundPlan BoundPlan
		if err := prepared.bindIntoWithScratch(args, &boundPlan, bindScratch); err != nil {
			return nil, err
		}
		bound := &boundPlan
		if shared {
			// Preload the working copy with the shared physical plan for
			// this generation. routeContextCached still re-routes every
			// query from its own bound parameters and revalidates the
			// cached route shape before reuse.
			if entry, ok := e.cachedPhysical(q.SQL, snap.Generation()); ok {
				cache.generation = snap.Generation()
				cache.statsEpoch = entry.statsEpoch
				cache.routeKind = entry.routeKind
				cache.targets = entry.targets
				cache.maxAggregateBytes = entry.maxAggregateBytes
				cache.physical = entry.physical
				cache.planning = entry.planning
			}
		}
		if useGlobalIndexRead(bound) {
			giBound := bound
			if bound.requiresShardSQLRewrite() {
				copyBound := *bound
				copyBound.multiReason = firstPlanReason(
					copyBound.multiReason,
					"global-index multi-shard rewrite requires coordinator fallback",
				)
				if copyBound.avg != nil {
					copyBound.aggregates = copyBound.avg.outputKinds
					copyBound.aggHeaders = copyBound.avg.outputHeaders
				}
				giBound = &copyBound
			}
			execution, indexErr := e.queryGlobalIndex(attemptContext, &q, giBound, profile)
			if indexErr == nil {
				kind := execution.routeKind
				if execution.shardsFanned > 1 && kind != distribution.RouteScatter {
					kind = distribution.RouteTargeted
				}
				route := distribution.Route{
					Kind: kind, Distribution: bound.distribution,
					RoutingVersion: bound.manifest.Version(), Targets: execution.baseTargets,
				}
				physical, planning, planErr := optimizeGlobalIndexPlan(
					opctx, snap, giBound, route, profile, execution.candidateRows,
				)
				if planErr != nil {
					return nil, planErr
				}
				scatter := ScatterNone
				if kind == distribution.RouteScatter {
					scatter = ScatterAllShards
				}
				e.metrics.observeRoute(kind, execution.shardsFanned, scatter)
				res := execution.result
				res.RouteKind = kind
				res.Generation = snap.Generation()
				res.ShardsFanned = execution.shardsFanned
				res.Retries = attempt
				res.ScatterReason = scatter
				res.PlanFingerprint = physical.Fingerprint()
				res.Planning = planning
				if nativeAttempt != nil {
					res.Observations = nativeAttempt.resultObservations()
				}
				return res, nil
			}
			if bound.requiresShardSQLRewrite() && errors.Is(indexErr, ErrDistributedPlanUnsupported) {
				res, coordinatorErr := e.queryCoordinator(attemptContext, snap, q, prepared, profile, args)
				if coordinatorErr == nil {
					res.Retries = attempt
					if nativeAttempt != nil {
						res.Observations = nativeAttempt.resultObservations()
					}
					return res, nil
				}
				if isStaleErr(coordinatorErr) && attempt < e.maxRetry {
					staleGen = snap.Generation()
					attempt++
					e.metrics.observeRetry()
					continue
				}
				return nil, coordinatorErr
			}
			if isStaleErr(indexErr) && attempt < e.maxRetry {
				staleGen = snap.Generation()
				e.metrics.observeRetry()
				attempt++
				continue
			}
			return nil, indexErr
		}
		pl, err := e.routeContextCached(opctx, snap, &q, bound, profile, cache)
		if errors.Is(err, ErrDistributedPlanUnsupported) {
			res, coordinatorErr := e.queryCoordinator(attemptContext, snap, q, prepared, profile, args)
			if coordinatorErr == nil {
				res.Retries = attempt
				if nativeAttempt != nil {
					res.Observations = nativeAttempt.resultObservations()
				}
				return res, nil
			}
			if isStaleErr(coordinatorErr) && attempt < e.maxRetry {
				staleGen = snap.Generation()
				attempt++
				e.metrics.observeRetry()
				continue
			}
			return nil, coordinatorErr
		}
		if err != nil {
			return nil, err
		}
		if shared {
			e.publishPhysical(q.SQL, snap.Generation(), bound, cache)
		}
		if bound.limitOffset == nil && pl.offset > 0 {
			applyDistributedTopKPushdown(prepared.statement.Select, &q, pl, profile)
		}
		// The routed shells were borrowed for this dispatch alone; the
		// dispatch below joins every fan-out worker before returning, so
		// they are dead on every exit after this point.
		e.observePressureCalls(pl.calls)
		e.metrics.observeRoute(pl.kind, len(pl.calls), pl.scatter)

		if nativeAttempt != nil && len(pl.calls) == 1 {
			nativeAttempt.directTarget = directTarget
		}
		dispatchContext := attemptContext
		if streamRequest != nil {
			dispatchContext = context.WithValue(attemptContext, sqlStreamRequestKey{}, streamRequest)
		}
		res, err := e.dispatch(dispatchContext, pl, profile)
		if err == nil {
			if nativeAttempt != nil {
				res.Observations = nativeAttempt.resultObservations()
			}
			res.RouteKind = pl.kind
			res.Generation = pl.generation
			res.ShardsFanned = len(pl.calls)
			res.Retries = attempt
			res.ScatterReason = pl.scatter
			res.PlanFingerprint = pl.physical.Fingerprint()
			res.Planning = pl.planning
			releasePlan(pl)
			return res, nil
		}
		releasePlan(pl)
		if (isStaleErr(err) || errors.Is(err, ErrStaleGeneration) || errors.Is(err, raftservice.ErrServingFence)) && attempt < e.maxRetry {
			staleGen = snap.Generation()
			if errors.Is(err, raftservice.ErrServingFence) {
				e.metrics.observeFenceRetry()
			} else {
				e.metrics.observeRetry()
			}
			attempt++
			continue
		}
		// A lost shard cursor fails only this attempt: Query returns its
		// result whole, so no row has left the gateway yet.
		if errors.Is(err, ErrSQLCursorLost) && attempt < e.maxRetry {
			e.metrics.observeCursorRetry()
			attempt++
			continue
		}
		return nil, err
	}
}

// Exec is one bounded distributed write: a mutating statement that the pinned
// generation proves resident on exactly one shard. It reuses the read path's
// pin-prepare-bind-route-dispatch machinery, except the single dispatch target
// carries ExecutionReadWrite instead of the read-only fence, and a scatter, a
// cross-shard INSERT batch, or a replacement that moves a row's shard key is
// refused before any network I/O so a write never partially commits. An empty
// route is a successful local no-op: no shard is contacted. Atomic
// multi-statement and cross-shard writes dispatch through ExecBatch.
func (e *Executor) Exec(ctx context.Context, q Query) (res *Result, err error) {
	started := time.Now()
	defer func() {
		dur := time.Since(started)
		if err == nil {
			e.metrics.ObserveWriteLatency(dur)
		}
		e.observeSlowQuery("write", q.SQL, dur, res, err)
	}()
	if ctx == nil {
		ctx = context.Background()
	}
	if e.resourceGuard != nil {
		if err := e.resourceGuard.AdmitWrite(); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateTypedQuery(ctx, &q); err != nil {
		return nil, err
	}
	profile := e.profileFor(q.Class)
	opctx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	var args []any
	var bindScratch *planBindScratch
	if sc, ok := statementContextOf(opctx); ok && sc.isExclusive() {
		ws := sc.ws
		args, ws.argsBuf, ws.numArgsBuf, ws.strArgsBuf, err = queryRuntimeArgsRefInto(
			q.Params, ws.argsBuf, ws.numArgsBuf, ws.strArgsBuf,
		)
		bindScratch = &ws.bindScratch
	} else {
		var argsBuf [8]any
		var numBuf [8]query.Number
		var strBuf [8]string
		args, _, _, _, err = queryRuntimeArgsRefInto(q.Params, argsBuf[:0], numBuf[:0], strBuf[:0])
		pooledScratch := planBindScratchPool.Get().(*planBindScratch)
		defer planBindScratchPool.Put(pooledScratch)
		bindScratch = pooledScratch
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if bindScratch.indexedWrite != nil {
			bindScratch.indexedWrite.resetWrite()
		}
	}()
	var leases catalogLeaseSet
	defer leases.release()

	var staleGen uint64
	refreshedMiss := false
	for attempt := 0; ; {
		if err := opctx.Err(); err != nil {
			return nil, err
		}
		snap, lease, err := e.pin(opctx, attempt, staleGen)
		if err != nil {
			return nil, err
		}
		leases.add(lease)
		prepared, err := snap.Prepare(opctx, q.SQL)
		if err != nil {
			if errors.Is(err, ErrTableNotPlaced) && !refreshedMiss {
				refreshedMiss = true
				leases.releaseLast()
				if refreshErr := e.refreshAfterCatalogMiss(opctx, snap.Generation()); refreshErr != nil {
					return nil, preserveCatalogMiss(err, refreshErr)
				}
				staleGen = 0
				continue
			}
			return nil, err
		}
		if prepared.statement.Kind == sqlast.KindSelect {
			// Exec is the write path: a SELECT has no affected rows to report and
			// must not be routed as a mutation.
			return nil, ErrExecRequiresMutation
		}
		var bound *BoundWritePlan
		if prepared.statement.Kind == sqlast.KindInsert && len(prepared.writeGlobalIndexes) != 0 && !prepared.writeInsertConflict {
			if bindScratch.indexedWrite == nil {
				bindScratch.indexedWrite = new(BoundWritePlan)
			}
			bound = bindScratch.indexedWrite
			if err := prepared.BindWriteInto(args, bound); err != nil {
				return nil, err
			}
		} else {
			bound = new(BoundWritePlan)
			if err := prepared.bindWriteIntoWithScratch(args, bound, &bindScratch.constraints); err != nil {
				return nil, err
			}
		}
		call, kind, scatter, err := e.routeWrite(snap, &q, bound, profile)
		if err != nil {
			return nil, err
		}
		if err := rejectReplicatedGlobalIndexSQLTargets(snap, bound); err != nil {
			return nil, err
		}
		if call != nil && len(prepared.writeGlobalIndexes) != 0 &&
			(bound.kind == sqlast.KindUpdate || bound.kind == sqlast.KindDelete || prepared.writeInsertConflict) {
			err = e.captureIndexedMutation(opctx, prepared, bound, *call, profile)
			if err != nil {
				if isStaleErr(err) && attempt < e.maxRetry {
					staleGen = snap.Generation()
					e.metrics.observeRetry()
					attempt++
					continue
				}
				return nil, err
			}
			if err := rejectReplicatedGlobalIndexSQLTargets(snap, bound); err != nil {
				return nil, err
			}
		}

		var res *Result
		if call != nil {
			e.observePressureCall(*call)
		}
		if call != nil && bound.requiresIndexTransaction() {
			targets, targetErr := appendBoundWriteTargets(
				nil, *call, &q, bound, profile,
			)
			if targetErr != nil {
				return nil, targetErr
			}
			sortTransactionTargets(targets)
			res, err = e.executeTransaction(opctx, snap, targets, profile)
		} else if call != nil {
			e.metrics.observeRoute(kind, 1, scatter)
			res, err = e.single(opctx, *call, profile)
		} else {
			e.metrics.observeRoute(kind, 0, scatter)
			res = &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 0}
		}
		if err == nil {
			if !bound.requiresIndexTransaction() {
				res.RouteKind = kind
			}
			res.Generation = snap.Generation()
			if call != nil && !bound.requiresIndexTransaction() {
				res.ShardsFanned = 1
			}
			res.Retries = attempt
			res.ScatterReason = scatter
			return res, nil
		}
		if isStaleErr(err) && attempt < e.maxRetry {
			staleGen = snap.Generation()
			e.metrics.observeRetry()
			attempt++
			continue
		}
		return nil, err
	}
}

// routeWrite resolves one bound write plan against the pinned generation and
// returns its single dispatch target. An INSERT maps every VALUES row to its
// point target and is admitted only when all rows share one target; an UPDATE
// or DELETE routes its predicate targeted-only and is admitted only on a single
// or empty route, and a whole-document UPDATE is refused when its replacement
// would move the row to another shard. A nil call with a nil error is an empty
// route: a successful no-op that contacts no shard. Every refusal here happens
// before any network I/O.
func (e *Executor) routeWrite(snap *Snapshot, q *Query, bound *BoundWritePlan, p Profile) (*shardCall, distribution.RouteKind, ScatterReason, error) {
	if bound == nil || bound.generation != snap.Generation() || bound.manifest == nil {
		return nil, 0, ScatterNone, &CatalogError{Reason: "distributed write plan does not belong to the pinned catalog generation"}
	}
	mapper := distribution.NewNativeMapperWithBucketBits(bound.spec.Arity, bound.spec.EffectiveBucketBits())
	var (
		targets []distribution.Target
		route   distribution.Route
		err     error
	)
	if bound.kind == sqlast.KindInsert {
		targets, err = e.insertTargets(bound, mapper)
	} else {
		r, ok := e.targetedWriteRoute(bound, mapper)
		if !ok {
			return nil, 0, ScatterNone, &PlanError{
				Table: bound.table, Reason: "write predicate does not resolve to a single shard",
				cause: ErrWriteScatter,
			}
		}
		route = r
		targets = route.Targets
	}
	if err != nil {
		return nil, 0, ScatterNone, err
	}

	var kind distribution.RouteKind
	switch len(targets) {
	case 0:
		// An empty route is a successful local no-op: the statement matches no
		// rows on any shard, so nothing is dispatched and the affected count is
		// zero. A write never partially commits by contacting nothing.
		kind = distribution.RouteEmpty
		return nil, kind, ScatterNone, nil
	case 1:
		kind = distribution.RouteSingle
	default:
		// More than one target is a cross-shard write. An INSERT with rows that
		// route to different shards is the expected case; any other shape
		// reaching this point is a planner bug, so fail closed to the same
		// refusal rather than dispatching a partial batch.
		return nil, 0, ScatterNone, &PlanError{
			Table: bound.table, Reason: "write routes to more than one shard",
			cause: ErrWriteCrossShard,
		}
	}

	if bound.kind == sqlast.KindUpdate && len(bound.updateDoc) > 0 {
		if err := e.writeDocShardKeyMatchesTarget(bound, mapper, targets[0]); err != nil {
			return nil, kind, ScatterNone, err
		}
	}
	if _, replicated := snap.replicatedShardAt(bound.distribution, targets[0].Shard); replicated {
		return nil, kind, ScatterNone, ErrReplicatedSQLWriteUnavailable
	}

	addr, err := snap.Address(targets[0].Endpoint)
	if err != nil {
		return nil, kind, ScatterNone, err
	}
	bucketBits, accessScopes := writeAccessScopes(bound, targets[0])
	call := &shardCall{
		target: targets[0], pressureSource: pressureSourceForTarget(
			bound.manifest, bound.spec.EffectiveBucketBits(), targets[0],
		),
		address: addr,
		req: &shardservice.ShardRequest{
			SQL:                  q.SQL,
			Params:               q.Params,
			ParamTypes:           q.ParamTypes,
			Distribution:         bound.distribution,
			Shard:                targets[0].Shard,
			AllocationGeneration: targets[0].AllocationGeneration,
			RoutingVersion:       bound.manifest.Version(),
			OwnershipEpoch:       targets[0].OwnershipEpoch,
			ReadPolicy:           p.mutationReadPolicy(),
			ExecutionMode:        shardservice.ExecutionReadWrite,
			Deadline:             p.PerShardDeadline,
			MaxRows:              p.PerShardRows,
			MaxResultBytes:       p.PerShardBytes,
			BucketBits:           bucketBits,
			AccessScopes:         accessScopes,
		},
	}
	return call, kind, ScatterNone, nil
}

// insertTargets maps every VALUES row of a bound INSERT to its point target and
// returns the single target when all rows agree, else ErrWriteCrossShard. The
// mapper is a per-call scratch: it is not shared across goroutines, so it is
// built fresh here rather than borrowed from the executor's router pool.
func (e *Executor) insertTargets(bound *BoundWritePlan, mapper *distribution.NativeMapper) ([]distribution.Target, error) {
	if len(bound.rowKeys) == 0 {
		return nil, nil
	}
	target := distribution.Target{}
	set := false
	for i, key := range bound.rowKeys {
		point, err := mapper.PointFor(key)
		if err != nil {
			return nil, &PlanError{
				Table: bound.table, Reason: "insert row " + strconv.Itoa(i) + ": " + err.Error(),
				cause: ErrWriteCrossShard,
			}
		}
		t, ok := bound.manifest.ResolvePointTarget(point)
		if !ok {
			return nil, &PlanError{
				Table: bound.table, Reason: "insert row " + strconv.Itoa(i) + " maps outside the active manifest",
				cause: ErrWriteCrossShard,
			}
		}
		if !set {
			target = t
			set = true
			continue
		}
		if t.Shard != target.Shard || t.AllocationGeneration != target.AllocationGeneration ||
			t.Endpoint != target.Endpoint || t.OwnershipEpoch != target.OwnershipEpoch ||
			t.Role != target.Role {
			return nil, &PlanError{
				Table: bound.table, Reason: "insert row " + strconv.Itoa(i) + " routes to a different shard than row 0",
				cause: ErrWriteCrossShard,
			}
		}
	}
	return []distribution.Target{target}, nil
}

// targetedWriteRoute routes an UPDATE or DELETE predicate targeted-only against
// the pinned manifest and reports whether it resolved to a single or empty
// route. A scatter, unknown, or multi-shard route reports ok=false so the caller
// refuses it before any dispatch.
func (e *Executor) targetedWriteRoute(bound *BoundWritePlan, mapper *distribution.NativeMapper) (distribution.Route, bool) {
	r := e.routers.get()
	route, err := r.Route(bound.constraints, mapper, bound.manifest,
		distribution.NewRoutePolicy(distribution.AdmissionTargetedOnly, distribution.RouteLimits{}))
	e.routers.put(r)
	if err != nil {
		return distribution.Route{}, false
	}
	switch route.Kind {
	case distribution.RouteSingle, distribution.RouteEmpty:
		return route, true
	default:
		return distribution.Route{}, false
	}
}

// writeDocShardKeyMatchesTarget proves a whole-document UPDATE's replacement
// routes to the same target the predicate selected, so the replacement cannot
// move a row to another shard. It re-reads the replacement's shard key with the
// plan's compiled pointers and resolves it to its point target.
func (e *Executor) writeDocShardKeyMatchesTarget(bound *BoundWritePlan, mapper *distribution.NativeMapper, target distribution.Target) error {
	key, err := writeDocShardKey(bound.updateDoc, bound.keyPointers)
	if err != nil {
		return &PlanError{
			Table: bound.table, Reason: "update replacement document: " + err.Error(),
			cause: ErrWriteShardKeyMove,
		}
	}
	point, err := mapper.PointFor(key)
	if err != nil {
		return &PlanError{
			Table: bound.table, Reason: "update replacement document: " + err.Error(),
			cause: ErrWriteShardKeyMove,
		}
	}
	routed, ok := bound.manifest.ResolvePointTarget(point)
	if !ok {
		return &PlanError{
			Table: bound.table, Reason: "update replacement document maps outside the active manifest",
			cause: ErrWriteShardKeyMove,
		}
	}
	if routed.Shard != target.Shard || routed.AllocationGeneration != target.AllocationGeneration ||
		routed.Endpoint != target.Endpoint || routed.OwnershipEpoch != target.OwnershipEpoch ||
		routed.Role != target.Role {
		return &PlanError{
			Table: bound.table, Reason: "update replacement document routes to a different shard",
			cause: ErrWriteShardKeyMove,
		}
	}
	return nil
}

// Explain plans q against the currently pinned generation without opening a
// shard connection. It applies the same parameter binding, route admission,
// statistics, rules, objective, and memory limits as Query.
func (e *Executor) Explain(ctx context.Context, q Query) (*Explanation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if e.resourceGuard != nil {
		if err := e.resourceGuard.AdmitRead(); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateTypedQuery(ctx, &q); err != nil {
		return nil, err
	}
	var argsBuf [8]any
	args, err := queryRuntimeArgsInto(q.Params, argsBuf[:0])
	if err != nil {
		return nil, err
	}
	var snap *Snapshot
	var lease catalogLease
	var prepared *PreparedPlan
	refreshedMiss := false
	for {
		snap, lease, err = e.pin(ctx, 0, 0)
		if err != nil {
			return nil, err
		}
		prepared, err = snap.Prepare(ctx, q.SQL)
		if err == nil {
			break
		}
		if !errors.Is(err, ErrTableNotPlaced) || refreshedMiss {
			lease.release()
			return nil, err
		}
		refreshedMiss = true
		staleGeneration := lease.generation
		lease.release()
		refreshCtx, cancel := tightenTimeout(ctx, e.profileFor(q.Class).GlobalDeadline)
		refreshErr := e.refreshAfterCatalogMiss(refreshCtx, staleGeneration)
		cancel()
		if refreshErr != nil {
			return nil, preserveCatalogMiss(err, refreshErr)
		}
	}
	defer lease.release()
	if prepared.statement.Kind != sqlast.KindSelect {
		// Explain is a read-path diagnostic: it plans a distributed SELECT and
		// never dispatches a mutation, so it refuses non-SELECT statements.
		return nil, &WriteNotSupportedError{Kind: prepared.statement.Kind}
	}
	profile := e.profileFor(q.Class)
	return e.explainPrepared(ctx, snap, q, prepared, profile, args)
}

func (e *Executor) explainPrepared(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*Explanation, error) {
	if prepared.manifest == nil {
		return e.explainCoordinator(ctx, snap, q, prepared, profile, args)
	}
	bindScratch := planBindScratchPool.Get().(*planBindScratch)
	defer planBindScratchPool.Put(bindScratch)
	var boundPlan BoundPlan
	if err := prepared.bindIntoWithScratch(args, &boundPlan, bindScratch); err != nil {
		return nil, err
	}
	bound := &boundPlan
	if useGlobalIndexRead(bound) {
		giBound := bound
		if bound.requiresShardSQLRewrite() {
			copyBound := *bound
			if copyBound.avg != nil {
				copyBound.aggregates = copyBound.avg.outputKinds
				copyBound.aggHeaders = copyBound.avg.outputHeaders
			}
			giBound = &copyBound
		}
		if giBound.alwaysReason != "" || (giBound.globalEmpty && giBound.emptyReason != "") {
			reason := giBound.alwaysReason
			if reason == "" {
				reason = giBound.emptyReason
			}
			return nil, &PlanError{
				Table: giBound.table, Reason: reason,
				cause: ErrDistributedPlanUnsupported,
			}
		}
		route, shards, indexKeys, routeErr := globalIndexExplainRoute(giBound, profile)
		if routeErr != nil {
			return nil, routeErr
		}
		baseKind, admissionErr := admitGlobalIndexTargets(
			len(route.Targets), giBound.manifest.ShardCount(), profile,
		)
		if admissionErr != nil {
			return nil, admissionErr
		}
		route.Kind = baseKind
		candidateRows := -1
		if giBound.globalEmpty {
			candidateRows = 0
		} else if giBound.globalIndex != nil &&
			giBound.globalIndex.program.metadata.Flags&IndexUnique != 0 {
			candidateRows = indexKeys
		}
		physical, planning, planErr := optimizeGlobalIndexPlan(
			ctx, snap, giBound, route, profile, candidateRows,
		)
		if planErr != nil {
			return nil, planErr
		}
		kind := baseKind
		if shards > 1 && baseKind != distribution.RouteScatter {
			kind = distribution.RouteTargeted
		}
		scatter := ScatterNone
		if kind == distribution.RouteScatter {
			scatter = ScatterAllShards
		}
		return &Explanation{
			PhysicalPlan: physical.String(), PlanFingerprint: physical.Fingerprint(),
			Cost: physical.Cost, Planning: planning,
			RouteKind: kind, Generation: snap.Generation(),
			Shards: shards, ScatterReason: scatter,
		}, nil
	}
	physical, err := e.routeContext(ctx, snap, &q, bound, profile)
	if errors.Is(err, ErrDistributedPlanUnsupported) {
		return e.explainCoordinator(ctx, snap, q, prepared, profile, args)
	}
	if err != nil {
		return nil, err
	}
	return &Explanation{
		PhysicalPlan: physical.physical.String(), PlanFingerprint: physical.physical.Fingerprint(),
		Cost: physical.physical.Cost, Planning: physical.planning,
		RouteKind: physical.kind, Generation: physical.generation,
		Shards: len(physical.calls), ScatterReason: physical.scatter,
	}, nil
}

type explainAnalyzeStats struct {
	Elapsed      time.Duration
	Rows         int
	ShardsFanned int
}

func (e *Executor) executeExplain(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*Result, error) {
	exp, err := e.explainPrepared(ctx, snap, q, prepared, profile, args)
	if err != nil {
		return nil, err
	}
	var analyzed *explainAnalyzeStats
	if prepared.statement.Analyze {
		inner := q
		inner.SQL = stripLeadingExplain(q.SQL)
		started := time.Now()
		res, runErr := e.queryWithProfileValidation(ctx, inner, profile, -1, nil)
		if runErr != nil {
			return nil, runErr
		}
		analyzed = &explainAnalyzeStats{
			Elapsed:      time.Since(started),
			Rows:         res.Rows.Len(),
			ShardsFanned: res.ShardsFanned,
		}
	}
	return formatExplainResult(snap, exp, analyzed), nil
}

func formatExplainResult(snap *Snapshot, exp *Explanation, analyzed *explainAnalyzeStats) *Result {
	var b strings.Builder
	if exp.PhysicalPlan != "" {
		b.WriteString(exp.PhysicalPlan)
	} else {
		fmt.Fprintf(&b, "DistributedPlan(route=%s, shards=%d)", exp.RouteKind, exp.Shards)
	}
	fmt.Fprintf(&b, "\nRoute: %s, Shards: %d", exp.RouteKind, exp.Shards)
	if exp.ScatterReason != ScatterNone {
		fmt.Fprintf(&b, ", Scatter: %s", exp.ScatterReason)
	}
	if exp.PlanFingerprint != "" {
		fmt.Fprintf(&b, "\nFingerprint: %s", exp.PlanFingerprint)
	}
	if analyzed != nil {
		fmt.Fprintf(&b, "\nActual Rows: %d, Shards Fanned: %d, Execution Time: %.3f ms",
			analyzed.Rows, analyzed.ShardsFanned, float64(analyzed.Elapsed.Nanoseconds())/1e6)
	}
	lines := strings.Split(b.String(), "\n")
	rows := colwire.NewRows(1, len(lines))
	for _, line := range lines {
		_, cell, err := query.AppendTextCell(nil, line)
		if err != nil {
			cell = query.NullCell()
		}
		rows.AppendRow(cell)
	}
	return &Result{
		Kind:            shardservice.ResponseRows,
		Columns:         []shardservice.Column{{Name: "QUERY PLAN", TypeOID: 25}},
		Rows:            rows,
		Generation:      snap.Generation(),
		RouteKind:       exp.RouteKind,
		ShardsFanned:    exp.Shards,
		ScatterReason:   exp.ScatterReason,
		PlanFingerprint: exp.PlanFingerprint,
		Planning:        exp.Planning,
	}
}

func stripLeadingExplain(text string) string {
	rest := strings.TrimSpace(text)
	if len(rest) >= 7 && strings.EqualFold(rest[:7], "EXPLAIN") {
		rest = strings.TrimSpace(rest[7:])
		if len(rest) >= 7 && strings.EqualFold(rest[:7], "ANALYZE") {
			rest = strings.TrimSpace(rest[7:])
		}
	}
	return rest
}

func queryRuntimeArgs(params []shardservice.Param) ([]any, error) {
	return queryRuntimeArgsInto(params, nil)
}

func queryRuntimeArgsInto(params []shardservice.Param, dst []any) ([]any, error) {
	if len(params) == 0 {
		return nil, nil
	}
	var args []any
	if cap(dst) >= len(params) {
		args = dst[:len(params)]
	} else {
		args = make([]any, len(params))
	}
	for i := range params {
		if !params[i].Valid() {
			return nil, fmt.Errorf("%w: parameter %d has invalid kind %d",
				ErrPlanParameters, i+1, params[i].Kind)
		}
		args[i] = params[i].RuntimeValue()
	}
	return args, nil
}

func queryRuntimeArgsRefInto(
	params []shardservice.Param,
	dst []any,
	nums []query.Number,
	strs []string,
) ([]any, []any, []query.Number, []string, error) {
	if len(params) == 0 {
		return nil, dst, nums, strs, nil
	}
	n := len(params)
	if cap(dst) < n {
		dst = make([]any, n)
	} else {
		dst = dst[:n]
	}
	if cap(nums) < n {
		nums = make([]query.Number, n)
	} else {
		nums = nums[:n]
	}
	if cap(strs) < n {
		strs = make([]string, n)
	} else {
		strs = strs[:n]
	}
	for i := range params {
		if !params[i].Valid() {
			return nil, dst, nums, strs, fmt.Errorf("%w: parameter %d has invalid kind %d",
				ErrPlanParameters, i+1, params[i].Kind)
		}
		dst[i] = params[i].RuntimeRef(&nums[i], &strs[i])
	}
	return dst, dst, nums, strs, nil
}

// profileFor returns the operational profile for class, falling back to the
// interactive profile for an unknown class.
func (e *Executor) profileFor(class OperationClass) Profile {
	if p, ok := e.profiles[class]; ok {
		return p
	}
	return e.profiles[ClassInteractive]
}

// pin returns the generation the attempt routes against: the current generation
// on the first attempt, or a strictly newer generation obtained by refresh on a
// retry. A refresh that cannot produce a newer generation fails closed.
func (e *Executor) pin(ctx context.Context, attempt int, staleGen uint64) (*Snapshot, catalogLease, error) {
	if e == nil || e.catalog == nil {
		return nil, catalogLease{}, ErrNoCatalog
	}
	if e.refresh != nil && attempt > 0 && staleGen > 0 {
		if err := e.catalog.refreshAfter(ctx, staleGen, e.refresh); err != nil {
			return nil, catalogLease{}, err
		}
	}
	lease := e.catalog.pinCurrent()
	if lease.snapshot == nil {
		return nil, catalogLease{}, ErrNoCatalog
	}
	if attempt > 0 && lease.generation <= staleGen {
		lease.release()
		return nil, catalogLease{}, ErrStaleGeneration
	}
	return lease.snapshot, lease, nil
}

// isStaleErr reports whether err is a shard's refusal of the pinned generation:
// a stale physical allocation, routing version, ownership epoch, or not-owner
// refusal after ownership moved. Each is retryable only against a newer
// generation.
func isStaleErr(err error) bool {
	return errors.Is(err, distribution.ErrRoutingVersion) ||
		errors.Is(err, distribution.ErrShardAllocation) ||
		errors.Is(err, distribution.ErrOwnershipEpoch) ||
		errors.Is(err, distribution.ErrNotShardOwner)
}

// dispatch executes the routed plan: an empty route returns no rows without
// contacting a shard, a single-shard route streams through unchanged, and a
// multi-shard route fans out and merges.
func (e *Executor) dispatch(ctx context.Context, pl *plan, p Profile) (*Result, error) {
	if e.cursorStreamEligible(ctx, pl) {
		return e.openCursorStream(ctx, pl, p)
	}
	switch len(pl.calls) {
	case 0:
		if len(pl.aggregates) != 0 {
			return emptyAggregateResult(pl), nil
		}
		return &Result{Kind: shardservice.ResponseRows}, nil
	case 1:
		return e.single(ctx, pl.calls[0], p)
	default:
		_, native := e.client.(*ReplicatedSQLTransport)
		usesRepartition := pl.repartition && (native || p.ReadPolicy != shardservice.ReadStale)
		var savedOrder []OrderKey
		var savedOffset, savedLimit int
		var savedHasLimit bool
		if usesRepartition && pl.avg != nil {
			// Defer post-aggregation ORDER BY / LIMIT / OFFSET until after
			// lowered (SUM, COUNT) columns are finalized into exact AVG cells.
			savedOrder, savedOffset, savedLimit, savedHasLimit = pl.order, pl.offset, pl.limit, pl.hasLimit
			pl.order, pl.offset, pl.limit, pl.hasLimit = nil, 0, 0, false
		}
		var res *Result
		var err error
		if native {
			// Each native request owns a leader ReadIndex cut. Legacy transaction
			// read fences are neither supported nor a global RF3 snapshot.
			if pl.repartition {
				res, err = e.fanoutReplicatedRepartitionGrouped(ctx, pl, p)
			} else {
				res, err = e.fanout(ctx, pl, p)
			}
		} else if p.ReadPolicy == shardservice.ReadStale {
			res, err = e.fanout(ctx, pl, p)
		} else {
			res, err = e.snapshotFanout(ctx, pl, p)
		}
		if usesRepartition && pl.avg != nil {
			pl.order, pl.offset, pl.limit, pl.hasLimit = savedOrder, savedOffset, savedLimit, savedHasLimit
		}
		if err != nil {
			return nil, err
		}
		if usesRepartition && pl.avg != nil {
			res.Columns, res.Rows, err = finalizeAVGColumnsAndRows(
				res.Columns, res.Rows, pl.avg, p.withDefaults().MaxAggregateBytes,
			)
			if err != nil {
				return nil, err
			}
			res.Rows, err = finalizeGroupedRowsWindow(
				res.Rows, pl.order, pl.offset, pl.limit, pl.hasLimit, p.withDefaults().MaxAggregateBytes,
			)
			if err != nil {
				return nil, err
			}
		}
		return res, nil
	}
}

// tightenTimeout returns a context expiring after d, reusing ctx unchanged
// when ctx already expires at or before that instant. Per-request and
// per-shard fences nest (global over per-shard over transport), and arming a
// runtime timer at every level costs ~1KB plus timer-heap churn each even
// when an outer fence is already tighter. Inheriting the tighter parent
// keeps the exact same cancellation instant with no timer, no propagation
// linkage, and a no-op deferred cancel.
func tightenTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return attemptTimeoutContext(ctx, d, false)
}

// An independently abortable call needs its own cancellation signal even
// when the caller already supplies the tighter deadline.
func attemptTimeoutContext(ctx context.Context, d time.Duration, independent bool) (context.Context, context.CancelFunc) {
	if d <= 0 {
		// Preserve WithTimeout's already-expired semantics exactly: a
		// non-positive fence must report done even when the parent is live.
		return context.WithTimeout(ctx, d)
	}
	switch c := ctx.(type) {
	case *statementContext:
		return c.pushAttempt(nil, d, independent)
	case *statementAttemptContext:
		return c.stmt.pushAttempt(c, d, independent)
	}
	if deadline, ok := ctx.Deadline(); ok && !deadline.After(time.Now().Add(d)) {
		if independent {
			return context.WithCancel(ctx)
		}
		return ctx, noopCancel
	}
	return context.WithTimeout(ctx, d)
}

// tightenTimeoutSignal is tightenTimeout for fences whose cancel doubles as
// a fail-fast signal (fanout aborts sibling shards through it). A no-op
// cancel would silently drop that signal, so an already-tighter parent is
// inherited through WithCancel: explicit cancellation still propagates,
// only the redundant timer is skipped.
func tightenTimeoutSignal(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithTimeout(ctx, d)
	}
	if deadline, ok := ctx.Deadline(); ok && !deadline.After(time.Now().Add(d)) {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

// single performs a single-shard route: one round-trip, streamed through
// unchanged. The shard already applied the statement's own ORDER BY and LIMIT.
func (e *Executor) single(ctx context.Context, call shardCall, p Profile) (*Result, error) {
	opctx, cancel := tightenTimeout(ctx, p.PerShardDeadline)
	defer cancel()
	// The first page runs on the ordinary path; a larger result continues
	// through the shard cursor that page opened.
	var pin *sqlCursorPin
	transport, paged := e.client.(*ReplicatedSQLTransport)
	if paged = paged && call.req.CursorEligible(); paged {
		pin = &sqlCursorPin{}
		opctx = context.WithValue(opctx, sqlCursorPinKey{}, pin)
		open := call.req.Cursor
		call.req.Cursor.Op, call.req.Cursor.PageBytes = shardservice.SQLCursorOpen, shardPageBytes
		defer func() { call.req.Cursor = open }()
	}
	resp, err := e.client.Do(opctx, call.address, call.req)
	if err != nil {
		return nil, err
	}
	if paged && resp.Kind == shardservice.ResponseRows && resp.CursorID != 0 {
		if request, ok := ctx.Value(sqlStreamRequestKey{}).(*sqlStreamRequest); ok {
			// The reply outgrew one page and the caller streams: hand it
			// the cursor instead of collecting the rest here.
			return newSingleCursorStream(ctx, request, transport, call, pin, resp), nil
		}
		whole := &shardservice.ShardResponse{Kind: shardservice.ResponseRows, Columns: resp.Columns, Rows: resp.Rows}
		whole.SetObservedTimestamp(resp.ObservedTimestamp())
		err = transport.continueSQLCursor(opctx, call.address, call.req, resp.CursorID, shardPageBytes, len(resp.Columns),
			func(page *shardservice.ShardResponse) error {
				whole.Rows.AppendRange(&page.Rows, 0, page.Rows.Len())
				return checkAggregate(p, uint64(whole.Rows.Len()), 0)
			})
		if err != nil {
			return nil, err
		}
		resp = whole
	}
	obsTS := resp.ObservedTimestamp()
	e.observeShardTimestamp(obsTS)
	attempt, hasAttempt := ctx.Value(replicatedSQLSnapshotKey{}).(*replicatedSQLAttempt)
	if hasAttempt && attempt.directTarget != nil && attempt.directTarget.RawColwire != nil && attempt.directTarget.RawColwire.Populated {
		raw := attempt.directTarget.RawColwire
		rows := uint64(raw.RowCount)
		bytes := raw.WireBytes
		if err := checkAggregate(p, rows, bytes); err != nil {
			raw.Populated = false
			raw.Buf = raw.Buf[:0]
			return nil, err
		}
		e.metrics.observeResult(rows, bytes)
		attempt.result = Result{Kind: resp.Kind, ReadCut: call.req.ReadCut, ObservedTimestamp: obsTS, Columns: resp.Columns}
		return &attempt.result, nil
	}
	if hasAttempt && attempt.directTarget != nil && attempt.directTarget.Populated {
		rows := uint64(attempt.directTarget.RowCount)
		bytes := attempt.directTarget.WireBytes
		if err := checkAggregate(p, rows, bytes); err != nil {
			return nil, err
		}
		e.metrics.observeResult(rows, bytes)
		attempt.result = Result{Kind: resp.Kind, ReadCut: call.req.ReadCut, ObservedTimestamp: obsTS}
		return &attempt.result, nil
	}
	rows := uint64(resp.Rows.Len())
	bytes := responseBytes(resp)
	if err := checkAggregate(p, rows, bytes); err != nil {
		return nil, err
	}
	e.metrics.observeResult(rows, bytes)
	if hasAttempt && attempt.directTarget != nil {
		attempt.result = Result{
			Kind:              resp.Kind,
			ReadCut:           call.req.ReadCut,
			ObservedTimestamp: obsTS,
			Columns:           resp.Columns,
			Rows:              resp.Rows,
			RowsAffected:      resp.RowsAffected,
		}
		return &attempt.result, nil
	}
	return &Result{
		Kind:              resp.Kind,
		ReadCut:           call.req.ReadCut,
		ObservedTimestamp: obsTS,
		Columns:           resp.Columns,
		Rows:              resp.Rows,
		RowsAffected:      resp.RowsAffected,
	}, nil
}

func (e *Executor) captureIndexedMutation(
	ctx context.Context,
	prepared *PreparedPlan,
	bound *BoundWritePlan,
	baseCall shardCall,
	p Profile,
) error {
	req := *baseCall.req
	req.ExecutionMode = shardservice.ExecutionReadOnly
	req.MutationImageCapture = true
	captureCtx, cancel := tightenTimeout(ctx, p.PerShardDeadline)
	defer cancel()
	resp, err := e.client.Do(captureCtx, baseCall.address, &req)
	if err != nil {
		return err
	}
	if resp.Kind != shardservice.ResponseRecords ||
		!validMutationImageCaptureColumns(resp.Columns) {
		return &PlanError{
			Table: bound.table, Reason: "base shard returned an invalid mutation capture response",
			cause: ErrGlobalIndexMaintenanceUnsupported,
		}
	}
	rows := uint64(len(resp.Records))
	resultBytes := responseBytes(resp)
	if err := checkAggregate(p, rows, resultBytes); err != nil {
		return err
	}
	for i := range resp.Records {
		if len(resp.Records[i]) != 3 {
			return &PlanError{
				Table: bound.table, Reason: "base shard returned a malformed mutation capture row",
				cause: ErrGlobalIndexMaintenanceUnsupported,
			}
		}
	}
	return prepared.bindGlobalIndexCapture(bound, baseCall.target, resp.Records)
}

func validMutationImageCaptureColumns(columns []shardservice.Column) bool {
	const oidJSON int32 = 114
	return len(columns) == 3 &&
		columns[0] == (shardservice.Column{Name: "primary_key", TypeOID: oidJSON}) &&
		columns[1] == (shardservice.Column{Name: "before_document", TypeOID: oidJSON}) &&
		columns[2] == (shardservice.Column{Name: "after_document", TypeOID: oidJSON})
}

// fanout dispatches every shard call concurrently through a bounded worker pool,
// enforces the aggregate caps, cancels outstanding shards on a hard failure or
// once a cap is hit, and merges the results. The partial-result policy is
// fail-closed: any shard failure fails the whole operation.
func (e *Executor) fanout(ctx context.Context, pl *plan, p Profile) (*Result, error) {
	if pl.fts != nil {
		return e.fanoutFTS(ctx, pl, p)
	}
	if len(pl.aggregates) != 0 && len(pl.groupKeys) != 0 {
		return e.fanoutGroupedBatches(ctx, pl, p)
	}
	results, totals, err := e.fanoutResponses(ctx, pl.calls, p)
	if err != nil {
		return nil, err
	}

	var columns []shardservice.Column
	var rows colwire.Rows
	var parts []colwire.Rows
	if len(pl.aggregates) != 0 {
		if len(pl.groupKeys) != 0 {
			columns, rows, err = mergeGroupedAggregateRows(
				results, pl.aggregates, pl.extremeOrders, pl.groupKeys, p.MaxAggregateBytes,
			)
			if err == nil && pl.avg != nil {
				columns, rows, err = finalizeAVGColumnsAndRows(columns, rows, pl.avg, p.MaxAggregateBytes)
			}
			if err == nil {
				rows, err = finalizeGroupedRowsWindow(
					rows, pl.order, pl.offset, pl.limit, pl.hasLimit, p.MaxAggregateBytes,
				)
			}
		} else {
			columns, rows, err = mergeAggregateRows(results, pl.aggregates, pl.extremeOrders, p.MaxAggregateBytes)
			if err == nil && pl.avg != nil {
				columns, rows, err = finalizeAVGColumnsAndRows(columns, rows, pl.avg, p.MaxAggregateBytes)
			}
		}
	} else if pl.apart {
		columns, err = validateRowResults(results)
		parts = make([]colwire.Rows, len(results))
		for i := range results {
			if err == nil {
				parts[i] = results[i].Rows
			}
		}
	} else if len(pl.order) > 0 && pl.hasLimit && pl.limit >= 0 && pl.offset >= 0 && len(results) > 0 {
		columns, rows, err = mergeDistributedTopKOwned(results, pl.order, pl.offset, pl.limit, pl.hasLimit)
	} else {
		columns, rows, err = mergeRowsWindow(results, pl.order, pl.offset, pl.limit, pl.hasLimit)
	}
	if err != nil {
		return nil, err
	}
	e.metrics.observeResult(totals.rows, totals.bytes)
	return &Result{
		Kind:              shardservice.ResponseRows,
		ReadCut:           pl.readCut,
		ObservedTimestamp: totals.observed,
		Columns:           columns,
		Rows:              rows,
		parts:             parts,
	}, nil
}

// fanoutTotals is what the replies of one fanout add up to.
type fanoutTotals struct {
	rows, bytes uint64
	observed    hlc.Timestamp
}

// fanoutResponses returns the reply of every call, in call order.
func (e *Executor) fanoutResponses(ctx context.Context, calls []shardCall, p Profile) ([]*shardservice.ShardResponse, fanoutTotals, error) {
	opctx, cancel := tightenTimeoutSignal(ctx, p.GlobalDeadline)
	defer cancel()

	results := make([]*shardservice.ShardResponse, len(calls))

	var (
		mu       sync.Mutex
		firstErr error
		totals   fanoutTotals
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}

	jobs := make(chan int)
	workers := min(max(1, p.MaxConcurrency), len(calls))
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				select {
				case <-opctx.Done():
					return
				default:
				}

				sctx, sc := tightenTimeout(opctx, p.PerShardDeadline)
				resp, err := e.doPaged(sctx, calls[i].address, calls[i].req)
				sc()
				if err != nil {
					fail(err)
					return
				}
				results[i] = resp
				obsTS := resp.ObservedTimestamp()
				e.observeShardTimestamp(obsTS)

				rows := uint64(resp.Rows.Len() + len(resp.Records))
				b := responseBytes(resp)
				mu.Lock()
				if totals.observed.Less(obsTS) {
					totals.observed = obsTS
				}
				totals.rows += rows
				totals.bytes += b
				over := checkAggregate(p, totals.rows, totals.bytes)
				mu.Unlock()
				if over != nil {
					fail(over)
					return
				}
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range calls {
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()

	if firstErr != nil {
		return nil, totals, firstErr
	}

	return results, totals, nil
}

const (
	distributedBatchRows  uint32 = 4 << 10
	distributedBatchBytes uint32 = 256 << 10
)

type groupedShardStream struct {
	batches chan *shardservice.ShardResponse
	done    chan error
}

// fanoutGroupedBatches incrementally combines grouped shard fragments in
// canonical route order. One unbuffered channel per active request lets a shard
// hold at most its current decoded frame while the coordinator is busy; the
// synchronous client callback propagates that pressure to the shard cursor.
func (e *Executor) fanoutGroupedBatches(
	ctx context.Context,
	pl *plan,
	p Profile,
) (*Result, error) {
	opctx, cancel := tightenTimeoutSignal(ctx, p.GlobalDeadline)
	defer cancel()

	var merger *groupedAggregateMerger
	var err error
	var disjointRows colwire.Rows
	var disjointBytes uint64
	if !pl.groupLocal {
		merger, err = newGroupedAggregateMerger(pl.aggregates, pl.extremeOrders, pl.groupKeys, p.MaxAggregateBytes)
		if err != nil {
			return nil, err
		}
	}
	streams := make([]groupedShardStream, len(pl.calls))
	for i := range streams {
		streams[i] = groupedShardStream{
			batches: make(chan *shardservice.ShardResponse),
			done:    make(chan error, 1),
		}
	}

	var (
		errMu    sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}
	readError := func() error {
		errMu.Lock()
		defer errMu.Unlock()
		return firstErr
	}

	jobs := make(chan int)
	workers := min(max(1, p.MaxConcurrency), len(pl.calls))
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				req := *pl.calls[i].req
				req.RowBatch = distributedRowBatch(&req)
				sctx, stop := tightenTimeout(opctx, p.PerShardDeadline)
				err := e.client.DoBatches(
					sctx, pl.calls[i].address, &req,
					func(batch *shardservice.ShardResponse) error {
						select {
						case streams[i].batches <- batch:
							return nil
						case <-sctx.Done():
							return sctx.Err()
						}
					},
				)
				stop()
				if err != nil {
					fail(err)
				}
				streams[i].done <- err
				close(streams[i].batches)
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range pl.calls {
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()

	var (
		columns       []shardservice.Column
		totalRows     uint64
		totalBytes    uint64
		maxObservedTS hlc.Timestamp
	)
	for shard := range streams {
		shardRows := 0
		for {
			select {
			case batch, ok := <-streams[shard].batches:
				if !ok {
					if streamErr := <-streams[shard].done; streamErr != nil {
						fail(streamErr)
					}
					goto nextShard
				}
				if obsTS := batch.ObservedTimestamp(); !obsTS.IsEmpty() {
					e.observeShardTimestamp(obsTS)
					if maxObservedTS.Less(obsTS) {
						maxObservedTS = obsTS
					}
				}
				if batch.RowBatch.Sequence == 0 {
					if columns == nil {
						columns = append([]shardservice.Column(nil), batch.Columns...)
					} else if !sameColumns(columns, batch.Columns) {
						fail(ErrMergeSchema)
						goto finished
					}
				}
				batchRows := uint64(batch.Rows.Len())
				batchBytes := responseBytes(batch)
				if ^uint64(0)-totalRows < batchRows || ^uint64(0)-totalBytes < batchBytes {
					fail(ErrResultLimit)
					goto finished
				}
				totalRows += batchRows
				totalBytes += batchBytes
				if limitErr := checkAggregate(p, totalRows, totalBytes); limitErr != nil {
					fail(limitErr)
					goto finished
				}
				if pl.groupLocal {
					if batchRows != 0 && batch.Rows.Columns() != len(pl.aggregates) {
						fail(ErrMergeSchema)
						goto finished
					}
					// The cells the coordinator holds, and the bytes they own.
					charge := batchRows*uint64(len(pl.aggregates))*resultCellBytes + batchBytes
					if charge > p.MaxAggregateBytes-disjointBytes {
						fail(ErrResultLimit)
						goto finished
					}
					disjointBytes += charge
					owned := batch.Rows.Clone()
					disjointRows.AppendRange(&owned, 0, owned.Len())
				} else if row, addErr := merger.add(&batch.Rows); addErr != nil {
					fail(fmt.Errorf("%w: shard %d row %d: %v",
						ErrMergeAggregate, shard, shardRows+row, addErr))
					goto finished
				}
				shardRows += batch.Rows.Len()
			case <-opctx.Done():
				goto finished
			}
		}
	nextShard:
	}

finished:
	operationErr := opctx.Err()
	cancel()
	wg.Wait()
	if err := readError(); err != nil {
		return nil, err
	}
	if operationErr != nil {
		return nil, operationErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(columns) != len(pl.aggregates) {
		return nil, ErrMergeSchema
	}
	rows := disjointRows
	if merger != nil {
		rows, err = merger.finish()
		if err != nil {
			return nil, err
		}
	}
	if pl.avg != nil {
		columns, rows, err = finalizeAVGColumnsAndRows(columns, rows, pl.avg, p.MaxAggregateBytes)
		if err != nil {
			return nil, err
		}
	}
	rows, err = finalizeGroupedRowsWindow(
		rows, pl.order, pl.offset, pl.limit, pl.hasLimit, p.MaxAggregateBytes,
	)
	if err != nil {
		return nil, err
	}
	e.metrics.observeResult(totalRows, totalBytes)
	return &Result{
		Kind:              shardservice.ResponseRows,
		ReadCut:           pl.readCut,
		ObservedTimestamp: maxObservedTS,
		Columns:           columns,
		Rows:              rows,
	}, nil
}

// shardPageBytes is the encoded row payload of one shard cursor page.
var shardPageBytes uint32 = 1 << 20

// doPaged reads one shard's rows through a shard cursor when the transport
// pages, so no single reply bounds the shard's result. A result that fits
// one page costs the same single round trip as Do.
func (e *Executor) doPaged(ctx context.Context, address string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	transport, ok := e.client.(*ReplicatedSQLTransport)
	if !ok || !req.CursorEligible() {
		return e.client.Do(ctx, address, req)
	}
	paged := *req
	paged.RowBatch = shardservice.RowBatchRequest{BatchRows: shardservice.MaxRowBatchRows, BatchBytes: shardPageBytes}
	var out *shardservice.ShardResponse
	err := transport.DoBatches(ctx, address, &paged, func(batch *shardservice.ShardResponse) error {
		if out == nil {
			out = &shardservice.ShardResponse{Kind: shardservice.ResponseRows, Columns: batch.Columns, Rows: batch.Rows}
		} else {
			out.Rows.AppendRange(&batch.Rows, 0, batch.Rows.Len())
		}
		if obs := batch.ObservedTimestamp(); !obs.IsEmpty() {
			out.SetObservedTimestamp(obs)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = &shardservice.ShardResponse{Kind: shardservice.ResponseRows}
	}
	return out, nil
}

func distributedRowBatch(req *shardservice.ShardRequest) shardservice.RowBatchRequest {
	rows := min(uint64(distributedBatchRows), req.MaxRows)
	bytes := min(uint64(distributedBatchBytes), req.MaxResultBytes)
	return shardservice.RowBatchRequest{BatchRows: uint32(rows), BatchBytes: uint32(bytes)}
}

func sameColumns(a, b []shardservice.Column) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func emptyAggregateResult(pl *plan) *Result {
	const oidJSON int32 = 114
	kinds := pl.aggregates
	headers := pl.aggHeaders
	if pl.avg != nil {
		kinds = pl.avg.outputKinds
		headers = pl.avg.outputHeaders
	}
	columns := make([]shardservice.Column, len(kinds))
	for i := range kinds {
		columns[i] = shardservice.Column{Name: headers[i], TypeOID: oidJSON}
	}
	if len(pl.groupKeys) != 0 {
		return &Result{Kind: shardservice.ResponseRows, Columns: columns}
	}
	row := make([]query.Cell, len(kinds))
	for i := range kinds {
		if kinds[i] == sqlast.AggCount {
			row[i] = query.Int64Cell(0)
		} else {
			row[i] = query.NullCell()
		}
	}
	return &Result{Kind: shardservice.ResponseRows, Columns: columns, Rows: colwire.RowsOf(row)}
}

// checkAggregate reports ErrResultLimit when the running row or byte total
// exceeds the profile's aggregate cap.
func checkAggregate(p Profile, rows, bytes uint64) error {
	if p.MaxAggregateRows > 0 && rows > p.MaxAggregateRows {
		return fmt.Errorf("%w: buffered %d rows exceeds the %d aggregate cap", ErrResultLimit, rows, p.MaxAggregateRows)
	}
	if p.MaxAggregateBytes > 0 && bytes > p.MaxAggregateBytes {
		return fmt.Errorf("%w: buffered %d bytes exceeds the %d aggregate cap", ErrResultLimit, bytes, p.MaxAggregateBytes)
	}
	return nil
}

// responseBytes is the size of a response's values as JSON text.
func responseBytes(resp *shardservice.ShardResponse) uint64 {
	n := resp.Rows.PayloadBytes()
	for _, record := range resp.Records {
		for _, field := range record {
			n += uint64(len(field.Bytes))
		}
	}
	return n
}

// resultCellBytes is what the coordinator holds for a cell besides its text.
const resultCellBytes = uint64(unsafe.Sizeof(query.Cell{}))

// OnSchemaRefusal sets the function to call when a statement failed because
// its table's shards have another schema or route than the catalog. It must
// not block, and must be set before the executor serves.
func (e *Executor) OnSchemaRefusal(notify func()) { e.schemaRefusal = notify }

func (e *Executor) noteSchemaRefusal(err error) {
	if e.schemaRefusal != nil && (errors.Is(err, ErrStaleGeneration) || errors.Is(err, raftservice.ErrServingFence)) {
		e.schemaRefusal()
	}
}
