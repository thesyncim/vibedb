package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// The route glue: it turns one pinned snapshot generation plus a bound key into
// the concrete per-shard requests a fan-out dispatches. Routing reuses a
// distribution.Router, which is not safe for concurrent use, so each routing
// call borrows its own Router from a pool and returns it — no Router is ever
// shared between goroutines.

// shardCall is one resolved dispatch target: the routed target, the network
// address its endpoint resolves to in the pinned generation, and the fully
// populated request that admits against that shard's ownership coordinates.
type shardCall struct {
	target         distribution.Target
	pressureSource autosplit.SourceIdentity
	address        string
	req            *shardservice.ShardRequest
	// pkScratch stages one point-read key without allocating (see
	// pkPointScratch): populateReplicatedPrimaryKeyRead borrows it and the
	// request borrows it further until that plan's dispatch joins, when
	// releaseShardCalls returns it to the pool.
	pkScratch *pkPointScratch
}

// pkPointScratch is the pooled staging for one replicated point-read key:
// the encoded key bytes plus their single-element wrapper. One plan borrows
// at most one (single-target reads only); dispatch is synchronous, so the
// borrow never outlives the pool Get/Put pair in route/release. The server
// deep-clones keys before executing, so pooled bytes never escape the
// gateway.
type pkPointScratch struct {
	key   [replication.MaxMutationKeyBytes]byte
	keys  [1][]byte
	paths [distribution.KeyspaceWidth][]byte
}

var pkPointScratchPool = sync.Pool{New: func() any { return &pkPointScratch{} }}

// plan is the routed result for one pinned generation: the physical route kind,
// the calls to dispatch, and the scatter classification for admission and
// metrics. Every call carries the same routing version and distribution, so the
// whole plan is pinned to one generation and never mixes generations.
type plan struct {
	kind         distribution.RouteKind
	distribution distribution.DistributionName
	version      distribution.RoutingVersion
	generation   uint64
	scatter      ScatterReason
	readCut      hlc.Timestamp
	calls        []shardCall
	inlineCall   [1]shardCall
	inlineScopes [4]distributedtxn.IntentScope
	order        []OrderKey
	limit        int
	offset       int
	hasLimit     bool
	apart        bool // return each shard's rows in Result.parts, uncopied
	aggregates   []sqlast.AggKind
	// extremeOrders orders each MIN or MAX column's states (planner).
	extremeOrders []aggregateArg
	groupKeys     []int
	aggHeaders    []string
	repartition   bool
	groupLocal    bool
	fts           *boundFTSPlan
	avg           *preparedAVGPlan
	physical      *queryplanner.Plan
	planning      queryplanner.OptimizerStatistics
}

var planPool = sync.Pool{New: func() any { return &plan{} }}

func releasePlan(pl *plan) {
	if pl == nil {
		return
	}
	releaseShardCalls(pl.calls)
	*pl = plan{}
	planPool.Put(pl)
}

// routerPool hands each routing call its own distribution.Router. The Router
// reuses internal scratch buffers and is not concurrent-safe; a pool keeps one
// per active goroutine and reuses it across operations.
type routerPool struct {
	pool sync.Pool
}

func newRouterPool() *routerPool {
	return &routerPool{pool: sync.Pool{New: func() any { return distribution.NewRouter() }}}
}

// shardRequestPool recycles the ~1KB request descriptor shells built once
// per routed target. Only the shell is reused: SQL text, parameters, and
// scopes are per-query values assigned at construction, and release scrubs
// the shell so pooled memory retains no caller data. Dispatch uses each
// request strictly synchronously, and the bound query path releases every
// routed shell after its dispatch joins; requests built for any other flow
// are simply collected. A missed release only loses the saving.
var shardRequestPool = sync.Pool{New: func() any { return &shardservice.ShardRequest{} }}

// releaseShardCalls recycles one routed plan's request shells after their
// dispatch has joined. Calls must be the slice value owned by that plan.
func releaseShardCalls(calls []shardCall) {
	for i := range calls {
		if req := calls[i].req; req != nil {
			*req = shardservice.ShardRequest{}
			shardRequestPool.Put(req)
		}
		if scratch := calls[i].pkScratch; scratch != nil {
			calls[i].pkScratch = nil
			// Scrub like the shells above so pooled memory retains no
			// caller key bytes.
			clear(scratch.key[:])
			scratch.keys[0] = nil
			pkPointScratchPool.Put(scratch)
		}
	}
}

func (rp *routerPool) get() *distribution.Router { return rp.pool.Get().(*distribution.Router) }

func (rp *routerPool) put(r *distribution.Router) { rp.pool.Put(r) }

// route resolves q's bound key against the pinned snapshot under the profile's
// admission policy and returns the concrete per-shard calls. It looks up the
// distribution's manifest in the pinned generation, routes through a borrowed
// Router, resolves every target endpoint to an address in that same generation,
// and carries each target's ownership epoch and the manifest's routing version
// into the per-shard request. A missing distribution, a rejected route, or an
// unresolvable endpoint fails closed with a typed error.
func (e *Executor) route(snap *Snapshot, q *Query, bound *BoundPlan, p Profile) (*plan, error) {
	return e.routeContext(context.Background(), snap, q, bound, p)
}

func (e *Executor) routeContext(ctx context.Context, snap *Snapshot, q *Query, bound *BoundPlan, p Profile) (*plan, error) {
	return e.routeContextCached(ctx, snap, q, bound, p, nil)
}

func (e *Executor) routeContextCached(
	ctx context.Context,
	snap *Snapshot,
	q *Query,
	bound *BoundPlan,
	p Profile,
	cache *preparedQueryExecution,
) (*plan, error) {
	if bound == nil || bound.generation != snap.Generation() || bound.manifest == nil {
		return nil, &CatalogError{Reason: "distributed plan does not belong to the pinned catalog generation"}
	}
	mapper := distribution.NewNativeMapperWithBucketBits(bound.spec.Arity, bound.spec.EffectiveBucketBits())

	r := e.routers.get()
	route, err := r.Route(bound.constraints, mapper, bound.manifest, p.Policy)
	e.routers.put(r)
	if err != nil {
		return nil, err
	}
	if err := bound.ValidateRoute(route); err != nil {
		return nil, err
	}

	pl := planPool.Get().(*plan)
	var calls []shardCall
	if len(route.Targets) == 1 {
		calls = pl.inlineCall[:1]
	} else {
		calls = make([]shardCall, len(route.Targets))
	}
	ownedCalls := true
	defer func() {
		if ownedCalls {
			releaseShardCalls(calls)
			*pl = plan{}
			planPool.Put(pl)
		}
	}()
	partialAggregate := len(route.Targets) > 1 && len(bound.groupKeys) != 0
	shardSQL := q.SQL
	shardParams := q.Params
	shardParamTypes := q.ParamTypes
	if len(route.Targets) > 1 {
		if bound.avg != nil {
			if bound.avg.shardParamCount > len(q.Params) {
				return nil, &PlanError{
					Table: bound.table, Reason: "AVG rewrite parameter count mismatch",
					cause: ErrDistributedPlanUnsupported,
				}
			}
			shardSQL = bound.avg.shardSQL
			shardParams = q.Params[:bound.avg.shardParamCount]
			shardParamTypes = normalizeShardParamTypes(sliceParamTypes(q.ParamTypes, bound.avg.shardParamCount))
		} else if bound.limitOffset != nil {
			perShardRows := p.withDefaults().PerShardRows
			rewrittenSQL, rewrittenParams, rewrittenParamTypes, ok := bound.limitOffset.resolveShardRequest(
				q, bound.limit, bound.offset, perShardRows,
			)
			if !ok {
				return nil, &PlanError{
					Table: bound.table, Reason: "LIMIT + OFFSET exceeds per-shard top-k bound",
					cause: ErrDistributedPlanUnsupported,
				}
			}
			shardSQL = rewrittenSQL
			shardParams = rewrittenParams
			shardParamTypes = rewrittenParamTypes
		}
	}
	readCut := q.ReadCut
	if p.ReadPolicy == shardservice.ReadStale {
		if q.ReadCutPinned && !q.ReadCut.IsEmpty() {
			if err = p.ValidateReadStaleness(); err != nil {
				return nil, err
			}
			readCut = q.ReadCut
		} else {
			// One cut for every target, single or many: an empty cut would let
			// each replica serve whatever it last closed, an unbounded staleness.
			if readCut, err = p.staleReadCut(e.hlcClock(), q.ReadCut); err != nil {
				return nil, err
			}
		}
	} else if readCut.IsEmpty() && (len(route.Targets) > 1 || p.ReadPolicy == shardservice.ReadSession) {
		readCut = e.hlcClock().Now()
	}
	for i := range route.Targets {
		t := route.Targets[i]
		var scopeDst []distributedtxn.IntentScope
		if len(route.Targets) == 1 {
			scopeDst = pl.inlineScopes[:0]
		}
		bucketBits, accessScopes := readAccessScopesInto(bound, t, scopeDst)
		addr, err := snap.Address(t.Endpoint)
		if err != nil {
			return nil, err
		}
		// Borrow the descriptor shell; every field below is assigned, so
		// no stale pooled value can survive construction.
		req := shardRequestPool.Get().(*shardservice.ShardRequest)
		*req = shardservice.ShardRequest{
			SQL:                  shardSQL,
			Params:               shardParams,
			ParamTypes:           shardParamTypes,
			PartialAggregate:     partialAggregate,
			Distribution:         route.Distribution,
			Shard:                t.Shard,
			AllocationGeneration: t.AllocationGeneration,
			RoutingVersion:       route.RoutingVersion,
			OwnershipEpoch:       t.OwnershipEpoch,
			ReadPolicy:           p.ReadPolicy,
			ReadCut:              readCut,
			ReadAsOf:             q.ReadAsOf,
			ExecutionMode:        shardservice.ExecutionReadOnly,
			Deadline:             p.PerShardDeadline,
			MaxRows:              p.PerShardRows,
			MaxResultBytes:       p.PerShardBytes,
			BucketBits:           bucketBits,
			AccessScopes:         accessScopes,
			// Carried by a cursor Open; inert on a single reply.
			Cursor: shardservice.SQLCursorRequest{
				WorkMemBytes: p.WorkMemBytes, TempFileLimitBytes: p.TempFileLimitBytes,
			},
		}
		calls[i] = shardCall{
			target: t, pressureSource: pressureSourceForTarget(
				bound.manifest, bound.spec.EffectiveBucketBits(), t,
			),
			address: addr,
			req:     req,
		}
	}
	populateReplicatedPrimaryKeyRead(snap, bound, route, mapper, calls)

	var physical *queryplanner.Plan
	var planning queryplanner.OptimizerStatistics
	effProfile := p.withDefaults()
	maxAggregateBytes := effProfile.MaxAggregateBytes
	maxWorkerAggregateBytes := effProfile.MaxWorkerAggregateBytes
	// For a nonaggregate, nongrouped shape, memory admission depends on the
	// exact target partition estimates, target count, and effective aggregate
	// memory caps. Bound predicates and LIMIT/OFFSET can change rows, CPU, and
	// network work without changing that admission decision, so this cache
	// reuses only after the generation, route kind, exact targets, and caps all
	// match. Aggregate and grouped shapes remain per-query because their memory
	// admission also depends on grouping state.
	cacheable := cache != nil && len(bound.aggregates) == 0 && len(bound.groupKeys) == 0
	if cacheable && cache.generation == snap.Generation() && cache.statsEpoch == snap.StatsEpoch() && cache.physical != nil &&
		cache.routeKind == route.Kind && cache.maxAggregateBytes == maxAggregateBytes &&
		cache.maxWorkerAggregateBytes == maxWorkerAggregateBytes &&
		slices.Equal(cache.targets, route.Targets) {
		physical, planning = cache.physical, cache.planning
	} else {
		physical, planning, err = optimizeDistributedPlan(ctx, snap, bound, route, p)
		if err != nil {
			return nil, err
		}
		if cacheable {
			cache.statsEpoch = snap.StatsEpoch()
			cache.routeKind = route.Kind
			cache.targets = slices.Clone(route.Targets)
			cache.maxAggregateBytes = maxAggregateBytes
			cache.maxWorkerAggregateBytes = maxWorkerAggregateBytes
			cache.physical = physical
			cache.planning = planning
		}
	}
	ownedCalls = false
	pl.kind = route.Kind
	pl.distribution = route.Distribution
	pl.version = route.RoutingVersion
	pl.generation = snap.Generation()
	pl.scatter = scatterReason(route.Kind, bound.constraints)
	pl.readCut = readCut
	pl.calls = calls
	pl.order = bound.order
	pl.limit = bound.limit
	pl.offset = bound.offset
	pl.hasLimit = bound.hasLimit
	pl.aggregates = bound.aggregates
	pl.extremeOrders = bound.extremeOrders
	pl.groupKeys = bound.groupKeys
	pl.aggHeaders = bound.aggHeaders
	pl.repartition = physicalPlanContains(physical, queryplanner.OpRepartition)
	pl.groupLocal = bound.groupLocal
	pl.fts = bound.fts
	pl.avg = bound.avg
	pl.physical = physical
	pl.planning = planning
	return pl, nil
}

// populateReplicatedPrimaryKeyRead adds the native primary-key candidate only
// when the pinned catalog and bound route prove one exact RF3 base relation and
// one physical destination. The original SQL remains on the request so the
// shard still evaluates every residual predicate and projection.
func populateReplicatedPrimaryKeyRead(
	snap *Snapshot,
	bound *BoundPlan,
	route distribution.Route,
	mapper *distribution.NativeMapper,
	calls []shardCall,
) {
	if snap == nil || bound == nil || len(calls) != 1 || len(route.Targets) != 1 ||
		route.Kind != distribution.RouteSingle || bound.generation != snap.Generation() ||
		len(bound.tables) != 1 || bound.tables[0] != bound.table ||
		bound.spec.Arity < 1 || bound.spec.Arity > distribution.KeyspaceWidth ||
		bound.manifest == nil || mapper == nil || route.Distribution != bound.distribution ||
		route.RoutingVersion != bound.manifest.Version() {
		return
	}
	placement, spec, manifest, placed := snap.plannerTableFor(bound.table)
	if !placed || manifest == nil || manifest != bound.manifest ||
		placement.Distribution != bound.distribution || spec != bound.spec ||
		len(placement.Columns) != spec.Arity {
		return
	}
	entry, replicated := snap.replicatedTableAtBytes(byteview.Bytes(bound.table))
	if !replicated {
		return
	}
	profile, ok := snap.replicatedTableProfileAt(entry)
	if !ok || profile.Table != bound.table || profile.Relation == 0 ||
		profile.Relation > replication.MaxRelationID || len(profile.PrimaryKeys) != spec.Arity ||
		!slices.Equal(placement.Columns, profile.PrimaryKeys) || profile.MaxKeyBytes == 0 ||
		profile.MaxDocumentBytes == 0 ||
		profile.MaxDocumentBytes > replication.MaxMutationValueBytes {
		return
	}
	if bound.fullText {
		// The native point tier reads one value with no durable snapshot,
		// so it holds no tin index for ==> to parse against. Without the
		// candidate the shard plans the same primary-key read on its data
		// tier, where the search parses against the table's tin index.
		return
	}
	tuple, ok := replicatedSQLExactConstraint(bound.constraints, spec.Arity)
	if !ok {
		return
	}
	point, err := mapper.PointFor(tuple.slice())
	if err != nil {
		return
	}
	resolved, ok := manifest.ResolvePointTarget(point)
	target := route.Targets[0]
	if !ok || resolved.Shard != target.Shard ||
		resolved.AllocationGeneration != target.AllocationGeneration ||
		resolved.Endpoint != target.Endpoint || resolved.OwnershipEpoch != target.OwnershipEpoch ||
		resolved.Role != target.Role {
		return
	}
	// All routing checks passed: borrow pooled staging (returned by
	// releaseShardCalls after dispatch joins) and encode the key straight
	// into it. Encoding into a stack temporary would escape through the
	// non-inlined scalar encoder, so the pooled buffer is what makes the
	// escaping key bytes allocation-free on the point-read path.
	scratch := pkPointScratchPool.Get().(*pkPointScratch)
	key, ok := appendReplicatedSQLTupleKey(scratch.key[:0], tuple.slice())
	if !ok || len(key) == 0 || len(key) > int(profile.MaxKeyBytes) {
		pkPointScratchPool.Put(scratch)
		return
	}
	scratch.keys[0] = key
	for i, pk := range profile.PrimaryKeys {
		scratch.paths[i] = byteview.Bytes(pk)
	}
	calls[0].pkScratch = scratch
	calls[0].req.PrimaryKeyRead = shardservice.PrimaryKeyReadRequest{
		Relation:         profile.Relation,
		MaxDocumentBytes: profile.MaxDocumentBytes,
		PrimaryPaths:     scratch.paths[:len(profile.PrimaryKeys)],
		Keys:             scratch.keys[:],
	}
}

var errSelectUsesFullText = errors.New("full-text predicate")

func exprUsesFullText(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Kind == sqlast.ExprMatch {
		return true
	}
	for _, kid := range e.Kids {
		if exprUsesFullText(kid) {
			return true
		}
	}
	return false
}

func visitSelectFullText(s *sqlast.SelectStmt) error {
	if exprUsesFullText(s.Where) || exprUsesFullText(s.Having) {
		return errSelectUsesFullText
	}
	return nil
}

// selectUsesFullText reports a ==> predicate in any WHERE or HAVING of the
// SELECT graph without allocating closures.
func selectUsesFullText(root *sqlast.SelectStmt) bool {
	return sqlast.WalkSelectStatements(root, visitSelectFullText) == errSelectUsesFullText
}

func pressureSourceForTarget(
	manifest *distribution.Manifest, bucketBits uint8, target distribution.Target,
) autosplit.SourceIdentity {
	if manifest == nil || bucketBits == 0 {
		return autosplit.SourceIdentity{}
	}
	metadata, ok := manifest.ShardMetadataAt(target.ManifestOrdinal)
	if ok && metadata.ID == target.Shard &&
		metadata.AllocationGeneration == target.AllocationGeneration &&
		metadata.Epoch == target.OwnershipEpoch {
		return autosplit.SourceIdentity{Distribution: manifest.Distribution(),
			Shard: metadata.ID, AllocationGeneration: metadata.AllocationGeneration,
			Range: metadata.Range, BucketBits: bucketBits,
			RoutingVersion: manifest.Version(), OwnershipEpoch: metadata.Epoch}
	}
	return autosplit.SourceIdentity{}
}

func physicalPlanContains(plan *queryplanner.Plan, operation queryplanner.Operator) bool {
	if plan == nil {
		return false
	}
	if plan.Expression.Op == operation {
		return true
	}
	for i := range plan.Children {
		if physicalPlanContains(plan.Children[i], operation) {
			return true
		}
	}
	return false
}

// scatterReason classifies why a route scattered, best-effort, for metrics: a
// non-scatter route has no reason; a scatter with no usable bound leading prefix
// is an unknown route, otherwise the bound key still selected every active shard.
func scatterReason(kind distribution.RouteKind, cons distribution.BoundConstraints) ScatterReason {
	if kind != distribution.RouteScatter {
		return ScatterNone
	}
	if len(cons) == 0 || cons[0].Kind != distribution.DomainFinite {
		return ScatterUnknownRoute
	}
	return ScatterAllShards
}
