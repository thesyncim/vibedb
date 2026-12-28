package gateway

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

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
		pooledScratch := planBindScratchPool.Get()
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
		if err := snap.rejectReplicatedGlobalIndexSQLTargets(bound); err != nil {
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
			if err := snap.rejectReplicatedGlobalIndexSQLTargets(bound); err != nil {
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
	bucketBits, accessScopes := bound.accessScopes(targets[0])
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
	r := e.routers.Get()
	route, err := r.Route(bound.constraints, mapper, bound.manifest,
		distribution.NewRoutePolicy(distribution.AdmissionTargetedOnly, distribution.RouteLimits{}))
	e.routers.Put(r)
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
