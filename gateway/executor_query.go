package gateway

import (
	"context"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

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
		if err := q.validatePreparedParameters(preparedParams); err != nil {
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
				cache.maxWorkerAggregateBytes = entry.maxWorkerAggregateBytes
				cache.physical = entry.physical
				cache.planning = entry.planning
			}
		}
		if bound.useGlobalIndexRead() {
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
			pl.release()
			return res, nil
		}
		pl.release()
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
