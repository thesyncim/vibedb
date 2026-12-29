package gateway

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ErrGlobalIndexResult reports a malformed locator row from an index shard.
// Serving such a result could route a base read to the wrong owner, so the
// gateway fails the complete operation rather than skipping the entry.
var ErrGlobalIndexResult = errors.New("gateway: malformed global-index lookup result")

type globalIndexExecution struct {
	result        *Result
	baseTargets   []distribution.Target
	shardsFanned  int
	routeKind     distribution.RouteKind
	candidateRows int
}

func (bound *BoundPlan) useGlobalIndexRead() bool {
	if bound == nil || bound.globalEmpty {
		return bound != nil && bound.globalEmpty
	}
	if bound.globalIndex == nil {
		return false
	}
	return !boundConstraintsSinglePoint(bound.constraints, bound.spec.Arity)
}

func (bound *BoundPlan) globalIndexExplainRoute(
	profile Profile,
) (distribution.Route, int, int, error) {
	route := distribution.Route{
		Kind: distribution.RouteEmpty, Distribution: bound.distribution,
		RoutingVersion: bound.manifest.Version(),
	}
	if bound.globalEmpty || bound.globalIndex == nil {
		return route, 0, 0, nil
	}
	indexCalls, keyCount, err := bound.globalIndex.planShardCalls(profile)
	if err != nil {
		return distribution.Route{}, 0, 0, err
	}
	baseShards := bound.manifest.ShardCount()
	if bound.globalIndex.program.metadata.Flags&IndexUnique != 0 {
		baseShards = min(baseShards, keyCount)
	}
	for i := 0; i < baseShards; i++ {
		shard, ok := bound.manifest.ShardMetadataAt(i)
		if !ok || shard.LeaderCount == 0 {
			continue
		}
		leader, ok := bound.manifest.ShardLeaderAt(i, 0)
		if !ok {
			continue
		}
		route.Targets = append(route.Targets, distribution.Target{
			Shard: shard.ID, AllocationGeneration: shard.AllocationGeneration,
			ManifestOrdinal: i,
			Endpoint:        leader, OwnershipEpoch: shard.Epoch,
			Role: distribution.RoleLeader,
		})
	}
	if len(route.Targets) == 1 {
		route.Kind = distribution.RouteSingle
	} else if len(route.Targets) > 1 {
		route.Kind = distribution.RouteTargeted
	}
	return route, len(route.Targets) + len(indexCalls), keyCount, nil
}

func admitGlobalIndexTargets(
	count, total int,
	profile Profile,
) (distribution.RouteKind, error) {
	if count == 0 {
		return distribution.RouteEmpty, nil
	}
	if total > 1 && count == total {
		if profile.Policy.Admission == distribution.AdmissionTargetedOnly {
			return 0, distribution.ErrScatterRejected
		}
		return distribution.RouteScatter, nil
	}
	limit := profile.Policy.Limits.MaxTargetShards
	if limit <= 0 {
		limit = distribution.DefaultMaxTargetShards
	}
	if count > limit {
		return 0, &distribution.TargetLimitError{Limit: limit, Count: count}
	}
	if count == 1 {
		return distribution.RouteSingle, nil
	}
	return distribution.RouteTargeted, nil
}

func emptyGlobalIndexExecution(
	bound *BoundPlan,
	shardsFanned int,
	routeKind distribution.RouteKind,
) (globalIndexExecution, error) {
	if bound.emptyReason != "" {
		return globalIndexExecution{}, &PlanError{
			Table: bound.table, Reason: bound.emptyReason,
			cause: ErrDistributedPlanUnsupported,
		}
	}
	result := &Result{Kind: shardservice.ResponseRows}
	if len(bound.aggregates) != 0 {
		pl := &plan{
			aggregates: bound.aggregates, extremeOrders: bound.extremeOrders,
			groupKeys: bound.groupKeys, aggHeaders: bound.aggHeaders,
		}
		result = pl.emptyAggregateResult()
	}
	return globalIndexExecution{result: result, shardsFanned: shardsFanned, routeKind: routeKind}, nil
}

func (e *Executor) prepareGlobalIndexBaseCalls(
	bound *BoundPlan,
	q *Query,
	response *shardservice.ShardResponse,
	profile Profile,
	staleCut hlc.Timestamp,
) ([]shardCall, []distribution.Target, distribution.RouteKind, error) {
	baseCalls, targets, err := globalIndexBaseCalls(bound.globalIndex.program, response, q, profile)
	if err != nil {
		return nil, nil, 0, err
	}
	if !staleCut.IsEmpty() {
		for i := range baseCalls {
			baseCalls[i].req.ReadCut = staleCut
			baseCalls[i].req.ReadAsOf = q.ReadAsOf
		}
	}
	baseKind, err := admitGlobalIndexTargets(len(baseCalls), bound.manifest.ShardCount(), profile)
	if err != nil {
		return nil, nil, 0, err
	}
	if len(baseCalls) > 1 && len(bound.groupKeys) != 0 {
		for i := range baseCalls {
			baseCalls[i].req.PartialAggregate = true
		}
	}
	if len(baseCalls) > 1 && bound.multiReason != "" {
		return nil, nil, 0, &PlanError{
			Table: bound.table, Reason: bound.multiReason,
			cause: ErrDistributedPlanUnsupported,
		}
	}
	return baseCalls, targets, baseKind, nil
}

func (e *Executor) runGlobalIndexBaseCalls(
	ctx context.Context,
	bound *BoundPlan,
	baseCalls []shardCall,
	profile Profile,
	staleCut hlc.Timestamp,
) (*Result, error) {
	if len(baseCalls) == 1 {
		return e.single(ctx, baseCalls[0], profile)
	}
	basePlan := &plan{
		calls: baseCalls, order: bound.order, limit: bound.limit,
		offset: bound.offset, hasLimit: bound.hasLimit,
		aggregates: bound.aggregates, extremeOrders: bound.extremeOrders,
		groupKeys: bound.groupKeys, aggHeaders: bound.aggHeaders,
		readCut: staleCut,
	}
	return e.fanout(ctx, basePlan, profile)
}

// queryGlobalIndex executes a dynamic two-level read cut. It fences and probes
// the independently sharded index first, groups decoded locators by base owner,
// then acquires only those base scopes under the same identity. A conflict
// releases the partial cut and retries from a fresh index snapshot, preventing
// both distributed lock cycles and mixed locator/base generations.
func (e *Executor) queryGlobalIndex(
	ctx context.Context,
	q *Query,
	bound *BoundPlan,
	profile Profile,
) (globalIndexExecution, error) {
	if bound == nil || q == nil {
		return globalIndexExecution{}, &PlanError{
			Reason: "nil global-index read plan", cause: ErrDistributedPlanUnsupported,
		}
	}
	if bound.alwaysReason != "" {
		return globalIndexExecution{}, &PlanError{
			Table: bound.table, Reason: bound.alwaysReason,
			cause: ErrDistributedPlanUnsupported,
		}
	}
	if bound.globalEmpty {
		return emptyGlobalIndexExecution(bound, 0, 0)
	}
	if bound.globalIndex == nil {
		return globalIndexExecution{}, &PlanError{
			Table: bound.table, Reason: "global index key is not fully bound",
			cause: ErrDistributedPlanUnsupported,
		}
	}

	indexCalls, _, err := bound.globalIndex.planShardCalls(profile)
	if err != nil {
		return globalIndexExecution{}, err
	}
	// Both legs of a ReadStale read carry the one cut minted for it.
	var staleCut hlc.Timestamp
	if profile.ReadPolicy == shardservice.ReadStale {
		if q.ReadCutPinned && !q.ReadCut.IsEmpty() {
			if err = profile.ValidateReadStaleness(); err != nil {
				return globalIndexExecution{}, err
			}
			staleCut = q.ReadCut
		} else if staleCut, err = profile.staleReadCut(e.hlcClock(), q.ReadCut); err != nil {
			return globalIndexExecution{}, err
		}
		for i := range indexCalls {
			indexCalls[i].req.ReadCut = staleCut
			indexCalls[i].req.ReadAsOf = q.ReadAsOf
		}
	}
	indexKind, err := admitGlobalIndexTargets(
		len(indexCalls), bound.globalIndex.program.indexManifest.ShardCount(), profile,
	)
	if err != nil {
		return globalIndexExecution{}, err
	}
	if _, native := e.client.(*ReplicatedSQLTransport); native {
		response, lookupErr := e.globalIndexRoundTrip(ctx, indexCalls, profile)
		if lookupErr != nil {
			return globalIndexExecution{}, lookupErr
		}
		baseCalls, targets, baseKind, prepErr := e.prepareGlobalIndexBaseCalls(bound, q, response, profile, staleCut)
		if prepErr != nil {
			return globalIndexExecution{}, prepErr
		}
		if len(baseCalls) == 0 {
			return emptyGlobalIndexExecution(bound, len(indexCalls), indexKind)
		}
		result, queryErr := e.runGlobalIndexBaseCalls(ctx, bound, baseCalls, profile, staleCut)
		if queryErr != nil {
			return globalIndexExecution{}, queryErr
		}
		return globalIndexExecution{
			result: result, baseTargets: targets, shardsFanned: len(baseCalls) + len(indexCalls),
			routeKind: baseKind, candidateRows: len(response.Records),
		}, nil
	}
	for attempt := 0; ; attempt++ {
		id, err := newTransactionID(cryptorand.Reader)
		if err != nil {
			return globalIndexExecution{}, err
		}
		if err := e.acquireReadFencesOnce(ctx, indexCalls, profile, id); err != nil {
			if errors.Is(err, ErrReadFenceBusy) {
				if waitErr := waitReadFenceRetry(ctx, id, attempt); waitErr != nil {
					return globalIndexExecution{}, waitErr
				}
				continue
			}
			return globalIndexExecution{}, err
		}

		for i := range indexCalls {
			indexCalls[i].req.ReadFenceID = id
		}
		response, lookupErr := e.globalIndexRoundTrip(ctx, indexCalls, profile)
		for i := range indexCalls {
			indexCalls[i].req.ReadFenceID = distributedtxn.ID{}
		}
		if lookupErr != nil {
			releaseErr := e.releaseReadFences(ctx, indexCalls, profile, id)
			return globalIndexExecution{}, globalIndexReadError(lookupErr, releaseErr)
		}
		baseCalls, targets, baseKind, prepErr := e.prepareGlobalIndexBaseCalls(bound, q, response, profile, staleCut)
		if prepErr != nil {
			releaseErr := e.releaseReadFences(ctx, indexCalls, profile, id)
			return globalIndexExecution{}, globalIndexReadError(prepErr, releaseErr)
		}
		if len(baseCalls) == 0 {
			if releaseErr := e.releaseReadFences(ctx, indexCalls, profile, id); releaseErr != nil {
				return globalIndexExecution{}, releaseErr
			}
			return emptyGlobalIndexExecution(bound, len(indexCalls), indexKind)
		}

		if err := e.acquireReadFencesOnce(ctx, baseCalls, profile, id); err != nil {
			releaseErr := e.releaseReadFences(ctx, indexCalls, profile, id)
			if errors.Is(err, ErrReadFenceBusy) && releaseErr == nil {
				if waitErr := waitReadFenceRetry(ctx, id, attempt); waitErr != nil {
					return globalIndexExecution{}, waitErr
				}
				continue
			}
			return globalIndexExecution{}, globalIndexReadError(err, releaseErr)
		}
		for i := range baseCalls {
			baseCalls[i].req.ReadFenceID = id
		}
		result, queryErr := e.runGlobalIndexBaseCalls(ctx, bound, baseCalls, profile, hlc.Timestamp{})
		allCalls := make([]shardCall, 0, len(baseCalls)+len(indexCalls))
		allCalls = append(allCalls, baseCalls...)
		allCalls = append(allCalls, indexCalls...)
		releaseErr := e.releaseReadFences(ctx, allCalls, profile, id)
		if queryErr != nil || releaseErr != nil {
			return globalIndexExecution{}, globalIndexReadError(queryErr, releaseErr)
		}
		return globalIndexExecution{
			result: result, baseTargets: targets, shardsFanned: len(baseCalls) + len(indexCalls),
			routeKind: baseKind, candidateRows: len(response.Records),
		}, nil
	}
}

// globalIndexReadError preserves retry classification only when every held
// fence was released successfully. A release failure takes precedence so a
// stale routing refusal cannot trigger another attempt while an uncertain old
// cut remains leased.
func globalIndexReadError(primary, release error) error {
	if release == nil {
		return primary
	}
	if primary == nil {
		return release
	}
	return fmt.Errorf(
		"gateway: global-index read failed (%v) and fence release failed: %w",
		primary, release,
	)
}

type globalIndexLookupGroup struct {
	target  distribution.Target
	address string
	bits    uint8
	scopes  []distributedtxn.IntentScope
	arena   []byte
	ends    []int
}

// planShardCalls expands one fully finite index-key domain under
// the route candidate bound, then groups its locator keys by independently
// sharded index owner. Each owner receives one sorted batch and one shared
// relation snapshot instead of one request per key.
func (bound *boundGlobalIndexRead) planShardCalls(
	profile Profile,
) ([]shardCall, int, error) {
	if bound == nil || bound.program.snapshot == nil || len(bound.constraints) == 0 ||
		len(bound.constraints) != len(bound.program.keyPointers) {
		return nil, 0, ErrGlobalIndexResult
	}
	limit := profile.Policy.Limits.MaxCandidateMappings
	if limit <= 0 {
		limit = distribution.DefaultMaxCandidateMappings
	}
	keyCount := 1
	for i := range bound.constraints {
		domain := bound.constraints[i]
		if domain.Kind != distribution.DomainFinite || len(domain.Values) == 0 {
			return nil, 0, ErrGlobalIndexResult
		}
		if keyCount > limit/len(domain.Values) {
			return nil, 0, &distribution.ExpansionLimitError{Limit: limit}
		}
		keyCount *= len(domain.Values)
	}

	groups := make([]globalIndexLookupGroup, 0,
		min(keyCount, bound.program.indexManifest.ShardCount()))
	var positions bytemap.Table[int]
	positions.Reserve(cap(groups))
	var (
		workspace GlobalIndexWorkspace
		key       [4]distribution.Scalar
		indices   [4]int
	)
	for produced := 0; produced < keyCount; produced++ {
		for ordinal := range bound.constraints {
			key[ordinal] = bound.constraints[ordinal].Values[indices[ordinal]]
		}
		route, err := bound.program.RouteKey(key[:len(bound.constraints)], &workspace)
		if err != nil {
			return nil, 0, err
		}
		position, found := positions.GetString(string(route.IndexTarget.Shard))
		if !found {
			position = len(groups)
			positions.PutString(string(route.IndexTarget.Shard), position)
			groups = append(groups, globalIndexLookupGroup{
				target: route.IndexTarget, address: route.IndexAddress,
				bits: route.IndexBucketBits,
			})
		}
		group := &groups[position]
		group.scopes = append(group.scopes, route.IndexScope)
		group.arena = append(group.arena, route.KeyTuple...)
		group.ends = append(group.ends, len(group.arena))

		for ordinal := len(bound.constraints) - 1; ordinal >= 0; ordinal-- {
			indices[ordinal]++
			if indices[ordinal] < len(bound.constraints[ordinal].Values) {
				break
			}
			indices[ordinal] = 0
		}
	}
	if _, err := admitGlobalIndexTargets(
		len(groups), bound.program.indexManifest.ShardCount(), profile,
	); err != nil {
		return nil, 0, err
	}

	calls := make([]shardCall, len(groups))
	for i := range groups {
		group := &groups[i]
		keys := make([][]byte, len(group.ends))
		start := 0
		for keyOrdinal, end := range group.ends {
			keys[keyOrdinal] = group.arena[start:end:end]
			start = end
		}
		slices.SortFunc(keys, func(a, b []byte) int { return bytes.Compare(a, b) })
		scopes := coalesceIntentScopes(group.scopes)
		if len(scopes) > distributedtxn.MaxIntentScopes {
			group.bits, scopes = wholeShardAccessScope(
				bound.program.indexManifest, group.target, group.bits,
			)
		}
		calls[i] = shardCall{
			target: group.target, address: group.address,
			req: &shardservice.ShardRequest{
				Distribution:         bound.program.indexManifest.Distribution(),
				Shard:                group.target.Shard,
				AllocationGeneration: group.target.AllocationGeneration,
				RoutingVersion:       bound.program.indexManifest.Version(),
				OwnershipEpoch:       group.target.OwnershipEpoch,
				ReadPolicy:           profile.ReadPolicy,
				ExecutionMode:        shardservice.ExecutionReadOnly,
				Deadline:             profile.PerShardDeadline,
				MaxRows:              profile.PerShardRows,
				MaxResultBytes:       profile.PerShardBytes,
				BucketBits:           group.bits,
				AccessScopes:         scopes,
				GlobalIndexLookup: shardservice.GlobalIndexLookupRequest{
					Relation: byteview.Bytes(bound.program.metadata.Relation),
					IndexID:  bound.program.metadata.IndexID, Incarnation: bound.program.metadata.Incarnation,
					KeyTuples: keys, LocatorCount: bound.program.metadata.LocatorCount,
					Unique: bound.program.metadata.Flags&IndexUnique != 0,
				},
			},
		}
	}
	slices.SortFunc(calls, func(a, b shardCall) int {
		if a.target.Shard < b.target.Shard {
			return -1
		}
		if a.target.Shard > b.target.Shard {
			return 1
		}
		return 0
	})
	return calls, keyCount, nil
}

func (e *Executor) globalIndexRoundTrip(
	ctx context.Context,
	calls []shardCall,
	profile Profile,
) (*shardservice.ShardResponse, error) {
	if len(calls) == 0 {
		return nil, ErrGlobalIndexResult
	}
	if len(calls) == 1 {
		requestContext, cancel := context.WithTimeout(ctx, profile.PerShardDeadline)
		defer cancel()
		response, err := e.client.Do(requestContext, calls[0].address, calls[0].req)
		if err != nil {
			return nil, err
		}
		if err := checkAggregate(profile, uint64(len(response.Records)), responseBytes(response)); err != nil {
			return nil, err
		}
		return response, nil
	}
	replies, _, err := e.fanoutResponses(ctx, calls, profile)
	if err != nil {
		return nil, err
	}
	merged := &shardservice.ShardResponse{Kind: shardservice.ResponseRecords, Columns: replies[0].Columns}
	for _, reply := range replies {
		if reply.Kind != shardservice.ResponseRecords {
			return nil, ErrUnmergeableResult
		}
		if !slices.Equal(reply.Columns, merged.Columns) {
			return nil, ErrMergeSchema
		}
		merged.Records = append(merged.Records, reply.Records...)
	}
	return merged, nil
}

func globalIndexBaseCalls(
	program GlobalIndexProgram,
	response *shardservice.ShardResponse,
	query *Query,
	profile Profile,
) ([]shardCall, []distribution.Target, error) {
	if response == nil || response.Kind != shardservice.ResponseRecords ||
		len(response.Columns) != 1 || response.Columns[0].Name != "locator" {
		return nil, nil, ErrGlobalIndexResult
	}
	type baseGroup struct {
		call  shardCall
		arena []byte
		ends  []int
	}
	groups := make([]baseGroup, 0, min(len(response.Records), program.baseManifest.ShardCount()))
	var positions bytemap.Table[int]
	positions.Reserve(cap(groups))
	var workspace GlobalIndexWorkspace
	for rowOrdinal := range response.Records {
		row := response.Records[rowOrdinal]
		if len(row) != 1 || row[0].Null || len(row[0].Bytes) == 0 {
			return nil, nil, fmt.Errorf("%w: row %d", ErrGlobalIndexResult, rowOrdinal)
		}
		route, err := program.RouteLocatorValue(row[0].Bytes, &workspace)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: row %d: %v", ErrGlobalIndexResult, rowOrdinal, err)
		}
		position, found := positions.GetString(string(route.BaseTarget.Shard))
		if !found {
			position = len(groups)
			positions.PutString(string(route.BaseTarget.Shard), position)
			groups = append(groups, baseGroup{call: shardCall{
				target: route.BaseTarget, address: route.BaseAddress,
				req: &shardservice.ShardRequest{
					SQL: query.SQL, Params: query.Params, ParamTypes: query.ParamTypes,
					Distribution:         program.baseManifest.Distribution(),
					Shard:                route.BaseTarget.Shard,
					AllocationGeneration: route.BaseTarget.AllocationGeneration,
					RoutingVersion:       program.baseManifest.Version(),
					OwnershipEpoch:       route.BaseTarget.OwnershipEpoch,
					ReadPolicy:           profile.ReadPolicy,
					ExecutionMode:        shardservice.ExecutionReadOnly,
					Deadline:             profile.PerShardDeadline,
					MaxRows:              profile.PerShardRows, MaxResultBytes: profile.PerShardBytes,
					BucketBits: route.BaseBucketBits,
				},
			}})
		}
		group := &groups[position]
		group.call.req.AccessScopes = append(
			group.call.req.AccessScopes, route.BaseScope,
		)
		group.arena = append(group.arena, route.BasePrimaryKey...)
		group.ends = append(group.ends, len(group.arena))
	}
	calls := make([]shardCall, len(groups))
	for i := range groups {
		group := &groups[i]
		call := &group.call
		call.req.AccessScopes = coalesceIntentScopes(call.req.AccessScopes)
		if len(call.req.AccessScopes) > distributedtxn.MaxIntentScopes {
			call.req.BucketBits, call.req.AccessScopes = wholeShardAccessScope(
				program.baseManifest, call.target, call.req.BucketBits,
			)
		}
		call.req.PrimaryKeyRead.PrimaryPaths = make([][]byte, program.primaryCount)
		for pi := uint8(0); pi < program.primaryCount; pi++ {
			call.req.PrimaryKeyRead.PrimaryPaths[pi] = byteview.Bytes(
				program.metadata.LocatorPaths[program.primaryOrdinals[pi]],
			)
		}
		call.req.PrimaryKeyRead.Keys = make([][]byte, len(group.ends))
		start := 0
		for key := range group.ends {
			end := group.ends[key]
			call.req.PrimaryKeyRead.Keys[key] = group.arena[start:end:end]
			start = end
		}
		slices.SortFunc(call.req.PrimaryKeyRead.Keys, func(a, b []byte) int {
			return bytes.Compare(a, b)
		})
		calls[i] = *call
	}
	slices.SortFunc(calls, func(a, b shardCall) int {
		if a.target.Shard < b.target.Shard {
			return -1
		}
		if a.target.Shard > b.target.Shard {
			return 1
		}
		return 0
	})
	targets := make([]distribution.Target, len(calls))
	for i := range calls {
		targets[i] = calls[i].target
	}
	return calls, targets, nil
}
