package gateway

import (
	"context"
	"fmt"
	"math"
	"slices"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	bootstrap "github.com/thesyncim/vibedb/sql"
)

// distributedPrivate is immutable metadata behind one memo PrivateID. The
// gateway currently has one remote fragment, but the representation naturally
// extends to separately costed join/aggregate fragments and exchanges.
type distributedPrivate struct {
	targets         int
	shards          int
	scanRows        float64
	scanBytes       float64
	outputRows      float64
	finalRows       float64
	reducerGroups   float64
	profile         Profile
	rowBytes        float64
	order           []OrderKey
	aggregates      []bootstrap.AggKind
	groupKeys       []int
	limit           int
	offset          int
	hasLimit        bool
	indexLookup     bool
	disableExchange bool
}

type distributedCostModel struct {
	private map[queryplanner.PrivateID]distributedPrivate
}

func (m *distributedCostModel) IsPhysical(expr queryplanner.Expression) bool {
	return expr.Op == queryplanner.OpRemoteQuery || expr.Op == queryplanner.OpIndexScan ||
		expr.Op == queryplanner.OpFinalAggregate
}

func (m *distributedCostModel) ChildPropertyAlternatives(
	_ *queryplanner.Memo,
	_ queryplanner.GroupID,
	_ queryplanner.ExprID,
	expr queryplanner.Expression,
	_ queryplanner.PhysicalProperties,
) ([][]queryplanner.PhysicalProperties, error) {
	switch expr.Op {
	case queryplanner.OpRemoteQuery, queryplanner.OpIndexScan:
		return [][]queryplanner.PhysicalProperties{nil}, nil
	case queryplanner.OpFinalAggregate:
		alternatives := [][]queryplanner.PhysicalProperties{{{
			Distribution: queryplanner.Distribution{Kind: queryplanner.DistributionAny},
		}}}
		metadata, ok := m.private[expr.Private]
		if ok && len(metadata.groupKeys) != 0 {
			centralMemory := aggregateStateMemory(metadata, metadata.finalRows)
			if centralMemory > float64(metadata.profile.withDefaults().MaxAggregateBytes) {
				alternatives = nil
			}
		}
		if ok && !metadata.indexLookup && !metadata.disableExchange && len(metadata.groupKeys) != 0 && metadata.targets > 1 &&
			aggregateStateMemory(metadata, metadata.reducerGroups) <= float64(metadata.profile.withDefaults().MaxWorkerAggregateBytes) &&
			groupedExchangeFeasible(metadata) {
			alternatives = append(alternatives, []queryplanner.PhysicalProperties{{
				Distribution: queryplanner.Distribution{
					Kind: queryplanner.DistributionHash, Keys: plannerGroupKeys(metadata.groupKeys),
					Partitions: uint32(metadata.targets),
				},
			}})
		}
		return alternatives, nil
	default:
		return nil, nil
	}
}

func (m *distributedCostModel) Provided(
	_ *queryplanner.Memo,
	_ queryplanner.GroupID,
	_ queryplanner.ExprID,
	expr queryplanner.Expression,
	children []*queryplanner.Plan,
) (queryplanner.PhysicalProperties, error) {
	metadata, ok := m.private[expr.Private]
	if !ok {
		return queryplanner.PhysicalProperties{}, fmt.Errorf("missing private metadata %d", expr.Private)
	}
	switch expr.Op {
	case queryplanner.OpRemoteQuery, queryplanner.OpIndexScan:
		distributionProperty := queryplanner.Distribution{Kind: queryplanner.DistributionSingleton, Partitions: 1}
		if metadata.targets > 1 {
			distributionProperty = queryplanner.Distribution{
				Kind: queryplanner.DistributionRandom, Partitions: uint32(metadata.targets),
			}
		}
		return queryplanner.PhysicalProperties{
			Distribution: distributionProperty,
			Ordering:     distributedAccessOrdering(metadata),
		}, nil
	case queryplanner.OpFinalAggregate:
		if len(children) == 1 && children[0].Provided.Distribution.Kind == queryplanner.DistributionHash {
			return queryplanner.PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
		}
		return queryplanner.PhysicalProperties{
			Distribution: queryplanner.Distribution{Kind: queryplanner.DistributionSingleton, Partitions: 1},
		}, nil
	default:
		return queryplanner.PhysicalProperties{}, fmt.Errorf("unknown physical operator %s", expr.Op)
	}
}

func (m *distributedCostModel) LocalCost(
	_ *queryplanner.Memo,
	_ queryplanner.GroupID,
	_ queryplanner.ExprID,
	expr queryplanner.Expression,
	children []*queryplanner.Plan,
) (queryplanner.Cost, error) {
	metadata, ok := m.private[expr.Private]
	if !ok {
		return queryplanner.Cost{}, fmt.Errorf("missing private metadata %d", expr.Private)
	}
	switch expr.Op {
	case queryplanner.OpRemoteQuery, queryplanner.OpIndexScan:
		// Shards execute in parallel, so Startup follows fan-out width while CPU
		// and IO retain total cluster work. Network belongs to the exchange.
		startup := float64(metadata.targets)
		network := 0.0
		if metadata.indexLookup {
			startup++
			network = boundedProduct(max(1, metadata.outputRows), max(16, metadata.rowBytes))
		}
		return queryplanner.Cost{
			Startup: startup,
			CPU:     metadata.scanRows,
			IO:      metadata.scanBytes,
			Network: network,
			Memory:  min(metadata.scanBytes, 1<<20),
		}, nil
	case queryplanner.OpFinalAggregate:
		rows := metadata.outputRows
		width := max(16, metadata.rowBytes)
		network := boundedProduct(rows, width)
		groups, criticalRows := metadata.finalRows, rows
		if len(children) == 1 && children[0].Provided.Distribution.Kind == queryplanner.DistributionHash {
			groups = metadata.reducerGroups
			// Each source emits a group at most once. Even a hot group can
			// contribute only targets partials to a reducer after local combining.
			criticalRows = min(rows, boundedProduct(groups, float64(metadata.targets)))
			network = 0
		}
		memory := aggregateStateMemory(metadata, groups)
		if len(metadata.groupKeys) == 0 {
			memory = boundedProduct(width, float64(len(metadata.aggregates)))
		}
		return queryplanner.Cost{
			CPU:     boundedProduct(criticalRows, float64(len(metadata.aggregates))),
			Network: network, Memory: memory,
		}, nil
	default:
		return queryplanner.Cost{}, fmt.Errorf("unknown physical operator %s", expr.Op)
	}
}

func (m *distributedCostModel) Enforcers(
	memo *queryplanner.Memo,
	group queryplanner.GroupID,
	provided queryplanner.PhysicalProperties,
	required queryplanner.PhysicalProperties,
) ([]queryplanner.EnforcerChain, error) {
	logical, ok := memo.Logical(group)
	if !ok {
		return nil, queryplanner.ErrInvalidMemo
	}
	rows := logical.Rows.Normalize(1000).Upper
	width := logical.RowBytes.Normalize(128).Upper
	if rows < 0 || width < 0 {
		return nil, queryplanner.ErrInvalidStatistics
	}
	if required.Distribution.Kind == queryplanner.DistributionHash &&
		(provided.Distribution.Kind != required.Distribution.Kind ||
			provided.Distribution.Partitions != required.Distribution.Partitions ||
			!slices.Equal(provided.Distribution.Keys, required.Distribution.Keys)) {
		partitions := max(1, float64(required.Distribution.Partitions))
		return []queryplanner.EnforcerChain{{{
			Op:       queryplanner.OpRepartition,
			Provided: queryplanner.PhysicalProperties{Distribution: required.Distribution},
			Cost: queryplanner.Cost{
				CPU: rows / partitions, Network: boundedProduct(rows, width),
				Memory: boundedProduct(width, partitions),
			},
		}}}, nil
	}
	if required.Distribution.Kind == queryplanner.DistributionSingleton &&
		provided.Distribution.Kind != queryplanner.DistributionSingleton {
		if len(required.Ordering) != 0 && orderingPrefix(provided.Ordering, required.Ordering) {
			return []queryplanner.EnforcerChain{{{
				Op: queryplanner.OpMergeGather,
				Provided: queryplanner.PhysicalProperties{
					Distribution: required.Distribution, Ordering: required.Ordering,
				},
				Cost: queryplanner.Cost{
					CPU:     boundedProduct(rows, math.Log2(max(2, float64(provided.Distribution.Partitions)))),
					Network: boundedProduct(rows, width),
					Memory:  boundedProduct(width, max(1, float64(provided.Distribution.Partitions))),
				},
			}}}, nil
		}
		gather := queryplanner.Enforcer{
			Op: queryplanner.OpGather,
			Provided: queryplanner.PhysicalProperties{
				Distribution: required.Distribution,
			},
			Cost: queryplanner.Cost{CPU: rows, Network: boundedProduct(rows, width), Memory: m.gatherMemory(rows, width)},
		}
		if len(required.Ordering) == 0 {
			return []queryplanner.EnforcerChain{{gather}}, nil
		}
		sort := m.sortEnforcer(rows, width, required)
		return []queryplanner.EnforcerChain{{gather, sort}}, nil
	}
	if provided.Distribution.Kind == queryplanner.DistributionSingleton &&
		!orderingPrefix(provided.Ordering, required.Ordering) {
		return []queryplanner.EnforcerChain{{m.sortEnforcer(rows, width, required)}}, nil
	}
	return nil, nil
}

func plannerGroupKeys(keys []int) []queryplanner.ColumnID {
	out := make([]queryplanner.ColumnID, len(keys))
	for i := range keys {
		out[i] = queryplanner.ColumnID(keys[i])
	}
	return out
}

func orderingPrefix(provided, required []queryplanner.OrderingColumn) bool {
	if len(required) > len(provided) {
		return false
	}
	for i := range required {
		if provided[i] != required[i] {
			return false
		}
	}
	return true
}

func plannerOrdering(order []OrderKey) []queryplanner.OrderingColumn {
	if len(order) == 0 {
		return nil
	}
	out := make([]queryplanner.OrderingColumn, len(order))
	for i := range order {
		direction := queryplanner.Ascending
		if order[i].Desc {
			direction = queryplanner.Descending
		}
		out[i] = queryplanner.OrderingColumn{
			Column: queryplanner.ColumnID(order[i].Column), Direction: direction,
			NullsFirst: order[i].NullsFirst(),
		}
	}
	return out
}

func optimizeDistributedPlan(
	ctx context.Context,
	snap *Snapshot,
	bound *BoundPlan,
	route distribution.Route,
	profile Profile,
) (*queryplanner.Plan, queryplanner.OptimizerStatistics, error) {
	return optimizeDistributedAccessPlan(
		ctx, snap, bound, route, profile,
		queryplanner.OpLogicalRemoteQuery, queryplanner.OpRemoteQuery, false, -1,
	)
}

func optimizeGlobalIndexPlan(
	ctx context.Context,
	snap *Snapshot,
	bound *BoundPlan,
	route distribution.Route,
	profile Profile,
	candidateRows int,
) (*queryplanner.Plan, queryplanner.OptimizerStatistics, error) {
	return optimizeDistributedAccessPlan(
		ctx, snap, bound, route, profile,
		queryplanner.OpLogicalScan, queryplanner.OpIndexScan, true, candidateRows,
	)
}

func optimizeDistributedAccessPlan(
	ctx context.Context,
	snap *Snapshot,
	bound *BoundPlan,
	route distribution.Route,
	profile Profile,
	logicalAccess queryplanner.Operator,
	physicalAccess queryplanner.Operator,
	indexLookup bool,
	candidateRows int,
) (*queryplanner.Plan, queryplanner.OptimizerStatistics, error) {
	const privateID queryplanner.PrivateID = 1
	scanRows, scanBytes, outputRows, rowBytes := snap.distributedEstimates(bound, route)
	if indexLookup && candidateRows >= 0 {
		scanRows = float64(candidateRows)
		scanBytes = boundedProduct(scanRows, max(1, rowBytes))
		outputRows = min(outputRows, scanRows)
	}
	metadata := distributedPrivate{
		targets: len(route.Targets), shards: bound.manifest.ShardCount(), profile: profile,
		scanRows: scanRows, scanBytes: scanBytes, outputRows: outputRows, rowBytes: rowBytes,
		order: bound.order, aggregates: bound.aggregates, groupKeys: bound.groupKeys,
		limit:       bound.limit,
		offset:      bound.offset,
		hasLimit:    bound.hasLimit,
		indexLookup: indexLookup,
	}
	if bound.hasLimit && len(bound.aggregates) == 0 {
		perShardCap := boundedAdd(float64(bound.limit), float64(bound.offset))
		metadata.outputRows = min(outputRows,
			boundedProduct(perShardCap, float64(max(1, len(route.Targets)))))
	}
	if len(bound.aggregates) != 0 {
		if len(bound.groupKeys) == 0 {
			metadata.outputRows = float64(len(route.Targets))
		}
		metadata.rowBytes = max(metadata.rowBytes, float64(len(bound.aggregates))*16)
	}
	metadata.finalRows = metadata.outputRows
	if len(bound.groupKeys) != 0 {
		metadata.outputRows, metadata.finalRows, _, _ = snap.distributedGroupEstimates(bound, route, outputRows)
		metadata.reducerGroups = hashPartitionGroupUpper(metadata.finalRows, max(1, metadata.targets))
		// Homogeneous RF3 distributions execute OpRepartition through
		// fanoutReplicatedRepartitionGrouped; keep exchange disabled only if a
		// route mixes replicated and non-replicated shards.
		replicatedCount := 0
		for _, target := range route.Targets {
			if _, ok := snap.replicatedShardAt(route.Distribution, target.Shard); ok {
				replicatedCount++
			}
		}
		if replicatedCount > 0 && replicatedCount < len(route.Targets) {
			metadata.disableExchange = true
		}
	}
	// Lock-free-read Clock-LRU cache for aggregate / GROUP BY physical plans.
	// The cache key includes cluster/catalog identity, exact targets, row and
	// memory budgets, and the computed cardinality/width/group estimates so
	// admission decisions can never bleed across clusters, profiles,
	// partitions, or statistics catalogs.
	isAggregateShape := len(bound.aggregates) != 0 || len(bound.groupKeys) != 0
	var aggCacheKey distributedPlanCacheKey
	if isAggregateShape && snap != nil {
		effProfile := profile.withDefaults()
		aggCacheKey = distributedPlanCacheKey{
			catalogDigest:           snap.catalogDigest(route),
			generation:              snap.Generation(),
			table:                   bound.table,
			tablesDigest:            tablesDigest(bound.tables),
			routeKind:               route.Kind,
			targetsDigest:           targetsDigest(route.Targets),
			targetCount:             len(route.Targets),
			maxAggregateRows:        effProfile.MaxAggregateRows,
			maxAggregateBytes:       effProfile.MaxAggregateBytes,
			maxWorkerAggregateBytes: effProfile.MaxWorkerAggregateBytes,
			statDigest:              bound.distributedMetadataDigest(metadata),
			logicalAccess:           logicalAccess,
			physicalAccess:          physicalAccess,
			indexLookup:             indexLookup,
			candidateRows:           candidateRows,
		}
		if cachedPlan, cachedStats, hit := sharedAggregatePlanCache.get(aggCacheKey); hit {
			return cachedPlan, cachedStats, nil
		}
	}
	// Fast path for 1-group non-aggregate queries without exchange choices:
	// compute the exact physical access plan directly without allocating a
	// Cascades Memo, maphash seed, or search maps.
	if !isAggregateShape {
		if plan, stats, err, handled := optimizeSingleGroupAccessFastPath(ctx, physicalAccess, privateID, metadata, profile); handled {
			return plan, stats, err
		}
	}
	memo := queryplanner.NewMemo(queryplanner.Limits{})
	remoteLogical := queryplanner.LogicalProperties{
		Rows:     queryplanner.ExactEstimate(metadata.outputRows),
		RowBytes: queryplanner.ExactEstimate(metadata.rowBytes),
	}
	remoteGroup, err := memo.NewGroup(remoteLogical)
	if err != nil {
		return nil, queryplanner.OptimizerStatistics{}, err
	}
	if _, _, err := memo.Add(remoteGroup, queryplanner.Expression{
		Op: logicalAccess, Private: privateID,
	}); err != nil {
		return nil, queryplanner.OptimizerStatistics{}, err
	}
	root := remoteGroup
	if len(bound.aggregates) != 0 && len(route.Targets) > 1 && !bound.groupLocal {
		finalRows := metadata.finalRows
		if len(bound.groupKeys) == 0 {
			finalRows = 1
		}
		root, err = memo.NewGroup(queryplanner.LogicalProperties{
			Rows:     queryplanner.ExactEstimate(finalRows),
			RowBytes: queryplanner.ExactEstimate(metadata.rowBytes),
		})
		if err != nil {
			return nil, queryplanner.OptimizerStatistics{}, err
		}
		if _, _, err := memo.Add(root, queryplanner.Expression{
			Op: queryplanner.OpLogicalAggregate, Private: privateID,
			Children: []queryplanner.GroupID{remoteGroup},
		}); err != nil {
			return nil, queryplanner.OptimizerStatistics{}, err
		}
	}
	rules := []queryplanner.Rule{
		queryplanner.FuncRule{
			RuleName: "implement-distributed-access", RulePhase: queryplanner.ImplementPhase,
			MatchFunc: func(_ *queryplanner.Memo, _ queryplanner.GroupID, _ queryplanner.ExprID, expr queryplanner.Expression) bool {
				return expr.Op == logicalAccess
			},
			ApplyFunc: func(call *queryplanner.RuleCall) error {
				expr := call.Expr()
				expr.Op = physicalAccess
				_, _, err := call.Yield(expr)
				return err
			},
		},
		queryplanner.FuncRule{
			RuleName: "implement-final-aggregate", RulePhase: queryplanner.ImplementPhase,
			MatchFunc: func(_ *queryplanner.Memo, _ queryplanner.GroupID, _ queryplanner.ExprID, expr queryplanner.Expression) bool {
				return expr.Op == queryplanner.OpLogicalAggregate
			},
			ApplyFunc: func(call *queryplanner.RuleCall) error {
				expr := call.Expr()
				expr.Op = queryplanner.OpFinalAggregate
				_, _, err := call.Yield(expr)
				return err
			},
		},
	}
	required := queryplanner.PhysicalProperties{
		Distribution: queryplanner.Distribution{Kind: queryplanner.DistributionSingleton, Partitions: 1},
	}
	if len(bound.aggregates) == 0 || len(bound.groupKeys) != 0 {
		required.Ordering = plannerOrdering(bound.order)
	}
	optimizer := queryplanner.Optimizer{
		Memo: memo, Rules: rules,
		Model:     &distributedCostModel{private: map[queryplanner.PrivateID]distributedPrivate{privateID: metadata}},
		Objective: queryplanner.Objective{MaxMemory: float64(profile.withDefaults().MaxAggregateBytes)},
	}
	plan, err := optimizer.Optimize(ctx, root, required)
	if err == nil && isAggregateShape && snap != nil && plan != nil {
		sharedAggregatePlanCache.put(aggCacheKey, plan, optimizer.Statistics())
	}
	return plan, optimizer.Statistics(), err
}

func finiteNonNegativeFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

func validDistributedCost(c queryplanner.Cost) bool {
	return finiteNonNegativeFloat(c.Startup) &&
		finiteNonNegativeFloat(c.CPU) &&
		finiteNonNegativeFloat(c.IO) &&
		finiteNonNegativeFloat(c.Network) &&
		finiteNonNegativeFloat(c.Memory)
}

// optimizeSingleGroupAccessFastPath selects the exact same physical plan, cost,
// memory admission outcome, and planning statistics as the full Cascades Memo
// path for 1-group non-aggregate queries (OpRemoteQuery / OpIndexScan,
// optionally wrapped by OpGather / OpMergeGather), without allocating a Memo,
// maphash seed, rule slices, or search maps. Any invalid float/property input
// falls back to the full Memo path so planner error types remain identical.
func optimizeSingleGroupAccessFastPath(
	ctx context.Context,
	physicalAccess queryplanner.Operator,
	privateID queryplanner.PrivateID,
	metadata distributedPrivate,
	profile Profile,
) (*queryplanner.Plan, queryplanner.OptimizerStatistics, error, bool) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, queryplanner.OptimizerStatistics{}, err, true
		}
	}
	rows := queryplanner.ExactEstimate(metadata.outputRows).Normalize(1000).Upper
	width := queryplanner.ExactEstimate(metadata.rowBytes).Normalize(128).Upper
	if !finiteNonNegativeFloat(rows) || !finiteNonNegativeFloat(width) {
		return nil, queryplanner.OptimizerStatistics{}, nil, false
	}

	ordering := plannerOrdering(metadata.order)
	required := queryplanner.PhysicalProperties{
		Distribution: queryplanner.Distribution{Kind: queryplanner.DistributionSingleton, Partitions: 1},
		Ordering:     ordering,
	}
	if err := required.Validate(); err != nil {
		return nil, queryplanner.OptimizerStatistics{}, nil, false
	}

	distProp := queryplanner.Distribution{Kind: queryplanner.DistributionSingleton, Partitions: 1}
	if metadata.targets > 1 {
		distProp = queryplanner.Distribution{
			Kind:       queryplanner.DistributionRandom,
			Partitions: uint32(metadata.targets),
		}
	}
	provided := queryplanner.PhysicalProperties{
		Distribution: distProp,
		Ordering:     ordering,
	}

	startup := float64(metadata.targets)
	network := 0.0
	if metadata.indexLookup {
		startup++
		network = boundedProduct(max(1, metadata.outputRows), max(16, metadata.rowBytes))
	}
	baseCost := queryplanner.Cost{
		Startup: startup,
		CPU:     metadata.scanRows,
		IO:      metadata.scanBytes,
		Network: network,
		Memory:  min(metadata.scanBytes, 1<<20),
	}
	if !validDistributedCost(baseCost) {
		return nil, queryplanner.OptimizerStatistics{}, nil, false
	}

	maxMemory := float64(profile.withDefaults().MaxAggregateBytes)
	stats := queryplanner.OptimizerStatistics{
		Memo: queryplanner.MemoStatistics{
			Groups:           1,
			Expressions:      2,
			RuleApplications: 1,
		},
		PhysicalAlternatives: 1,
		PropertyStates:       1,
		PropertyCacheEntries: 1,
		PlanNodes:            1,
		PeakSearchDepth:      1,
	}

	base := &queryplanner.Plan{
		Group:      0,
		Expr:       1,
		Expression: queryplanner.Expression{Op: physicalAccess, Private: privateID},
		Provided:   provided,
		Cost:       baseCost,
	}

	// Single-target (or 0-target) route already provides DistributionSingleton
	// and exact ordering, so no enforcer is needed.
	if provided.Distribution.Kind == queryplanner.DistributionSingleton {
		if maxMemory > 0 && baseCost.Memory > maxMemory {
			stats.MemoryRejected = 1
			return nil, stats, fmt.Errorf("%w: group 0 requires %s", queryplanner.ErrNoPlan, required.String()), true
		}
		return base, stats, nil, true
	}

	// Multi-target route: wrap in OpMergeGather when ordered or OpGather when unordered.
	var (
		enforcerOp       queryplanner.Operator
		enforcerProvided queryplanner.PhysicalProperties
		enforcerCost     queryplanner.Cost
	)
	if len(required.Ordering) != 0 {
		enforcerOp = queryplanner.OpMergeGather
		enforcerProvided = required
		enforcerCost = queryplanner.Cost{
			CPU:     boundedProduct(rows, math.Log2(max(2, float64(provided.Distribution.Partitions)))),
			Network: boundedProduct(rows, width),
			Memory:  boundedProduct(width, max(1, float64(provided.Distribution.Partitions))),
		}
	} else {
		enforcerOp = queryplanner.OpGather
		enforcerProvided = queryplanner.PhysicalProperties{Distribution: required.Distribution}
		enforcerCost = queryplanner.Cost{
			CPU:     rows,
			Network: boundedProduct(rows, width),
			Memory:  width,
		}
	}
	composedCost := baseCost.Plus(enforcerCost)
	if !validDistributedCost(enforcerCost) || !validDistributedCost(composedCost) {
		return nil, queryplanner.OptimizerStatistics{}, nil, false
	}
	stats.EnforcerPlans = 1
	stats.EnforcerSteps = 1
	stats.PlanNodes = 2
	if maxMemory > 0 && composedCost.Memory > maxMemory {
		stats.MemoryRejected = 1
		return nil, stats, fmt.Errorf("%w: group 0 requires %s", queryplanner.ErrNoPlan, required.String()), true
	}
	plan := &queryplanner.Plan{
		Group:      0,
		Expr:       queryplanner.NoExpr,
		Expression: queryplanner.Expression{Op: enforcerOp, Children: []queryplanner.GroupID{0}},
		Children:   []*queryplanner.Plan{base},
		Provided:   enforcerProvided,
		Cost:       composedCost,
	}
	return plan, stats, nil, true
}

func (bound *BoundPlan) distributedMetadataDigest(m distributedPrivate) uint64 {
	h := bound.statDigest()
	h = fnv1aMix(h, math.Float64bits(m.scanRows))
	h = fnv1aMix(h, math.Float64bits(m.scanBytes))
	h = fnv1aMix(h, math.Float64bits(m.outputRows))
	h = fnv1aMix(h, math.Float64bits(m.finalRows))
	h = fnv1aMix(h, math.Float64bits(m.reducerGroups))
	h = fnv1aMix(h, math.Float64bits(m.rowBytes))
	h = fnv1aMix(h, uint64(m.shards))
	if m.disableExchange {
		h = fnv1aMix(h, 1)
	}
	return h
}
