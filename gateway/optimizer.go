package gateway

import (
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	queryplanner "github.com/thesyncim/vibedb/planner"
	bootstrap "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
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
			NullsFirst: order[i].Nulls == bootstrap.WindowNullsFirst || (order[i].Nulls == bootstrap.WindowNullsDefault && !order[i].Desc),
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
	scanRows, scanBytes, outputRows, rowBytes := distributedEstimates(snap, bound, route)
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
		metadata.outputRows, metadata.finalRows, _, _ = distributedGroupEstimates(snap, bound, route, outputRows)
		metadata.reducerGroups = hashPartitionGroupUpper(metadata.finalRows, max(1, metadata.targets))
		for _, target := range route.Targets {
			if _, ok := snap.replicatedShardAt(route.Distribution, target.Shard); ok {
				metadata.disableExchange = true
				break
			}
		}
	}
	// Lock-free Clock-LRU cache for aggregate / GROUP BY physical plans.
	// The cache key includes exact targets, memory budgets, and the computed
	// cardinality/width/group estimates so admission decisions can never bleed
	// across profiles, partitions, or statistics catalogs.
	isAggregateShape := len(bound.aggregates) != 0 || len(bound.groupKeys) != 0
	var aggCacheKey distributedPlanCacheKey
	if isAggregateShape && snap != nil {
		effProfile := profile.withDefaults()
		aggCacheKey = distributedPlanCacheKey{
			generation:              snap.Generation(),
			table:                   bound.table,
			tablesDigest:            tablesDigest(bound.tables),
			routeKind:               route.Kind,
			targetsDigest:           targetsDigest(route.Targets),
			targetCount:             len(route.Targets),
			maxAggregateBytes:       effProfile.MaxAggregateBytes,
			maxWorkerAggregateBytes: effProfile.MaxWorkerAggregateBytes,
			statDigest:              distributedMetadataDigest(bound, metadata),
			logicalAccess:           logicalAccess,
			physicalAccess:          physicalAccess,
			indexLookup:             indexLookup,
			candidateRows:           candidateRows,
		}
		if cachedPlan, cachedStats, hit := sharedAggregatePlanCache.get(aggCacheKey); hit {
			return cachedPlan, cachedStats, nil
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

func distributedMetadataDigest(bound *BoundPlan, m distributedPrivate) uint64 {
	const prime64 = 1099511628211
	h := boundPlanStatDigest(bound)
	mix := func(v uint64) { h = (h ^ v) * prime64 }
	mix(math.Float64bits(m.scanRows))
	mix(math.Float64bits(m.scanBytes))
	mix(math.Float64bits(m.outputRows))
	mix(math.Float64bits(m.finalRows))
	mix(math.Float64bits(m.reducerGroups))
	mix(math.Float64bits(m.rowBytes))
	mix(uint64(m.shards))
	if m.disableExchange {
		mix(1)
	}
	return h
}

// optimizeCoordinatorJoinPlan builds a JoinHypergraph from a multi-table
// SELECT statement using Snapshot placements, shard counts, global indexes,
// and StatisticsCatalog metadata, then runs DPhyp (or GOO fallback for >16
// tables) to produce a costed bushy distributed join plan.
func optimizeCoordinatorJoinPlan(
	snap *Snapshot,
	stmt *bootstrap.SelectStmt,
	profile Profile,
) (queryplanner.JoinTreePlan, bool) {
	if snap == nil || stmt == nil || stmt.Set != nil || len(stmt.From) < 2 {
		return queryplanner.JoinTreePlan{}, false
	}
	n := len(stmt.From)
	rels := make([]queryplanner.JoinRelationSpec, n)
	for i, ref := range stmt.From {
		if ref.Kind != bootstrap.RelationCollection || ref.Name == "" {
			return queryplanner.JoinTreePlan{}, false
		}
		spec := queryplanner.JoinRelationSpec{
			Name:     ref.Name,
			RowBytes: 128,
		}
		if placement, _, manifest, ok := snap.plannerTableFor(ref.Name); ok {
			shards := uint32(max(1, manifest.ShardCount()))
			spec.ShardCount = shards
			distCols := make([]string, 0, len(placement.Columns))
			for _, p := range placement.Columns {
				distCols = append(distCols, stripLeadingSlash(p))
			}
			spec.DistKeyCols = distCols
			if shards > 1 && len(distCols) > 0 {
				spec.Distribution = queryplanner.Distribution{
					Kind:       queryplanner.DistributionHash,
					Partitions: shards,
				}
			} else if shards > 1 {
				spec.Distribution = queryplanner.Distribution{
					Kind:       queryplanner.DistributionRandom,
					Partitions: shards,
				}
			} else {
				spec.Distribution = queryplanner.Distribution{
					Kind:       queryplanner.DistributionSingleton,
					Partitions: 1,
				}
			}
		}
		if ts, ok := snap.Statistics(ref.Name); ok {
			spec.TableStat = ts
			spec.HasTableStat = true
			spec.RowBytes = max(16, ts.RowBytes().Normalize(128).Value)
			colPaths := ts.AppendColumnPaths(nil)
			jts := queryplanner.BuildJoinTableStatsFromCatalog(ts, colPaths)
			// Also normalize column names without leading "/" for AST path matching.
			for ci := range jts.Columns {
				jts.Columns[ci].Name = stripLeadingSlash(jts.Columns[ci].Name)
			}
			spec.Stats = jts
			spec.HasStats = true
		}
		// Attach local single-table filter hints from WHERE for cardinality estimation.
		spec.Filters = extractCoordinatorFilterHints(stmt.Where, i)
		rels[i] = spec
	}

	// Build initial operator tree from FROM[0] left-associated with FROM[1..N-1],
	// then convert via Moerkotte & Neumann CD-C into a conflict-aware hypergraph.
	tree := &queryplanner.JoinInputTree{IsLeaf: true, RelIdx: 0}
	for i := 1; i < n; i++ {
		ref := stmt.From[i]
		jt := mapSQLJoinType(ref.Join)
		var preds []queryplanner.JoinEdgeInput
		if ref.On != nil {
			for _, key := range ref.On.Keys {
				if key.Left == nil || key.Right == nil || len(key.Left.Segments) == 0 || len(key.Right.Segments) == 0 {
					continue
				}
				preds = append(preds, queryplanner.JoinEdgeInput{
					Left:     key.Left.Source,
					Right:    key.Right.Source,
					LeftCol:  key.Left.Segments[0].Key,
					RightCol: key.Right.Segments[0].Key,
				})
			}
		}
		// Also extract equijoin predicates from WHERE for INNER/CROSS joins.
		if jt == queryplanner.JoinInner || jt == queryplanner.JoinCross {
			whereEdges := extractCoordinatorJoinEdgesForSource(stmt.Where, i)
			if len(whereEdges) > 0 {
				preds = append(preds, whereEdges...)
				jt = queryplanner.JoinInner
			}
		}
		tree = &queryplanner.JoinInputTree{
			JoinType:           jt,
			Left:               tree,
			Right:              &queryplanner.JoinInputTree{IsLeaf: true, RelIdx: i},
			Predicates:         preds,
			NullRejectingLeft:  len(preds) > 0,
			NullRejectingRight: len(preds) > 0,
		}
	}

	hg := queryplanner.BuildHypergraphFromTree(rels, tree)
	effProfile := profile.withDefaults()
	hg.Objective = queryplanner.DefaultObjective()
	hg.Objective.MaxMemory = float64(effProfile.MaxAggregateBytes)
	return queryplanner.PlanJoinTree(hg), true
}

func stripLeadingSlash(path string) string {
	if len(path) > 0 && path[0] == '/' {
		return path[1:]
	}
	return path
}

func mapSQLJoinType(j bootstrap.JoinKind) queryplanner.JoinType {
	switch j {
	case bootstrap.JoinInner:
		return queryplanner.JoinInner
	case bootstrap.JoinLeft:
		return queryplanner.JoinLeft
	case bootstrap.JoinRight:
		return queryplanner.JoinRight
	case bootstrap.JoinFull:
		return queryplanner.JoinFull
	case bootstrap.JoinCross:
		return queryplanner.JoinCross
	default:
		return queryplanner.JoinInner
	}
}

func extractCoordinatorFilterHints(expr *bootstrap.Expr, source int) []queryplanner.JoinFilterHint {
	if expr == nil {
		return nil
	}
	if expr.Kind == bootstrap.ExprAnd {
		var out []queryplanner.JoinFilterHint
		for _, k := range expr.Kids {
			out = append(out, extractCoordinatorFilterHints(k, source)...)
		}
		return out
	}
	if expr.Path == nil || expr.Path.Source != source || len(expr.Path.Segments) != 1 || expr.RightPath != nil || expr.Subquery != nil {
		return nil
	}
	col := expr.Path.Segments[0].Key
	switch expr.Kind {
	case bootstrap.ExprCompare:
		valJSON := operandHintJSON(expr.Value)
		switch expr.Op {
		case bootstrap.OpEq:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterEq, LowerJSON: valJSON}}
		case bootstrap.OpNe:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterNeq}}
		case bootstrap.OpLt:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterLt, UpperJSON: valJSON}}
		case bootstrap.OpLe:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterLte, UpperJSON: valJSON}}
		case bootstrap.OpGt:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterGt, LowerJSON: valJSON}}
		case bootstrap.OpGe:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterGte, LowerJSON: valJSON}}
		}
	case bootstrap.ExprIn:
		if !expr.Negated {
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterIn, InCount: len(expr.List)}}
		}
	case bootstrap.ExprIsNull:
		if expr.Negated {
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterIsNotNull}}
		}
		return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterIsNull}}
	}
	return nil
}

func operandHintJSON(op bootstrap.Operand) string {
	switch op.Kind {
	case bootstrap.OperandString:
		return `"` + op.Text + `"`
	case bootstrap.OperandNumber:
		return op.Text
	default:
		return ""
	}
}

func extractCoordinatorJoinEdgesForSource(expr *bootstrap.Expr, rightSource int) []queryplanner.JoinEdgeInput {
	if expr == nil {
		return nil
	}
	if expr.Kind == bootstrap.ExprAnd {
		var out []queryplanner.JoinEdgeInput
		for _, k := range expr.Kids {
			out = append(out, extractCoordinatorJoinEdgesForSource(k, rightSource)...)
		}
		return out
	}
	if expr.Kind == bootstrap.ExprCompare && expr.Op == bootstrap.OpEq &&
		expr.Path != nil && expr.RightPath != nil &&
		len(expr.Path.Segments) == 1 && len(expr.RightPath.Segments) == 1 {
		l, r := expr.Path, expr.RightPath
		if l.Source == rightSource && r.Source < rightSource {
			l, r = r, l
		}
		if l.Source < rightSource && r.Source == rightSource {
			return []queryplanner.JoinEdgeInput{{
				Left:     l.Source,
				Right:    r.Source,
				LeftCol:  l.Segments[0].Key,
				RightCol: r.Segments[0].Key,
			}}
		}
	}
	return nil
}

func distributedEstimates(
	snap *Snapshot,
	bound *BoundPlan,
	route distribution.Route,
) (scanRows, scanBytes, outputRows, rowBytes float64) {
	tableCount := len(bound.tables)
	if tableCount == 0 {
		tableCount = 1
	}
	var (
		drivingRows       float64
		drivingTableRows  float64
		joinExpansion     = 1.0
		drivingStatistics TableStatistic
		hasDrivingStats   bool
	)
	for tableIndex := 0; tableIndex < tableCount; tableIndex++ {
		table := bound.table
		if len(bound.tables) != 0 {
			table = bound.tables[tableIndex]
		}
		selectedRows, tableRows, width, statistics, hasStatistics :=
			routedTableEstimates(snap, table, route)
		scanRows = boundedAdd(scanRows, selectedRows)
		scanBytes = boundedAdd(scanBytes, boundedProduct(selectedRows, width))
		rowBytes = boundedAdd(rowBytes, width)
		if tableIndex == 0 {
			drivingRows, drivingTableRows = selectedRows, tableRows
			drivingStatistics, hasDrivingStats = statistics, hasStatistics
		} else {
			// Colocation proves where a join executes, not uniqueness. Without
			// published join-key correlation, product cardinality is the safe
			// upper bound; max(1, rows) also preserves LEFT-join output.
			joinExpansion = boundedProduct(joinExpansion, max(1, selectedRows))
		}
	}
	rowBytes = max(1, rowBytes)
	if len(route.Targets) == 0 {
		return 0, 0, 0, rowBytes
	}
	outputRows = boundedProduct(drivingRows, joinExpansion)
	if !hasDrivingStats {
		return scanRows, scanBytes, outputRows, rowBytes
	}

	placement, _, _, placed := snap.plannerTableFor(bound.table)
	if !placed {
		return scanRows, scanBytes, outputRows, rowBytes
	}
	var inlineSelectivities [8]float64
	selectivities := inlineSelectivities[:0]
	domains, paths := bound.constraints, placement.Columns
	if len(bound.statConstraints) != 0 {
		domains, paths = bound.statConstraints, bound.statPaths
	}
	if len(domains) > len(inlineSelectivities) {
		selectivities = make([]float64, 0, len(domains))
	}
	if joint, ok := boundJointSelectivity(drivingStatistics, paths, domains); ok {
		return scanRows, scanBytes, boundedProduct(min(drivingRows, boundedProduct(drivingTableRows, joint.Upper)), joinExpansion), rowBytes
	}
	var scalarScratch [256]byte
	for ordinal, domain := range domains {
		if domain.Kind == distribution.DomainEmpty {
			return scanRows, scanBytes, 0, rowBytes
		}
		if domain.Kind != distribution.DomainFinite || ordinal >= len(paths) {
			continue
		}
		column, exists := drivingStatistics.Column(paths[ordinal])
		if !exists {
			continue
		}
		selectivity := 0.0
		complete := true
		for _, value := range domain.Values {
			canonical, valid := appendBoundStatisticScalar(scalarScratch[:0], value)
			if !valid {
				complete = false
				break
			}
			selectivity += column.EqualitySelectivityEstimateBytes(canonical).Upper
		}
		if complete {
			selectivities = append(selectivities, min(1, selectivity))
		}
	}
	if len(selectivities) != 0 {
		// Exponential backoff applies the strongest predicate fully and reduces
		// the independence assumption for each additional key correlation.
		slices.Sort(selectivities)
		combined, exponent := 1.0, 1.0
		for _, selectivity := range selectivities {
			combined *= math.Pow(selectivity, exponent)
			exponent *= .5
		}
		drivingOutput := min(drivingRows, boundedProduct(drivingTableRows, combined))
		outputRows = boundedProduct(drivingOutput, joinExpansion)
	}
	return scanRows, scanBytes, outputRows, rowBytes
}

func routedTableEstimates(
	snap *Snapshot,
	table string,
	route distribution.Route,
) (selectedRows, tableRows, rowBytes float64, statistics TableStatistic, ok bool) {
	fallbackRows := boundedProduct(1000, float64(len(route.Targets)))
	rowBytes = 128
	statistics, ok = snap.Statistics(table)
	if !ok {
		return fallbackRows, fallbackRows, rowBytes, TableStatistic{}, false
	}
	tableRows = statistics.Rows().Normalize(fallbackRows).Upper
	rowBytes = max(1, statistics.RowBytes().Normalize(rowBytes).Upper)
	if len(route.Targets) == 0 {
		return 0, tableRows, rowBytes, statistics, true
	}
	partitionRows, completePartitions := 0.0, true
	for _, target := range route.Targets {
		estimate, exists := statistics.PartitionRows(string(target.Shard))
		if !exists {
			completePartitions = false
			break
		}
		partitionRows = boundedAdd(partitionRows, estimate.Normalize(tableRows).Upper)
	}
	if completePartitions {
		selectedRows = min(tableRows, partitionRows)
	} else {
		// A whole-table upper bound cannot be divided by shard count under skew.
		selectedRows = tableRows
	}
	return selectedRows, tableRows, rowBytes, statistics, true
}

func boundedAdd(left, right float64) float64 {
	if left >= math.MaxFloat64-right {
		return math.MaxFloat64
	}
	return left + right
}

func boundedProduct(left, right float64) float64 {
	if left == 0 || right == 0 {
		return 0
	}
	if left >= math.MaxFloat64/right {
		return math.MaxFloat64
	}
	return left * right
}

func appendBoundStatisticScalar(dst []byte, value distribution.Scalar) ([]byte, bool) {
	switch value.Kind() {
	case distribution.KindString:
		raw, _ := value.StringValue()
		canonical, err := queryplanner.AppendCanonicalStatisticStringBytes(dst, byteview.Bytes(raw))
		return canonical, err == nil
	case distribution.KindNumber:
		spelling, _ := value.NumberSpelling()
		canonical, err := queryplanner.AppendCanonicalStatisticNumber(dst, byteview.Bytes(spelling))
		return canonical, err == nil
	default:
		return dst, false
	}
}
