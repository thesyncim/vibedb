package planner

import (
	"math"
	"slices"
)

type joinStepEval struct {
	left        joinNodeRef
	right       joinNodeRef
	joinType    JoinType
	strategy    JoinStrategy
	buildRight  bool
	outDist     Distribution
	outDistCols joinColumns
	outOrdering joinColumns
	outRows     float64
	outWidth    float64
	cost        Cost
	score       float64
}

// A candidate can be copied by value without retaining a slice into the
// previous candidate's inline storage.
type joinColumns struct {
	inline [4]string
	n      int
	extra  []string
}

func (c *joinColumns) set(cols []string) {
	c.n = len(cols)
	if c.n > len(c.inline) {
		c.extra = slices.Clone(cols)
		return
	}
	copy(c.inline[:], cols)
	c.extra = nil
}

func (c *joinColumns) values() []string {
	if c.extra != nil {
		return c.extra
	}
	return c.inline[:c.n]
}

func (e *joinStepEval) buildNode(arena *joinNodeArena, preds []JoinEdgeInput, left, right *JoinTreeNode) JoinTreeNode {
	return JoinTreeNode{
		IsLeaf:         false,
		RelMask:        left.RelMask.Union(right.RelMask),
		JoinType:       e.joinType,
		Strategy:       e.strategy,
		BuildRight:     e.buildRight,
		Edges:          arena.copyEdges(preds),
		OutputDist:     e.outDist,
		OutputDistCols: arena.copyStrings(e.outDistCols.values()),
		OutputOrdering: arena.copyStrings(e.outOrdering.values()),
		EstimatedRows:  e.outRows,
		RowBytes:       e.outWidth,
		Cost:           e.cost,
		TotalScore:     e.score,
	}
}

func (e *joinStepEval) materialize(arena *joinNodeArena, preds []JoinEdgeInput) joinNodeRef {
	left, right := arena.node(e.left), arena.node(e.right)
	ref, node := arena.allocNode()
	*node = e.buildNode(arena, preds, left, right)
	arena.links[ref-1] = joinNodeLink{left: e.left, right: e.right}
	return ref
}

// materializeDirect writes directly into a pre-sized non-pooled arena (GOO),
// avoiding both the links slice and the extra tree copy at the end of search.
func (e *joinStepEval) materializeDirect(arena *joinNodeArena, preds []JoinEdgeInput) joinNodeRef {
	left, right := arena.node(e.left), arena.node(e.right)
	ref, node := arena.allocNodeDirect()
	*node = e.buildNode(arena, preds, left, right)
	node.Left, node.Right = left, right
	return ref
}

func (out *joinStepEval) evaluateWithSets(
	arena *joinNodeArena,
	leftRef, rightRef joinNodeRef,
	leftSet, rightSet ColSet,
	joinType JoinType,
	preds []JoinEdgeInput,
	relations []JoinRelationSpec,
	cfg CostConfig,
	obj Objective,
	incumbentRef joinNodeRef,
) bool {
	var incEval *joinStepEval
	var incVal joinStepEval
	if incumbentRef != 0 {
		incumbent := arena.node(incumbentRef)
		incVal = joinStepEval{
			score:    incumbent.TotalScore,
			cost:     incumbent.Cost,
			strategy: incumbent.Strategy,
		}
		incEval = &incVal
	}
	return out.evaluateWithIncumbent(arena, leftRef, rightRef, leftSet, rightSet, joinType, preds, relations, cfg, obj, incEval)
}

type joinEvalCtx struct {
	leftRef, rightRef joinNodeRef
	left, right       *JoinTreeNode
	joinType          JoinType
	relations         []JoinRelationSpec
	cfg               CostConfig
	obj               Objective
	outRows           float64
	lBytes, rBytes    float64
	isDistributed     bool
	maxShards         uint32
	crossPenalty      float64
	colocated         bool
	hasBest           bool
	best              joinStepEval
}

func (ctx *joinEvalCtx) considerCost(
	lChild, rChild joinNodeRef,
	strategy JoinStrategy,
	totalCost Cost,
	outDist Distribution,
	outDistCols, outOrdering []string,
	buildRight bool,
) {
	score := ctx.obj.scoreNormalized(totalCost)
	if math.IsNaN(score) {
		return
	}
	if ctx.hasBest && !betterJoinMetrics(score, totalCost.Network, strategy, ctx.best.score, ctx.best.cost.Network, ctx.best.strategy) {
		return
	}
	ctx.hasBest = true
	ctx.best.left = lChild
	ctx.best.right = rChild
	ctx.best.strategy = strategy
	ctx.best.cost = totalCost
	ctx.best.score = score
	ctx.best.outDist = outDist
	ctx.best.outDistCols.set(outDistCols)
	ctx.best.outOrdering.set(outOrdering)
	ctx.best.buildRight = buildRight
}

func (ctx *joinEvalCtx) consider(strategy JoinStrategy, stepCost Cost, outDist Distribution, outDistCols, outOrdering []string, buildRight bool) {
	ctx.considerCost(ctx.leftRef, ctx.rightRef, strategy, ctx.left.Cost.Plus(ctx.right.Cost).Plus(stepCost), outDist, outDistCols, outOrdering, buildRight)
}

func (ctx *joinEvalCtx) considerBroadcast(bcast, probe *JoinTreeNode, bBytes float64, strategy JoinStrategy, buildRight bool) {
	cfg := ctx.cfg
	if bBytes > cfg.MaxBroadcastBytes && bcast.OutputDist.Kind != DistributionReplicated {
		return
	}
	netFanout := max(1.0, float64(max(1, probe.OutputDist.Partitions)))
	rpcStartup := cfg.NetworkRPCRoundTrip
	if bcast.OutputDist.Kind == DistributionReplicated {
		netFanout, rpcStartup = 0, 0
	}
	bcastMem := bcast.EstimatedRows * (bcast.RowBytes + 32)
	bSpillIO, bSpillCPU := cfg.spillPenalty(bcastMem)
	ctx.consider(
		strategy,
		Cost{
			Startup: rpcStartup + bcast.EstimatedRows*cfg.HashBuildRowCPU,
			CPU:     bcast.EstimatedRows*cfg.HashBuildRowCPU + probe.EstimatedRows*cfg.HashProbeRowCPU + ctx.outRows*0.2 + bSpillCPU + ctx.crossPenalty,
			IO:      bSpillIO,
			Network: bBytes * netFanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty,
			Memory:  bcastMem,
		},
		probe.OutputDist, probe.OutputDistCols, nil, buildRight,
	)
}

func (ctx *joinEvalCtx) evalDistributed(leftKeys, rightKeys []string, buildRight bool, hashStartup, hashCPU, hashIO, hashMem float64) {
	left, right, cfg := ctx.left, ctx.right, ctx.cfg
	if ctx.colocated {
		ctx.consider(
			JoinStrategyColocated,
			Cost{Startup: hashStartup, CPU: hashCPU, IO: hashIO, Memory: hashMem},
			left.OutputDist, left.OutputDistCols, nil, buildRight,
		)
	}
	if ctx.joinType != JoinRight && ctx.joinType != JoinFull {
		ctx.considerBroadcast(right, left, ctx.rBytes, JoinStrategyBroadcastRight, true)
	}
	if ctx.joinType == JoinInner || ctx.joinType == JoinCross || ctx.joinType == JoinRight {
		ctx.considerBroadcast(left, right, ctx.lBytes, JoinStrategyBroadcastLeft, false)
	}
	if len(leftKeys) == 0 {
		netBytes := min(ctx.lBytes, ctx.rBytes) * float64(ctx.maxShards)
		ctx.consider(
			JoinStrategyNestedLoop,
			Cost{
				Startup: cfg.NetworkRPCRoundTrip,
				CPU:     left.EstimatedRows*right.EstimatedRows*cfg.FilterEvalCPU + ctx.crossPenalty,
				Network: netBytes * cfg.NetworkByteCost,
				Memory:  min(ctx.lBytes, ctx.rBytes),
			},
			left.OutputDist, left.OutputDistCols, nil, buildRight,
		)
		return
	}
	// Check partial alignment: keep an already-aligned side local and shuffle only the other.
	netBytes := ctx.lBytes + ctx.rBytes
	outCols := leftKeys
	if left.OutputDist.Kind == DistributionHash && left.OutputDist.Partitions == ctx.maxShards &&
		joinKeysCover(left.OutputDistCols, leftKeys) && ctx.rBytes < netBytes {
		netBytes, outCols = ctx.rBytes, left.OutputDistCols
	}
	if right.OutputDist.Kind == DistributionHash && right.OutputDist.Partitions == ctx.maxShards &&
		joinKeysCover(right.OutputDistCols, rightKeys) && ctx.lBytes < netBytes {
		netBytes, outCols = ctx.lBytes, right.OutputDistCols
	}
	ctx.consider(
		JoinStrategyShuffle,
		Cost{
			Startup: cfg.NetworkRPCRoundTrip + hashStartup,
			CPU:     hashCPU + (left.EstimatedRows+right.EstimatedRows)*0.3,
			IO:      hashIO,
			Network: netBytes * cfg.NetworkByteCost,
			Memory:  hashMem,
		},
		Distribution{Kind: DistributionHash, Partitions: ctx.maxShards},
		outCols, nil, buildRight,
	)
}

func (ctx *joinEvalCtx) evalMerge(leftKeys, rightKeys []string) {
	left, right := ctx.left, ctx.right
	if len(left.OutputOrdering) == 0 || len(right.OutputOrdering) == 0 || len(leftKeys) == 0 ||
		(ctx.isDistributed && !ctx.colocated) ||
		!orderingMatchesJoinKeys(left.OutputOrdering, leftKeys) ||
		!orderingMatchesJoinKeys(right.OutputOrdering, rightKeys) {
		return
	}
	var mergeOrd []string
	switch ctx.joinType {
	case JoinInner, JoinLeft, JoinSemi, JoinAnti:
		mergeOrd = left.OutputOrdering
	case JoinRight:
		mergeOrd = right.OutputOrdering
	}
	outDist := Distribution{Kind: DistributionSingleton, Partitions: 1}
	var outDistCols []string
	if ctx.colocated {
		outDist, outDistCols = left.OutputDist, left.OutputDistCols
	}
	ctx.consider(
		JoinStrategyMerge,
		Cost{
			CPU:    (left.EstimatedRows+right.EstimatedRows)*ctx.cfg.MergeJoinRowCPU + ctx.outRows*0.2,
			Memory: (left.RowBytes + right.RowBytes) * 64,
		},
		outDist, outDistCols, mergeOrd, false,
	)
}

func (ctx *joinEvalCtx) evalINLJ(outer, inner *JoinTreeNode, innerKeys []string, swapForCanonical bool) {
	if !inner.IsLeaf || len(innerKeys) == 0 || inner.RelIdx < 0 || inner.RelIdx >= len(ctx.relations) {
		return
	}
	spec := ctx.relations[inner.RelIdx]
	if len(spec.Indexes) == 0 {
		return
	}
	matchedIdx, ok := bestCoveringJoinIndex(spec.Indexes, innerKeys)
	if !ok {
		return
	}
	baseInnerRows := max(inner.EstimatedRows, relationBaseRows(spec))
	matchesPerProbe := max(1.0, ctx.outRows/max(1.0, outer.EstimatedRows))
	if matchedIdx.Unique && joinKeysCover(matchedIdx.Columns, innerKeys) {
		matchesPerProbe = 1.0
	}
	lookupNet, lookupStartup := 0.0, 0.0
	if ctx.isDistributed {
		lookupNet = outer.EstimatedRows * matchesPerProbe * inner.RowBytes * ctx.cfg.NetworkByteCost * 0.25
		lookupStartup = ctx.cfg.NetworkRPCRoundTrip * 0.5
	}
	probeCPU := outer.EstimatedRows * (ctx.cfg.IndexProbeCPU*math.Log2(max(2, baseInnerRows)) + (matchesPerProbe-1.0)*0.5)
	probeIO := outer.EstimatedRows * ctx.cfg.RandomPageIO * (0.35 + 0.15*(matchesPerProbe-1.0))
	lChild, rChild := ctx.leftRef, ctx.rightRef
	if swapForCanonical {
		lChild, rChild = ctx.rightRef, ctx.leftRef
	}
	ctx.considerCost(
		lChild, rChild, JoinStrategyIndexNestedLoop,
		outer.Cost.Plus(Cost{
			Startup: lookupStartup,
			CPU:     probeCPU + ctx.outRows*0.2,
			IO:      probeIO,
			Network: lookupNet,
			Memory:  inner.RowBytes * 64,
		}),
		outer.OutputDist, outer.OutputDistCols, outer.OutputOrdering, false,
	)
}

func (out *joinStepEval) evaluateWithIncumbent(
	arena *joinNodeArena,
	leftRef, rightRef joinNodeRef,
	leftSet, rightSet ColSet,
	joinType JoinType,
	preds []JoinEdgeInput,
	relations []JoinRelationSpec,
	cfg CostConfig,
	obj Objective,
	incumbent *joinStepEval,
) bool {
	left := arena.node(leftRef)
	right := arena.node(rightRef)
	outRows := estimateJoinCardinalityAdvancedSets(
		left.EstimatedRows, right.EstimatedRows,
		relations, preds, joinType, leftSet, rightSet,
	)
	outWidth := left.RowBytes + right.RowBytes
	if joinType == JoinSemi || joinType == JoinAnti {
		outWidth = left.RowBytes
	}

	var lKeyBuf, rKeyBuf [4]string
	leftKeys, rightKeys := appendSideJoinKeyNamesSets(lKeyBuf[:0], rKeyBuf[:0], preds, leftSet, rightSet)
	isDistributed := left.OutputDist.Partitions > 1 || right.OutputDist.Partitions > 1
	maxShards := max(uint32(1), max(left.OutputDist.Partitions, right.OutputDist.Partitions))
	crossPenalty := 0.0
	if len(preds) == 0 {
		crossPenalty = 1e6
	}

	buildRight, hashStartup, hashCPU, hashIO, hashMem := chooseHashBuildSide(
		left.EstimatedRows, left.RowBytes,
		right.EstimatedRows, right.RowBytes,
		outRows, joinType, maxShards, cfg, obj,
	)

	ctx := joinEvalCtx{
		leftRef: leftRef, rightRef: rightRef,
		left: left, right: right,
		joinType: joinType, relations: relations, cfg: cfg, obj: obj,
		outRows:       outRows,
		lBytes:        left.EstimatedRows * left.RowBytes,
		rBytes:        right.EstimatedRows * right.RowBytes,
		isDistributed: isDistributed, maxShards: maxShards, crossPenalty: crossPenalty,
		colocated: isDistributed && len(leftKeys) > 0 &&
			left.OutputDist.Kind == DistributionHash && right.OutputDist.Kind == DistributionHash &&
			left.OutputDist.Partitions == right.OutputDist.Partitions &&
			distKeysAligned(left.OutputDistCols, leftKeys, right.OutputDistCols, rightKeys),
		best: joinStepEval{joinType: joinType, outRows: outRows, outWidth: outWidth},
	}

	if !isDistributed {
		localBuildRight, localStartup, localCPU, localIO, localMem := buildRight, hashStartup, hashCPU, hashIO, hashMem
		if maxShards > 1 {
			localBuildRight, localStartup, localCPU, localIO, localMem = chooseHashBuildSide(
				left.EstimatedRows, left.RowBytes,
				right.EstimatedRows, right.RowBytes,
				outRows, joinType, 1, cfg, obj,
			)
		}
		ctx.consider(
			JoinStrategyHashLocal,
			Cost{Startup: localStartup, CPU: localCPU + crossPenalty, IO: localIO, Memory: localMem},
			Distribution{Kind: DistributionSingleton, Partitions: 1}, nil, nil, localBuildRight,
		)
	} else {
		ctx.evalDistributed(leftKeys, rightKeys, buildRight, hashStartup, hashCPU, hashIO, hashMem)
	}
	ctx.evalMerge(leftKeys, rightKeys)
	if joinType == JoinInner || joinType == JoinLeft || joinType == JoinSemi || joinType == JoinAnti {
		ctx.evalINLJ(left, right, rightKeys, false)
	}
	if joinType == JoinInner || joinType == JoinRight {
		ctx.evalINLJ(right, left, leftKeys, joinType == JoinInner)
	}

	if !ctx.hasBest {
		return false
	}
	if incumbent != nil && !betterJoinMetrics(ctx.best.score, ctx.best.cost.Network, ctx.best.strategy, incumbent.score, incumbent.cost.Network, incumbent.strategy) {
		return false
	}
	*out = ctx.best
	return true
}

func preferLeftHashBuild(scoreL, scoreR, lRows, rRows float64) bool {
	return scoreL < scoreR*(1.0-joinCostTieEpsilon) || (math.Abs(scoreL-scoreR) <= max(1.0, scoreR)*joinCostTieEpsilon && lRows < rRows)
}

func chooseHashBuildSide(
	lRows, lWidth, rRows, rWidth, outRows float64,
	joinType JoinType,
	shards uint32,
	cfg CostConfig,
	obj Objective,
) (buildRight bool, startup, cpu, io, mem float64) {
	div := max(1.0, float64(max(1, shards)))
	memR := rRows * (rWidth + 32) / div
	if joinType == JoinSemi || joinType == JoinAnti {
		spIO, spCPU := cfg.spillPenalty(memR)
		return true, rRows * cfg.HashBuildRowCPU / div, rRows*cfg.HashBuildRowCPU + lRows*cfg.HashProbeRowCPU + outRows*0.2 + spCPU, spIO, memR
	}
	memL := lRows * (lWidth + 32) / div
	stR := rRows * cfg.HashBuildRowCPU / div
	cpuR := rRows*cfg.HashBuildRowCPU + lRows*cfg.HashProbeRowCPU + outRows*0.2
	stL := lRows * cfg.HashBuildRowCPU / div
	cpuL := lRows*cfg.HashBuildRowCPU + rRows*cfg.HashProbeRowCPU + outRows*0.2
	if memR <= cfg.WorkMemBytes && memL <= cfg.WorkMemBytes {
		scoreR := stR*obj.StartupWeight + cpuR*obj.CPUWeight + memR*obj.MemoryWeight
		scoreL := stL*obj.StartupWeight + cpuL*obj.CPUWeight + memL*obj.MemoryWeight
		if preferLeftHashBuild(scoreL, scoreR, lRows, rRows) {
			return false, stL, cpuL, 0, memL
		}
		return true, stR, cpuR, 0, memR
	}
	spIOR, spCPUR := cfg.spillPenalty(memR)
	cpuR += spCPUR
	scoreR := obj.scoreNormalized(Cost{Startup: stR, CPU: cpuR, IO: spIOR, Memory: memR})

	spIOL, spCPUL := cfg.spillPenalty(memL)
	cpuL += spCPUL
	scoreL := obj.scoreNormalized(Cost{Startup: stL, CPU: cpuL, IO: spIOL, Memory: memL})

	if preferLeftHashBuild(scoreL, scoreR, lRows, rRows) {
		return false, stL, cpuL, spIOL, memL
	}
	return true, stR, cpuR, spIOR, memR
}

func orderingMatchesJoinKeys(ordering, joinKeys []string) bool {
	return len(joinKeys) > 0 && len(ordering) >= len(joinKeys) && slices.Equal(ordering[:len(joinKeys)], joinKeys)
}

func bestCoveringJoinIndex(indexes []JoinIndexInfo, joinCols []string) (JoinIndexInfo, bool) {
	var best JoinIndexInfo
	bestScore := -1
	for _, idx := range indexes {
		if len(idx.Columns) == 0 || !slices.Contains(joinCols, idx.Columns[0]) {
			continue
		}
		score := 1
		for i := 1; i < len(idx.Columns); i++ {
			if slices.Contains(joinCols, idx.Columns[i]) {
				score++
			} else {
				break
			}
		}
		if idx.Unique && score == len(idx.Columns) {
			score += 100
		}
		if score > bestScore {
			bestScore = score
			best = idx
		}
	}
	return best, bestScore >= 0
}

func relationBaseRows(spec JoinRelationSpec) float64 {
	if spec.HasTableStat {
		return spec.TableStat.Rows().Normalize(defaultUnknownRelationRows).Value
	}
	if spec.HasStats {
		return float64(spec.Stats.RowCount)
	}
	return defaultUnknownRelationRows
}

func appendSideJoinKeyNamesSets(lKeys, rKeys []string, preds []JoinEdgeInput, leftSet, rightSet ColSet) ([]string, []string) {
	for _, p := range preds {
		if p.Left < 0 || p.Right < 0 {
			continue
		}
		lc, rc := ColumnID(p.Left), ColumnID(p.Right)
		if leftSet.Contains(lc) && rightSet.Contains(rc) {
			lKeys = append(lKeys, p.LeftCol)
			rKeys = append(rKeys, p.RightCol)
		} else if rightSet.Contains(lc) && leftSet.Contains(rc) {
			lKeys = append(lKeys, p.RightCol)
			rKeys = append(rKeys, p.LeftCol)
		}
	}
	return lKeys, rKeys
}

func distKeysAligned(lDist, lJoin, rDist, rJoin []string) bool {
	if len(lDist) == 0 || len(lDist) != len(rDist) {
		return false
	}
	for i := range lDist {
		matched := false
		for j := range lJoin {
			if lJoin[j] == lDist[i] && rJoin[j] == rDist[i] {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func betterJoinMetrics(candScore, candNet float64, candStrat JoinStrategy, prevScore, prevNet float64, prevStrat JoinStrategy) bool {
	candNaN := math.IsNaN(candScore)
	prevNaN := math.IsNaN(prevScore)
	if candNaN {
		return false
	}
	if prevNaN {
		return true
	}
	candInf := math.IsInf(candScore, 1)
	prevInf := math.IsInf(prevScore, 1)
	if candInf != prevInf {
		return prevInf
	}
	if !candInf {
		if candScore < prevScore*(1.0-joinCostTieEpsilon) {
			return true
		}
		if prevScore < candScore*(1.0-joinCostTieEpsilon) {
			return false
		}
	}
	// Deterministic tie-breaking: prefer fewer network bytes, then strategy order.
	if candNet != prevNet {
		if math.IsNaN(candNet) {
			return false
		}
		if math.IsNaN(prevNet) {
			return true
		}
		return candNet < prevNet
	}
	return candStrat < prevStrat
}

func betterJoinTree(cand, prev *JoinTreeNode) bool {
	if cand == nil || math.IsNaN(cand.TotalScore) {
		return false
	}
	if prev == nil {
		return true
	}
	return betterJoinMetrics(cand.TotalScore, cand.Cost.Network, cand.Strategy, prev.TotalScore, prev.Cost.Network, prev.Strategy)
}
