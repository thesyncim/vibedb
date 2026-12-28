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

func (e *joinStepEval) materialize(arena *joinNodeArena, preds []JoinEdgeInput) joinNodeRef {
	edges := arena.copyEdges(preds)
	outDistCols := arena.copyStrings(e.outDistCols.values())
	outOrdering := arena.copyStrings(e.outOrdering.values())
	leftMask := arena.node(e.left).RelMask
	rightMask := arena.node(e.right).RelMask
	ref, node := arena.allocNode()
	*node = JoinTreeNode{
		IsLeaf:         false,
		RelMask:        leftMask.Union(rightMask),
		JoinType:       e.joinType,
		Strategy:       e.strategy,
		BuildRight:     e.buildRight,
		Edges:          edges,
		OutputDist:     e.outDist,
		OutputDistCols: outDistCols,
		OutputOrdering: outOrdering,
		EstimatedRows:  e.outRows,
		RowBytes:       e.outWidth,
		Cost:           e.cost,
		TotalScore:     e.score,
	}
	arena.links[ref-1] = joinNodeLink{left: e.left, right: e.right}
	return ref
}

// materializeDirect writes directly into a pre-sized non-pooled arena (GOO),
// avoiding both the links slice and the extra tree copy at the end of search.
func (e *joinStepEval) materializeDirect(arena *joinNodeArena, preds []JoinEdgeInput) joinNodeRef {
	edges := arena.copyEdges(preds)
	outDistCols := arena.copyStrings(e.outDistCols.values())
	outOrdering := arena.copyStrings(e.outOrdering.values())
	left := arena.node(e.left)
	right := arena.node(e.right)
	ref, node := arena.allocNodeDirect()
	*node = JoinTreeNode{
		IsLeaf:         false,
		RelMask:        left.RelMask.Union(right.RelMask),
		Left:           left,
		Right:          right,
		JoinType:       e.joinType,
		Strategy:       e.strategy,
		BuildRight:     e.buildRight,
		Edges:          edges,
		OutputDist:     e.outDist,
		OutputDistCols: outDistCols,
		OutputOrdering: outOrdering,
		EstimatedRows:  e.outRows,
		RowBytes:       e.outWidth,
		Cost:           e.cost,
		TotalScore:     e.score,
	}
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
	lBytes := left.EstimatedRows * left.RowBytes
	rBytes := right.EstimatedRows * right.RowBytes
	isDistributed := left.OutputDist.Partitions > 1 || right.OutputDist.Partitions > 1
	maxShards := max(uint32(1), max(left.OutputDist.Partitions, right.OutputDist.Partitions))
	crossPenalty := 0.0
	if len(preds) == 0 {
		crossPenalty = 1e6
	}

	// Spill-aware build-side choice for local and partitioned hash joins.
	buildRight, hashStartup, hashCPU, hashIO, hashMem := chooseHashBuildSide(
		left.EstimatedRows, left.RowBytes,
		right.EstimatedRows, right.RowBytes,
		outRows, joinType, maxShards, cfg, obj,
	)
	localBuildRight, localStartup, localCPU, localIO, localMem := buildRight, hashStartup, hashCPU, hashIO, hashMem
	if maxShards > 1 && !isDistributed {
		localBuildRight, localStartup, localCPU, localIO, localMem = chooseHashBuildSide(
			left.EstimatedRows, left.RowBytes,
			right.EstimatedRows, right.RowBytes,
			outRows, joinType, 1, cfg, obj,
		)
	}

	hasBest := false
	var best joinStepEval
	best.joinType = joinType
	best.outRows = outRows
	best.outWidth = outWidth

	considerCost := func(
		lChild, rChild joinNodeRef,
		strategy JoinStrategy,
		totalCost Cost,
		outDist Distribution,
		outDistCols []string,
		outOrdering []string,
		br bool,
	) {
		score := obj.scoreNormalized(totalCost)
		if math.IsNaN(score) {
			return
		}
		if hasBest && !betterJoinMetrics(score, totalCost.Network, strategy, best.score, best.cost.Network, best.strategy) {
			return
		}
		hasBest = true
		best.left = lChild
		best.right = rChild
		best.strategy = strategy
		best.cost = totalCost
		best.score = score
		best.outDist = outDist
		best.outDistCols.set(outDistCols)
		best.outOrdering.set(outOrdering)
		best.buildRight = br
	}
	consider := func(
		strategy JoinStrategy,
		stepCost Cost,
		outDist Distribution,
		outDistCols []string,
		outOrdering []string,
		br bool,
	) {
		considerCost(leftRef, rightRef, strategy, left.Cost.Plus(right.Cost).Plus(stepCost), outDist, outDistCols, outOrdering, br)
	}

	colocated := isDistributed && len(leftKeys) > 0 &&
		left.OutputDist.Kind == DistributionHash && right.OutputDist.Kind == DistributionHash &&
		left.OutputDist.Partitions == right.OutputDist.Partitions &&
		distKeysAligned(left.OutputDistCols, leftKeys, right.OutputDistCols, rightKeys)

	// Strategy 1: Local Hash Join (when both sides are Singleton).
	if !isDistributed {
		consider(
			JoinStrategyHashLocal,
			Cost{Startup: localStartup, CPU: localCPU + crossPenalty, IO: localIO, Memory: localMem},
			Distribution{Kind: DistributionSingleton, Partitions: 1},
			nil,
			nil,
			localBuildRight,
		)
	} else {
		// Strategy 2: Colocated Hash Join (zero network shuffle when both sides
		// are hash-partitioned on matching equijoin keys with same shard count!).
		if colocated {
			consider(
				JoinStrategyColocated,
				Cost{Startup: hashStartup, CPU: hashCPU, IO: hashIO, Memory: hashMem},
				left.OutputDist,
				left.OutputDistCols,
				nil,
				buildRight,
			)
		}

		// Strategy 3: Broadcast Right (replicate right to all left shards; right is build side).
		// Valid for Inner, Cross, Left, Semi, Anti!
		if (rBytes <= cfg.MaxBroadcastBytes || right.OutputDist.Kind == DistributionReplicated) &&
			joinType != JoinRight && joinType != JoinFull {
			execShards := max(1.0, float64(max(1, left.OutputDist.Partitions)))
			netFanout := execShards
			if right.OutputDist.Kind == DistributionReplicated {
				netFanout = 0
			}
			netCost := rBytes * netFanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
			rpcStartup := cfg.NetworkRPCRoundTrip
			if netFanout == 0 {
				rpcStartup = 0
			}
			bcastMem := right.EstimatedRows * (right.RowBytes + 32)
			bSpillIO, bSpillCPU := cfg.spillPenalty(bcastMem)
			bStartup := rpcStartup + right.EstimatedRows*cfg.HashBuildRowCPU
			bCPU := right.EstimatedRows*cfg.HashBuildRowCPU + left.EstimatedRows*cfg.HashProbeRowCPU + outRows*0.2 + bSpillCPU + crossPenalty
			consider(
				JoinStrategyBroadcastRight,
				Cost{
					Startup: bStartup,
					CPU:     bCPU,
					IO:      bSpillIO,
					Network: netCost,
					Memory:  bcastMem,
				},
				left.OutputDist,
				left.OutputDistCols,
				nil,
				true,
			)
		}

		// Strategy 4: Broadcast Left (replicate left to all right shards; left is build side).
		// Valid for Inner, Cross, Right!
		if (lBytes <= cfg.MaxBroadcastBytes || left.OutputDist.Kind == DistributionReplicated) &&
			(joinType == JoinInner || joinType == JoinCross || joinType == JoinRight) {
			execShards := max(1.0, float64(max(1, right.OutputDist.Partitions)))
			netFanout := execShards
			if left.OutputDist.Kind == DistributionReplicated {
				netFanout = 0
			}
			netCost := lBytes * netFanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
			rpcStartup := cfg.NetworkRPCRoundTrip
			if netFanout == 0 {
				rpcStartup = 0
			}
			bcastMem := left.EstimatedRows * (left.RowBytes + 32)
			bSpillIO, bSpillCPU := cfg.spillPenalty(bcastMem)
			bStartup := rpcStartup + left.EstimatedRows*cfg.HashBuildRowCPU
			bCPU := left.EstimatedRows*cfg.HashBuildRowCPU + right.EstimatedRows*cfg.HashProbeRowCPU + outRows*0.2 + bSpillCPU + crossPenalty
			consider(
				JoinStrategyBroadcastLeft,
				Cost{
					Startup: bStartup,
					CPU:     bCPU,
					IO:      bSpillIO,
					Network: netCost,
					Memory:  bcastMem,
				},
				right.OutputDist,
				right.OutputDistCols,
				nil,
				false,
			)
		}

		// Strategy 5: Shuffle / Repartition Hash Join.
		// Check partial alignment: if either side is already hash-partitioned on a
		// non-empty subset of the equijoin keys at maxShards, keep that side local
		// and shuffle only the other side on the matching key subset!
		if len(leftKeys) > 0 {
			netBytes := lBytes + rBytes
			outCols := leftKeys
			if left.OutputDist.Kind == DistributionHash && left.OutputDist.Partitions == maxShards &&
				joinKeysCover(left.OutputDistCols, leftKeys) {
				if rBytes < netBytes {
					netBytes = rBytes
					outCols = left.OutputDistCols
				}
			}
			if right.OutputDist.Kind == DistributionHash && right.OutputDist.Partitions == maxShards &&
				joinKeysCover(right.OutputDistCols, rightKeys) {
				if lBytes < netBytes {
					netBytes = lBytes
					outCols = right.OutputDistCols
				}
			}
			outDist := Distribution{Kind: DistributionHash, Partitions: maxShards}
			consider(
				JoinStrategyShuffle,
				Cost{
					Startup: cfg.NetworkRPCRoundTrip + hashStartup,
					CPU:     hashCPU + (left.EstimatedRows+right.EstimatedRows)*0.3,
					IO:      hashIO,
					Network: netBytes * cfg.NetworkByteCost,
					Memory:  hashMem,
				},
				outDist,
				outCols,
				nil,
				buildRight,
			)
		} else {
			// Distributed cross-product fallback: gather/broadcast smaller side.
			netBytes := min(lBytes, rBytes) * float64(maxShards)
			consider(
				JoinStrategyNestedLoop,
				Cost{
					Startup: cfg.NetworkRPCRoundTrip,
					CPU:     left.EstimatedRows*right.EstimatedRows*cfg.FilterEvalCPU + crossPenalty,
					Network: netBytes * cfg.NetworkByteCost,
					Memory:  min(lBytes, rBytes),
				},
				left.OutputDist,
				left.OutputDistCols,
				nil,
				buildRight,
			)
		}
	}

	// Strategy 6: Merge Join when both inputs are already sorted on equijoin keys
	// and execute locally or colocated (zero hash-build startup/memory, preserves ordering).
	if len(left.OutputOrdering) > 0 && len(right.OutputOrdering) > 0 && len(leftKeys) > 0 && (!isDistributed || colocated) &&
		orderingMatchesJoinKeys(left.OutputOrdering, leftKeys) &&
		orderingMatchesJoinKeys(right.OutputOrdering, rightKeys) {
		var mergeOrd []string
		switch joinType {
		case JoinInner, JoinLeft, JoinSemi, JoinAnti:
			mergeOrd = left.OutputOrdering
		case JoinRight:
			mergeOrd = right.OutputOrdering
		}
		outDist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		var outDistCols []string
		if colocated {
			outDist = left.OutputDist
			outDistCols = left.OutputDistCols
		}
		consider(
			JoinStrategyMerge,
			Cost{
				Startup: 0,
				CPU:     (left.EstimatedRows+right.EstimatedRows)*cfg.MergeJoinRowCPU + outRows*0.2,
				Memory:  (left.RowBytes + right.RowBytes) * 64,
			},
			outDist,
			outDistCols,
			mergeOrd,
			false,
		)
	}

	// Strategy 7: Symmetric Index Nested-Loop / Lookup Join.
	// - Right as indexed inner is valid ONLY for Inner, Left, Semi, Anti (never Right/Full).
	// - Left as indexed inner is valid ONLY for Inner (swapped children) and Right.
	evalINLJ := func(outer, inner *JoinTreeNode, innerKeys []string, swapForCanonical bool) {
		if !inner.IsLeaf || len(innerKeys) == 0 || inner.RelIdx < 0 || inner.RelIdx >= len(relations) {
			return
		}
		matchedIdx, ok := bestCoveringJoinIndex(relations[inner.RelIdx].Indexes, innerKeys)
		if !ok {
			return
		}
		baseInnerRows := max(inner.EstimatedRows, relationBaseRows(relations[inner.RelIdx]))
		matchesPerProbe := max(1.0, outRows/max(1.0, outer.EstimatedRows))
		if matchedIdx.Unique && joinKeysCover(matchedIdx.Columns, innerKeys) {
			matchesPerProbe = 1.0
		}
		lookupNet := 0.0
		lookupStartup := 0.0
		if isDistributed {
			lookupNet = outer.EstimatedRows * matchesPerProbe * inner.RowBytes * cfg.NetworkByteCost * 0.25
			lookupStartup = cfg.NetworkRPCRoundTrip * 0.5
		}
		probeCPU := outer.EstimatedRows * (cfg.IndexProbeCPU*math.Log2(max(2, baseInnerRows)) + (matchesPerProbe-1.0)*0.5)
		probeIO := outer.EstimatedRows * cfg.RandomPageIO * (0.35 + 0.15*(matchesPerProbe-1.0))
		inlCost := outer.Cost.Plus(Cost{
			Startup: lookupStartup,
			CPU:     probeCPU + outRows*0.2,
			IO:      probeIO,
			Network: lookupNet,
			Memory:  inner.RowBytes * 64,
		})
		lChild, rChild := leftRef, rightRef
		if swapForCanonical {
			lChild, rChild = rightRef, leftRef
		}
		considerCost(
			lChild, rChild,
			JoinStrategyIndexNestedLoop,
			inlCost,
			outer.OutputDist,
			outer.OutputDistCols,
			outer.OutputOrdering,
			false,
		)
	}
	if right.IsLeaf && len(rightKeys) > 0 && right.RelIdx >= 0 && right.RelIdx < len(relations) && len(relations[right.RelIdx].Indexes) > 0 &&
		(joinType == JoinInner || joinType == JoinLeft || joinType == JoinSemi || joinType == JoinAnti) {
		evalINLJ(left, right, rightKeys, false)
	}
	if left.IsLeaf && len(leftKeys) > 0 && left.RelIdx >= 0 && left.RelIdx < len(relations) && len(relations[left.RelIdx].Indexes) > 0 {
		if joinType == JoinInner {
			evalINLJ(right, left, leftKeys, true)
		} else if joinType == JoinRight {
			evalINLJ(right, left, leftKeys, false)
		}
	}

	if !hasBest {
		return false
	}
	if incumbent != nil && !betterJoinMetrics(best.score, best.cost.Network, best.strategy, incumbent.score, incumbent.cost.Network, incumbent.strategy) {
		return false
	}
	*out = best
	return true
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
		if scoreL < scoreR*(1.0-joinCostTieEpsilon) || (math.Abs(scoreL-scoreR) <= max(1.0, scoreR)*joinCostTieEpsilon && lRows < rRows) {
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

	if scoreL < scoreR*(1.0-joinCostTieEpsilon) || (math.Abs(scoreL-scoreR) <= max(1.0, scoreR)*joinCostTieEpsilon && lRows < rRows) {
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
