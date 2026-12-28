package query

import (
	"math"
	"math/bits"
)

func (sc *HyperDPhypScratch) neighborhood(s, x uint64) uint64 {
	var n uint64
	for rem := s; rem != 0; rem &= rem - 1 {
		n |= sc.simpleAdj[bits.TrailingZeros64(rem)]
	}
	// Complex hyperedges add the lowest bit of the opposite endpoint outside s|x.
	excl := s | x
	for _, ei := range sc.complexEdges {
		e := &sc.edges[ei]
		if e.leftMask&s != 0 && e.rightMask&excl == 0 {
			n |= e.rightMask & -e.rightMask
		}
		if e.rightMask&s != 0 && e.leftMask&excl == 0 {
			n |= e.leftMask & -e.leftMask
		}
	}
	return n &^ excl
}

func (sc *HyperDPhypScratch) enumerateCsgRec(s1, x uint64) {
	if sc.truncated {
		return
	}
	n := sc.neighborhood(s1, x)
	if n == 0 {
		return
	}
	// Pass 1: emit connected subgraphs S1 ∪ sub.
	for sub := uint64(0); ; {
		sub = (sub - n) & n
		if sub == 0 {
			break
		}
		c1 := s1 | sub
		if slot, ok := sc.lookup(c1); ok {
			sc.emitCsgWithBucket(c1, sc.bucketAt(slot))
			if sc.truncated {
				return
			}
		}
	}
	// Pass 2: recursively expand S1 ∪ sub excluding N.
	nextX := x | n
	for sub := uint64(0); ; {
		sub = (sub - n) & n
		if sub == 0 {
			break
		}
		sc.enumerateCsgRec(s1|sub, nextX)
		if sc.truncated {
			return
		}
	}
}

func (sc *HyperDPhypScratch) emitCsgWithBucket(s1 uint64, b1 hyperDPBucket) {
	if sc.truncated {
		return
	}
	minBit := s1 & -s1
	x := s1 | (minBit - 1)
	n := sc.neighborhood(s1, x)
	if n == 0 {
		return
	}
	// Iterate neighbors from highest bit to lowest bit (Moerkotte-Neumann Alg. 3).
	for rem := n; rem != 0; {
		hiPos := 63 - bits.LeadingZeros64(rem)
		s2 := uint64(1) << uint(hiPos)
		rem &^= s2
		if sc.pairsEval >= sc.maxPairs {
			sc.truncated = true
			return
		}
		if sc.useDir {
			if b2 := sc.direct[s2]; b2.gen == sc.gen && sc.hasConnectingEdge(s1, s2) {
				sc.emitCsgCmpWithBuckets(s1, b1, s2, b2)
			}
		} else if slot2, ok := sc.lookup(s2); ok && sc.hasConnectingEdge(s1, s2) {
			sc.emitCsgCmpWithBuckets(s1, b1, s2, sc.bucketAt(slot2))
		}
		nextX := x | (n & ((s2 << 1) - 1))
		sc.enumerateCmpRecWithBucket(s1, b1, s2, nextX)
	}
}

func (sc *HyperDPhypScratch) enumerateCmpRecWithBucket(s1 uint64, b1 hyperDPBucket, s2, x uint64) {
	if sc.truncated {
		return
	}
	n := sc.neighborhood(s2, x)
	if n == 0 {
		return
	}
	// Pass 1: emit valid (S1, S2 ∪ sub) pairs.
	for sub := uint64(0); ; {
		sub = (sub - n) & n
		if sub == 0 {
			break
		}
		c2 := s2 | sub
		if sc.useDir {
			if b2 := sc.direct[c2]; b2.gen == sc.gen && sc.hasConnectingEdge(s1, c2) {
				sc.emitCsgCmpWithBuckets(s1, b1, c2, b2)
				if sc.truncated {
					return
				}
			}
		} else if slot2, ok := sc.lookup(c2); ok && sc.hasConnectingEdge(s1, c2) {
			sc.emitCsgCmpWithBuckets(s1, b1, c2, sc.bucketAt(slot2))
			if sc.truncated {
				return
			}
		}
	}
	// Pass 2: recursively expand S2 ∪ sub excluding N.
	nextX := x | n
	for sub := uint64(0); ; {
		sub = (sub - n) & n
		if sub == 0 {
			break
		}
		sc.enumerateCmpRecWithBucket(s1, b1, s2|sub, nextX)
		if sc.truncated {
			return
		}
	}
}

func (sc *HyperDPhypScratch) edgeConnects(e *hyperNormEdge, s1, s2 uint64) (forward, reverse bool) {
	if e.simple {
		if (e.leftMask&s1 != 0) && (e.rightMask&s2 != 0) {
			return true, false
		}
		if e.kind.Symmetric() && (e.rightMask&s1 != 0) && (e.leftMask&s2 != 0) {
			return false, true
		}
		return false, false
	}
	// Hyperedge: all vertices of left/right endpoints must lie within the respective sides.
	if (e.leftMask&s1 == e.leftMask) && (e.rightMask&s2 == e.rightMask) {
		return true, false
	}
	if e.kind.Symmetric() && (e.rightMask&s1 == e.rightMask) && (e.leftMask&s2 == e.leftMask) {
		return false, true
	}
	return false, false
}

func (sc *HyperDPhypScratch) incidentEdgeMask(s uint64) uint64 {
	var m uint64
	for rem := s; rem != 0; rem &= rem - 1 {
		m |= sc.edgeMaskByRel[bits.TrailingZeros64(rem)]
	}
	return m
}

func (sc *HyperDPhypScratch) hasConnectingEdge(s1, s2 uint64) bool {
	if sc.useEdgeMasks && len(sc.complexEdges) == 0 {
		for rem := s1; rem != 0; rem &= rem - 1 {
			if sc.simpleAdj[bits.TrailingZeros64(rem)]&s2 != 0 {
				return true
			}
		}
		return false
	}
	if sc.useEdgeMasks {
		cand := sc.incidentEdgeMask(s1) & sc.incidentEdgeMask(s2)
		for rem := cand; rem != 0; rem &= rem - 1 {
			i := bits.TrailingZeros64(rem)
			f, r := sc.edgeConnects(&sc.edges[i], s1, s2)
			if f || r {
				return true
			}
		}
		return false
	}
	for i := range sc.edges {
		f, r := sc.edgeConnects(&sc.edges[i], s1, s2)
		if f || r {
			return true
		}
	}
	return false
}

func (sc *HyperDPhypScratch) fdDetermines(sideMask uint64, targetRel uint8, targetCol uint32) bool {
	if targetRel < uint8(sc.n) {
		if pk := sc.relPKCol[targetRel]; pk != 0 && pk == targetCol {
			// Matching a unique PK guarantees at most 1 row from targetRel.
			return true
		}
	}
	if sc.relHasFD&(uint64(1)<<uint(targetRel)) == 0 {
		return false
	}
	for i := range sc.fdPairs {
		fd := sc.fdPairs[i]
		if fd.DstRel == targetRel && fd.DstCol == targetCol {
			if sideMask&(uint64(1)<<uint(fd.SrcRel)) != 0 {
				return true
			}
		}
	}
	return false
}

func (sc *HyperDPhypScratch) applyEdgeToPair(
	i int, s1, s2 uint64, b1, b2 hyperDPBucket,
	sel *float64, upper *float64, repEdge *int32, hasSemiOrAnti *bool,
) {
	e := &sc.edges[i]
	fwd, rev := sc.edgeConnects(e, s1, s2)
	if !fwd && !rev {
		return
	}
	if *repEdge < 0 {
		*repEdge = e.origIdx
	}
	if e.kind == HyperSemi || e.kind == HyperAnti {
		*hasSemiOrAnti = true
		*sel *= e.sel
		if fwd && b1.upper < *upper {
			*upper = b1.upper
		} else if rev && b2.upper < *upper {
			*upper = b2.upper
		}
		return
	}
	*sel *= e.sel
	if e.equi {
		// SafeBound & FD-aware upper-bound tightening.
		if fwd {
			if sc.fdDetermines(s1, e.rightRel, e.rightCol) {
				if b1.upper < *upper {
					*upper = b1.upper
				}
			} else if e.rightMaxD > 0 {
				if cand := b1.upper * e.rightMaxD; cand < *upper {
					*upper = cand
				}
			}
			if sc.fdDetermines(s2, e.leftRel, e.leftCol) {
				if b2.upper < *upper {
					*upper = b2.upper
				}
			} else if e.leftMaxD > 0 {
				if cand := b2.upper * e.leftMaxD; cand < *upper {
					*upper = cand
				}
			}
		} else {
			if sc.fdDetermines(s1, e.leftRel, e.leftCol) {
				if b1.upper < *upper {
					*upper = b1.upper
				}
			} else if e.leftMaxD > 0 {
				if cand := b1.upper * e.leftMaxD; cand < *upper {
					*upper = cand
				}
			}
			if sc.fdDetermines(s2, e.rightRel, e.rightCol) {
				if b2.upper < *upper {
					*upper = b2.upper
				}
			} else if e.rightMaxD > 0 {
				if cand := b2.upper * e.rightMaxD; cand < *upper {
					*upper = cand
				}
			}
		}
	}
}

func (sc *HyperDPhypScratch) emitCsgCmpWithBuckets(s1 uint64, b1 hyperDPBucket, s2 uint64, b2 hyperDPBucket) {
	sc.pairsEval++
	if sc.pairsEval >= sc.maxPairs {
		sc.truncated = true
	}

	// Accumulate selectivity and SafeBound upper bound across all connecting edges.
	sel := 1.0
	upper := b1.upper * b2.upper
	repEdge := int32(-1)
	hasSemiOrAnti := false
	if sc.useEdgeMasks {
		cand := sc.incidentEdgeMask(s1) & sc.incidentEdgeMask(s2)
		for rem := cand; rem != 0; rem &= rem - 1 {
			sc.applyEdgeToPair(bits.TrailingZeros64(rem), s1, s2, b1, b2, &sel, &upper, &repEdge, &hasSemiOrAnti)
		}
	} else {
		for i := range sc.edges {
			sc.applyEdgeToPair(i, s1, s2, b1, b2, &sel, &upper, &repEdge, &hasSemiOrAnti)
		}
	}
	if upper < 1 {
		upper = 1
	}

	var estRows float64
	if hasSemiOrAnti {
		estRows = b1.rows * sel
	} else {
		estRows = b1.rows * b2.rows * sel
	}
	if estRows < 1 {
		estRows = 1
	}
	// Hard SafeBound invariant: estimate may never exceed proven upper bound.
	if estRows > upper {
		estRows = upper
	}

	// Pick the cheaper build side (build right when b2 is smaller).
	leftIdx, rightIdx := b1.planIdx, b2.planIdx
	buildRows, probeRows := b2.rows, b1.rows
	if b1.rows < b2.rows && !hasSemiOrAnti {
		leftIdx, rightIdx = b2.planIdx, b1.planIdx
		buildRows, probeRows = b1.rows, b2.rows
	}
	opCost := sc.hashBuildFactor*buildRows + sc.hashProbeFactor*probeRows + 0.1*estRows
	if sc.skewRiskWeight > 0 && upper > estRows {
		opCost += sc.skewRiskWeight * math.Log2(upper/estRows) * estRows
	}
	totalCost := b1.cost + b2.cost + opCost
	unionMask := s1 | s2

	// Only allocate a plan node if this split improves the DP entry.
	if sc.useDir {
		b := &sc.direct[unionMask]
		if b.gen == sc.gen && b.cost <= totalCost {
			return
		}
		nodeIdx := int32(len(sc.nodes))
		sc.nodes = append(sc.nodes, HyperPlanNode{
			Mask:           unionMask,
			Strategy:       HyperStrategyBinaryHashJoin,
			Topology:       HyperTopoGeneral,
			Left:           leftIdx,
			Right:          rightIdx,
			EdgeIdx:        repEdge,
			RelIdx:         -1,
			Rows:           estRows,
			SafeUpperBound: upper,
			Cost:           opCost,
			SubtreeCost:    totalCost,
		})
		if b.gen != sc.gen {
			sc.used++
			sc.subsetsEval++
		}
		*b = hyperDPBucket{
			mask:    unionMask,
			gen:     sc.gen,
			planIdx: nodeIdx,
			cost:    totalCost,
			rows:    estRows,
			upper:   upper,
			width:   b1.width + b2.width,
		}
		return
	}
	if existing, ok := sc.lookup(unionMask); ok && sc.bucketAt(existing).cost <= totalCost {
		return
	}
	nodeIdx := int32(len(sc.nodes))
	sc.nodes = append(sc.nodes, HyperPlanNode{
		Mask:           unionMask,
		Strategy:       HyperStrategyBinaryHashJoin,
		Topology:       HyperTopoGeneral,
		Left:           leftIdx,
		Right:          rightIdx,
		EdgeIdx:        repEdge,
		RelIdx:         -1,
		Rows:           estRows,
		SafeUpperBound: upper,
		Cost:           opCost,
		SubtreeCost:    totalCost,
	})
	sc.upsert(unionMask, nodeIdx, totalCost, estRows, upper, b1.width+b2.width)
}

func (sc *HyperDPhypScratch) combineDisconnectedComponents() error {
	var comps [HyperMaxRelations]uint64
	nComps := 0
	rem := sc.fullMask
	for rem != 0 {
		start := bits.TrailingZeros64(rem)
		comp := uint64(0)
		queue := uint64(1) << uint(start)
		for queue != 0 {
			u := bits.TrailingZeros64(queue)
			bit := uint64(1) << uint(u)
			queue &^= bit
			if comp&bit != 0 {
				continue
			}
			comp |= bit
			queue |= sc.graphAdj[u] &^ comp & rem
		}
		comps[nComps] = comp
		nComps++
		rem &^= comp
	}
	accMask := comps[0]
	for i := 1; i < nComps; i++ {
		cMask := comps[i]
		slot1, ok1 := sc.lookup(accMask)
		slot2, ok2 := sc.lookup(cMask)
		if !ok1 || !ok2 {
			return ErrHyperDisconnected
		}
		b1 := sc.bucketAt(slot1)
		b2 := sc.bucketAt(slot2)
		estRows := b1.rows * b2.rows
		opCost := sc.crossProductPenalty * estRows
		totalCost := b1.cost + b2.cost + opCost
		unionMask := accMask | cMask
		nodeIdx := int32(len(sc.nodes))
		sc.nodes = append(sc.nodes, HyperPlanNode{
			Mask:           unionMask,
			Strategy:       HyperStrategyBinaryHashJoin,
			Topology:       HyperTopoGeneral,
			Left:           b1.planIdx,
			Right:          b2.planIdx,
			EdgeIdx:        -1,
			RelIdx:         -1,
			Rows:           estRows,
			SafeUpperBound: b1.upper * b2.upper,
			Cost:           opCost,
			SubtreeCost:    totalCost,
		})
		sc.upsert(unionMask, nodeIdx, totalCost, estRows, b1.upper*b2.upper, b1.width+b2.width)
		accMask = unionMask
	}
	return nil
}

func (sc *HyperDPhypScratch) maybeSelectAdaptiveStrategy(
	dpRoot int32,
	fullMask uint64,
	estRows, upper, dpCost float64,
	topo HyperTopology,
) (int32, float64) {
	var sumScan, sumRows float64
	for i := range sc.n {
		sumScan += sc.relScan[i]
		sumRows += sc.relRows[i]
	}
	sc.nodes[dpRoot].Topology = topo

	switch topo {
	case HyperTopoTriangle, HyperTopoClique, HyperTopoCycle, HyperTopoBowtie:
		// Cyclic multi-way subgraph: compare Worst-Case-Optimal Join (Leapfrog)
		// intersection cost against the best binary DP plan.
		wcojOp := sc.wcojFactor*sumRows + 0.1*estRows
		wcojTotal := sumScan + wcojOp
		// Also prefer WCOJ when intermediate binary blowup (dpCost) exceeds
		// the direct multi-way output bound on cyclic intersections.
		if wcojTotal < dpCost || upper <= sumRows {
			idx := int32(len(sc.nodes))
			sc.nodes = append(sc.nodes, HyperPlanNode{
				Mask:           fullMask,
				ChildrenMask:   fullMask,
				Strategy:       HyperStrategyWCOJ,
				Topology:       topo,
				Left:           dpRoot,
				Right:          -1,
				EdgeIdx:        -1,
				RelIdx:         -1,
				Rows:           estRows,
				SafeUpperBound: upper,
				Cost:           wcojOp,
				SubtreeCost:    wcojTotal,
			})
			return idx, wcojTotal
		}
	case HyperTopoStar, HyperTopoSnowflake:
		// Acyclic multi-way star/snowflake: Yannakakis two-pass semi-join
		// reduction eliminates dangling tuples before materializing the join.
		ykOp := sc.yannakakisFactor*2.0*sumRows + 0.1*estRows
		ykTotal := sumScan + ykOp
		if ykTotal < dpCost {
			idx := int32(len(sc.nodes))
			sc.nodes = append(sc.nodes, HyperPlanNode{
				Mask:           fullMask,
				ChildrenMask:   fullMask,
				Strategy:       HyperStrategyYannakakis,
				Topology:       topo,
				Left:           dpRoot,
				Right:          -1,
				EdgeIdx:        -1,
				RelIdx:         -1,
				Rows:           estRows,
				SafeUpperBound: upper,
				Cost:           ykOp,
				SubtreeCost:    ykTotal,
			})
			return idx, ykTotal
		}
	}
	return dpRoot, dpCost
}

func classifyHyperTopology(mask uint64, adj []uint64, n int) HyperTopology {
	k := bits.OnesCount64(mask)
	if k <= 1 {
		return HyperTopoSingle
	}
	edgeTwice := 0
	minDeg, maxDeg := k, 0
	deg2Count, deg1Count, deg3PlusCount := 0, 0, 0
	for i := range n {
		if mask&(uint64(1)<<uint(i)) == 0 {
			continue
		}
		d := bits.OnesCount64(adj[i] & mask)
		edgeTwice += d
		if d < minDeg {
			minDeg = d
		}
		if d > maxDeg {
			maxDeg = d
		}
		switch {
		case d == 1:
			deg1Count++
		case d == 2:
			deg2Count++
		case d >= 3:
			deg3PlusCount++
		}
	}
	edges := edgeTwice / 2
	if k == 3 && edges == 3 {
		return HyperTopoTriangle
	}
	if k >= 4 && edges == k*(k-1)/2 {
		return HyperTopoClique
	}
	if k == 5 && edges == 6 && maxDeg == 4 && deg2Count == 4 {
		return HyperTopoBowtie
	}
	if k >= 4 && minDeg == 2 && maxDeg == 2 && edges == k {
		return HyperTopoCycle
	}
	if edges == k-1 {
		if maxDeg == k-1 && deg1Count == k-1 {
			return HyperTopoStar
		}
		if maxDeg <= 2 {
			return HyperTopoChain
		}
		if deg3PlusCount >= 1 && k >= 4 {
			return HyperTopoSnowflake
		}
	}
	return HyperTopoGeneral
}
