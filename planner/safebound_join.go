package planner

import "math"

type segCursor struct {
	s       *SafeBoundColStats
	pos     uint64
	topDone int
	bIdx    int
}

func (c *segCursor) next() (width, deg uint64) {
	if c.pos >= c.s.NDV {
		return 0, 0
	}
	if c.s.TopKCount == 0 && c.s.BucketCnt == 0 {
		w := c.s.NDV - c.pos
		c.pos = c.s.NDV
		return w, c.s.MaxDeg
	}
	if c.topDone < int(c.s.TopKCount) {
		d := c.s.TopK[c.topDone]
		c.topDone++
		c.pos++
		return 1, d
	}
	if c.bIdx < int(c.s.BucketCnt) {
		b := c.s.Buckets[c.bIdx]
		c.bIdx++
		w := b.EndRank - c.pos
		c.pos = b.EndRank
		return w, b.UpperDeg
	}
	w := c.s.NDV - c.pos
	c.pos = c.s.NDV
	return w, c.s.MaxDeg
}

type segSlice struct {
	start, end, deg uint64
}

func (s *SafeBoundColStats) flattenSegments(dst []segSlice) []segSlice {
	dst = dst[:0]
	c := segCursor{s: s}
	var rank uint64
	for {
		w, d := c.next()
		if w == 0 {
			break
		}
		dst = append(dst, segSlice{start: rank, end: rank + w, deg: d})
		rank += w
	}
	return dst
}

func starDriverBound(cols []SafeBoundColStats, driver int) uint64 {
	n := len(cols)
	if n == 0 {
		return 0
	}
	if n > SafeBoundMaxRels {
		return ^uint64(0)
	}
	var segs [SafeBoundMaxRels][SafeBoundMaxTopK + SafeBoundMaxBuckets + 1]segSlice
	var segLen, segIdx [SafeBoundMaxRels]int
	minNDV := cols[0].NDV
	for i := range n {
		if cols[i].L1 == 0 || cols[i].NDV == 0 {
			return 0
		}
		minNDV = min(minNDV, cols[i].NDV)
		segLen[i] = len(cols[i].flattenSegments(segs[i][:0]))
	}
	var rank uint64
	rem := cols[driver].L1
	var total float64
	for rank < minNDV && rem > 0 {
		nextEnd := minNDV
		for i := range n {
			for segIdx[i] < segLen[i] && segs[i][segIdx[i]].end <= rank {
				segIdx[i]++
			}
			if segIdx[i] >= segLen[i] {
				return safeBoundToUint64Ceil(safeBoundCeilFloat(total))
			}
			nextEnd = min(nextEnd, segs[i][segIdx[i]].end)
		}
		width := nextEnd - rank
		dDriver := segs[driver][segIdx[driver]].deg
		prodOther := 1.0
		for i := range n {
			if i != driver {
				prodOther *= float64(segs[i][segIdx[i]].deg)
			}
		}
		maxMass := float64(width) * float64(dDriver)
		if float64(rem) >= maxMass {
			total += maxMass * prodOther
			if sub := safeBoundMulUint64Sat(width, dDriver); sub >= rem {
				rem = 0
			} else {
				rem -= sub
			}
		} else {
			total += float64(rem) * prodOther
			rem = 0
		}
		if math.IsInf(total, 1) {
			return ^uint64(0)
		}
		rank = nextEnd
	}
	return safeBoundToUint64Ceil(safeBoundCeilFloat(total))
}

// EstimateStarJoinBound returns a provably guaranteed upper bound on an
// n-way equi-join (2..6 relations) all sharing a single join attribute.
func EstimateStarJoinBound(cols []SafeBoundColStats) uint64 {
	n := len(cols)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return cols[0].L1
	}
	for i := range n {
		if cols[i].L1 == 0 || cols[i].NDV == 0 {
			return 0
		}
	}
	best := ^uint64(0)
	for d := range n {
		best = min(best, starDriverBound(cols, d))
		b := cols[d].L1
		for i := range n {
			if i != d {
				b = safeBoundMulUint64Sat(b, cols[i].MaxDeg)
			}
		}
		best = min(best, b)
	}
	for i := range n {
		for j := i + 1; j < n; j++ {
			b := safeBoundCeilFloat(cols[i].L2() * cols[j].L2())
			for k := range n {
				if k != i && k != j {
					b = safeBoundCeilFloat(b * float64(cols[k].MaxDeg))
				}
			}
			best = min(best, safeBoundToUint64Ceil(b))
		}
	}
	cart := cols[0].L1
	for i := 1; i < n; i++ {
		cart = safeBoundMulUint64Sat(cart, cols[i].L1)
	}
	return min(best, cart)
}

// EstimateBinaryJoinBound returns a provably guaranteed upper bound on R |><| S
// over the given column statistics (0 B/op, 0 allocs/op).
func EstimateBinaryJoinBound(a, b SafeBoundColStats) uint64 {
	pair := [2]SafeBoundColStats{a, b}
	return EstimateStarJoinBound(pair[:])
}

// EstimateNaiveIndependence computes the traditional independence estimate
// (|A|*|B|/max(NDV_A, NDV_B)) for comparison against SafeBound.
func EstimateNaiveIndependence(a, b SafeBoundColStats) uint64 {
	if a.L1 == 0 || b.L1 == 0 {
		return 0
	}
	ndv := max(a.NDV, b.NDV)
	if ndv == 0 {
		return 0
	}
	return safeBoundToUint64Ceil((float64(a.L1) * float64(b.L1)) / float64(ndv))
}

// SafeBoundRelation describes one relation participating in a multi-way join.
type SafeBoundRelation struct {
	ID           uint8
	Rows         uint64
	SetSemantics bool
	ColCount     uint8
	Cols         [SafeBoundMaxColsPerRel]SafeBoundColStats
}

// SafeBoundEdge represents one binary equi-join predicate
// R[LeftRel].Cols[LeftCol] = R[RightRel].Cols[RightCol] on Attr.
type SafeBoundEdge struct {
	Attr     uint8
	LeftRel  uint8
	LeftCol  uint8
	RightRel uint8
	RightCol uint8
}

// SafeBoundQuery describes a 1..6-relation equi-join hypergraph with zero heap
// allocations.
type SafeBoundQuery struct {
	RelCount  uint8
	EdgeCount uint8
	Rels      [SafeBoundMaxRels]SafeBoundRelation
	Edges     [SafeBoundMaxAttrs * 2]SafeBoundEdge
}

func (q *SafeBoundQuery) greedySpanningBound(n, eCnt int, visited uint8, cur uint64, steps int) uint64 {
	for range steps {
		bestStep := ^uint64(0)
		bestRel := -1
		for ei := range eCnt {
			e := q.Edges[ei]
			lIn := visited&(uint8(1)<<e.LeftRel) != 0
			rIn := visited&(uint8(1)<<e.RightRel) != 0
			if lIn == rIn {
				continue
			}
			deg, nextRel := q.Rels[e.LeftRel].Cols[e.LeftCol].MaxDeg, int(e.LeftRel)
			if lIn {
				deg, nextRel = q.Rels[e.RightRel].Cols[e.RightCol].MaxDeg, int(e.RightRel)
			}
			if deg < bestStep {
				bestStep, bestRel = deg, nextRel
			}
		}
		if bestRel < 0 {
			break
		}
		cur = safeBoundMulUint64Sat(cur, bestStep)
		visited |= uint8(1) << uint(bestRel)
	}
	for r := range n {
		if visited&(uint8(1)<<uint(r)) == 0 {
			cur = safeBoundMulUint64Sat(cur, q.Rels[r].Rows)
		}
	}
	return cur
}

func edgesConnectRel(edges []SafeBoundEdge, mask, rel int) bool {
	for _, e := range edges {
		if (int(e.RightRel) == rel && mask&(1<<e.LeftRel) != 0) || (int(e.LeftRel) == rel && mask&(1<<e.RightRel) != 0) {
			return true
		}
	}
	return false
}

// EstimateMultiWayJoinBound computes a provably sound upper bound on any
// 1..6-way star, chain, tree, or cyclic equi-join query (0 B/op, 0 allocs/op).
func (q *SafeBoundQuery) EstimateMultiWayJoinBound() uint64 {
	if q == nil || q.RelCount == 0 {
		return 0
	}
	n := min(int(q.RelCount), SafeBoundMaxRels)
	for i := range n {
		if q.Rels[i].Rows == 0 {
			return 0
		}
	}
	if n == 1 {
		return q.Rels[0].Rows
	}
	eCnt := min(int(q.EdgeCount), len(q.Edges))
	for i := range eCnt {
		e := q.Edges[i]
		if int(e.LeftRel) >= n || int(e.RightRel) >= n {
			return 0
		}
		lc := q.Rels[e.LeftRel].Cols[e.LeftCol]
		rc := q.Rels[e.RightRel].Cols[e.RightCol]
		if lc.L1 == 0 || rc.L1 == 0 || lc.NDV == 0 || rc.NDV == 0 {
			return 0
		}
	}
	best := q.Rels[0].Rows
	for i := 1; i < n; i++ {
		best = safeBoundMulUint64Sat(best, q.Rels[i].Rows)
	}

	if eCnt >= n-1 {
		attr := q.Edges[0].Attr
		allSameAttr := true
		var seenMask uint8
		var starCols [SafeBoundMaxRels]SafeBoundColStats
		for i := range eCnt {
			e := q.Edges[i]
			if e.Attr != attr {
				allSameAttr = false
				break
			}
			if bitL := uint8(1) << e.LeftRel; seenMask&bitL == 0 {
				starCols[e.LeftRel] = q.Rels[e.LeftRel].Cols[e.LeftCol]
				seenMask |= bitL
			}
			if bitR := uint8(1) << e.RightRel; seenMask&bitR == 0 {
				starCols[e.RightRel] = q.Rels[e.RightRel].Cols[e.RightCol]
				seenMask |= bitR
			}
		}
		if allSameAttr && seenMask == uint8((1<<uint(n))-1) {
			best = min(best, EstimateStarJoinBound(starCols[:n]))
		}
	}

	for startEdge := range eCnt {
		e0 := q.Edges[startEdge]
		if e0.LeftRel == e0.RightRel {
			continue
		}
		seed := EstimateBinaryJoinBound(q.Rels[e0.LeftRel].Cols[e0.LeftCol], q.Rels[e0.RightRel].Cols[e0.RightCol])
		best = min(best, q.greedySpanningBound(n, eCnt, (uint8(1)<<e0.LeftRel)|(uint8(1)<<e0.RightRel), seed, n-2))
	}
	for root := range n {
		best = min(best, q.greedySpanningBound(n, eCnt, uint8(1)<<uint(root), q.Rels[root].Rows, n-1))
	}
	if n >= 3 && eCnt >= 3 {
		for r0 := range n {
			if !q.Rels[r0].SetSemantics {
				continue
			}
			for r1 := r0 + 1; r1 < n; r1++ {
				if !q.Rels[r1].SetSemantics {
					continue
				}
				for r2 := r1 + 1; r2 < n; r2++ {
					if !q.Rels[r2].SetSemantics {
						continue
					}
					a01, ok01 := findDistinctEdgeAttr(q.Edges[:eCnt], r0, r1, 0, 0, 0)
					if !ok01 {
						continue
					}
					a12, ok12 := findDistinctEdgeAttr(q.Edges[:eCnt], r1, r2, 1, a01, 0)
					if !ok12 {
						continue
					}
					if _, ok20 := findDistinctEdgeAttr(q.Edges[:eCnt], r2, r0, 2, a01, a12); !ok20 {
						continue
					}
					agm := safeBoundCeilFloat(math.Sqrt(float64(q.Rels[r0].Rows) * float64(q.Rels[r1].Rows) * float64(q.Rels[r2].Rows)))
					visited := (uint8(1) << uint(r0)) | (uint8(1) << uint(r1)) | (uint8(1) << uint(r2))
					best = min(best, q.greedySpanningBound(n, eCnt, visited, safeBoundToUint64Ceil(agm), n-3))
				}
			}
		}
	}
	return best
}

func findDistinctEdgeAttr(edges []SafeBoundEdge, rA, rB, exclCnt int, excl1, excl2 uint8) (uint8, bool) {
	for _, e := range edges {
		if (exclCnt >= 1 && e.Attr == excl1) || (exclCnt >= 2 && e.Attr == excl2) {
			continue
		}
		if (int(e.LeftRel) == rA && int(e.RightRel) == rB) || (int(e.LeftRel) == rB && int(e.RightRel) == rA) {
			return e.Attr, true
		}
	}
	return 0, false
}

func (q *SafeBoundQuery) subQueryBound(mask uint8) uint64 {
	var sub SafeBoundQuery
	remap := [SafeBoundMaxRels]int8{-1, -1, -1, -1, -1, -1}
	n := min(int(q.RelCount), SafeBoundMaxRels)
	var k uint8
	for i := range n {
		if mask&(uint8(1)<<uint(i)) != 0 {
			sub.Rels[k] = q.Rels[i]
			remap[i] = int8(k)
			k++
		}
	}
	sub.RelCount = k
	eCnt := min(int(q.EdgeCount), len(q.Edges))
	for i := range eCnt {
		e := q.Edges[i]
		if l, r := remap[e.LeftRel], remap[e.RightRel]; l >= 0 && r >= 0 {
			sub.Edges[sub.EdgeCount] = SafeBoundEdge{Attr: e.Attr, LeftRel: uint8(l), LeftCol: e.LeftCol, RightRel: uint8(r), RightCol: e.RightCol}
			sub.EdgeCount++
		}
	}
	return sub.EstimateMultiWayJoinBound()
}

// ChooseJoinOrder computes the optimal left-deep join order over q (1..6
// relations) minimizing cumulative SafeBound worst-case intermediate sizes.
func (q *SafeBoundQuery) ChooseJoinOrder(orderOut []uint8) ([]uint8, uint64) {
	if q == nil || q.RelCount == 0 {
		return orderOut[:0], 0
	}
	n := min(int(q.RelCount), SafeBoundMaxRels)
	if cap(orderOut) < n {
		orderOut = make([]uint8, n)
	} else {
		orderOut = orderOut[:n]
	}
	if n == 1 {
		orderOut[0] = q.Rels[0].ID
		return orderOut, 0
	}

	const maxSubsets = 1 << SafeBoundMaxRels
	var dpCost, dpCard [maxSubsets]uint64
	var dpLast [maxSubsets]uint8
	fullMask := (1 << uint(n)) - 1
	for m := 1; m <= fullMask; m++ {
		dpCost[m] = ^uint64(0)
	}
	for i := range n {
		bit := 1 << uint(i)
		dpCost[bit] = 0
		dpCard[bit] = q.Rels[i].Rows
		dpLast[bit] = uint8(i)
	}
	edges := q.Edges[:min(int(q.EdgeCount), len(q.Edges))]
	for mask := 1; mask < fullMask; mask++ {
		if dpCost[mask] == ^uint64(0) {
			continue
		}
		var connMask int
		for cand := range n {
			if mask&(1<<uint(cand)) == 0 && edgesConnectRel(edges, mask, cand) {
				connMask |= 1 << uint(cand)
			}
		}
		for next := range n {
			bit := 1 << uint(next)
			if mask&bit != 0 || (connMask != 0 && connMask&bit == 0) {
				continue
			}
			nextMask := mask | bit
			card := q.subQueryBound(uint8(nextMask))
			cost := safeBoundAddUint64Sat(dpCost[mask], card)
			if cost < dpCost[nextMask] || (cost == dpCost[nextMask] && card < dpCard[nextMask]) {
				dpCost[nextMask] = cost
				dpCard[nextMask] = card
				dpLast[nextMask] = uint8(next)
			}
		}
	}
	curMask := fullMask
	for pos := n - 1; pos >= 0; pos-- {
		r := dpLast[curMask]
		orderOut[pos] = q.Rels[r].ID
		curMask &^= 1 << uint(r)
	}
	return orderOut, dpCost[fullMask]
}
