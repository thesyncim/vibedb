package planner

type greedyEdge struct {
	edge        *JoinHyperedge
	left, right greedyEdgeSide
	used        bool
}

type greedyEdgeSide struct {
	inline [2]int
	n      int
	extra  []int
}

func (side *greedyEdgeSide) add(rel ColumnID) bool {
	if side.n < len(side.inline) {
		side.inline[side.n] = int(rel)
	} else {
		side.extra = append(side.extra, int(rel))
	}
	side.n++
	return true
}

// tree returns the current tree covering this entire side, or -1 if it
// still spans several trees.
func (side *greedyEdgeSide) tree(relToTree []int) int {
	if side.n == 0 {
		return -1
	}
	t := relToTree[side.inline[0]]
	if side.n > 1 && relToTree[side.inline[1]] != t {
		return -1
	}
	for _, r := range side.extra {
		if relToTree[r] != t {
			return -1
		}
	}
	return t
}

func (e *greedyEdge) endpoints(relToTree []int) (left, right int, ready bool) {
	if e.used {
		return 0, 0, false
	}
	left = e.left.tree(relToTree)
	if left < 0 {
		return 0, 0, false
	}
	right = e.right.tree(relToTree)
	if left == right {
		e.used = true
	}
	return left, right, right >= 0 && !e.used
}

type greedyPair struct {
	a, b     int
	preds    []JoinEdgeInput
	joinType JoinType
	swapped  bool
	valid    bool
}

type greedyPairSlot struct {
	key uint64
	idx int32
	gen uint32
}

// Each edge contributes at most one pair per round. The index has room
// for twice that many pairs, and the slice keeps the evaluation order.
type greedyPairs struct {
	slots []greedyPairSlot
	order []greedyPair
	gen   uint32
}

func (p *greedyPairs) reset() {
	p.gen++
	if p.gen == 0 {
		clear(p.slots)
		p.gen = 1
	}
	p.order = p.order[:0]
}

func (p *greedyPairs) add(left, right int, edge *JoinHyperedge) {
	a, b := min(left, right), max(left, right)
	key := uint64(uint32(a)) | uint64(uint32(b))<<32
	mask := uint64(len(p.slots) - 1)
	for pos := joinKeyHash(key) & mask; ; pos = (pos + 1) & mask {
		slot := &p.slots[pos]
		if slot.gen != p.gen {
			*slot = greedyPairSlot{key: key, idx: int32(len(p.order)), gen: p.gen}
			p.order = append(p.order, greedyPair{
				a: a, b: b, joinType: edge.JoinType,
				swapped: left != a && !edge.JoinType.isInnerOrCross(),
				preds:   edge.borrowPredicates(), valid: true,
			})
			return
		}
		if slot.key != key {
			continue
		}
		pair := &p.order[slot.idx]
		if !pair.joinType.isInnerOrCross() || !edge.JoinType.isInnerOrCross() {
			pair.valid = false
			return
		}
		if edge.JoinType == JoinInner {
			pair.joinType = JoinInner
		}
		pair.preds = append(pair.preds, edge.Predicates...)
		return
	}
}

// Limit capacity so combining edges never writes into the caller's slice.
func (e *JoinHyperedge) borrowPredicates() []JoinEdgeInput {
	n := len(e.Predicates)
	return e.Predicates[:n:n]
}

// planJoinTreeGOO implements Fegaras's Greedy Operator Ordering (GOO), which
// constructs high-quality bushy join trees in O(N * E) time for arbitrarily
// large join graphs (30-100+ tables) by indexing active subtrees per relation
// and iterating only over active hyperedges.
func planJoinTreeGOO(hg JoinHypergraph) JoinTreePlan {
	n := len(hg.Relations)
	arena := joinNodeArena{
		nodes: make([]JoinTreeNode, 0, max(1, 2*n-1)),
	}
	buildJoinLeaves(&hg, &arena)
	trees := make([]joinNodeRef, n)
	for i := range n {
		trees[i] = joinNodeRef(i + 1)
	}
	// relToTree[r] gives the current index in trees containing relation r.
	// Intrusive linked lists (headRel/tailRel/nextRel) track members per tree
	// without allocating per-tree slices.
	intSlab := make([]int, 4*n)
	relToTree := intSlab[:n]
	headRel := intSlab[n : 2*n]
	tailRel := intSlab[2*n : 3*n]
	nextRel := intSlab[3*n : 4*n]
	treeSets := make([]ColSet, n)
	for i := 0; i < n; i++ {
		relToTree[i] = i
		headRel[i] = i
		tailRel[i] = i
		nextRel[i] = -1
		treeSets[i].Add(ColumnID(i))
	}

	// Above 64 relations a RelMask cannot verify conflict rules. Preserve
	// authored order whenever a join in such a graph constrains reordering.
	edges := make([]greedyEdge, len(hg.Edges))
	preserveOrder := false
	for i := range hg.Edges {
		e := &hg.Edges[i]
		edges[i].edge = e
		left, right := extractEdgeSideSets(*e, n)
		left.ForEach(edges[i].left.add)
		right.ForEach(edges[i].right.add)
		if n > 64 && (!e.JoinType.isInnerOrCross() || len(e.ConflictRules) > 0) {
			preserveOrder = true
		}
	}
	var candidates greedyPairs
	if !preserveOrder {
		candidates.slots = make([]greedyPairSlot, max(64, nextIndexPow2(len(edges)*2+1)))
		candidates.order = make([]greedyPair, 0, len(edges))
	}
	arena.edges.head = make([]JoinEdgeInput, max(1, len(edges)))

	pairs := 0
	for len(trees) > 1 {
		bestI, bestJ := -1, -1
		hasBest := false
		var bestEval joinStepEval
		var bestPreds []JoinEdgeInput

		if preserveOrder {
			for ei := range edges {
				ge := &edges[ei]
				tL, tR, ready := ge.endpoints(relToTree)
				if !ready {
					continue
				}
				// Apply the earliest ready edge in authored order with exact L/R orientation.
				preds := ge.edge.borrowPredicates()
				ge.used = true
				if ge.edge.JoinType.isInnerOrCross() {
					for ej := ei + 1; ej < len(edges); ej++ {
						oe := &edges[ej]
						if !oe.edge.JoinType.isInnerOrCross() {
							continue
						}
						oL, oR, ready := oe.endpoints(relToTree)
						if !ready || !((oL == tL && oR == tR) || (oL == tR && oR == tL)) {
							continue
						}
						preds = append(preds, oe.edge.Predicates...)
						oe.used = true
					}
				}
				pairs++
				if bestEval.evaluateWithSets(
					&arena, trees[tL], trees[tR],
					treeSets[tL], treeSets[tR],
					ge.edge.JoinType, preds, hg.Relations, hg.Config, hg.Objective, 0,
				) {
					hasBest = true
					bestPreds = preds
					bestI, bestJ = tL, tR
					if bestI > bestJ {
						bestI, bestJ = bestJ, bestI
					}
				}
				break
			}
		} else {
			candidates.reset()
			for ei := range edges {
				ge := &edges[ei]
				tL, tR, ready := ge.endpoints(relToTree)
				if !ready {
					continue
				}
				if n <= 64 {
					unionMask := arena.node(trees[tL]).RelMask.Union(arena.node(trees[tR]).RelMask)
					if !ge.edge.conflictSatisfied(unionMask) {
						continue
					}
				}
				candidates.add(tL, tR, ge.edge)
			}

			var candEval joinStepEval
			for i := range candidates.order {
				acc := &candidates.order[i]
				if !acc.valid {
					continue
				}
				pairs++
				lIdx, rIdx := acc.a, acc.b
				if acc.swapped {
					lIdx, rIdx = acc.b, acc.a
				}
				var inc *joinStepEval
				if hasBest {
					inc = &bestEval
				}
				if candEval.evaluateWithIncumbent(
					&arena, trees[lIdx], trees[rIdx],
					treeSets[lIdx], treeSets[rIdx],
					acc.joinType, acc.preds, hg.Relations, hg.Config, hg.Objective, inc,
				) {
					hasBest = true
					bestEval = candEval
					bestPreds = acc.preds
					bestI, bestJ = acc.a, acc.b
				}
			}
		}

		if !hasBest {
			// Disconnected components: combine the two smallest trees via cross product.
			bestI, bestJ = 0, 1
			if arena.node(trees[1]).EstimatedRows < arena.node(trees[0]).EstimatedRows {
				bestI, bestJ = 1, 0
			}
			for i := 2; i < len(trees); i++ {
				rowsI := arena.node(trees[i]).EstimatedRows
				if rowsI < arena.node(trees[bestI]).EstimatedRows {
					bestJ = bestI
					bestI = i
				} else if rowsI < arena.node(trees[bestJ]).EstimatedRows {
					bestJ = i
				}
			}
			if bestI > bestJ {
				bestI, bestJ = bestJ, bestI
			}
			pairs++
			bestEval.evaluateWithSets(
				&arena, trees[bestI], trees[bestJ],
				treeSets[bestI], treeSets[bestJ],
				JoinCross, nil, hg.Relations, hg.Config, hg.Objective, 0,
			)
			bestPreds = nil
		}

		// Materialize only the winning merge directly into the pre-sized slab.
		trees[bestI] = bestEval.materializeDirect(&arena, bestPreds)
		// Splice bestJ's intrusive relation list onto bestI in O(|bestJ|).
		for r := headRel[bestJ]; r != -1; r = nextRel[r] {
			relToTree[r] = bestI
		}
		nextRel[tailRel[bestI]] = headRel[bestJ]
		tailRel[bestI] = tailRel[bestJ]
		treeSets[bestI].UnionWith(treeSets[bestJ])

		last := len(trees) - 1
		if bestJ != last {
			trees[bestJ] = trees[last]
			headRel[bestJ] = headRel[last]
			tailRel[bestJ] = tailRel[last]
			treeSets[bestJ] = treeSets[last]
			for r := headRel[bestJ]; r != -1; r = nextRel[r] {
				relToTree[r] = bestJ
			}
		}
		trees = trees[:last]
		headRel = headRel[:last]
		tailRel = tailRel[:last]
		treeSets = treeSets[:last]
	}

	root := &arena.nodes[trees[0]-1]
	return JoinTreePlan{
		Root:        root,
		Algorithm:   "goo",
		CsgCmpPairs: pairs,
		Subplans:    2*n - 1,
		Reordered:   root.isReordered(),
	}
}
