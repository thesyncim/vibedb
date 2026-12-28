package planner

import (
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	defaultDPhypMaxRelations = 16
	dphypFlatMaxRelations    = 12
	defaultMaxCsgCmpPairs    = 100_000
	maxPooledDPhypSlots      = 4096
	maxPooledDPhypNodes      = 4096
)

func newDPhypSolver() *dphypSolver {
	s := new(dphypSolver)
	s.binaryAdj = s.adjInline[:0]
	s.predsBuf = s.predsInline[:0]
	s.dpFlat = s.dpInline[:0]
	return s
}

func (s *dphypSolver) resetForPool() bool {
	s.reset()
	return cap(s.dpTable) <= maxPooledDPhypSlots &&
		cap(s.dpFlat) <= maxPooledDPhypSlots &&
		cap(s.dpDirty) <= maxPooledDPhypSlots &&
		cap(s.arena.nodes) <= maxPooledDPhypNodes
}

var dphypPool = memlife.NewPool(newDPhypSolver, (*dphypSolver).resetForPool)

// PlanJoinTree uses exact DPhyp enumeration within the relation and pair
// budgets. Larger searches fall back to Greedy Operator Ordering.
func PlanJoinTree(hg JoinHypergraph) JoinTreePlan {
	n := len(hg.Relations)
	if n == 0 {
		return JoinTreePlan{Algorithm: "dphyp"}
	}
	hg.Config = hg.Config.withDefaults()
	hg.Objective = hg.Objective.withDefaults()
	if hg.DPhypMaxRelations <= 0 {
		hg.DPhypMaxRelations = defaultDPhypMaxRelations
	}
	if hg.DPhypMaxRelations > 62 {
		hg.DPhypMaxRelations = 62
	}
	if hg.MaxCsgCmpPairs <= 0 {
		hg.MaxCsgCmpPairs = defaultMaxCsgCmpPairs
	}

	if n == 1 {
		leaf := buildLeafJoinNodeValue(0, hg.Relations[0], hg.Config, hg.Objective)
		return JoinTreePlan{
			Root:      &leaf,
			Algorithm: "dphyp",
			Subplans:  1,
		}
	}

	if n <= hg.DPhypMaxRelations {
		s := dphypPool.Get()
		plan, ok := s.plan(&hg)
		dphypPool.Put(s)
		if ok {
			return plan
		}
	}

	hg.Edges = normalizeHyperedgesInto(nil, hg.Edges, n)
	return planJoinTreeGOO(hg)
}

type dphypDPSlot struct {
	mask RelMask
	node joinNodeRef
}

// A solver owns all scratch storage for one search. The flat and sparse
// tables are mutually exclusive. Only the winning tree escapes the pool.
type dphypSolver struct {
	hg          JoinHypergraph
	n           int
	dpFlat      []joinNodeRef
	dpTable     []dphypDPSlot
	dpDirty     []uint32
	dpCount     int
	hyperEdges  []int
	subplans    int
	arena       joinNodeArena
	pairs       int
	probes      int
	maxProbes   int
	predsBuf    []JoinEdgeInput
	binaryAdj   []RelMask
	adjInline   [16]RelMask
	predsInline [8]JoinEdgeInput
	dpInline    [64]joinNodeRef
	dpDirtyAll  bool
	exceeded    bool
}

func (s *dphypSolver) plan(hg *JoinHypergraph) (JoinTreePlan, bool) {
	s.n = len(hg.Relations)
	edges := normalizeHyperedgesInto(s.hg.Edges, hg.Edges, s.n)
	s.hg = *hg
	s.hg.Edges = edges
	buildJoinLeaves(hg, &s.arena)
	if cap(s.arena.links) < s.n {
		s.arena.links = make([]joinNodeLink, s.n)
	} else {
		s.arena.links = s.arena.links[:s.n]
		clear(s.arena.links)
	}
	s.initDP()
	s.initAdjacency()

	plan, rootRef, ok := s.solve(s.binaryAdj)
	if ok {
		plan.Root = s.arena.materializeTree(rootRef)
	}
	s.reset()
	return plan, ok
}

func (s *dphypSolver) initDP() {
	if s.n <= dphypFlatMaxRelations {
		s.dpFlat = resizeJoinBuffer(s.dpFlat, 1<<uint(s.n))
		s.dpTable = nil
	} else if len(s.dpTable) == 0 {
		s.dpTable = make([]dphypDPSlot, 256)
	}
}

func (s *dphypSolver) initAdjacency() {
	s.binaryAdj = resizeJoinBuffer(s.binaryAdj, s.n)
	for i := range s.hg.Edges {
		e := &s.hg.Edges[i]
		if e.Left.Count() == 1 && e.Right.Count() == 1 {
			u, v := e.Left.LowestBit(), e.Right.LowestBit()
			s.binaryAdj[u] |= e.Right
			s.binaryAdj[v] |= e.Left
		} else {
			s.hyperEdges = append(s.hyperEdges, i)
		}
	}
}

// Clear borrowed data and search counters on both success and budget exhaustion.
func (s *dphypSolver) reset() {
	clear(s.dpFlat)
	s.dpFlat = s.dpFlat[:0]
	if s.dpDirtyAll || len(s.dpDirty)*4 >= len(s.dpTable) {
		clear(s.dpTable)
	} else {
		for _, pos := range s.dpDirty {
			s.dpTable[pos] = dphypDPSlot{}
		}
	}
	s.dpDirty = s.dpDirty[:0]
	s.dpDirtyAll = false
	s.dpCount = 0
	clear(s.binaryAdj)
	s.hyperEdges = s.hyperEdges[:0]
	clear(s.hg.Edges)
	s.hg = JoinHypergraph{Edges: s.hg.Edges[:0]}
	clear(s.predsBuf[:cap(s.predsBuf)])
	s.predsBuf = s.predsBuf[:0]
	s.arena.reset()
	s.subplans, s.pairs, s.probes = 0, 0, 0
	s.exceeded = false
}

func joinKeyHash(key uint64) uint64 {
	x := key * 0x9e3779b97f4a7c15
	return x ^ (x >> 32)
}

func (s *dphypSolver) getDP(mask RelMask) joinNodeRef {
	if len(s.dpFlat) != 0 {
		return s.dpFlat[mask]
	}
	if len(s.dpTable) == 0 {
		return 0
	}
	m := uint64(len(s.dpTable) - 1)
	for pos := joinKeyHash(uint64(mask)) & m; ; pos = (pos + 1) & m {
		slot := s.dpTable[pos]
		if slot.mask == 0 {
			return 0
		}
		if slot.mask == mask {
			return slot.node
		}
	}
}

func (s *dphypSolver) growDPTable() {
	old := s.dpTable
	size := max(64, len(old)*2)
	next := make([]dphypDPSlot, size)
	m := uint64(size - 1)
	for _, slot := range old {
		if slot.mask == 0 {
			continue
		}
		pos := joinKeyHash(uint64(slot.mask)) & m
		for next[pos].mask != 0 {
			pos = (pos + 1) & m
		}
		next[pos] = slot
	}
	s.dpTable = next
	s.dpDirty = s.dpDirty[:0]
	s.dpDirtyAll = true
}

func (s *dphypSolver) setDP(mask RelMask, node joinNodeRef) {
	if len(s.dpFlat) != 0 {
		if s.dpFlat[mask] == 0 && node != 0 {
			s.subplans++
		}
		s.dpFlat[mask] = node
		return
	}
	if (s.dpCount+1)*10 > len(s.dpTable)*7 {
		s.growDPTable()
	}
	m := uint64(len(s.dpTable) - 1)
	for pos := joinKeyHash(uint64(mask)) & m; ; pos = (pos + 1) & m {
		slot := &s.dpTable[pos]
		if slot.mask == 0 {
			slot.mask = mask
			slot.node = node
			s.dpCount++
			if !s.dpDirtyAll {
				s.dpDirty = append(s.dpDirty, uint32(pos))
			}
			if node != 0 {
				s.subplans++
			}
			return
		}
		if slot.mask == mask {
			slot.node = node
			return
		}
	}
}

func (s *dphypSolver) solve(binaryAdj []RelMask) (JoinTreePlan, joinNodeRef, bool) {
	s.maxProbes = max(s.hg.MaxCsgCmpPairs*64, 1<<20)
	for i := 0; i < s.n; i++ {
		s.setDP(SingletonRel(i), joinNodeRef(i+1))
	}

	// Main DPhyp loop: iterate i from N-1 down to 0.
	for i := s.n - 1; i >= 0; i-- {
		if s.exceeded {
			return JoinTreePlan{}, 0, false
		}
		si := SingletonRel(i)
		s.emitCsg(si, binaryAdj)
		s.enumerateCsgRec(si, PrefixMask(i), binaryAdj)
	}
	if s.exceeded {
		return JoinTreePlan{}, 0, false
	}

	full := (RelMask(1) << uint(s.n)) - 1
	root := s.getDP(full)
	if root == 0 {
		// Disconnected graph: combine maximal connected components via cross-product.
		root = s.combineDisconnectedComponents(full)
	}
	return JoinTreePlan{
		Algorithm:   "dphyp",
		CsgCmpPairs: s.pairs,
		Subplans:    s.subplans,
		Reordered:   s.arena.isReordered(root),
	}, root, true
}

// neighborhood computes N(sub, forbidden) over hyperedges: for each hyperedge
// (u, v) whose source endpoint is contained in sub and whose target endpoint is
// completely disjoint from (sub ∪ forbidden), add the minimal relation of the
// target endpoint to the neighborhood.
func (s *dphypSolver) neighborhood(sub, forbidden RelMask, binaryAdj []RelMask) RelMask {
	excl := sub.Union(forbidden)
	var nbh RelMask
	for w := uint64(sub); w != 0; w &= w - 1 {
		nbh |= binaryAdj[bits.TrailingZeros64(w)]
	}
	nbh &^= excl
	for _, idx := range s.hyperEdges {
		e := &s.hg.Edges[idx]
		// Forward direction: e.Left ⊆ sub, e.Right disjoint from excl.
		if e.Left.SubsetOf(sub) && !e.Right.Overlaps(excl) {
			nbh = nbh.Union(e.Right.LowestBitMask())
		}
		// Reverse direction: e.Right ⊆ sub, e.Left disjoint from excl.
		// Even asymmetric joins (Left/Semi/Anti) must be discoverable in both
		// hypergraph directions so DPhyp enumerates (S1, S2) regardless of which
		// side has the higher minimal index; direction legality is enforced in emitCsgCmp.
		if e.Right.SubsetOf(sub) && !e.Left.Overlaps(excl) {
			nbh = nbh.Union(e.Left.LowestBitMask())
		}
	}
	return nbh
}

func (s *dphypSolver) enumerateCsgRec(s1, x RelMask, binaryAdj []RelMask) {
	if s.exceeded {
		return
	}
	nbh := s.neighborhood(s1, x, binaryAdj)
	if nbh.Empty() {
		return
	}
	// Enumerate non-empty subsets of nbh in strictly ascending order with zero
	// allocations: sub = (sub - nbh) & nbh walks every non-empty submask.
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.probes++
		if s.probes > s.maxProbes {
			s.exceeded = true
			return
		}
		next := s1.Union(sub)
		if s.getDP(next) != 0 {
			s.emitCsg(next, binaryAdj)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.enumerateCsgRec(s1.Union(sub), nextForbidden, binaryAdj)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) emitCsg(s1 RelMask, binaryAdj []RelMask) {
	if s.exceeded {
		return
	}
	minBit := s1.LowestBit()
	x := s1.Union(PrefixMask(minBit))
	nbh := s.neighborhood(s1, x, binaryAdj)
	if nbh.Empty() {
		return
	}
	// Iterate neighbors in descending index order per Moerkotte & Neumann
	// Algorithm 2 using bits.LeadingZeros64 with zero heap allocations.
	for rem := uint64(nbh); rem != 0; {
		vj := 63 - bits.LeadingZeros64(rem)
		rem &^= uint64(1) << uint(vj)
		s2 := SingletonRel(vj)
		if s.getDP(s2) != 0 {
			s.tryEmitCsgCmp(s1, s2)
			if s.exceeded {
				return
			}
		}
		s.enumerateCmpRec(s1, s2, x.Union(nbh.Intersect(PrefixMask(vj))), binaryAdj)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) enumerateCmpRec(s1, s2, x RelMask, binaryAdj []RelMask) {
	if s.exceeded {
		return
	}
	nbh := s.neighborhood(s2, x, binaryAdj)
	if nbh.Empty() {
		return
	}
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.probes++
		if s.probes > s.maxProbes {
			s.exceeded = true
			return
		}
		nextS2 := s2.Union(sub)
		if s.getDP(nextS2) != 0 {
			s.tryEmitCsgCmp(s1, nextS2)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.enumerateCmpRec(s1, s2.Union(sub), nextForbidden, binaryAdj)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) tryEmitCsgCmp(s1, s2 RelMask) {
	leftPlan := s.getDP(s1)
	rightPlan := s.getDP(s2)
	if leftPlan == 0 || rightPlan == 0 {
		return
	}
	union := s1.Union(s2)

	// Collect all eligible hyperedges connecting s1 and s2 using reusable scratch buffer.
	preds := s.predsBuf[:0]
	var joinType JoinType
	foundEdge := false
	swapped := false
	allInner := true

	for i := range s.hg.Edges {
		e := &s.hg.Edges[i]
		if !e.conflictSatisfied(union) {
			continue
		}
		forward := e.Left.SubsetOf(s1) && e.Right.SubsetOf(s2)
		reverse := e.Left.SubsetOf(s2) && e.Right.SubsetOf(s1)
		if !forward && !reverse {
			continue
		}
		if !foundEdge {
			foundEdge = true
			joinType = e.JoinType
			allInner = joinType.isInnerOrCross()
			swapped = !allInner && reverse
		} else if !allInner || !e.JoinType.isInnerOrCross() {
			// Only inner edges can be merged into a single join step.
			s.predsBuf = preds[:0]
			return
		}
		preds = append(preds, e.Predicates...)
	}
	s.predsBuf = preds
	if !foundEdge {
		return
	}

	s.pairs++
	if s.pairs > s.hg.MaxCsgCmpPairs {
		s.exceeded = true
		return
	}

	// Ensure asymmetric joins (Left, Right, Semi, Anti) receive their preserved
	// and nullable/probe sides in canonical orientation.
	lRef, rRef := leftPlan, rightPlan
	if swapped {
		lRef, rRef = rightPlan, leftPlan
	}

	prev := s.getDP(union)
	var eval joinStepEval
	lMask := s.arena.node(lRef).RelMask
	rMask := s.arena.node(rRef).RelMask
	if eval.evaluateWithSets(
		&s.arena, lRef, rRef,
		ColSet{low: uint64(lMask)},
		ColSet{low: uint64(rMask)},
		joinType, preds, s.hg.Relations, s.hg.Config, s.hg.Objective, prev,
	) {
		s.setDP(union, eval.materialize(&s.arena, preds))
	}
}

func (e *JoinHyperedge) conflictSatisfied(union RelMask) bool {
	if !e.TES.SubsetOf(union) {
		return false
	}
	for _, cr := range e.ConflictRules {
		if union.Overlaps(cr.From) && !cr.To.SubsetOf(union) {
			return false
		}
	}
	return true
}

func (s *dphypSolver) combineDisconnectedComponents(full RelMask) joinNodeRef {
	// Find maximal connected subsets present in DP table that partition full.
	var compBuf [16]joinNodeRef
	components := compBuf[:0]
	remaining := full
	for !remaining.Empty() {
		var bestMask RelMask
		bestSize := 0
		if len(s.dpFlat) != 0 {
			for m := RelMask(1); int(m) < len(s.dpFlat); m++ {
				if s.dpFlat[m] != 0 && m.SubsetOf(remaining) {
					if cnt := m.Count(); cnt > bestSize {
						bestSize = cnt
						bestMask = m
					}
				}
			}
		} else {
			for _, slot := range s.dpTable {
				if slot.mask != 0 && slot.mask.SubsetOf(remaining) && slot.mask.Count() > bestSize {
					bestSize = slot.mask.Count()
					bestMask = slot.mask
				}
			}
		}
		if bestMask.Empty() {
			bit := remaining.LowestBit()
			bestMask = SingletonRel(bit)
		}
		components = append(components, s.getDP(bestMask))
		remaining = remaining.Diff(bestMask)
	}
	// Combine smallest components first (minimizing cross-product intermediate size).
	slices.SortFunc(components, func(aRef, bRef joinNodeRef) int {
		a, b := s.arena.node(aRef), s.arena.node(bRef)
		if a.EstimatedRows < b.EstimatedRows {
			return -1
		}
		if a.EstimatedRows > b.EstimatedRows {
			return 1
		}
		return a.RelMask.LowestBit() - b.RelMask.LowestBit()
	})
	cur := components[0]
	for i := 1; i < len(components); i++ {
		var eval joinStepEval
		curMask := s.arena.node(cur).RelMask
		compMask := s.arena.node(components[i]).RelMask
		if eval.evaluateWithSets(
			&s.arena, cur, components[i],
			ColSet{low: uint64(curMask)},
			ColSet{low: uint64(compMask)},
			JoinCross, nil, s.hg.Relations, s.hg.Config, s.hg.Objective, 0,
		) {
			cur = eval.materialize(&s.arena, nil)
		}
	}
	return cur
}
