package query

import (
	"errors"
	"math"
)

// ErrInvalidJoinGraph reports malformed relation or edge definitions passed to
// PredicateTransfer.
var ErrInvalidJoinGraph = errors.New("query: invalid predicate transfer join graph")

// PTColumnarRelation describes one base relation's int64 join-key columns for
// zero-copy semi-join reduction. Columns are stored column-major: Cols[c] has
// length RowCount. The relation's underlying slices are never mutated.
type PTColumnarRelation struct {
	Cols     [][]int64
	RowCount int
}

// PTJoinEdge represents an equi-join condition:
//
//	Relations[LeftRel].Cols[LeftCol] == Relations[RightRel].Cols[RightCol]
type PTJoinEdge struct {
	LeftRel  int
	LeftCol  int
	RightRel int
	RightCol int
}

// PredicateTransferStats summarizes semi-join reduction effectiveness.
type PredicateTransferStats struct {
	InputRows     uint64
	SurvivingRows uint64
	FilteredRows  uint64
	BloomTested   uint64
	BloomAdmitted uint64
	Passes        int
}

// PredicateTransferScratch owns reusable flat, pointer-free slabs across
// repeated Execute calls so steady-state Predicate Transfer performs zero heap
// allocations.
type PredicateTransferScratch struct {
	active     [][]uint32
	nextActive [][]uint32
	blooms     []joinBloom
	hashes     []uint64
	selected   []uint32

	// BFS spanning tree and pass order scratch.
	parent   []int
	parentEd []int
	depth    []int
	visited  []bool
	queue    []int
	order    []int
	isTree   []bool
	adjHead  []int
	adjNext  []int
	adjTo    []int
	adjEdge  []int
}

// Reset retains backing capacities for reuse by the next Execute call.
func (s *PredicateTransferScratch) Reset() {
	for i := range s.active {
		s.active[i] = s.active[i][:0]
	}
	for i := range s.nextActive {
		s.nextActive[i] = s.nextActive[i][:0]
	}
	s.hashes = s.hashes[:0]
	s.selected = s.selected[:0]
	s.queue = s.queue[:0]
	s.order = s.order[:0]
}

// ActiveRows returns the surviving row IDs for relation rel after Execute.
// The returned slice aliases scratch storage and is valid until the next
// Execute or Reset call.
func (s *PredicateTransferScratch) ActiveRows(rel int) []uint32 {
	if rel < 0 || rel >= len(s.active) {
		return nil
	}
	return s.active[rel]
}

// PredicateTransfer runs a Yannakakis-style forward + backward SIMD blocked
// Bloom filter propagation pass over an arbitrary multi-way equi-join graph
// (chains, stars, trees, and cyclic graphs).
//
// Each edge reuses query.joinBloom (32-byte blocked Bloom filter with NEON/AVX2
// batch insert and selectAdmitted probing). Because Bloom filters have strict
// one-sided error (no false negatives), the surviving row set for every
// relation is guaranteed to be a superset of its exact semi-join reduction.
//
// Warm calls reusing scratch perform 0 B/op and 0 allocs/op.
func PredicateTransfer(
	relations []PTColumnarRelation,
	edges []PTJoinEdge,
	root int,
	scratch *PredicateTransferScratch,
) (PredicateTransferStats, error) {
	var stats PredicateTransferStats
	nRel := len(relations)
	nEdge := len(edges)
	if nRel == 0 || scratch == nil {
		return stats, ErrInvalidJoinGraph
	}
	for r := range relations {
		rel := relations[r]
		if rel.RowCount < 0 || uint64(rel.RowCount) > uint64(math.MaxUint32) {
			return stats, ErrInvalidJoinGraph
		}
		for c := range rel.Cols {
			if len(rel.Cols[c]) < rel.RowCount {
				return stats, ErrInvalidJoinGraph
			}
		}
		stats.InputRows += uint64(rel.RowCount)
	}
	for e := range edges {
		ed := edges[e]
		if ed.LeftRel < 0 || ed.LeftRel >= nRel || ed.RightRel < 0 || ed.RightRel >= nRel {
			return stats, ErrInvalidJoinGraph
		}
		if ed.LeftCol < 0 || ed.LeftCol >= len(relations[ed.LeftRel].Cols) ||
			ed.RightCol < 0 || ed.RightCol >= len(relations[ed.RightRel].Cols) {
			return stats, ErrInvalidJoinGraph
		}
	}

	if root < 0 || root >= nRel {
		// Default root: relation with the largest row count (star fact table).
		root = 0
		for r := 1; r < nRel; r++ {
			if relations[r].RowCount > relations[root].RowCount {
				root = r
			}
		}
	}

	scratch.ensureSize(nRel, nEdge, relations)
	scratch.Reset()

	// Seed every relation's active row-ID list with [0, RowCount).
	anyEmpty := false
	for r := range relations {
		n := relations[r].RowCount
		if n == 0 {
			anyEmpty = true
		}
		dst := scratch.active[r][:n]
		for i := range n {
			dst[i] = uint32(i)
		}
		scratch.active[r] = dst
	}
	if nEdge == 0 {
		stats.SurvivingRows = stats.InputRows
		return stats, nil
	}
	if anyEmpty && ptGraphConnected(nRel, edges, root, scratch) {
		// An empty relation in a connected equi-join empties every reachable relation.
		for r := range relations {
			if scratch.visited[r] {
				scratch.active[r] = scratch.active[r][:0]
			}
			stats.SurvivingRows += uint64(len(scratch.active[r]))
		}
		stats.FilteredRows = stats.InputRows - stats.SurvivingRows
		stats.Passes = 1
		return stats, nil
	}

	// Build BFS spanning tree order over all connected components.
	ptBuildSpanningForest(nRel, edges, root, scratch)

	// Pass 1 (Forward / bottom-up): child -> parent along spanning tree edges.
	stats.Passes++
	for i := len(scratch.order) - 1; i >= 0; i-- {
		node := scratch.order[i]
		par := scratch.parent[node]
		if par < 0 {
			continue
		}
		ei := scratch.parentEd[node]
		srcRel, srcCol, dstRel, dstCol := ptOrientEdge(edges[ei], node)
		ptTransferEdge(relations, ei, srcRel, srcCol, dstRel, dstCol, scratch, &stats)
	}

	// Propagate non-tree (cycle) edges in both directions before backward pass.
	for ei := range nEdge {
		if scratch.isTree[ei] {
			continue
		}
		ed := edges[ei]
		if ed.LeftRel == ed.RightRel {
			// Self-equality filter on a single relation.
			ptFilterSelfEdge(relations[ed.LeftRel], ed.LeftCol, ed.RightCol, ed.LeftRel, scratch)
			continue
		}
		ptTransferEdge(relations, ei, ed.LeftRel, ed.LeftCol, ed.RightRel, ed.RightCol, scratch, &stats)
		ptTransferEdge(relations, ei, ed.RightRel, ed.RightCol, ed.LeftRel, ed.LeftCol, scratch, &stats)
	}

	// Pass 2 (Backward / top-down): parent -> child along spanning tree edges.
	stats.Passes++
	for i := range scratch.order {
		node := scratch.order[i]
		par := scratch.parent[node]
		if par < 0 {
			continue
		}
		ei := scratch.parentEd[node]
		srcRel, srcCol, dstRel, dstCol := ptOrientEdge(edges[ei], par)
		ptTransferEdge(relations, ei, srcRel, srcCol, dstRel, dstCol, scratch, &stats)
	}

	// Final non-tree tightening pass if cyclic edges exist and any relation shrank.
	hasCycle := false
	for ei := range nEdge {
		if !scratch.isTree[ei] {
			hasCycle = true
			break
		}
	}
	if hasCycle {
		stats.Passes++
		for ei := range nEdge {
			if scratch.isTree[ei] {
				continue
			}
			ed := edges[ei]
			if ed.LeftRel == ed.RightRel {
				continue
			}
			ptTransferEdge(relations, ei, ed.LeftRel, ed.LeftCol, ed.RightRel, ed.RightCol, scratch, &stats)
			ptTransferEdge(relations, ei, ed.RightRel, ed.RightCol, ed.LeftRel, ed.LeftCol, scratch, &stats)
		}
	}

	for r := range relations {
		stats.SurvivingRows += uint64(len(scratch.active[r]))
	}
	stats.FilteredRows = stats.InputRows - stats.SurvivingRows
	return stats, nil
}

func (s *PredicateTransferScratch) ensureSize(nRel, nEdge int, relations []PTColumnarRelation) {
	if cap(s.active) < nRel {
		s.active = make([][]uint32, nRel)
	} else {
		s.active = s.active[:nRel]
	}
	if cap(s.nextActive) < nRel {
		s.nextActive = make([][]uint32, nRel)
	} else {
		s.nextActive = s.nextActive[:nRel]
	}
	maxRows := 0
	for r := range nRel {
		n := relations[r].RowCount
		if n > maxRows {
			maxRows = n
		}
		if cap(s.active[r]) < n {
			s.active[r] = make([]uint32, 0, n)
		}
		if cap(s.nextActive[r]) < n {
			s.nextActive[r] = make([]uint32, 0, n)
		}
	}
	if cap(s.blooms) < nEdge {
		s.blooms = make([]joinBloom, nEdge)
	} else {
		s.blooms = s.blooms[:nEdge]
	}
	if cap(s.hashes) < maxRows {
		s.hashes = make([]uint64, 0, maxRows)
	}
	if cap(s.selected) < maxRows {
		s.selected = make([]uint32, 0, maxRows)
	}
	if cap(s.parent) < nRel {
		s.parent = make([]int, nRel)
		s.parentEd = make([]int, nRel)
		s.depth = make([]int, nRel)
		s.visited = make([]bool, nRel)
		s.queue = make([]int, 0, nRel)
		s.order = make([]int, 0, nRel)
		s.adjHead = make([]int, nRel)
	} else {
		s.parent = s.parent[:nRel]
		s.parentEd = s.parentEd[:nRel]
		s.depth = s.depth[:nRel]
		s.visited = s.visited[:nRel]
		s.adjHead = s.adjHead[:nRel]
	}
	if cap(s.isTree) < nEdge {
		s.isTree = make([]bool, nEdge)
	} else {
		s.isTree = s.isTree[:nEdge]
	}
	nAdj := nEdge * 2
	if cap(s.adjNext) < nAdj {
		s.adjNext = make([]int, nAdj)
		s.adjTo = make([]int, nAdj)
		s.adjEdge = make([]int, nAdj)
	} else {
		s.adjNext = s.adjNext[:nAdj]
		s.adjTo = s.adjTo[:nAdj]
		s.adjEdge = s.adjEdge[:nAdj]
	}
}

func ptPopulateAdjacency(nRel int, edges []PTJoinEdge, s *PredicateTransferScratch) {
	for r := range nRel {
		s.adjHead[r] = -1
	}
	slot := 0
	for ei, ed := range edges {
		if ed.LeftRel == ed.RightRel {
			continue
		}
		s.adjTo[slot] = ed.RightRel
		s.adjEdge[slot] = ei
		s.adjNext[slot] = s.adjHead[ed.LeftRel]
		s.adjHead[ed.LeftRel] = slot
		slot++

		s.adjTo[slot] = ed.LeftRel
		s.adjEdge[slot] = ei
		s.adjNext[slot] = s.adjHead[ed.RightRel]
		s.adjHead[ed.RightRel] = slot
		slot++
	}
}

func ptGraphConnected(nRel int, edges []PTJoinEdge, root int, s *PredicateTransferScratch) bool {
	ptPopulateAdjacency(nRel, edges, s)
	clear(s.visited)
	s.queue = s.queue[:0]
	s.visited[root] = true
	s.queue = append(s.queue, root)
	for head := 0; head < len(s.queue); head++ {
		u := s.queue[head]
		for a := s.adjHead[u]; a >= 0; a = s.adjNext[a] {
			v := s.adjTo[a]
			if !s.visited[v] {
				s.visited[v] = true
				s.queue = append(s.queue, v)
			}
		}
	}
	return len(s.queue) == nRel
}

func ptBuildSpanningForest(nRel int, edges []PTJoinEdge, root int, s *PredicateTransferScratch) {
	ptPopulateAdjacency(nRel, edges, s)
	clear(s.visited)
	clear(s.isTree)
	for r := range nRel {
		s.parent[r] = -1
		s.parentEd[r] = -1
		s.depth[r] = 0
	}
	s.order = s.order[:0]
	visitComponent := func(start int) {
		s.queue = s.queue[:0]
		s.visited[start] = true
		s.queue = append(s.queue, start)
		for head := 0; head < len(s.queue); head++ {
			u := s.queue[head]
			s.order = append(s.order, u)
			for a := s.adjHead[u]; a >= 0; a = s.adjNext[a] {
				v := s.adjTo[a]
				if !s.visited[v] {
					s.visited[v] = true
					s.parent[v] = u
					s.parentEd[v] = s.adjEdge[a]
					s.depth[v] = s.depth[u] + 1
					s.isTree[s.adjEdge[a]] = true
					s.queue = append(s.queue, v)
				}
			}
		}
	}
	visitComponent(root)
	for r := range nRel {
		if !s.visited[r] {
			visitComponent(r)
		}
	}
}

func ptOrientEdge(ed PTJoinEdge, srcRel int) (sRel, sCol, dRel, dCol int) {
	if ed.LeftRel == srcRel {
		return ed.LeftRel, ed.LeftCol, ed.RightRel, ed.RightCol
	}
	return ed.RightRel, ed.RightCol, ed.LeftRel, ed.LeftCol
}

func ptFilterSelfEdge(rel PTColumnarRelation, colA, colB, relIdx int, s *PredicateTransferScratch) {
	keysA := rel.Cols[colA]
	keysB := rel.Cols[colB]
	act := s.active[relIdx]
	out := act[:0]
	for _, row := range act {
		if keysA[row] == keysB[row] {
			out = append(out, row)
		}
	}
	s.active[relIdx] = out
}

// ptTransferEdge builds the blocked SIMD joinBloom from src's surviving rows
// and compacts dst's surviving row-ID slice in-place. Zero allocations warm.
func ptTransferEdge(
	relations []PTColumnarRelation,
	edgeIdx int,
	srcRel, srcCol, dstRel, dstCol int,
	s *PredicateTransferScratch,
	stats *PredicateTransferStats,
) {
	srcActive := s.active[srcRel]
	dstActive := s.active[dstRel]
	if len(dstActive) == 0 {
		return
	}
	if len(srcActive) == 0 {
		s.active[dstRel] = dstActive[:0]
		return
	}
	srcKeys := relations[srcRel].Cols[srcCol]
	dstKeys := relations[dstRel].Cols[dstCol]

	// Batch-hash surviving source keys and insert into the edge's blocked Bloom.
	bloom := &s.blooms[edgeIdx]
	bloom.reset(len(srcActive))
	hashes := s.hashes[:len(srcActive)]
	for i, row := range srcActive {
		hashes[i] = swissHashInt64(srcKeys[row], swissDefaultSeed)
	}
	bloom.insertBatch(hashes)

	// Batch-hash surviving destination keys and SIMD-select admitted positions.
	dstHashes := s.hashes[:len(dstActive)]
	for i, row := range dstActive {
		dstHashes[i] = swissHashInt64(dstKeys[row], swissDefaultSeed)
	}
	var pr joinProbe
	sel := bloom.selectAdmitted(dstHashes, s.selected[:len(dstActive)], &pr)
	stats.BloomTested += pr.tested
	stats.BloomAdmitted += pr.admitted

	// Compact surviving destination row IDs without touching payload columns.
	out := s.nextActive[dstRel][:len(sel)]
	for i, pos := range sel {
		out[i] = dstActive[pos]
	}
	s.nextActive[dstRel] = dstActive[:0]
	s.active[dstRel] = out
}

// PTChainJoinScratch holds reusable flat noscan SwissTable state for executing
// multi-way chain/star joins with or without Predicate Transfer.
type PTChainJoinScratch struct {
	pt        PredicateTransferScratch
	ctrl      [][16]byte
	keys      []int64
	heads     []uint32
	groupMask uint32
}

// ExecuteChainJoinCounts joins a 4-way chain (or general sequence of binary
// equi-join steps) R0 ⋈ R1 ⋈ R2 ⋈ ... and returns (matches, intermediateRows).
// When usePredicateTransfer is true, forward+backward SIMD Bloom semi-join
// reduction runs first so hash tables and probe loops touch only surviving rows.
//
// Each step joins relation[i] on col[i-1] with relation[i-1]'s right key.
// For chain joins:
//   - R0 has key Cols[0]
//   - R1..Rk-2 have left key Cols[0], right key Cols[1]
//   - Rk-1 has key Cols[0]
//
// Zero allocations warm when scratch is reused.
func ExecuteChainJoinCounts(
	relations []PTColumnarRelation,
	usePredicateTransfer bool,
	scratch *PTChainJoinScratch,
) (matches uint64, intermediateRows uint64, err error) {
	k := len(relations)
	if k < 2 || scratch == nil {
		return 0, 0, ErrInvalidJoinGraph
	}
	var edgeBuf [8]PTJoinEdge
	edges := edgeBuf[:0]
	if k-1 > len(edgeBuf) {
		edges = make([]PTJoinEdge, 0, k-1)
	}
	for i := 0; i < k-1; i++ {
		leftCol := 0
		if i > 0 {
			leftCol = 1
		}
		edges = append(edges, PTJoinEdge{
			LeftRel:  i,
			LeftCol:  leftCol,
			RightRel: i + 1,
			RightCol: 0,
		})
	}
	if usePredicateTransfer {
		if _, err := PredicateTransfer(relations, edges, k-1, &scratch.pt); err != nil {
			return 0, 0, err
		}
	} else {
		scratch.pt.ensureSize(k, len(edges), relations)
		scratch.pt.Reset()
		for r := range k {
			n := relations[r].RowCount
			dst := scratch.pt.active[r][:n]
			for i := range n {
				dst[i] = uint32(i)
			}
			scratch.pt.active[r] = dst
		}
	}

	// Build-probe right-deep pipeline tracking exact match multiplicity per
	// surviving right-side row (no tuple buffer materialization needed for count),
	// counting every intermediate join tuple produced at each stage.
	// Note: intermediateRows counts tuples emitted by binary stages 0..k-3.
	prevActive := scratch.pt.active[0]
	prevKeys := relations[0].Cols[0]
	prevMult := scratch.pt.nextActive[0][:len(prevActive)]
	for i := range prevActive {
		prevMult[i] = 1
	}

	for stage := 1; stage < k; stage++ {
		// Build SwissTable over previous stage's surviving right keys, summing
		// multiplicities for identical keys.
		scratch.buildKeyMultTable(prevKeys, prevActive, prevMult)

		curActive := scratch.pt.active[stage]
		curLeftKeys := relations[stage].Cols[0]
		var stageMult []uint32
		if stage < k-1 {
			stageMult = scratch.pt.nextActive[stage][:len(curActive)]
			clear(stageMult)
		}
		var stageOut uint64
		for i, row := range curActive {
			m := scratch.probeKeyMult(curLeftKeys[row])
			stageOut += m
			if stageMult != nil {
				stageMult[i] = uint32(m)
			}
		}
		if stage < k-1 {
			intermediateRows += stageOut
			prevActive = curActive
			prevKeys = relations[stage].Cols[1]
			prevMult = stageMult
		} else {
			matches = stageOut
		}
	}
	return matches, intermediateRows, nil
}

func (s *PTChainJoinScratch) buildKeyMultTable(keys []int64, rows []uint32, mult []uint32) {
	// Size SwissTable groups to keep load factor <= 7/8.
	wantSlots := len(rows)*swissMaxLoadDen/swissMaxLoadNum + 16
	numGroups := 1
	for numGroups*swissGroupWidth < wantSlots {
		numGroups <<= 1
	}
	totalSlots := numGroups * swissGroupWidth
	if cap(s.ctrl) < numGroups {
		s.ctrl = make([][16]byte, numGroups)
	} else {
		s.ctrl = s.ctrl[:numGroups]
	}
	for g := range s.ctrl {
		s.ctrl[g] = [16]byte{
			swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
			swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
			swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
			swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
		}
	}
	if cap(s.keys) < totalSlots {
		s.keys = make([]int64, totalSlots)
	} else {
		s.keys = s.keys[:totalSlots]
	}
	if cap(s.heads) < totalSlots {
		s.heads = make([]uint32, totalSlots)
	} else {
		s.heads = s.heads[:totalSlots]
	}
	s.groupMask = uint32(numGroups - 1)

	for i, row := range rows {
		m := mult[i]
		if m == 0 {
			continue
		}
		k := keys[row]
		h := swissHashInt64(k, swissDefaultSeed)
		h2 := byte(h & 0x7f)
		g := uint32(h>>7) & s.groupMask
		for {
			matchMask := swissMatchH2(&s.ctrl[g], h2)
			for matchMask != 0 {
				lane := trailingZeros16(matchMask)
				idx := int(g)*swissGroupWidth + lane
				if s.keys[idx] == k {
					s.heads[idx] += m
					goto nextRow
				}
				matchMask &= matchMask - 1
			}
			emptyMask := swissMatchEmpty(&s.ctrl[g])
			if emptyMask != 0 {
				lane := trailingZeros16(emptyMask)
				idx := int(g)*swissGroupWidth + lane
				s.ctrl[g][lane] = h2
				s.keys[idx] = k
				s.heads[idx] = m
				goto nextRow
			}
			g = (g + 1) & s.groupMask
		}
	nextRow:
	}
}

func (s *PTChainJoinScratch) probeKeyMult(k int64) uint64 {
	if len(s.ctrl) == 0 {
		return 0
	}
	h := swissHashInt64(k, swissDefaultSeed)
	h2 := byte(h & 0x7f)
	g := uint32(h>>7) & s.groupMask
	for {
		matchMask := swissMatchH2(&s.ctrl[g], h2)
		for matchMask != 0 {
			lane := trailingZeros16(matchMask)
			idx := int(g)*swissGroupWidth + lane
			if s.keys[idx] == k {
				return uint64(s.heads[idx])
			}
			matchMask &= matchMask - 1
		}
		if swissMatchEmpty(&s.ctrl[g]) != 0 {
			return 0
		}
		g = (g + 1) & s.groupMask
	}
}

func trailingZeros16(m uint16) int {
	// Branch-light CTZ on non-zero 16-bit mask.
	n := 0
	if m&0xff == 0 {
		n += 8
		m >>= 8
	}
	if m&0xf == 0 {
		n += 4
		m >>= 4
	}
	if m&0x3 == 0 {
		n += 2
		m >>= 2
	}
	if m&0x1 == 0 {
		n++
	}
	return n
}
