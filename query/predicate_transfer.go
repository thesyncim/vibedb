package query

import (
	"slices"

	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

// PTJoinEdge describes an inner equijoin predicate LeftRel.LeftCol = RightRel.RightCol.
type PTJoinEdge struct {
	LeftRel  int
	RightRel int
	LeftCol  int
	RightCol int
}

// PTTransferResult holds surviving row IDs for each relation after the
// forward and backward blocked-Bloom semi-join transfer passes.
type PTTransferResult struct {
	// LiveRows[rel] lists surviving row indices in ascending order.
	LiveRows [][]int32
	// InputRows is the sum of input row counts across all relations.
	InputRows int
	// SurvivingRows is the sum of surviving row counts across all relations.
	SurvivingRows int
	// BloomsBuilt counts the number of blocked Bloom filters constructed.
	BloomsBuilt int
	// ShortCircuited is true when any relation became empty.
	ShortCircuited bool
}

// ptDirectedEdge is a transfer edge oriented from an earlier relation (Src) to
// a later relation (Dst) in the DAG topological order.
type ptDirectedEdge struct {
	src    int
	dst    int
	srcCol int
	dstCol int
}

// PredicateTransferDAG executes a 2-pass Forward + Backward blocked-Bloom
// semi-join transfer over a set of equijoin-connected relations.
//
// Because every edge is oriented along a total relation order (ascending input
// cardinality at execution time, or caller order), the transfer graph is
// guaranteed acyclic even when the underlying join graph contains cycles.
// Both passes strictly preserve 0% false negatives: every row pair that would
// match the exact inner equijoin survives (SQL NULL keys are excluded because
// NULL never equals NULL in an equijoin).
type PredicateTransferDAG struct {
	relCount int
	edges    []PTJoinEdge
}

// NewPredicateTransferDAG constructs a PredicateTransferDAG for relCount
// relations connected by edges.
func NewPredicateTransferDAG(relCount int, edges []PTJoinEdge) *PredicateTransferDAG {
	if relCount < 0 {
		relCount = 0
	}
	copied := make([]PTJoinEdge, len(edges))
	copy(copied, edges)
	return &PredicateTransferDAG{
		relCount: relCount,
		edges:    copied,
	}
}

const (
	ptScratchMaxKeys   = 1 << 20 // 8 MiB of int64 key scratch
	ptScratchMaxBlocks = 1 << 20 // 4 MiB of uint32 Bloom block scratch
)

type ptScratch struct {
	keys     []int64
	blocks   []uint32
	order    []int
	pos      []int
	dirEdges []ptDirectedEdge
}

var ptScratchPool = memlife.NewPool(nil, func(s *ptScratch) bool {
	s.keys = memlife.ReuseCap(s.keys, ptScratchMaxKeys)
	s.blocks = memlife.ReuseCap(s.blocks, ptScratchMaxBlocks)
	s.order = memlife.ReuseCap(s.order, 1024)
	s.pos = memlife.ReuseCap(s.pos, 1024)
	s.dirEdges = memlife.ReuseCap(s.dirEdges, 1024)
	return true
})

// ptBloom is a compact single-cache-line (8 x uint32, 4-probe) blocked Bloom
// filter matching exprjit.BuildBlockedBloom bit-for-bit via exprjit.HashMix64.
type ptBloom struct {
	blocks    []uint32
	blockMask uint32
}

func buildPTBloom(dst []uint32, keys []int64) ptBloom {
	if len(keys) == 0 {
		return ptBloom{}
	}
	wantBits := len(keys) * 16
	wantBlocks := max((wantBits+255)/256, 1)
	numBlocks := 1
	for numBlocks < wantBlocks {
		numBlocks <<= 1
	}
	need := numBlocks * 8
	if cap(dst) < need {
		dst = make([]uint32, need)
	} else {
		dst = dst[:need]
		clear(dst)
	}
	blockMask := uint32(numBlocks - 1)
	for _, k := range keys {
		h := exprjit.HashMix64(uint64(k))
		base := uint64(uint32(h)&blockMask) << 3
		h2 := uint32(h >> 32)
		dst[base+uint64(h2&7)] |= uint32(1) << ((h2 >> 12) & 31)
		dst[base+uint64((h2>>3)&7)] |= uint32(1) << ((h2 >> 17) & 31)
		dst[base+uint64((h2>>6)&7)] |= uint32(1) << ((h2 >> 22) & 31)
		dst[base+uint64((h2>>9)&7)] |= uint32(1) << ((h2 >> 27) & 31)
	}
	return ptBloom{blocks: dst, blockMask: blockMask}
}

func (b ptBloom) contains(key int64) bool {
	h := exprjit.HashMix64(uint64(key))
	base := uint64(uint32(h)&b.blockMask) << 3
	h2 := uint32(h >> 32)
	blocks := b.blocks
	if blocks[base+uint64(h2&7)]&(uint32(1)<<((h2>>12)&31)) == 0 {
		return false
	}
	if blocks[base+uint64((h2>>3)&7)]&(uint32(1)<<((h2>>17)&31)) == 0 {
		return false
	}
	if blocks[base+uint64((h2>>6)&7)]&(uint32(1)<<((h2>>22)&31)) == 0 {
		return false
	}
	return blocks[base+uint64((h2>>9)&7)]&(uint32(1)<<((h2>>27)&31)) != 0
}

// Transfer runs the forward and backward blocked-Bloom semi-join transfer over
// non-null relation key columns rels[rel][col][row].
func (d *PredicateTransferDAG) Transfer(rels [][][]int64) PTTransferResult {
	var res PTTransferResult
	d.TransferInto(&res, rels, nil)
	return res
}

// TransferWithNulls runs the forward and backward blocked-Bloom semi-join
// transfer with optional SQL NULL flags nulls[rel][col][row] == true.
func (d *PredicateTransferDAG) TransferWithNulls(rels [][][]int64, nulls [][][]bool) PTTransferResult {
	var res PTTransferResult
	d.TransferInto(&res, rels, nulls)
	return res
}

// TransferInto executes the transfer into dst, reusing dst.LiveRows backing
// arrays when large enough so warm callers avoid repeated allocations.
func (d *PredicateTransferDAG) TransferInto(dst *PTTransferResult, rels [][][]int64, nulls [][][]bool) {
	dst.InputRows = 0
	dst.SurvivingRows = 0
	dst.BloomsBuilt = 0
	dst.ShortCircuited = false
	if d == nil || d.relCount == 0 || len(rels) < d.relCount {
		dst.LiveRows = nil
		return
	}

	sc := ptScratchPool.Get()
	defer ptScratchPool.Put(sc)

	if cap(dst.LiveRows) < d.relCount {
		dst.LiveRows = make([][]int32, d.relCount)
	} else {
		dst.LiveRows = dst.LiveRows[:d.relCount]
	}

	// Initialize live row lists and short-circuit immediately on any empty relation.
	for r := range d.relCount {
		n := ptRelRowCount(rels[r])
		dst.InputRows += n
		if n == 0 {
			dst.ShortCircuited = true
		}
		rows := dst.LiveRows[r]
		if cap(rows) < n {
			rows = make([]int32, n)
		} else {
			rows = rows[:n]
		}
		for i := range n {
			rows[i] = int32(i)
		}
		dst.LiveRows[r] = rows
	}
	if dst.ShortCircuited {
		for r := range d.relCount {
			dst.LiveRows[r] = dst.LiveRows[r][:0]
		}
		return
	}

	// Filter self-edges (r.colA = r.colB) directly and collect cross-relation edges
	// oriented from smaller relation to larger relation (guaranteed DAG).
	d.buildOrderAndEdges(sc, rels)
	for _, e := range d.edges {
		if e.LeftRel == e.RightRel && e.LeftRel >= 0 && e.LeftRel < d.relCount {
			r := e.LeftRel
			live := ptFilterSelfEdge(dst.LiveRows[r], rels[r][e.LeftCol], rels[r][e.RightCol], ptNullCol(nulls, r, e.LeftCol), ptNullCol(nulls, r, e.RightCol))
			dst.LiveRows[r] = live
			if len(live) == 0 {
				dst.ShortCircuited = true
				ptClearAll(dst.LiveRows)
				return
			}
		}
	}

	// Pass 1 (Forward): push Bloom filters from earlier (smaller) to later (larger).
	for _, target := range sc.order {
		for _, e := range sc.dirEdges {
			if e.dst != target {
				continue
			}
			if !ptApplySemiJoin(sc, dst, e.src, e.srcCol, e.dst, e.dstCol, rels, nulls) {
				return
			}
		}
	}

	// Pass 2 (Backward): pull Bloom filters from later back to earlier.
	for i := len(sc.order) - 1; i >= 0; i-- {
		target := sc.order[i]
		for _, e := range sc.dirEdges {
			if e.src != target {
				continue
			}
			if !ptApplySemiJoin(sc, dst, e.dst, e.dstCol, e.src, e.srcCol, rels, nulls) {
				return
			}
		}
	}

	for r := range d.relCount {
		dst.SurvivingRows += len(dst.LiveRows[r])
	}
}

func (d *PredicateTransferDAG) buildOrderAndEdges(sc *ptScratch, rels [][][]int64) {
	sc.order = growSlice(sc.order, d.relCount)
	sc.pos = growSlice(sc.pos, d.relCount)
	for r := range d.relCount {
		sc.order[r] = r
	}
	slices.SortFunc(sc.order, func(a, b int) int {
		na, nb := ptRelRowCount(rels[a]), ptRelRowCount(rels[b])
		if na != nb {
			if na < nb {
				return -1
			}
			return 1
		}
		return a - b
	})
	for idx, r := range sc.order {
		sc.pos[r] = idx
	}

	sc.dirEdges = sc.dirEdges[:0]
	for _, e := range d.edges {
		if e.LeftRel == e.RightRel || e.LeftRel < 0 || e.RightRel < 0 || e.LeftRel >= d.relCount || e.RightRel >= d.relCount {
			continue
		}
		if sc.pos[e.LeftRel] < sc.pos[e.RightRel] {
			sc.dirEdges = append(sc.dirEdges, ptDirectedEdge{
				src: e.LeftRel, dst: e.RightRel, srcCol: e.LeftCol, dstCol: e.RightCol,
			})
		} else {
			sc.dirEdges = append(sc.dirEdges, ptDirectedEdge{
				src: e.RightRel, dst: e.LeftRel, srcCol: e.RightCol, dstCol: e.LeftCol,
			})
		}
	}
}

func ptApplySemiJoin(
	sc *ptScratch,
	dst *PTTransferResult,
	buildRel, buildCol int,
	probeRel, probeCol int,
	rels [][][]int64,
	nulls [][][]bool,
) bool {
	bKeysCol := rels[buildRel][buildCol]
	bNulls := ptNullCol(nulls, buildRel, buildCol)
	bLive := dst.LiveRows[buildRel]

	sc.keys = sc.keys[:0]
	for _, rid := range bLive {
		if bNulls != nil && bNulls[rid] {
			continue
		}
		sc.keys = append(sc.keys, bKeysCol[rid])
	}
	if len(sc.keys) == 0 {
		dst.ShortCircuited = true
		ptClearAll(dst.LiveRows)
		return false
	}

	bloom := buildPTBloom(sc.blocks, sc.keys)
	sc.blocks = bloom.blocks
	dst.BloomsBuilt++

	pKeysCol := rels[probeRel][probeCol]
	pNulls := ptNullCol(nulls, probeRel, probeCol)
	pLive := dst.LiveRows[probeRel]

	out := pLive[:0]
	if pNulls == nil {
		for _, rid := range pLive {
			if bloom.contains(pKeysCol[rid]) {
				out = append(out, rid)
			}
		}
	} else {
		for _, rid := range pLive {
			if !pNulls[rid] && bloom.contains(pKeysCol[rid]) {
				out = append(out, rid)
			}
		}
	}
	dst.LiveRows[probeRel] = out
	if len(out) == 0 {
		dst.ShortCircuited = true
		ptClearAll(dst.LiveRows)
		return false
	}
	return true
}

func ptFilterSelfEdge(live []int32, leftCol, rightCol []int64, leftNulls, rightNulls []bool) []int32 {
	out := live[:0]
	for _, rid := range live {
		if (leftNulls != nil && leftNulls[rid]) || (rightNulls != nil && rightNulls[rid]) {
			continue
		}
		if leftCol[rid] == rightCol[rid] {
			out = append(out, rid)
		}
	}
	return out
}

func ptRelRowCount(cols [][]int64) int {
	if len(cols) == 0 {
		return 0
	}
	return len(cols[0])
}

func ptNullCol(nulls [][][]bool, rel, col int) []bool {
	if rel >= len(nulls) || col >= len(nulls[rel]) {
		return nil
	}
	return nulls[rel][col]
}

func ptClearAll(live [][]int32) {
	for i := range live {
		live[i] = live[i][:0]
	}
}

func growSlice[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}
