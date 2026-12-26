package query

import (
	"errors"
	"math/bits"
)

// Yannakakis Dual-Pass Bitset Semi-Join Reducer eliminates 100% of dangling
// tuples across acyclic multi-way star, chain, and snowflake join trees before
// tuple enumeration:
//
//  1. Bottom-up pass (leaves -> root): for each edge (parent, child), build an
//     exact key set over active non-null child rows and clear every parent row
//     whose key is NULL or absent.
//  2. Top-down pass (root -> leaves): for each edge (parent, child), build an
//     exact key set over surviving active non-null parent rows and clear every
//     child row whose key is NULL or absent.
//
// Because every key set is 100% exact (dense L1 bitset when key span is compact,
// generation-stamped open-addressed hash set otherwise) with zero false
// positives, acyclicity guarantees that after both passes every surviving row
// in every relation participates in at least one full join result tuple.
//
// Pure safe Go: zero unsafe, zero background goroutines, pointer-free noscan
// scratch buffers achieving 0 B/op and 0 allocs/op on warm calls.

var (
	ErrYannakakisInvalidTree = errors.New("query: invalid yannakakis join tree")
	ErrYannakakisBadKeyLen   = errors.New("query: yannakakis key slice length mismatch")
)

const (
	// yannakakisDenseMaxSpan caps the dense bitmap at 1 << 20 keys (128 KiB).
	yannakakisDenseMaxSpan uint64 = 1 << 20
)

// YannakakisJoinEdge describes one directed parent -> child equi-join edge in a
// rooted acyclic join tree. ParentNulls and ChildNulls are optional LSB-first
// bitsets where a set bit marks a SQL NULL join key (NULL never equals NULL).
type YannakakisJoinEdge struct {
	Parent      int
	Child       int
	ParentKeys  []int64
	ParentNulls []uint64
	ChildKeys   []int64
	ChildNulls  []uint64
}

// YannakakisPlan specifies a rooted acyclic join tree over NodeCount relations.
// RowCounts[i] is the number of rows in relation i. Active[i] is an optional
// LSB-first base-filter bitset (when nil, all rows [0, RowCounts[i]) start active).
type YannakakisPlan struct {
	Root      int
	NodeCount int
	RowCounts []int
	Edges     []YannakakisJoinEdge
	Active    [][]uint64
}

// YannakakisStats summarizes tuple elimination across both reduction passes.
type YannakakisStats struct {
	InputRows      int
	BottomUpRows   int
	TopDownRows    int
	DanglingRows   int
	DenseEdges     int
	HashEdges      int
	Empty          bool
	BottomUpPasses int
	TopDownPasses  int
}

// yannakakisHashSlot packs one open-addressed key slot with its generation
// stamp into 16 pointer-free bytes so every probe touches one cache line
// instead of separate key and generation arrays.
type yannakakisHashSlot struct {
	key int64
	gen uint32
}

// yannakakisKeySet is a reusable exact set of int64 keys that automatically
// selects a dense L1 bitset for compact key ranges or a generation-stamped
// open-addressed hash set for sparse/wide key ranges. All backing slices are
// pointer-free (noscan).
type yannakakisKeySet struct {
	dense      bool
	minKey     int64
	span       uint64
	words      []uint64
	touched    []uint32
	dirtyWords int
	fullDense  bool
	slots      []yannakakisHashSlot
	curGen     uint32
	mask       uint64
	distinct   int
}

func (s *yannakakisKeySet) resetDense(minKey int64, span uint64) {
	nWords := int((span >> 6) + 1)
	if cap(s.words) < nWords {
		alloc := nWords
		if alloc < 16 {
			alloc = 16
		}
		s.words = make([]uint64, alloc)
	} else {
		// Clear only words touched by the previous dense build when sparse.
		if s.fullDense || len(s.touched) > nWords/2 {
			clearLen := max(nWords, s.dirtyWords)
			if clearLen > len(s.words) {
				clearLen = len(s.words)
			}
			clear(s.words[:clearLen])
		} else {
			for _, idx := range s.touched {
				if int(idx) < len(s.words) {
					s.words[idx] = 0
				}
			}
		}
	}
	s.touched = s.touched[:0]
	s.dirtyWords = nWords
	s.fullDense = false
	s.dense = true
	s.minKey = minKey
	s.span = span
	s.distinct = 0
}

func (s *yannakakisKeySet) clearDense() {
	if s.fullDense {
		clearLen := s.dirtyWords
		if clearLen > len(s.words) {
			clearLen = len(s.words)
		}
		clear(s.words[:clearLen])
		s.fullDense = false
	} else {
		for _, idx := range s.touched {
			if int(idx) < len(s.words) {
				s.words[idx] = 0
			}
		}
	}
	s.touched = s.touched[:0]
	s.dirtyWords = 0
}

func (s *yannakakisKeySet) resetHash(expected int) {
	if s.dense {
		s.clearDense()
		s.dense = false
	}
	need := 16
	target := expected * 2
	if target < need {
		target = need
	}
	capPow2 := 1 << bits.Len(uint(target-1))
	if len(s.slots) < capPow2 {
		s.slots = make([]yannakakisHashSlot, capPow2)
		s.curGen = 1
	} else {
		s.curGen++
		if s.curGen == 0 {
			for i := range s.slots {
				s.slots[i].gen = 0
			}
			s.curGen = 1
		}
	}
	s.mask = uint64(len(s.slots) - 1)
	s.distinct = 0
}

func (s *yannakakisKeySet) insertDense(k int64) {
	off := uint64(k) - uint64(s.minKey)
	wi := uint32(off >> 6)
	bit := uint64(1) << (off & 63)
	old := s.words[wi]
	if old&bit != 0 {
		return
	}
	if old == 0 {
		s.touched = append(s.touched, wi)
	}
	s.words[wi] = old | bit
	s.distinct++
}

func (s *yannakakisKeySet) insertHash(k int64) {
	idx := yannakakisMix64(uint64(k)) & s.mask
	g := s.curGen
	slots := s.slots
	for {
		sl := &slots[idx]
		if sl.gen != g {
			sl.gen = g
			sl.key = k
			s.distinct++
			return
		}
		if sl.key == k {
			return
		}
		idx = (idx + 1) & s.mask
	}
}

func (s *yannakakisKeySet) containsDense(k int64) bool {
	off := uint64(k) - uint64(s.minKey)
	if off > s.span {
		return false
	}
	return (s.words[off>>6] & (uint64(1) << (off & 63))) != 0
}

func (s *yannakakisKeySet) containsHash(k int64) bool {
	idx := yannakakisMix64(uint64(k)) & s.mask
	g := s.curGen
	slots := s.slots
	for {
		sl := &slots[idx]
		if sl.gen != g {
			return false
		}
		if sl.key == k {
			return true
		}
		idx = (idx + 1) & s.mask
	}
}

func (s *yannakakisKeySet) build(active []uint64, rowCount int, keys []int64, nulls []uint64) (isDense bool, count int) {
	if rowCount == 0 {
		s.distinct = 0
		return true, 0
	}
	var minKey, maxKey int64
	activeNonNull := 0
	first := true
	nWords := (rowCount + 63) >> 6
	hasNulls := len(nulls) > 0
	for wi := 0; wi < nWords; wi++ {
		w := active[wi]
		if hasNulls {
			w &^= nulls[wi]
		}
		if w == 0 {
			continue
		}
		base := wi << 6
		if w == ^uint64(0) {
			ks := keys[base : base+64]
			for j := 0; j < 64; j++ {
				k := ks[j]
				if first {
					minKey = k
					maxKey = k
					first = false
				} else {
					if k < minKey {
						minKey = k
					}
					if k > maxKey {
						maxKey = k
					}
				}
			}
			activeNonNull += 64
			continue
		}
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			k := keys[base+tz]
			if first {
				minKey = k
				maxKey = k
				first = false
			} else {
				if k < minKey {
					minKey = k
				}
				if k > maxKey {
					maxKey = k
				}
			}
			activeNonNull++
		}
	}
	if activeNonNull == 0 {
		s.distinct = 0
		return true, 0
	}
	// Unsigned subtraction avoids signed overflow for [MinInt64, MaxInt64].
	span := uint64(maxKey) - uint64(minKey)
	denseLimit := uint64(activeNonNull)*16 + 1024
	if span < yannakakisDenseMaxSpan && span <= denseLimit {
		s.resetDense(minKey, span)
		for wi := 0; wi < nWords; wi++ {
			w := active[wi]
			if hasNulls {
				w &^= nulls[wi]
			}
			if w == 0 {
				continue
			}
			base := wi << 6
			if w == ^uint64(0) {
				ks := keys[base : base+64]
				for j := 0; j < 64; j++ {
					s.insertDense(ks[j])
				}
				continue
			}
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				w &= w - 1
				s.insertDense(keys[base+tz])
			}
		}
		return true, s.distinct
	}
	s.resetHash(activeNonNull)
	for wi := 0; wi < nWords; wi++ {
		w := active[wi]
		if hasNulls {
			w &^= nulls[wi]
		}
		if w == 0 {
			continue
		}
		base := wi << 6
		if w == ^uint64(0) {
			ks := keys[base : base+64]
			for j := 0; j < 64; j++ {
				s.insertHash(ks[j])
			}
			continue
		}
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			s.insertHash(keys[base+tz])
		}
	}
	return false, s.distinct
}

func (s *yannakakisKeySet) filterActive(active []uint64, rowCount int, keys []int64, nulls []uint64) int {
	nWords := (rowCount + 63) >> 6
	hasNulls := len(nulls) > 0
	surviving := 0
	if s.dense {
		minKey := s.minKey
		span := s.span
		words := s.words
		for wi := 0; wi < nWords; wi++ {
			w := active[wi]
			if w == 0 {
				continue
			}
			if hasNulls {
				w &^= nulls[wi]
				if w == 0 {
					active[wi] = 0
					continue
				}
			}
			base := wi << 6
			out := uint64(0)
			if w == ^uint64(0) {
				ks := keys[base : base+64]
				for j := 0; j < 64; j++ {
					off := uint64(ks[j]) - uint64(minKey)
					if off <= span && (words[off>>6]&(uint64(1)<<(off&63))) != 0 {
						out |= uint64(1) << j
					}
				}
			} else {
				for w != 0 {
					tz := bits.TrailingZeros64(w)
					w &= w - 1
					off := uint64(keys[base+tz]) - uint64(minKey)
					if off <= span && (words[off>>6]&(uint64(1)<<(off&63))) != 0 {
						out |= uint64(1) << tz
					}
				}
			}
			active[wi] = out
			surviving += bits.OnesCount64(out)
		}
		return surviving
	}
	slots := s.slots
	g := s.curGen
	mask := s.mask
	for wi := 0; wi < nWords; wi++ {
		w := active[wi]
		if w == 0 {
			continue
		}
		if hasNulls {
			w &^= nulls[wi]
			if w == 0 {
				active[wi] = 0
				continue
			}
		}
		base := wi << 6
		out := uint64(0)
		if w == ^uint64(0) {
			ks := keys[base : base+64]
			for j := 0; j < 64; j++ {
				k := ks[j]
				idx := yannakakisMix64(uint64(k)) & mask
				for {
					sl := &slots[idx]
					if sl.gen != g {
						break
					}
					if sl.key == k {
						out |= uint64(1) << j
						break
					}
					idx = (idx + 1) & mask
				}
			}
		} else {
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				w &= w - 1
				k := keys[base+tz]
				idx := yannakakisMix64(uint64(k)) & mask
				for {
					sl := &slots[idx]
					if sl.gen != g {
						break
					}
					if sl.key == k {
						out |= uint64(1) << tz
						break
					}
					idx = (idx + 1) & mask
				}
			}
		}
		active[wi] = out
		surviving += bits.OnesCount64(out)
	}
	return surviving
}

// yannakakisEdgeSlot packs one CSR hash directory entry into 24 pointer-free
// bytes so lookup touches a single cache line instead of four parallel slices.
type yannakakisEdgeSlot struct {
	key    int64
	off    uint32
	length uint32
	gen    uint32
}

// yannakakisEdgeIndex is a reusable flat CSR hash index mapping join key ->
// active child row indices for zero-alloc tree enumeration.
type yannakakisEdgeIndex struct {
	slots  []yannakakisEdgeSlot
	curGen uint32
	mask   uint64
	rows   []uint32
	tmpIdx []uint32
	used   []uint32
}

func (idx *yannakakisEdgeIndex) build(active []uint64, rowCount int, keys []int64, nulls []uint64) {
	nWords := (rowCount + 63) >> 6
	hasNulls := len(nulls) > 0
	activeCount := 0
	for wi := 0; wi < nWords; wi++ {
		w := active[wi]
		if hasNulls {
			w &^= nulls[wi]
		}
		activeCount += bits.OnesCount64(w)
	}
	idx.rows = idx.rows[:0]
	idx.used = idx.used[:0]
	if activeCount == 0 {
		idx.curGen++
		if idx.curGen == 0 {
			for i := range idx.slots {
				idx.slots[i].gen = 0
			}
			idx.curGen = 1
		}
		return
	}
	need := activeCount * 2
	if need < 16 {
		need = 16
	}
	capPow2 := 1 << bits.Len(uint(need-1))
	if len(idx.slots) < capPow2 {
		idx.slots = make([]yannakakisEdgeSlot, capPow2)
		idx.curGen = 1
	} else {
		idx.curGen++
		if idx.curGen == 0 {
			for i := range idx.slots {
				idx.slots[i].gen = 0
			}
			idx.curGen = 1
		}
	}
	idx.mask = uint64(len(idx.slots) - 1)
	if cap(idx.tmpIdx) < activeCount {
		idx.tmpIdx = make([]uint32, activeCount)
	}
	idx.tmpIdx = idx.tmpIdx[:0]
	if cap(idx.rows) < activeCount {
		idx.rows = make([]uint32, activeCount)
	}
	idx.rows = idx.rows[:activeCount]

	g := idx.curGen
	mask := idx.mask
	slots := idx.slots
	for wi := 0; wi < nWords; wi++ {
		w := active[wi]
		if hasNulls {
			w &^= nulls[wi]
		}
		base := wi << 6
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			k := keys[base+tz]
			slot := yannakakisMix64(uint64(k)) & mask
			for {
				sl := &slots[slot]
				if sl.gen != g {
					sl.gen = g
					sl.key = k
					sl.length = 1
					idx.used = append(idx.used, uint32(slot))
					break
				}
				if sl.key == k {
					sl.length++
					break
				}
				slot = (slot + 1) & mask
			}
			idx.tmpIdx = append(idx.tmpIdx, uint32(slot))
		}
	}
	var off uint32
	for _, slot := range idx.used {
		sl := &slots[slot]
		sl.off = off
		n := sl.length
		sl.length = 0
		off += n
	}
	pos := 0
	for wi := 0; wi < nWords; wi++ {
		w := active[wi]
		if hasNulls {
			w &^= nulls[wi]
		}
		base := wi << 6
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			slot := idx.tmpIdx[pos]
			pos++
			sl := &slots[slot]
			writeAt := sl.off + sl.length
			sl.length++
			idx.rows[writeAt] = uint32(base + tz)
		}
	}
}

func (idx *yannakakisEdgeIndex) lookup(key int64) (off, length uint32, ok bool) {
	if len(idx.used) == 0 {
		return 0, 0, false
	}
	slot := yannakakisMix64(uint64(key)) & idx.mask
	g := idx.curGen
	slots := idx.slots
	for {
		sl := &slots[slot]
		if sl.gen != g {
			return 0, 0, false
		}
		if sl.key == key {
			return sl.off, sl.length, true
		}
		slot = (slot + 1) & idx.mask
	}
}

// YannakakisScratch owns reusable pointer-free (noscan) state for dual-pass
// semi-join reduction and optional tree enumeration. A single instance is not
// safe for concurrent use by multiple goroutines.
type YannakakisScratch struct {
	active       [][]uint64
	activeCounts []int
	order        []int
	parentEdge   []int
	inDegree     []int
	seen         []uint32
	seenGen      uint32
	adjHead      []int
	adjEdge      []int
	adjNext      []int
	keys         yannakakisKeySet
	edgeIndexes  []yannakakisEdgeIndex
	rowBuf       []int
	nodeCount    int
}

// Reduce validates plan, initializes active-row bitsets, executes bottom-up
// (leaves -> root) and top-down (root -> leaves) exact semi-join passes, and
// returns tuple elimination statistics. Warm calls with matching or smaller
// plan dimensions allocate 0 B/op and 0 allocs/op.
func (s *YannakakisScratch) Reduce(plan *YannakakisPlan) (YannakakisStats, error) {
	var stats YannakakisStats
	if err := s.validateAndOrder(plan); err != nil {
		return stats, err
	}
	n := plan.NodeCount
	s.nodeCount = n
	if cap(s.active) < n {
		s.active = make([][]uint64, n)
	}
	s.active = s.active[:n]
	if cap(s.activeCounts) < n {
		s.activeCounts = make([]int, n)
	}
	s.activeCounts = s.activeCounts[:n]

	anyEmpty := false
	for i := 0; i < n; i++ {
		rc := plan.RowCounts[i]
		stats.InputRows += rc
		if rc == 0 {
			anyEmpty = true
		}
		nWords := (rc + 63) >> 6
		if cap(s.active[i]) < nWords {
			s.active[i] = make([]uint64, nWords)
		} else {
			s.active[i] = s.active[i][:nWords]
		}
		if nWords == 0 {
			s.activeCounts[i] = 0
			continue
		}
		if plan.Active != nil && plan.Active[i] != nil {
			copy(s.active[i], plan.Active[i][:nWords])
		} else {
			for wi := 0; wi < nWords; wi++ {
				s.active[i][wi] = ^uint64(0)
			}
		}
		if rem := rc & 63; rem != 0 {
			s.active[i][nWords-1] &= (uint64(1) << rem) - 1
		}
		cnt := 0
		for wi := 0; wi < nWords; wi++ {
			cnt += bits.OnesCount64(s.active[i][wi])
		}
		s.activeCounts[i] = cnt
		if cnt == 0 {
			anyEmpty = true
		}
	}

	if anyEmpty {
		s.clearAllActive(n)
		stats.Empty = true
		stats.DanglingRows = stats.InputRows
		return stats, nil
	}

	// Single-node plan needs no semi-join passes.
	if n == 1 {
		stats.BottomUpRows = s.activeCounts[0]
		stats.TopDownRows = s.activeCounts[0]
		stats.DanglingRows = stats.InputRows - stats.TopDownRows
		return stats, nil
	}

	// Pass 1: bottom-up (leaves -> root). Reverse BFS order guarantees every
	// child is completely reduced before reducing its parent.
	for oi := len(s.order) - 1; oi >= 1; oi-- {
		child := s.order[oi]
		ei := s.parentEdge[child]
		e := &plan.Edges[ei]
		parent := e.Parent
		isDense, distinct := s.keys.build(s.active[child], plan.RowCounts[child], e.ChildKeys, e.ChildNulls)
		stats.BottomUpPasses++
		if isDense {
			stats.DenseEdges++
		} else {
			stats.HashEdges++
		}
		if distinct == 0 {
			s.clearAllActive(n)
			stats.Empty = true
			stats.DanglingRows = stats.InputRows
			return stats, nil
		}
		surviving := s.keys.filterActive(s.active[parent], plan.RowCounts[parent], e.ParentKeys, e.ParentNulls)
		s.activeCounts[parent] = surviving
		if surviving == 0 {
			s.clearAllActive(n)
			stats.Empty = true
			stats.DanglingRows = stats.InputRows
			return stats, nil
		}
	}
	for i := 0; i < n; i++ {
		stats.BottomUpRows += s.activeCounts[i]
	}

	// Pass 2: top-down (root -> leaves). Forward BFS order guarantees every
	// parent has its final surviving set before filtering its children.
	for oi := 1; oi < len(s.order); oi++ {
		child := s.order[oi]
		ei := s.parentEdge[child]
		e := &plan.Edges[ei]
		parent := e.Parent
		isDense, distinct := s.keys.build(s.active[parent], plan.RowCounts[parent], e.ParentKeys, e.ParentNulls)
		stats.TopDownPasses++
		if isDense {
			stats.DenseEdges++
		} else {
			stats.HashEdges++
		}
		if distinct == 0 {
			s.clearAllActive(n)
			stats.Empty = true
			stats.DanglingRows = stats.InputRows
			return stats, nil
		}
		surviving := s.keys.filterActive(s.active[child], plan.RowCounts[child], e.ChildKeys, e.ChildNulls)
		s.activeCounts[child] = surviving
		if surviving == 0 {
			s.clearAllActive(n)
			stats.Empty = true
			stats.DanglingRows = stats.InputRows
			return stats, nil
		}
	}
	for i := 0; i < n; i++ {
		stats.TopDownRows += s.activeCounts[i]
	}
	stats.DanglingRows = stats.InputRows - stats.TopDownRows
	return stats, nil
}

func (s *YannakakisScratch) clearAllActive(n int) {
	for i := 0; i < n; i++ {
		clear(s.active[i])
		s.activeCounts[i] = 0
	}
}

func (s *YannakakisScratch) validateAndOrder(plan *YannakakisPlan) error {
	if plan == nil || plan.NodeCount <= 0 {
		return ErrYannakakisInvalidTree
	}
	n := plan.NodeCount
	if plan.Root < 0 || plan.Root >= n || len(plan.RowCounts) != n || len(plan.Edges) != n-1 {
		return ErrYannakakisInvalidTree
	}
	if plan.Active != nil && len(plan.Active) != n {
		return ErrYannakakisInvalidTree
	}
	for i := 0; i < n; i++ {
		if plan.RowCounts[i] < 0 {
			return ErrYannakakisInvalidTree
		}
		nWords := (plan.RowCounts[i] + 63) >> 6
		if plan.Active != nil && plan.Active[i] != nil && len(plan.Active[i]) < nWords {
			return ErrYannakakisInvalidTree
		}
	}

	if cap(s.inDegree) < n {
		s.inDegree = make([]int, n)
		s.parentEdge = make([]int, n)
		s.adjHead = make([]int, n)
		s.seen = make([]uint32, n)
		s.order = make([]int, n)
	} else {
		s.inDegree = s.inDegree[:n]
		s.parentEdge = s.parentEdge[:n]
		s.adjHead = s.adjHead[:n]
		s.seen = s.seen[:n]
		s.order = s.order[:n]
	}
	clear(s.inDegree)
	for i := 0; i < n; i++ {
		s.adjHead[i] = -1
		s.parentEdge[i] = -1
	}
	m := len(plan.Edges)
	if cap(s.adjNext) < m {
		s.adjNext = make([]int, m)
	} else {
		s.adjNext = s.adjNext[:m]
	}

	for ei := 0; ei < m; ei++ {
		e := &plan.Edges[ei]
		if e.Parent < 0 || e.Parent >= n || e.Child < 0 || e.Child >= n || e.Parent == e.Child {
			return ErrYannakakisInvalidTree
		}
		pCount := plan.RowCounts[e.Parent]
		cCount := plan.RowCounts[e.Child]
		if len(e.ParentKeys) != pCount || len(e.ChildKeys) != cCount {
			return ErrYannakakisBadKeyLen
		}
		pWords := (pCount + 63) >> 6
		cWords := (cCount + 63) >> 6
		if len(e.ParentNulls) != 0 && len(e.ParentNulls) < pWords {
			return ErrYannakakisBadKeyLen
		}
		if len(e.ChildNulls) != 0 && len(e.ChildNulls) < cWords {
			return ErrYannakakisBadKeyLen
		}
		if e.Child == plan.Root {
			return ErrYannakakisInvalidTree
		}
		s.inDegree[e.Child]++
		if s.inDegree[e.Child] > 1 {
			return ErrYannakakisInvalidTree
		}
		s.parentEdge[e.Child] = ei
		s.adjNext[ei] = s.adjHead[e.Parent]
		s.adjHead[e.Parent] = ei
	}
	if s.inDegree[plan.Root] != 0 {
		return ErrYannakakisInvalidTree
	}

	// BFS from Root verifies full connectivity and absence of cycles.
	s.seenGen++
	if s.seenGen == 0 {
		clear(s.seen)
		s.seenGen = 1
	}
	g := s.seenGen
	head, tail := 0, 0
	s.order[tail] = plan.Root
	s.seen[plan.Root] = g
	tail++
	for head < tail {
		u := s.order[head]
		head++
		for ei := s.adjHead[u]; ei != -1; ei = s.adjNext[ei] {
			v := plan.Edges[ei].Child
			if s.seen[v] == g {
				return ErrYannakakisInvalidTree
			}
			s.seen[v] = g
			s.order[tail] = v
			tail++
		}
	}
	if tail != n {
		return ErrYannakakisInvalidTree
	}
	return nil
}

// ActiveBitset returns the reduced LSB-first active-row bitset for node.
// The returned slice aliases scratch storage and is invalidated by the next Reduce call.
func (s *YannakakisScratch) ActiveBitset(node int) []uint64 {
	return s.active[node]
}

// ActiveCount returns the number of surviving rows in node after Reduce.
func (s *YannakakisScratch) ActiveCount(node int) int {
	return s.activeCounts[node]
}

// IsActive reports whether row in node survived dual-pass reduction.
func (s *YannakakisScratch) IsActive(node, row int) bool {
	return (s.active[node][row>>6] & (uint64(1) << (row & 63))) != 0
}

// VerifyZeroDangling verifies that every surviving active row across every edge
// matches at least one surviving non-null row in its adjacent relation.
// Returns the total count of dangling rows found (0 after valid dual-pass Reduce).
func (s *YannakakisScratch) VerifyZeroDangling(plan *YannakakisPlan) (int, error) {
	if plan == nil || plan.NodeCount != s.nodeCount {
		return 0, ErrYannakakisInvalidTree
	}
	dangling := 0
	for ei := range plan.Edges {
		e := &plan.Edges[ei]
		// Check parent -> child.
		_, cDistinct := s.keys.build(s.active[e.Child], plan.RowCounts[e.Child], e.ChildKeys, e.ChildNulls)
		dangling += s.countMissing(s.active[e.Parent], plan.RowCounts[e.Parent], e.ParentKeys, e.ParentNulls, cDistinct == 0)
		// Check child -> parent.
		_, pDistinct := s.keys.build(s.active[e.Parent], plan.RowCounts[e.Parent], e.ParentKeys, e.ParentNulls)
		dangling += s.countMissing(s.active[e.Child], plan.RowCounts[e.Child], e.ChildKeys, e.ChildNulls, pDistinct == 0)
	}
	return dangling, nil
}

func (s *YannakakisScratch) countMissing(active []uint64, rowCount int, keys []int64, nulls []uint64, emptySet bool) int {
	nWords := (rowCount + 63) >> 6
	hasNulls := len(nulls) > 0
	missing := 0
	for wi := 0; wi < nWords; wi++ {
		w := active[wi]
		if w == 0 {
			continue
		}
		if emptySet {
			missing += bits.OnesCount64(w)
			continue
		}
		base := wi << 6
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			if hasNulls && (nulls[wi]&(uint64(1)<<tz)) != 0 {
				missing++
				continue
			}
			k := keys[base+tz]
			var found bool
			if s.keys.dense {
				found = s.keys.containsDense(k)
			} else {
				found = s.keys.containsHash(k)
			}
			if !found {
				missing++
			}
		}
	}
	return missing
}

// Enumerate builds reusable flat CSR hash indexes over the reduced child
// relations and invokes emit(rows) for every full join result tuple, where
// rows[node] is the matched row index in relation node. The rows slice is
// owned by scratch and reused across callbacks. Returning false stops early.
// Must be called after Reduce on the same plan.
func (s *YannakakisScratch) Enumerate(plan *YannakakisPlan, emit func(rows []int) bool) (int, error) {
	if plan == nil || plan.NodeCount != s.nodeCount {
		return 0, ErrYannakakisInvalidTree
	}
	n := plan.NodeCount
	if s.activeCounts[plan.Root] == 0 {
		return 0, nil
	}
	m := len(plan.Edges)
	if cap(s.edgeIndexes) < m {
		s.edgeIndexes = make([]yannakakisEdgeIndex, m)
	}
	s.edgeIndexes = s.edgeIndexes[:m]
	if cap(s.rowBuf) < n {
		s.rowBuf = make([]int, n)
	}
	s.rowBuf = s.rowBuf[:n]
	if cap(s.adjEdge) < m {
		s.adjEdge = make([]int, m)
	}
	s.adjEdge = s.adjEdge[:m]

	// Flatten edges in BFS order so DFS recursion walks a contiguous edge list
	// with zero pointer chasing.
	for ei := 0; ei < m; ei++ {
		e := &plan.Edges[ei]
		s.edgeIndexes[ei].build(s.active[e.Child], plan.RowCounts[e.Child], e.ChildKeys, e.ChildNulls)
	}
	pos := 0
	for oi := 1; oi < len(s.order); oi++ {
		s.adjEdge[pos] = s.parentEdge[s.order[oi]]
		pos++
	}

	root := plan.Root
	rootWords := (plan.RowCounts[root] + 63) >> 6
	emitted := 0
	stopped := false
	for wi := 0; wi < rootWords && !stopped; wi++ {
		w := s.active[root][wi]
		base := wi << 6
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			s.rowBuf[root] = base + tz
			if m == 0 {
				emitted++
				if emit != nil && !emit(s.rowBuf) {
					stopped = true
					break
				}
				continue
			}
			emitted, stopped = s.enumEdge(plan, 0, emit, emitted)
			if stopped {
				break
			}
		}
	}
	return emitted, nil
}

func (s *YannakakisScratch) enumEdge(plan *YannakakisPlan, depth int, emit func(rows []int) bool, emitted int) (int, bool) {
	ei := s.adjEdge[depth]
	e := &plan.Edges[ei]
	parentRow := s.rowBuf[e.Parent]
	if len(e.ParentNulls) != 0 && (e.ParentNulls[parentRow>>6]&(uint64(1)<<(parentRow&63))) != 0 {
		return emitted, false
	}
	key := e.ParentKeys[parentRow]
	idx := &s.edgeIndexes[ei]
	off, length, ok := idx.lookup(key)
	if !ok {
		return emitted, false
	}
	child := e.Child
	rows := idx.rows[off : off+length]
	rowBuf := s.rowBuf
	if depth == len(s.adjEdge)-1 {
		if emit == nil {
			return emitted + int(length), false
		}
		for _, r := range rows {
			rowBuf[child] = int(r)
			emitted++
			if !emit(rowBuf) {
				return emitted, true
			}
		}
		return emitted, false
	}
	for _, r := range rows {
		rowBuf[child] = int(r)
		var stopped bool
		emitted, stopped = s.enumEdge(plan, depth+1, emit, emitted)
		if stopped {
			return emitted, true
		}
	}
	return emitted, false
}

func yannakakisMix64(x uint64) uint64 {
	hi, lo := bits.Mul64(x^0xa0761d6478bd642f, 0xe7037ed1a0b428db)
	return hi ^ lo
}
