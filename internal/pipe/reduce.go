// Package pipe implements Yannakakis two-pass exact semi-join reduction over
// shared dictionary codes using internal/bitmap roaring containers, with
// per-leaf code-presence pruning and a zero-cliff OLTP INLJ budget guard.
//
// Zero unsafe, zero CGO, and zero background goroutines are used. Warm calls
// reusing ReduceScratch execute with 0 B/op, 0 allocs/op.
package pipe

import (
	"errors"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

// Validation errors returned by JoinTree operations.
var (
	// ErrCyclicJoin indicates the join graph contains a cycle and should be
	// routed to a worst-case optimal join (WCOJ) operator instead.
	ErrCyclicJoin = errors.New("pipe: cyclic join graph")
	// ErrInvalidTree indicates an empty, disconnected, or out-of-bounds JoinTree.
	ErrInvalidTree = errors.New("pipe: invalid join tree")
)

// LeafPresence is a compact per-leaf dictionary code summary used to prune
// entire leaves before scanning row codes.
type LeafPresence struct {
	Mask     [4]uint64 // 256-bit presence mask for codes in [0, 255].
	Overflow bool      // True if any code in this leaf is >= 256.
	MinCode  uint32
	MaxCode  uint32
	Empty    bool
}

// JoinLeaf stores column dictionary codes for rows [RowStart, RowEnd).
type JoinLeaf struct {
	RowStart int
	RowEnd   int
	Codes    [][]uint32     // Codes[col][localRow]
	Presence []LeafPresence // Presence[col]
}

// JoinRelation is a leaf-partitioned relational table over uint32 dictionary codes.
// BaseMask, when non-nil, supplies a pre-filtered live-row bitset from local
// predicates (bit r set means row r is alive).
type JoinRelation struct {
	Name     string
	RowCount int
	NumCols  int
	Leaves   []JoinLeaf
	BaseMask []uint64
}

// NewJoinRelation partitions columnar dictionary code slices into leaves of
// leafSize rows and precomputes per-leaf presence masks and min/max zone maps.
func NewJoinRelation(name string, leafSize int, cols [][]uint32, baseMask []uint64) *JoinRelation {
	numCols := len(cols)
	rowCount := 0
	if numCols > 0 {
		rowCount = len(cols[0])
	}
	if leafSize <= 0 {
		leafSize = 1024
	}
	numLeaves := (rowCount + leafSize - 1) / leafSize
	leaves := make([]JoinLeaf, numLeaves)
	for li := range numLeaves {
		start := li * leafSize
		end := min(start+leafSize, rowCount)
		lf := JoinLeaf{
			RowStart: start,
			RowEnd:   end,
			Codes:    make([][]uint32, numCols),
			Presence: make([]LeafPresence, numCols),
		}
		for c := range numCols {
			sub := cols[c][start:end]
			lf.Codes[c] = sub
			lf.Presence[c] = buildLeafPresence(sub)
		}
		leaves[li] = lf
	}
	return &JoinRelation{
		Name:     name,
		RowCount: rowCount,
		NumCols:  numCols,
		Leaves:   leaves,
		BaseMask: baseMask,
	}
}

func buildLeafPresence(codes []uint32) LeafPresence {
	if len(codes) == 0 {
		return LeafPresence{Empty: true}
	}
	p := LeafPresence{MinCode: codes[0], MaxCode: codes[0]}
	for _, code := range codes {
		if code < p.MinCode {
			p.MinCode = code
		}
		if code > p.MaxCode {
			p.MaxCode = code
		}
		if code < 256 {
			p.Mask[code>>6] |= uint64(1) << uint(code&63)
		} else {
			p.Overflow = true
		}
	}
	return p
}

// JoinEdge connects Parent[ParentCol] = Child[ChildCol] in a JoinTree.
type JoinEdge struct {
	Parent    int
	ParentCol int
	Child     int
	ChildCol  int
}

// JoinTree defines an acyclic multi-way equi-join over shared dictionary codes.
type JoinTree struct {
	Relations []*JoinRelation
	Edges     []JoinEdge
	Root      int
}

// ReduceConfig controls optional OLTP nested-loop budget guarding.
type ReduceConfig struct {
	// INLJBudget enables a probe-budgeted nested-loop fast path when the root
	// relation's live row count is <= INLJBudget. Zero disables the fast path.
	INLJBudget int
}

// ReduceStats reports pruning, scan, and execution-path telemetry.
type ReduceStats struct {
	LeavesTotal          int
	LeavesScanned        int
	LeavesPruned         int
	RowsInput            int
	RowsRemaining        []int
	Empty                bool
	UsedINLJ             bool
	FellBackToYannakakis bool
	INLJProbes           int
}

// ReduceScratch holds reusable caller-owned working memory so repeated
// ReduceInto calls allocate 0 B/op, 0 allocs/op warm.
// Not safe for concurrent use by multiple goroutines.
type ReduceScratch struct {
	LiveRows      [][]uint64
	LiveCount     []int
	edgeCodes     []bitmap.Bitmap
	edgeMask      [][4]uint64
	edgeMaskValid []bool
	edgeMin       []uint32
	edgeMax       []uint32
	bmScratch     bitmap.Scratch
	codeBuf       []uint32
	seenBits      []uint64 // dense seen-bitset for codes [0..65535]; cleared between edges
	seenMinWord   int
	seenMaxWord   int
	seenActive    bool
	highBuf       []uint32 // fallback buffer for codes >= 65536
	order         []int
	parentEdge    []int
	parentNode    []int
	visited       []bool
	stack         []int
	ufParent      []int
	adjHead       []int
	adjNext       []int
	adjTo         []int
	adjEdge       []int
	rowsRemaining []int
	inljMatch     [][]int
}

func (sc *ReduceScratch) ensure(tree *JoinTree) {
	n := len(tree.Relations)
	e := len(tree.Edges)
	if cap(sc.LiveRows) < n {
		sc.LiveRows = make([][]uint64, n)
		sc.LiveCount = make([]int, n)
		sc.order = make([]int, 0, n)
		sc.parentEdge = make([]int, n)
		sc.parentNode = make([]int, n)
		sc.visited = make([]bool, n)
		sc.stack = make([]int, 0, n)
		sc.ufParent = make([]int, n)
		sc.adjHead = make([]int, n)
		sc.rowsRemaining = make([]int, n)
	} else {
		sc.LiveRows = sc.LiveRows[:n]
		sc.LiveCount = sc.LiveCount[:n]
		sc.order = sc.order[:0]
		sc.parentEdge = sc.parentEdge[:n]
		sc.parentNode = sc.parentNode[:n]
		sc.visited = sc.visited[:n]
		sc.stack = sc.stack[:0]
		sc.ufParent = sc.ufParent[:n]
		sc.adjHead = sc.adjHead[:n]
		sc.rowsRemaining = sc.rowsRemaining[:n]
	}
	for i, rel := range tree.Relations {
		words := (rel.RowCount + 63) / 64
		if cap(sc.LiveRows[i]) < words {
			sc.LiveRows[i] = make([]uint64, words)
		} else {
			sc.LiveRows[i] = sc.LiveRows[i][:words]
		}
	}
	if cap(sc.seenBits) < 1024 {
		sc.seenBits = make([]uint64, 1024)
	} else {
		sc.seenBits = sc.seenBits[:1024]
	}
	if cap(sc.edgeCodes) < e {
		sc.edgeCodes = make([]bitmap.Bitmap, e)
		sc.edgeMask = make([][4]uint64, e)
		sc.edgeMaskValid = make([]bool, e)
		sc.edgeMin = make([]uint32, e)
		sc.edgeMax = make([]uint32, e)
	} else {
		sc.edgeCodes = sc.edgeCodes[:e]
		sc.edgeMask = sc.edgeMask[:e]
		sc.edgeMaskValid = sc.edgeMaskValid[:e]
		sc.edgeMin = sc.edgeMin[:e]
		sc.edgeMax = sc.edgeMax[:e]
	}
	de := e * 2
	if cap(sc.adjNext) < de {
		sc.adjNext = make([]int, de)
		sc.adjTo = make([]int, de)
		sc.adjEdge = make([]int, de)
	} else {
		sc.adjNext = sc.adjNext[:de]
		sc.adjTo = sc.adjTo[:de]
		sc.adjEdge = sc.adjEdge[:de]
	}
}

// Validate checks bounds, connectivity, and acyclicity of tree.
// Returns ErrCyclicJoin if the join graph contains a cycle.
func (t *JoinTree) Validate(sc *ReduceScratch) error {
	n := len(t.Relations)
	if n == 0 || t.Root < 0 || t.Root >= n {
		return ErrInvalidTree
	}
	for _, rel := range t.Relations {
		if rel == nil || rel.RowCount < 0 {
			return ErrInvalidTree
		}
	}
	for _, ed := range t.Edges {
		if ed.Parent < 0 || ed.Parent >= n || ed.Child < 0 || ed.Child >= n {
			return ErrInvalidTree
		}
		if ed.Parent == ed.Child {
			return ErrCyclicJoin
		}
		pr := t.Relations[ed.Parent]
		cr := t.Relations[ed.Child]
		if ed.ParentCol < 0 || ed.ParentCol >= pr.NumCols || ed.ChildCol < 0 || ed.ChildCol >= cr.NumCols {
			return ErrInvalidTree
		}
	}

	var parentBuf []int
	if sc != nil && cap(sc.ufParent) >= n {
		parentBuf = sc.ufParent[:n]
	} else {
		parentBuf = make([]int, n)
	}
	for i := range n {
		parentBuf[i] = i
	}
	find := func(x int) int {
		for parentBuf[x] != x {
			parentBuf[x] = parentBuf[parentBuf[x]]
			x = parentBuf[x]
		}
		return x
	}
	for _, ed := range t.Edges {
		ra, rb := find(ed.Parent), find(ed.Child)
		if ra == rb {
			return ErrCyclicJoin
		}
		parentBuf[ra] = rb
	}
	if len(t.Edges) != n-1 {
		return ErrInvalidTree
	}
	return nil
}

// IsAcyclic reports whether tree's join graph contains no cycles.
func (t *JoinTree) IsAcyclic() bool {
	return !errors.Is(t.Validate(nil), ErrCyclicJoin)
}

func (sc *ReduceScratch) buildRootedOrder(tree *JoinTree) {
	n := len(tree.Relations)
	for i := range n {
		sc.adjHead[i] = -1
		sc.visited[i] = false
		sc.parentEdge[i] = -1
		sc.parentNode[i] = -1
	}
	for ei, ed := range tree.Edges {
		a := ei * 2
		sc.adjTo[a] = ed.Child
		sc.adjEdge[a] = ei
		sc.adjNext[a] = sc.adjHead[ed.Parent]
		sc.adjHead[ed.Parent] = a

		b := ei*2 + 1
		sc.adjTo[b] = ed.Parent
		sc.adjEdge[b] = ei
		sc.adjNext[b] = sc.adjHead[ed.Child]
		sc.adjHead[ed.Child] = b
	}
	sc.order = sc.order[:0]
	sc.stack = append(sc.stack[:0], tree.Root)
	sc.visited[tree.Root] = true
	for len(sc.stack) > 0 {
		u := sc.stack[len(sc.stack)-1]
		sc.stack = sc.stack[:len(sc.stack)-1]
		sc.order = append(sc.order, u)
		for idx := sc.adjHead[u]; idx >= 0; idx = sc.adjNext[idx] {
			v := sc.adjTo[idx]
			if sc.visited[v] {
				continue
			}
			sc.visited[v] = true
			sc.parentNode[v] = u
			sc.parentEdge[v] = sc.adjEdge[idx]
			sc.stack = append(sc.stack, v)
		}
	}
}

func edgeColsFor(ed JoinEdge, node int) (nodeCol, otherCol int) {
	if ed.Parent == node {
		return ed.ParentCol, ed.ChildCol
	}
	return ed.ChildCol, ed.ParentCol
}

func initLiveMask(dst []uint64, rel *JoinRelation) int {
	n := rel.RowCount
	if rel.BaseMask != nil {
		copied := copy(dst, rel.BaseMask)
		clear(dst[copied:])
		// Clear any trailing bits beyond RowCount in the final word.
		if len(dst) > 0 && (n&63) != 0 {
			dst[len(dst)-1] &= (uint64(1) << uint(n&63)) - 1
		}
		cnt := 0
		for _, w := range dst {
			cnt += bits.OnesCount64(w)
		}
		return cnt
	}
	full := n / 64
	for i := range full {
		dst[i] = ^uint64(0)
	}
	if rem := n & 63; rem != 0 {
		dst[full] = (uint64(1) << uint(rem)) - 1
	}
	return n
}

func leafHasLive(mask []uint64, start, end int) bool {
	if start >= end {
		return false
	}
	w0 := start >> 6
	w1 := (end - 1) >> 6
	if w0 == w1 {
		lo := uint(start & 63)
		hi := uint((end - 1) & 63)
		m := (^uint64(0) << lo) & (^uint64(0) >> (63 - hi))
		return mask[w0]&m != 0
	}
	if mask[w0]&(^uint64(0)<<uint(start&63)) != 0 {
		return true
	}
	for wi := w0 + 1; wi < w1; wi++ {
		if mask[wi] != 0 {
			return true
		}
	}
	return mask[w1]&(^uint64(0)>>uint(63-((end-1)&63))) != 0
}

func clearLeafBits(mask []uint64, start, end int) int {
	if start >= end {
		return 0
	}
	cleared := 0
	w0 := start >> 6
	w1 := (end - 1) >> 6
	if w0 == w1 {
		lo := uint(start & 63)
		hi := uint((end - 1) & 63)
		m := (^uint64(0) << lo) & (^uint64(0) >> (63 - hi))
		cleared += bits.OnesCount64(mask[w0] & m)
		mask[w0] &^= m
		return cleared
	}
	m0 := ^uint64(0) << uint(start&63)
	cleared += bits.OnesCount64(mask[w0] & m0)
	mask[w0] &^= m0
	for wi := w0 + 1; wi < w1; wi++ {
		cleared += bits.OnesCount64(mask[wi])
		mask[wi] = 0
	}
	m1 := ^uint64(0) >> uint(63-((end-1)&63))
	cleared += bits.OnesCount64(mask[w1] & m1)
	mask[w1] &^= m1
	return cleared
}

const reduceSeenBitCap = 1024 * 64 // 65,536 codes in 8 KiB (L1-resident)

func (sc *ReduceScratch) clearSeenBits() {
	if !sc.seenActive {
		return
	}
	clear(sc.seenBits[sc.seenMinWord : sc.seenMaxWord+1])
	sc.seenActive = false
}

func (sc *ReduceScratch) projectEdgeCodes(rel *JoinRelation, col int, mask []uint64, ei int) {
	sc.clearSeenBits()
	sc.codeBuf = sc.codeBuf[:0]
	sc.highBuf = sc.highBuf[:0]
	var presMask [4]uint64
	presValid := true
	usedSeen := false
	minSeenWord := len(sc.seenBits)
	maxSeenWord := 0
	var minC, maxC uint32
	first := true
	anySeen := false
	seen := sc.seenBits

	for li := range rel.Leaves {
		lf := &rel.Leaves[li]
		if !leafHasLive(mask, lf.RowStart, lf.RowEnd) {
			continue
		}
		codes := lf.Codes[col]
		r := lf.RowStart
		for r < lf.RowEnd {
			wi := r >> 6
			w := mask[wi]
			if w == ^uint64(0) && (r&63) == 0 && r+64 <= lf.RowEnd {
				chunk := codes[r-lf.RowStart : r-lf.RowStart+64]
				for _, code := range chunk {
					anySeen = true
					if first {
						minC, maxC = code, code
						first = false
					} else {
						if code < minC {
							minC = code
						}
						if code > maxC {
							maxC = code
						}
					}
					if code < 256 {
						presMask[code>>6] |= uint64(1) << uint(code&63)
					} else {
						presValid = false
						if code < reduceSeenBitCap {
							sw := int(code >> 6)
							seen[sw] |= uint64(1) << uint(code&63)
							usedSeen = true
							if sw < minSeenWord {
								minSeenWord = sw
							}
							if sw > maxSeenWord {
								maxSeenWord = sw
							}
						} else {
							sc.highBuf = append(sc.highBuf, code)
						}
					}
				}
				r += 64
				continue
			}
			shift := uint(r & 63)
			w >>= shift
			if w == 0 {
				r = (wi + 1) << 6
				continue
			}
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				row := r + tz
				if row >= lf.RowEnd {
					break
				}
				code := codes[row-lf.RowStart]
				anySeen = true
				if first {
					minC, maxC = code, code
					first = false
				} else {
					if code < minC {
						minC = code
					}
					if code > maxC {
						maxC = code
					}
				}
				if code < 256 {
					presMask[code>>6] |= uint64(1) << uint(code&63)
				} else {
					presValid = false
					if code < reduceSeenBitCap {
						sw := int(code >> 6)
						seen[sw] |= uint64(1) << uint(code&63)
						usedSeen = true
						if sw < minSeenWord {
							minSeenWord = sw
						}
						if sw > maxSeenWord {
							maxSeenWord = sw
						}
					} else {
						sc.highBuf = append(sc.highBuf, code)
					}
				}
				w &= w - 1
			}
			r = (wi + 1) << 6
		}
	}

	if !anySeen {
		sc.bmScratch.RunBuf = sc.edgeCodes[ei].SetSorted(nil, sc.bmScratch.RunBuf)
		sc.edgeMask[ei] = [4]uint64{}
		sc.edgeMaskValid[ei] = true
		sc.edgeMin[ei] = 0
		sc.edgeMax[ei] = 0
		return
	}

	// Drain presMask[0..3] in strictly ascending order (already sorted & deduplicated).
	for wi := range 4 {
		w := presMask[wi]
		base := uint32(wi << 6)
		for w != 0 {
			sc.codeBuf = append(sc.codeBuf, base+uint32(bits.TrailingZeros64(w)))
			w &= w - 1
		}
	}
	// Keep seenBits[minSeenWord..maxSeenWord] populated for O(1) L1 bit tests
	// in the immediately following filterRelationByEdge call.
	if usedSeen {
		for wi := minSeenWord; wi <= maxSeenWord; wi++ {
			w := seen[wi]
			if w == 0 {
				continue
			}
			base := uint32(wi << 6)
			for w != 0 {
				sc.codeBuf = append(sc.codeBuf, base+uint32(bits.TrailingZeros64(w)))
				w &= w - 1
			}
		}
		sc.seenMinWord = minSeenWord
		sc.seenMaxWord = maxSeenWord
		sc.seenActive = true
	}
	// Rare sparse codes >= 65,536: sort/dedup only highBuf and append (all > 65,535).
	if len(sc.highBuf) > 0 {
		slices.Sort(sc.highBuf)
		sc.codeBuf = append(sc.codeBuf, sc.highBuf[0])
		for i := 1; i < len(sc.highBuf); i++ {
			if sc.highBuf[i] != sc.highBuf[i-1] {
				sc.codeBuf = append(sc.codeBuf, sc.highBuf[i])
			}
		}
	}

	sc.bmScratch.RunBuf = sc.edgeCodes[ei].SetSorted(sc.codeBuf, sc.bmScratch.RunBuf)
	sc.edgeMask[ei] = presMask
	sc.edgeMaskValid[ei] = presValid
	sc.edgeMin[ei] = minC
	sc.edgeMax[ei] = maxC
}

func leafMayMatch(pres LeafPresence, active *bitmap.Bitmap, mask [4]uint64, maskValid bool, minC, maxC uint32) bool {
	if pres.Empty || active.Card == 0 {
		return false
	}
	if pres.MaxCode < minC || pres.MinCode > maxC {
		return false
	}
	if !pres.Overflow {
		if (pres.Mask[0]&mask[0] | pres.Mask[1]&mask[1] | pres.Mask[2]&mask[2] | pres.Mask[3]&mask[3]) == 0 {
			return false
		}
	}
	// Check roaring chunk key range overlap for larger domains.
	loChunk := uint16(pres.MinCode >> bitmap.ChunkBits)
	hiChunk := uint16(pres.MaxCode >> bitmap.ChunkBits)
	for i := range active.Chunks {
		ck := active.Chunks[i].Key
		if ck >= loChunk && ck <= hiChunk {
			return true
		}
		if ck > hiChunk {
			break
		}
	}
	return false
}

func (sc *ReduceScratch) filterRelationByEdge(relIdx int, rel *JoinRelation, col int, ei int, st *ReduceStats) int {
	active := &sc.edgeCodes[ei]
	mask := sc.LiveRows[relIdx]
	pMask := sc.edgeMask[ei]
	pValid := sc.edgeMaskValid[ei]
	minC := sc.edgeMin[ei]
	maxC := sc.edgeMax[ei]

	for li := range rel.Leaves {
		lf := &rel.Leaves[li]
		st.LeavesTotal++
		if !leafHasLive(mask, lf.RowStart, lf.RowEnd) {
			st.LeavesPruned++
			continue
		}
		if !leafMayMatch(lf.Presence[col], active, pMask, pValid, minC, maxC) {
			st.LeavesPruned++
			sc.LiveCount[relIdx] -= clearLeafBits(mask, lf.RowStart, lf.RowEnd)
			continue
		}
		st.LeavesScanned++
		codes := lf.Codes[col]
		seen := sc.seenBits
		contains := func(code uint32) bool {
			if code < 256 {
				return pMask[code>>6]&(uint64(1)<<uint(code&63)) != 0
			}
			if code < reduceSeenBitCap {
				return seen[code>>6]&(uint64(1)<<uint(code&63)) != 0
			}
			return active.Contains(code)
		}
		r := lf.RowStart
		for r < lf.RowEnd {
			wi := r >> 6
			origW := mask[wi]
			if origW == ^uint64(0) && (r&63) == 0 && r+64 <= lf.RowEnd {
				chunk := codes[r-lf.RowStart : r-lf.RowStart+64]
				var kill uint64
				for j, code := range chunk {
					if !contains(code) {
						kill |= uint64(1) << uint(j)
					}
				}
				if kill != 0 {
					mask[wi] &^= kill
					sc.LiveCount[relIdx] -= bits.OnesCount64(kill)
				}
				r += 64
				continue
			}
			w := origW >> uint(r&63)
			if w == 0 {
				r = (wi + 1) << 6
				continue
			}
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				row := r + tz
				if row >= lf.RowEnd {
					break
				}
				if !contains(codes[row-lf.RowStart]) {
					mask[wi] &^= uint64(1) << uint(row&63)
					sc.LiveCount[relIdx]--
				}
				w &= w - 1
			}
			r = (wi + 1) << 6
		}
	}
	return sc.LiveCount[relIdx]
}

// ReduceInto runs Yannakakis two-pass exact semi-join reduction over tree,
// storing surviving live-row bitsets in sc.LiveRows.
// After ReduceInto succeeds (and !stats.Empty), every surviving row across all
// relations participates in at least one full join result tuple.
func ReduceInto(tree *JoinTree, sc *ReduceScratch) (ReduceStats, error) {
	var st ReduceStats
	if err := tree.Validate(sc); err != nil {
		return st, err
	}
	sc.ensure(tree)
	sc.buildRootedOrder(tree)

	for i, rel := range tree.Relations {
		cnt := initLiveMask(sc.LiveRows[i], rel)
		sc.LiveCount[i] = cnt
		st.RowsInput += cnt
		if cnt == 0 {
			st.Empty = true
			clearAllLive(sc, len(tree.Relations))
			st.RowsRemaining = sc.rowsRemaining
			return st, nil
		}
	}

	// Pass 1: Bottom-up semi-join reduction (post-order: leaves -> root).
	for oi := len(sc.order) - 1; oi >= 1; oi-- {
		child := sc.order[oi]
		parent := sc.parentNode[child]
		ei := sc.parentEdge[child]
		ed := tree.Edges[ei]
		childCol, parentCol := edgeColsFor(ed, child)
		sc.projectEdgeCodes(tree.Relations[child], childCol, sc.LiveRows[child], ei)
		if sc.edgeCodes[ei].Card == 0 {
			st.Empty = true
			clearAllLive(sc, len(tree.Relations))
			st.RowsRemaining = sc.rowsRemaining
			return st, nil
		}
		if sc.filterRelationByEdge(parent, tree.Relations[parent], parentCol, ei, &st) == 0 {
			st.Empty = true
			clearAllLive(sc, len(tree.Relations))
			st.RowsRemaining = sc.rowsRemaining
			return st, nil
		}
	}

	// Pass 2: Top-down semi-join reduction (pre-order: root -> leaves).
	for oi := 1; oi < len(sc.order); oi++ {
		child := sc.order[oi]
		parent := sc.parentNode[child]
		ei := sc.parentEdge[child]
		ed := tree.Edges[ei]
		childCol, parentCol := edgeColsFor(ed, child)
		sc.projectEdgeCodes(tree.Relations[parent], parentCol, sc.LiveRows[parent], ei)
		if sc.filterRelationByEdge(child, tree.Relations[child], childCol, ei, &st) == 0 {
			st.Empty = true
			clearAllLive(sc, len(tree.Relations))
			st.RowsRemaining = sc.rowsRemaining
			return st, nil
		}
	}

	copy(sc.rowsRemaining, sc.LiveCount)
	st.RowsRemaining = sc.rowsRemaining
	return st, nil
}

func clearAllLive(sc *ReduceScratch, n int) {
	for i := range n {
		clear(sc.LiveRows[i])
		sc.LiveCount[i] = 0
		sc.rowsRemaining[i] = 0
	}
}

// ExecuteInto applies the OLTP INLJ budget guard before falling back to full
// Yannakakis two-pass reduction. When the root relation has <= cfg.INLJBudget
// live rows, it probes matching child rows directly without scanning full fact
// tables; if probes exceed cfg.INLJBudget, it switches seamlessly to ReduceInto.
func ExecuteInto(tree *JoinTree, cfg ReduceConfig, sc *ReduceScratch) (ReduceStats, error) {
	var st ReduceStats
	if err := tree.Validate(sc); err != nil {
		return st, err
	}
	if cfg.INLJBudget <= 0 {
		return ReduceInto(tree, sc)
	}
	sc.ensure(tree)
	sc.buildRootedOrder(tree)

	root := tree.Relations[tree.Root]
	rootLive := initLiveMask(sc.LiveRows[tree.Root], root)
	if rootLive == 0 {
		st.Empty = true
		clearAllLive(sc, len(tree.Relations))
		st.RowsRemaining = sc.rowsRemaining
		return st, nil
	}
	if rootLive > cfg.INLJBudget {
		return ReduceInto(tree, sc)
	}

	// Probe-budgeted INLJ path: check each live root row down the tree.
	for i := range tree.Relations {
		if i != tree.Root {
			clear(sc.LiveRows[i])
			sc.LiveCount[i] = 0
		} else {
			sc.LiveCount[i] = rootLive
		}
	}
	probes := 0
	exceeded := false
	for oi := 1; oi < len(sc.order) && !exceeded; oi++ {
		child := sc.order[oi]
		parent := sc.parentNode[child]
		ei := sc.parentEdge[child]
		ed := tree.Edges[ei]
		childCol, parentCol := edgeColsFor(ed, child)
		sc.projectEdgeCodes(tree.Relations[parent], parentCol, sc.LiveRows[parent], ei)
		active := &sc.edgeCodes[ei]
		if active.Card == 0 {
			st.Empty = true
			clearAllLive(sc, len(tree.Relations))
			st.RowsRemaining = sc.rowsRemaining
			return st, nil
		}
		cRel := tree.Relations[child]
		cMask := sc.LiveRows[child]
		for li := range cRel.Leaves {
			lf := &cRel.Leaves[li]
			if !leafMayMatch(lf.Presence[childCol], active, sc.edgeMask[ei], sc.edgeMaskValid[ei], sc.edgeMin[ei], sc.edgeMax[ei]) {
				st.LeavesPruned++
				continue
			}
			codes := lf.Codes[childCol]
			st.LeavesScanned++
			for r := lf.RowStart; r < lf.RowEnd; r++ {
				if cRel.BaseMask != nil && cRel.BaseMask[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
					continue
				}
				probes++
				if probes > cfg.INLJBudget {
					exceeded = true
					break
				}
				if active.Contains(codes[r-lf.RowStart]) {
					cMask[r>>6] |= uint64(1) << uint(r&63)
					sc.LiveCount[child]++
				}
			}
			if exceeded {
				break
			}
		}
	}

	if exceeded {
		rs, err := ReduceInto(tree, sc)
		rs.FellBackToYannakakis = true
		rs.INLJProbes = probes
		return rs, err
	}

	// Run one clean reverse pass so root & internal nodes contain zero dangling rows.
	st.UsedINLJ = true
	st.INLJProbes = probes
	for oi := len(sc.order) - 1; oi >= 1; oi-- {
		child := sc.order[oi]
		parent := sc.parentNode[child]
		ei := sc.parentEdge[child]
		ed := tree.Edges[ei]
		childCol, parentCol := edgeColsFor(ed, child)
		if sc.LiveCount[child] == 0 {
			st.Empty = true
			clearAllLive(sc, len(tree.Relations))
			st.RowsRemaining = sc.rowsRemaining
			return st, nil
		}
		sc.projectEdgeCodes(tree.Relations[child], childCol, sc.LiveRows[child], ei)
		if sc.filterRelationByEdge(parent, tree.Relations[parent], parentCol, ei, &st) == 0 {
			st.Empty = true
			clearAllLive(sc, len(tree.Relations))
			st.RowsRemaining = sc.rowsRemaining
			return st, nil
		}
	}
	copy(sc.rowsRemaining, sc.LiveCount)
	st.RowsRemaining = sc.rowsRemaining
	return st, nil
}
