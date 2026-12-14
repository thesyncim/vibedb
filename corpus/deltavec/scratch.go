package deltavec

import (
	"crypto/rand"
	"encoding/binary"
	"math"
	"math/bits"
)

// processDedupSeed is initialized once per process from crypto/rand so the
// open-addressed merge deduplication table cannot be attacked with predictable
// collision chains.
var processDedupSeed = initProcessDedupSeed()

func initProcessDedupSeed() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		if s := binary.LittleEndian.Uint64(b[:]); s != 0 {
			return s
		}
	}
	return 0x9e3779b97f4a7c15
}

func fmix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

type dedupSlot struct {
	gen        uint32
	isBaseOnly bool
	key        uint64
	entryIdx   int32
}

type mergeEntry struct {
	hit      MergedHit
	deltaSeq uint64
	hasLoc   bool
}

// SearchScratch holds caller-owned reusable working buffers so warm SearchInto
// and MergeBaseAndDeltaTopKInto calls execute with 0 B/op, 0 allocs/op and
// MemStats.Mallocs == 0.
//
// A SearchScratch is not safe for concurrent use; retain one per worker or pool
// via sync.Pool. SearchInto and MergeBaseAndDeltaTopKInto clear borrowed query
// slice references before returning so a pooled scratch never pins caller
// memory.
type SearchScratch struct {
	pq       preparedQuery
	qNorm    []float32
	vecBuf   []float32
	heap     []DeltaHit
	out      []DeltaHit
	liveVecs uint64

	// Reusable zero-alloc merge state.
	mergeGen   uint32
	dedupTable []dedupSlot
	mergeBuf   []mergeEntry
	mergedOut  []MergedHit
}

// NewSearchScratch allocates a reusable SearchScratch pre-sized for vectors of
// dimension dim and result lists up to topK. Passing 0 for dim or topK creates
// a valid scratch that grows lazily on first use.
func NewSearchScratch(dim, topK int) *SearchScratch {
	if dim < 0 {
		dim = 0
	}
	if topK < 0 {
		topK = 0
	}
	sc := &SearchScratch{}
	if dim > 0 {
		sc.qNorm = make([]float32, dim)
		sc.vecBuf = make([]float32, dim)
	}
	if topK > 0 {
		sc.heap = make([]DeltaHit, 0, topK)
		sc.out = make([]DeltaHit, 0, topK)
		sc.mergedOut = make([]MergedHit, 0, topK)
		mergeCap := topK * 2
		if mergeCap < 16 {
			mergeCap = 16
		}
		sc.mergeBuf = make([]mergeEntry, 0, mergeCap)
		if tblCap, ok := nextPow2Int(mergeCap * 2); ok {
			sc.dedupTable = make([]dedupSlot, tblCap)
		}
	}
	return sc
}

func (sc *SearchScratch) resetTransient() {
	sc.pq = preparedQuery{}
	sc.liveVecs = 0
}

func (sc *SearchScratch) ensureQNorm(dim int) []float32 {
	if cap(sc.qNorm) < dim {
		sc.qNorm = make([]float32, dim)
	} else {
		sc.qNorm = sc.qNorm[:dim]
	}
	return sc.qNorm
}

func (sc *SearchScratch) ensureVecBuf(dim int) []float32 {
	if cap(sc.vecBuf) < dim {
		sc.vecBuf = make([]float32, dim)
	} else {
		sc.vecBuf = sc.vecBuf[:dim]
	}
	return sc.vecBuf
}

func (sc *SearchScratch) ensureTopK(topK int) {
	if cap(sc.heap) < topK {
		sc.heap = make([]DeltaHit, 0, topK)
	} else {
		sc.heap = sc.heap[:0]
	}
	if cap(sc.out) < topK {
		sc.out = make([]DeltaHit, 0, topK)
	} else {
		sc.out = sc.out[:0]
	}
}

func (sc *SearchScratch) ensureMergeTable(totalRaw int) bool {
	need := totalRaw * 2
	if need < 16 {
		need = 16
	}
	if totalRaw > math.MaxInt/4 {
		return false
	}
	tblCap, ok := nextPow2Int(need)
	if !ok {
		return false
	}
	if len(sc.dedupTable) < tblCap {
		sc.dedupTable = make([]dedupSlot, tblCap)
		sc.mergeGen = 1
		return true
	}
	sc.mergeGen++
	if sc.mergeGen == 0 {
		clear(sc.dedupTable)
		sc.mergeGen = 1
	}
	return true
}

func nextPow2Int(n int) (int, bool) {
	if n <= 1 {
		return 1, true
	}
	if uint64(n) > uint64(math.MaxInt) {
		return 0, false
	}
	shift := bits.Len64(uint64(n - 1))
	if shift >= bits.UintSize-1 {
		return 0, false
	}
	return 1 << shift, true
}

// --- Zero-alloc worst-at-root top-K binary heap for DeltaHit -----------------

// deltaHitBetter reports whether a ranks strictly ahead of b under the metric's
// polarity with deterministic ascending (ExternalID, GlobalOrdinal) tie-breaking.
func deltaHitBetter(a, b DeltaHit, higherIsBetter bool) bool {
	if a.Score != b.Score {
		if higherIsBetter {
			return a.Score > b.Score
		}
		return a.Score < b.Score
	}
	if a.ExternalID != b.ExternalID {
		return a.ExternalID < b.ExternalID
	}
	return a.GlobalOrdinal < b.GlobalOrdinal
}

// deltaHitWorse reports whether a is strictly worse than b (so a belongs closer
// to the root of the bounded worst-at-root top-K heap).
func deltaHitWorse(a, b DeltaHit, higherIsBetter bool) bool {
	return deltaHitBetter(b, a, higherIsBetter)
}

func heapPushDelta(h []DeltaHit, item DeltaHit, higherIsBetter bool) []DeltaHit {
	h = append(h, item)
	i := len(h) - 1
	for i > 0 {
		parent := (i - 1) >> 1
		if !deltaHitWorse(h[i], h[parent], higherIsBetter) {
			break
		}
		h[i], h[parent] = h[parent], h[i]
		i = parent
	}
	return h
}

func heapReplaceTopDelta(h []DeltaHit, item DeltaHit, higherIsBetter bool) {
	h[0] = item
	n := len(h)
	i := 0
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && deltaHitWorse(h[right], h[left], higherIsBetter) {
			worst = right
		}
		if !deltaHitWorse(h[worst], h[i], higherIsBetter) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func heapPopDelta(h []DeltaHit, higherIsBetter bool) (DeltaHit, []DeltaHit) {
	top := h[0]
	last := len(h) - 1
	h[0] = h[last]
	h = h[:last]
	n := last
	i := 0
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && deltaHitWorse(h[right], h[left], higherIsBetter) {
			worst = right
		}
		if !deltaHitWorse(h[worst], h[i], higherIsBetter) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
	return top, h
}

// --- Zero-alloc deterministic sort for mergeEntry ----------------------------

func mergedHitBetter(a, b MergedHit, higherIsBetter bool) bool {
	if a.Score != b.Score {
		if higherIsBetter {
			return a.Score > b.Score
		}
		return a.Score < b.Score
	}
	if a.ExternalID != b.ExternalID {
		return a.ExternalID < b.ExternalID
	}
	if a.Ordinal != b.Ordinal {
		return a.Ordinal < b.Ordinal
	}
	return a.FromDelta && !b.FromDelta
}

// sortMergeEntries sorts items in deterministic best-to-worst order with 0
// allocs/op (insertion sort for small slices, in-place heapsort otherwise).
func sortMergeEntries(items []mergeEntry, higherIsBetter bool) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 24 {
		for i := 1; i < n; i++ {
			cur := items[i]
			j := i - 1
			for j >= 0 && mergedHitBetter(cur.hit, items[j].hit, higherIsBetter) {
				items[j+1] = items[j]
				j--
			}
			items[j+1] = cur
		}
		return
	}
	// Build worst-at-root heap in place, then place worst at end repeatedly
	// so the resulting slice is ordered best-to-worst.
	for i := n/2 - 1; i >= 0; i-- {
		siftDownMergeWorst(items, i, n, higherIsBetter)
	}
	for end := n - 1; end > 0; end-- {
		items[0], items[end] = items[end], items[0]
		siftDownMergeWorst(items, 0, end, higherIsBetter)
	}
}

func siftDownMergeWorst(items []mergeEntry, root, n int, higherIsBetter bool) {
	i := root
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && mergedHitBetter(items[left].hit, items[right].hit, higherIsBetter) {
			worst = right
		}
		if !mergedHitBetter(items[i].hit, items[worst].hit, higherIsBetter) {
			break
		}
		items[i], items[worst] = items[worst], items[i]
		i = worst
	}
}
