// Package hybrid implements zero-allocation multi-representation hybrid
// retrieval and rank/score fusion composing VibeDB's Dense HNSW (internal/hnsw),
// Sparse WAND (internal/sparsevec), BM25 full-text TIN (internal/tin), and
// ColBERT MaxSim late-interaction reranking (internal/colbert).
//
// All warm fusion (FuseRRFInto, FuseWeightedRRFInto, FuseWeightedInto) and
// end-to-end SearchInto paths execute with 0 B/op, 0 allocs/op via reusable
// caller-owned scratch structures and open-addressed generation-stamped hash tables.
package hybrid

import "math"

// Hit is one ranked document with its similarity/fused score, ordered
// descending by Score (ties broken by ascending DocID).
type Hit struct {
	DocID uint64
	Score float32
}

// ScoreNorm selects per-list score normalization applied by FuseWeightedInto.
type ScoreNorm uint8

const (
	// NormNone sums raw scores directly (ideal for pre-calibrated signals).
	NormNone ScoreNorm = iota
	// NormMinMax linearly scales each list's scores to [0, 1] (single-item or
	// constant-score lists map to 1.0).
	NormMinMax
	// NormZScore standardizes each list to zero mean and unit variance.
	NormZScore
)

// DefaultRRFK is the standard Reciprocal Rank Fusion damping constant (Cormack et al.).
const DefaultRRFK float32 = 60.0

type fuseSlot struct {
	docID uint64
	score float32
	gen   uint32
}

// FuseScratch holds a reusable open-addressed generation-stamped hash table and
// top-K output buffers so warm fusion calls execute with 0 B/op, 0 allocs/op.
// A FuseScratch is not safe for concurrent use.
type FuseScratch struct {
	table []fuseSlot
	mask  uint64
	gen   uint32
	seen  []uint32
	heap  []Hit
	out   []Hit
}

// NewFuseScratch allocates a reusable FuseScratch sized for typical candidate
// pools (up to ~1024 unique candidates without resizing).
func NewFuseScratch() *FuseScratch {
	const initCap = 2048
	return &FuseScratch{
		table: make([]fuseSlot, initCap),
		mask:  initCap - 1,
		seen:  make([]uint32, 0, 512),
		heap:  make([]Hit, 0, 128),
		out:   make([]Hit, 0, 128),
	}
}

func (s *FuseScratch) prepare(maxItems int) {
	// Keep load factor <= 0.5 for fast O(1) linear probing.
	need := 64
	for need < maxItems*2 {
		need <<= 1
	}
	if len(s.table) < need {
		s.table = make([]fuseSlot, need)
		s.mask = uint64(need - 1)
		s.gen = 1
	} else {
		s.gen++
		if s.gen == 0 {
			// Rare uint32 wraparound: clear table once every 4B calls.
			clear(s.table)
			s.gen = 1
		}
	}
	s.seen = s.seen[:0]
	s.heap = s.heap[:0]
	s.out = s.out[:0]
}

func hashDocID(id uint64) uint64 {
	id ^= id >> 33
	id *= 0xff51afd7ed558ccd
	id ^= id >> 33
	id *= 0xc4ceb9fe1a85ec53
	id ^= id >> 33
	return id
}

func (s *FuseScratch) addScore(docID uint64, delta float32) {
	gen := s.gen
	mask := s.mask
	table := s.table
	idx := hashDocID(docID) & mask
	for {
		slot := &table[idx]
		if slot.gen != gen {
			slot.docID = docID
			slot.score = delta
			slot.gen = gen
			s.seen = append(s.seen, uint32(idx))
			return
		}
		if slot.docID == docID {
			slot.score += delta
			return
		}
		idx = (idx + 1) & mask
	}
}

func (s *FuseScratch) finalizeTopK(topK int) []Hit {
	if topK <= 0 || len(s.seen) == 0 {
		s.out = s.out[:0]
		return s.out
	}
	table := s.table
	heap := s.heap[:0]
	for _, idx := range s.seen {
		slot := table[idx]
		item := Hit{DocID: slot.docID, Score: slot.score}
		if len(heap) < topK {
			heap = pushHitHeap(heap, item)
		} else if betterHit(item, heap[0]) {
			replaceHitHeapRoot(heap, item)
		}
	}
	n := len(heap)
	if cap(s.out) < n {
		s.out = make([]Hit, n)
	} else {
		s.out = s.out[:n]
	}
	for i := n - 1; i >= 0; i-- {
		heap, s.out[i] = popHitHeap(heap)
	}
	s.heap = heap[:0]
	return s.out
}

// FuseRRFInto combines ranked candidate lists via Reciprocal Rank Fusion:
//
//	RRF(d) = sum_l 1 / (kRRF + rank_l(d) + 1)
//
// where rank_l(d) is 0-based within list l. If kRRF <= 0, DefaultRRFK (60) is used.
// Returns topK hits ordered descending by fused score (ties by ascending DocID),
// aliasing scratch.out. Runs with 0 B/op, 0 allocs/op on warm scratch.
func FuseRRFInto(lists [][]Hit, kRRF float32, topK int, scratch *FuseScratch) []Hit {
	if topK <= 0 || len(lists) == 0 {
		if scratch != nil {
			scratch.out = scratch.out[:0]
			return scratch.out
		}
		return nil
	}
	if scratch == nil {
		scratch = NewFuseScratch()
	}
	if kRRF <= 0 {
		kRRF = DefaultRRFK
	}
	total := 0
	for _, list := range lists {
		total += len(list)
	}
	if total == 0 {
		scratch.out = scratch.out[:0]
		return scratch.out
	}

	scratch.prepare(total)
	for _, list := range lists {
		for rank, h := range list {
			scratch.addScore(h.DocID, 1.0/(kRRF+float32(rank+1)))
		}
	}
	return scratch.finalizeTopK(topK)
}

// FuseWeightedRRFInto combines ranked lists via weighted Reciprocal Rank Fusion:
//
//	WRRF(d) = sum_l weights[l] / (kRRF + rank_l(d) + 1)
//
// Runs with 0 B/op, 0 allocs/op on warm scratch.
func FuseWeightedRRFInto(lists [][]Hit, weights []float32, kRRF float32, topK int, scratch *FuseScratch) []Hit {
	if topK <= 0 || len(lists) == 0 {
		if scratch != nil {
			scratch.out = scratch.out[:0]
			return scratch.out
		}
		return nil
	}
	if scratch == nil {
		scratch = NewFuseScratch()
	}
	if kRRF <= 0 {
		kRRF = DefaultRRFK
	}
	total := 0
	for i, list := range lists {
		if i < len(weights) && weights[i] == 0 {
			continue
		}
		total += len(list)
	}
	if total == 0 {
		scratch.out = scratch.out[:0]
		return scratch.out
	}

	scratch.prepare(total)
	for i, list := range lists {
		w := float32(1.0)
		if i < len(weights) {
			w = weights[i]
		}
		if w == 0 || len(list) == 0 {
			continue
		}
		for rank, h := range list {
			scratch.addScore(h.DocID, w/(kRRF+float32(rank+1)))
		}
	}
	return scratch.finalizeTopK(topK)
}

// FuseWeightedInto combines scored candidate lists via linear weighted fusion
// with optional per-list score normalization (NormNone, NormMinMax, NormZScore).
// Runs with 0 B/op, 0 allocs/op on warm scratch.
func FuseWeightedInto(lists [][]Hit, weights []float32, norm ScoreNorm, topK int, scratch *FuseScratch) []Hit {
	if topK <= 0 || len(lists) == 0 {
		if scratch != nil {
			scratch.out = scratch.out[:0]
			return scratch.out
		}
		return nil
	}
	if scratch == nil {
		scratch = NewFuseScratch()
	}
	total := 0
	for i, list := range lists {
		if i < len(weights) && weights[i] == 0 {
			continue
		}
		total += len(list)
	}
	if total == 0 {
		scratch.out = scratch.out[:0]
		return scratch.out
	}

	scratch.prepare(total)
	for i, list := range lists {
		w := float32(1.0)
		if i < len(weights) {
			w = weights[i]
		}
		if w == 0 || len(list) == 0 {
			continue
		}
		switch norm {
		case NormMinMax:
			minV, maxV := list[0].Score, list[0].Score
			for _, h := range list[1:] {
				if h.Score < minV {
					minV = h.Score
				}
				if h.Score > maxV {
					maxV = h.Score
				}
			}
			span := maxV - minV
			if span <= 0 {
				for _, h := range list {
					scratch.addScore(h.DocID, w)
				}
			} else {
				invSpan := w / span
				for _, h := range list {
					scratch.addScore(h.DocID, (h.Score-minV)*invSpan)
				}
			}
		case NormZScore:
			var sum, sumSq float64
			for _, h := range list {
				v := float64(h.Score)
				sum += v
				sumSq += v * v
			}
			invN := 1.0 / float64(len(list))
			mean := sum * invN
			variance := sumSq*invN - mean*mean
			if variance <= 1e-24 {
				for _, h := range list {
					scratch.addScore(h.DocID, 0)
				}
			} else {
				invStd := float64(w) / math.Sqrt(variance)
				for _, h := range list {
					scratch.addScore(h.DocID, float32((float64(h.Score)-mean)*invStd))
				}
			}
		default:
			for _, h := range list {
				scratch.addScore(h.DocID, w*h.Score)
			}
		}
	}
	return scratch.finalizeTopK(topK)
}

func betterHit(a, b Hit) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.DocID < b.DocID
}

func worseHit(a, b Hit) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.DocID > b.DocID
}

func pushHitHeap(h []Hit, item Hit) []Hit {
	h = append(h, item)
	i := len(h) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if !worseHit(h[i], h[p]) {
			break
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
	return h
}

func replaceHitHeapRoot(h []Hit, item Hit) {
	h[0] = item
	n := len(h)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		smallest := l
		if r := l + 1; r < n && worseHit(h[r], h[l]) {
			smallest = r
		}
		if !worseHit(h[smallest], h[i]) {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

func popHitHeap(h []Hit) ([]Hit, Hit) {
	top := h[0]
	last := len(h) - 1
	if last == 0 {
		return h[:0], top
	}
	h[0] = h[last]
	h = h[:last]
	n := len(h)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		smallest := l
		if r := l + 1; r < n && worseHit(h[r], h[l]) {
			smallest = r
		}
		if !worseHit(h[smallest], h[i]) {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
	return h, top
}
