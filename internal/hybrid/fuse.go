// Package hybrid implements zero-allocation multi-representation hybrid
// retrieval and rank/score fusion composing VibeDB's Dense HNSW (internal/hnsw),
// Sparse WAND (internal/sparsevec), BM25 full-text TIN (internal/tin), and
// ColBERT MaxSim late-interaction reranking (internal/colbert).
//
// All warm fusion (FuseRRFInto, FuseWeightedRRFInto, FuseWeightedInto) and
// end-to-end SearchInto paths execute with 0 B/op, 0 allocs/op via reusable
// caller-owned scratch structures and open-addressed generation-stamped hash tables.
package hybrid

import (
	"math"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

// Hit is one ranked document with its similarity/fused score, ordered
// descending by Score (ties broken by ascending DocID).
type Hit = idxutil.Hit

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

var defaultRRFRecip [256]float32

func init() {
	for r := range defaultRRFRecip {
		defaultRRFRecip[r] = 1.0 / (DefaultRRFK + float32(r+1))
	}
}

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
// pools (growing automatically on demand for larger batches).
func NewFuseScratch() *FuseScratch {
	const initCap = 256
	return &FuseScratch{
		table: make([]fuseSlot, initCap),
		mask:  initCap - 1,
		seen:  make([]uint32, 0, 128),
		heap:  make([]Hit, 0, 64),
		out:   make([]Hit, 0, 64),
	}
}

func (s *FuseScratch) prepare(maxItems int) {
	// Keep load factor <= 0.5 for fast O(1) linear probing while confining
	// small queries to the smallest power-of-two L1-resident prefix.
	need := 64
	for need < maxItems*2 {
		need <<= 1
	}
	if len(s.table) < need {
		s.table = make([]fuseSlot, need)
		s.mask = uint64(need - 1)
		s.gen = 1
	} else {
		s.mask = uint64(need - 1)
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
			heap = idxutil.FloatOrder.Push(heap, item)
		} else if idxutil.FloatOrder.Better(item, heap[0]) {
			idxutil.FloatOrder.ReplaceRoot(heap, item)
		}
	}
	s.out = idxutil.FloatOrder.DrainInto(s.out, heap)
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
	gen := scratch.gen
	mask := scratch.mask
	table := scratch.table[:mask+1]
	seen := scratch.seen
	useDefault := kRRF == DefaultRRFK
	for _, list := range lists {
		for rank, h := range list {
			var delta float32
			if useDefault && rank < len(defaultRRFRecip) {
				delta = defaultRRFRecip[rank]
			} else {
				delta = 1.0 / (kRRF + float32(rank+1))
			}
			idx := idxutil.Mix64(h.DocID) & mask
			for {
				slot := &table[idx]
				if slot.gen != gen {
					slot.docID = h.DocID
					slot.score = delta
					slot.gen = gen
					seen = append(seen, uint32(idx))
					break
				}
				if slot.docID == h.DocID {
					slot.score += delta
					break
				}
				idx = (idx + 1) & mask
			}
		}
	}
	scratch.seen = seen
	return scratch.finalizeTopK(topK)
}

func totalWeightedHits(lists [][]Hit, weights []float32) int {
	total := 0
	for i, list := range lists {
		if i < len(weights) && weights[i] == 0 {
			continue
		}
		total += len(list)
	}
	return total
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
	total := totalWeightedHits(lists, weights)
	if total == 0 {
		scratch.out = scratch.out[:0]
		return scratch.out
	}

	scratch.prepare(total)
	gen := scratch.gen
	mask := scratch.mask
	table := scratch.table[:mask+1]
	seen := scratch.seen
	useDefault := kRRF == DefaultRRFK
	for i, list := range lists {
		w := float32(1.0)
		if i < len(weights) {
			w = weights[i]
		}
		if w == 0 || len(list) == 0 {
			continue
		}
		for rank, h := range list {
			var delta float32
			if useDefault && rank < len(defaultRRFRecip) {
				delta = w * defaultRRFRecip[rank]
			} else {
				delta = w / (kRRF + float32(rank+1))
			}
			idx := idxutil.Mix64(h.DocID) & mask
			for {
				slot := &table[idx]
				if slot.gen != gen {
					slot.docID = h.DocID
					slot.score = delta
					slot.gen = gen
					seen = append(seen, uint32(idx))
					break
				}
				if slot.docID == h.DocID {
					slot.score += delta
					break
				}
				idx = (idx + 1) & mask
			}
		}
	}
	scratch.seen = seen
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
	total := totalWeightedHits(lists, weights)
	if total == 0 {
		scratch.out = scratch.out[:0]
		return scratch.out
	}

	scratch.prepare(total)
	gen := scratch.gen
	mask := scratch.mask
	table := scratch.table[:mask+1]
	seen := scratch.seen
	add := func(docID uint64, delta float32) {
		idx := idxutil.Mix64(docID) & mask
		for {
			slot := &table[idx]
			if slot.gen != gen {
				slot.docID = docID
				slot.score = delta
				slot.gen = gen
				seen = append(seen, uint32(idx))
				return
			}
			if slot.docID == docID {
				slot.score += delta
				return
			}
			idx = (idx + 1) & mask
		}
	}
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
			span := float64(maxV) - float64(minV)
			if span <= 0 {
				for _, h := range list {
					add(h.DocID, w)
				}
			} else {
				invSpan := float64(w) / span
				minF64 := float64(minV)
				for _, h := range list {
					add(h.DocID, float32((float64(h.Score)-minF64)*invSpan))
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
					add(h.DocID, 0)
				}
			} else {
				invStd := float64(w) / math.Sqrt(variance)
				for _, h := range list {
					add(h.DocID, float32((float64(h.Score)-mean)*invStd))
				}
			}
		default:
			for _, h := range list {
				add(h.DocID, w*h.Score)
			}
		}
	}
	scratch.seen = seen
	return scratch.finalizeTopK(topK)
}
