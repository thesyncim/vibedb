package deltavec

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/corpus/delta"
)

// Search executes an exact flat vector scan over all live (non-shadowed,
// non-tombstoned) vectors in stack under DeltaStack.WithFaultGuard protection
// and returns an owned slice of up to q.TopK deterministically ranked hits.
//
// For zero-allocation hot-path execution, retain a per-worker SearchScratch
// and call SearchInto instead.
func Search(stack *delta.DeltaStack, q *Query) ([]DeltaHit, error) {
	dim := 0
	topK := 0
	if q != nil {
		dim = len(q.Vector)
		topK = q.TopK
	}
	sc := NewSearchScratch(dim, topK)
	hits, err := SearchInto(stack, q, sc)
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}
	out := make([]DeltaHit, len(hits))
	copy(out, hits)
	return out, nil
}

// SearchInto executes an exact flat vector scan over all live (non-shadowed,
// non-tombstoned) vectors in stack using caller-owned reusable scratch memory.
//
// Behavior and guarantees:
//   - Fails closed with delta.ErrClosed when stack is nil or closed.
//   - Fails closed with ErrInvalidQuery (wrapping ErrInvalidTopK /
//     ErrDimMismatch when applicable) for nil queries, TopK < 1, invalid
//     Metric, negative MaxLiveVectors, empty or non-finite query vectors, or
//     zero-norm query vectors under MetricCosine / MetricCosineSimilarity.
//   - Enforces the live vector cap (q.MaxLiveVectors, or DefaultMaxLiveVectors
//     = 50,000 when 0), failing closed with ErrDeltaVecTooLarge to trigger
//     compaction if exceeded.
//   - Evaluates shadowing and optional FilterSet / Filter predicates BEFORE
//     decoding vectors or computing distances.
//   - Wraps all mmap-backed DeltaStack reads in DeltaStack.WithFaultGuard so
//     OS memory faults (SIGBUS on truncated segment files) return
//     delta.ErrFault cleanly with zero pin leaks.
//   - The returned slice aliases scratch.out. On warm calls over stacks up to
//     4 segments with non-escaping filters, SearchInto runs with 0 B/op,
//     0 allocs/op and MemStats.Mallocs == 0.
func SearchInto(stack *delta.DeltaStack, q *Query, scratch *SearchScratch) ([]DeltaHit, error) {
	if stack == nil || stack.Closed() {
		return nil, delta.ErrClosed
	}
	if q == nil {
		return nil, fmt.Errorf("%w: nil query", ErrInvalidQuery)
	}
	if q.TopK < 1 {
		return nil, fmt.Errorf("%w: %w: got %d", ErrInvalidQuery, ErrInvalidTopK, q.TopK)
	}
	if !q.Metric.Valid() {
		return nil, fmt.Errorf("%w: unsupported metric %d", ErrInvalidQuery, q.Metric)
	}
	if q.MaxLiveVectors < 0 {
		return nil, fmt.Errorf("%w: MaxLiveVectors %d must be >= 0", ErrInvalidQuery, q.MaxLiveVectors)
	}
	if len(q.Vector) == 0 {
		return nil, fmt.Errorf("%w: empty query vector", ErrInvalidQuery)
	}

	// Validate query coordinates for finiteness and compute float64 norm/sum
	// once per query. Because float32 max squared (1.15e77) and min subnormal
	// squared (1.96e-90) fit comfortably in float64, normSq64 cannot overflow
	// or underflow for any finite float32 query up to 65,536 dimensions.
	var normSq64 float64
	var sumQ64 float64
	for i, v := range q.Vector {
		if !isFiniteF32(v) {
			return nil, fmt.Errorf("%w: non-finite coordinate at index %d", ErrInvalidQuery, i)
		}
		fv := float64(v)
		normSq64 += fv * fv
		sumQ64 += fv
	}
	if q.Metric.isCosine() && normSq64 <= 0 {
		return nil, fmt.Errorf("%w: zero-norm query vector for %s metric", ErrInvalidQuery, q.Metric)
	}

	maxLive := uint64(DefaultMaxLiveVectors)
	if q.MaxLiveVectors > 0 {
		maxLive = uint64(q.MaxLiveVectors)
	}

	// Inspect stack vector schema from cached in-memory segment headers before
	// touching any mmap bytes.
	nSegs := stack.Len()
	var (
		hasSchema       bool
		vecDim          int
		quantKind       delta.QuantKind
		totalRawVectors uint64
	)
	for i := 0; i < nSegs; i++ {
		sv, ok := stack.Segment(i)
		if !ok {
			return nil, delta.ErrClosed
		}
		info := sv.VectorBlockInfo()
		if info.QuantKind == delta.QuantNone {
			continue
		}
		if info.QuantKind != delta.QuantFloat32 && info.QuantKind != delta.QuantSQ8 {
			return nil, fmt.Errorf("%w: unsupported delta quant kind %s", delta.ErrCorruptDelta, info.QuantKind)
		}
		if !hasSchema {
			hasSchema = true
			vecDim = int(info.VectorDim)
			quantKind = info.QuantKind
		} else if int(info.VectorDim) != vecDim || info.QuantKind != quantKind {
			return nil, fmt.Errorf("%w: inconsistent vector schema across delta stack", delta.ErrInvalidStack)
		}
		totalRawVectors += uint64(info.VectorCount)
	}

	if hasSchema && len(q.Vector) != vecDim {
		return nil, fmt.Errorf("%w: %w: got %d, want %d", ErrInvalidQuery, ErrDimMismatch, len(q.Vector), vecDim)
	}

	if scratch == nil {
		scratch = NewSearchScratch(len(q.Vector), q.TopK)
	}
	scratch.ensureTopK(q.TopK)
	defer scratch.resetTransient()

	if totalRawVectors == 0 {
		return scratch.out, nil
	}

	// Fast empty FilterSet short-circuit while preserving live-vector cap enforcement.
	if q.FilterSet != nil && q.FilterSet.Popcount() == 0 {
		if totalRawVectors > maxLive {
			if err := checkLiveVectorCapGuarded(stack, maxLive, scratch); err != nil {
				return nil, err
			}
		}
		return scratch.out, nil
	}

	// Prepare query representation in scratch buffers (0 allocs on warm scratch).
	scratch.pq = preparedQuery{
		raw:    q.Vector,
		sumQ:   sumQ64,
		metric: q.Metric,
	}
	if q.Metric.isCosine() {
		qNorm := scratch.ensureQNorm(vecDim)
		invNorm := 1.0 / math.Sqrt(normSq64)
		var sumQNorm64 float64
		var qNormNormSq64 float64
		for i, v := range q.Vector {
			nv := float32(float64(v) * invNorm)
			qNorm[i] = nv
			fnv := float64(nv)
			sumQNorm64 += fnv
			qNormNormSq64 += fnv * fnv
		}
		scratch.pq.qNorm = qNorm
		scratch.pq.sumQNorm = sumQNorm64
		scratch.pq.qNormNormSq = qNormNormSq64
	}
	if quantKind == delta.QuantFloat32 {
		scratch.ensureVecBuf(vecDim)
	}

	// Execute all mmap-backed DeltaStack reads under DeltaStack.WithFaultGuard.
	if err := stack.WithFaultGuard(func() error {
		return scanStackGuarded(stack, q, quantKind, maxLive, scratch)
	}); err != nil {
		scratch.out = scratch.out[:0]
		return nil, err
	}

	// Extract sorted best-to-worst results from the worst-at-root top-K heap.
	n := len(scratch.heap)
	if n == 0 {
		return scratch.out, nil
	}
	higherIsBetter := q.Metric.HigherIsBetter()
	out := scratch.out[:n]
	heap := scratch.heap
	for i := n - 1; i >= 0; i-- {
		var hit DeltaHit
		hit, heap = heapPopDelta(heap, higherIsBetter)
		out[i] = hit
	}
	scratch.heap = heap
	scratch.out = out
	return scratch.out, nil
}

// LiveVectorCount returns the exact number of live (non-shadowed,
// non-tombstoned) documents across stack that have an attached vector in
// Section 4. Executes under DeltaStack.WithFaultGuard with 0 allocs/op for
// stacks up to 4 segments.
func LiveVectorCount(stack *delta.DeltaStack) (uint64, error) {
	if stack == nil || stack.Closed() {
		return 0, delta.ErrClosed
	}
	var count uint64
	if err := stack.WithFaultGuard(func() error {
		c, err := countLiveVectorsGuarded(stack, math.MaxUint64)
		if err != nil {
			return err
		}
		count = c
		return nil
	}); err != nil {
		return 0, err
	}
	return count, nil
}

func checkLiveVectorCapGuarded(stack *delta.DeltaStack, maxLive uint64, scratch *SearchScratch) error {
	return stack.WithFaultGuard(func() error {
		c, err := countLiveVectorsGuarded(stack, maxLive)
		if err != nil {
			return err
		}
		scratch.liveVecs = c
		return nil
	})
}

func countLiveVectorsGuarded(stack *delta.DeltaStack, maxLive uint64) (uint64, error) {
	var live uint64
	nSegs := stack.Len()
	for segIdx := 0; segIdx < nSegs; segIdx++ {
		sv, ok := stack.Segment(segIdx)
		if !ok {
			return 0, delta.ErrClosed
		}
		vecCount := sv.VectorCount()
		if vecCount == 0 {
			continue
		}
		docCount := sv.DocCount()
		if uint64(vecCount)*2 >= uint64(docCount) {
			for localOrd := uint32(0); localOrd < docCount; localOrd++ {
				if stack.IsDeltaDocShadowed(segIdx, localOrd) {
					continue
				}
				doc, ok := sv.Doc(localOrd)
				if !ok {
					return 0, delta.ErrClosed
				}
				if doc.VectorIndex < 0 {
					continue
				}
				live++
				if live > maxLive {
					return 0, fmt.Errorf("%w: live vectors > cap %d", ErrDeltaVecTooLarge, maxLive)
				}
			}
		} else {
			for vecIdx := uint32(0); vecIdx < vecCount; vecIdx++ {
				localOrd, ok := sv.VectorOwnerLocalOrd(vecIdx)
				if !ok {
					return 0, delta.ErrClosed
				}
				if stack.IsDeltaDocShadowed(segIdx, localOrd) {
					continue
				}
				live++
				if live > maxLive {
					return 0, fmt.Errorf("%w: live vectors > cap %d", ErrDeltaVecTooLarge, maxLive)
				}
			}
		}
	}
	return live, nil
}

func scanStackGuarded(
	stack *delta.DeltaStack,
	q *Query,
	quantKind delta.QuantKind,
	maxLive uint64,
	scratch *SearchScratch,
) error {
	pq := &scratch.pq
	topK := q.TopK
	higherIsBetter := q.Metric.HigherIsBetter()
	filterSet := q.FilterSet
	filterFn := q.Filter
	heap := scratch.heap[:0]
	vecBuf := scratch.vecBuf
	var liveVecs uint64

	nSegs := stack.Len()
	for segIdx := 0; segIdx < nSegs; segIdx++ {
		sv, ok := stack.Segment(segIdx)
		if !ok {
			return delta.ErrClosed
		}
		vecCount := sv.VectorCount()
		if vecCount == 0 {
			continue
		}
		docCount := sv.DocCount()
		deltaSeq := sv.DeltaSeq()

		// Choose dense localOrd scan when most docs carry vectors (saves one
		// VectorOwnerLocalOrd pin/unpin per vector) and sparse vecIdx scan
		// when vectors are sparsely attached across many text-only docs.
		if uint64(vecCount)*2 >= uint64(docCount) {
			for localOrd := uint32(0); localOrd < docCount; localOrd++ {
				if stack.IsDeltaDocShadowed(segIdx, localOrd) {
					continue
				}
				doc, ok := sv.Doc(localOrd)
				if !ok {
					return delta.ErrClosed
				}
				if doc.VectorIndex < 0 {
					continue
				}
				liveVecs++
				if liveVecs > maxLive {
					scratch.liveVecs = liveVecs
					return fmt.Errorf("%w: live vectors > cap %d", ErrDeltaVecTooLarge, maxLive)
				}
				if filterSet != nil && !filterSet.Has(doc.GlobalOrdinal) {
					continue
				}
				if filterFn != nil && !filterFn(doc.GlobalOrdinal, doc.ExternalID) {
					continue
				}

				var score float32
				vecIdx := uint32(doc.VectorIndex)
				if quantKind == delta.QuantSQ8 {
					codes, minVal, scale, ok := sv.VectorSQ8(vecIdx)
					if !ok {
						return delta.ErrClosed
					}
					score = scoreSQ8(pq, codes, minVal, scale)
				} else {
					vec, ok := sv.VectorFloat32Into(vecIdx, vecBuf)
					if !ok {
						return delta.ErrClosed
					}
					score = scoreFloat32(pq, vec)
				}

				cand := DeltaHit{
					GlobalOrdinal: doc.GlobalOrdinal,
					ExternalID:    doc.ExternalID,
					Score:         score,
					DeltaIndex:    segIdx,
					LocalOrdinal:  localOrd,
					DeltaSeq:      deltaSeq,
					HasLocation:   true,
				}
				if len(heap) < topK {
					heap = heapPushDelta(heap, cand, higherIsBetter)
				} else if deltaHitBetter(cand, heap[0], higherIsBetter) {
					heapReplaceTopDelta(heap, cand, higherIsBetter)
				}
			}
		} else {
			for vecIdx := uint32(0); vecIdx < vecCount; vecIdx++ {
				localOrd, ok := sv.VectorOwnerLocalOrd(vecIdx)
				if !ok {
					return delta.ErrClosed
				}
				if stack.IsDeltaDocShadowed(segIdx, localOrd) {
					continue
				}
				liveVecs++
				if liveVecs > maxLive {
					scratch.liveVecs = liveVecs
					return fmt.Errorf("%w: live vectors > cap %d", ErrDeltaVecTooLarge, maxLive)
				}
				doc, ok := sv.Doc(localOrd)
				if !ok {
					return delta.ErrClosed
				}
				if filterSet != nil && !filterSet.Has(doc.GlobalOrdinal) {
					continue
				}
				if filterFn != nil && !filterFn(doc.GlobalOrdinal, doc.ExternalID) {
					continue
				}

				var score float32
				if quantKind == delta.QuantSQ8 {
					codes, minVal, scale, ok := sv.VectorSQ8(vecIdx)
					if !ok {
						return delta.ErrClosed
					}
					score = scoreSQ8(pq, codes, minVal, scale)
				} else {
					vec, ok := sv.VectorFloat32Into(vecIdx, vecBuf)
					if !ok {
						return delta.ErrClosed
					}
					score = scoreFloat32(pq, vec)
				}

				cand := DeltaHit{
					GlobalOrdinal: doc.GlobalOrdinal,
					ExternalID:    doc.ExternalID,
					Score:         score,
					DeltaIndex:    segIdx,
					LocalOrdinal:  localOrd,
					DeltaSeq:      deltaSeq,
					HasLocation:   true,
				}
				if len(heap) < topK {
					heap = heapPushDelta(heap, cand, higherIsBetter)
				} else if deltaHitBetter(cand, heap[0], higherIsBetter) {
					heapReplaceTopDelta(heap, cand, higherIsBetter)
				}
			}
		}
	}

	scratch.liveVecs = liveVecs
	scratch.heap = heap
	return nil
}
