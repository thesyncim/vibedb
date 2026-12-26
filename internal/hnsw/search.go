package hnsw

import (
	"math"

	"github.com/thesyncim/vibedb/internal/filterset"
)

// acquireScratch retrieves a reusable SearchScratch via a 1-slot lock-free
// atomic cache (immune to GC clearing) with sync.Pool overflow for concurrent readers.
func (idx *Index) acquireScratch(numNodes int) *SearchScratch {
	if s := idx.fastScratch.Swap(nil); s != nil {
		return s
	}
	if v := idx.scratchPool.Get(); v != nil {
		return v.(*SearchScratch)
	}
	return newSearchScratch(idx.dim, idx.cfg.Quantization, numNodes)
}

func (idx *Index) releaseScratch(s *SearchScratch) {
	if !idx.fastScratch.CompareAndSwap(nil, s) {
		idx.scratchPool.Put(s)
	}
}

// Search finds up to k approximate nearest neighbors to query.
// If ef <= 0, Index.Config().EfSearch is used.
func (idx *Index) Search(query []float32, k, ef int) ([]SearchResult, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	dst := make([]SearchResult, 0, k)
	return idx.SearchInto(query, k, ef, dst)
}

// SearchInto finds up to k approximate nearest neighbors to query, appending
// results into dst[:0] and returning the populated slice.
// When cap(dst) >= k on a warm index, SearchInto executes with 0 B/op, 0 allocs/op.
func (idx *Index) SearchInto(query []float32, k, ef int, dst []SearchResult) ([]SearchResult, error) {
	return idx.SearchFilteredInto(query, k, ef, nil, dst)
}

// SearchFiltered finds up to k approximate nearest neighbors to query whose
// docID satisfies filter(docID) == true.
func (idx *Index) SearchFiltered(query []float32, k, ef int, filter func(docID uint64) bool) ([]SearchResult, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	dst := make([]SearchResult, 0, k)
	return idx.SearchFilteredInto(query, k, ef, filter, dst)
}

// SearchFilteredInto finds up to k approximate nearest neighbors matching filter
// (or all live vectors if filter == nil), appending results into dst[:0].
// When cap(dst) >= k on a warm index and filter does not escape, SearchFilteredInto
// executes with 0 B/op, 0 allocs/op.
func (idx *Index) SearchFilteredInto(query []float32, k, ef int, filter func(docID uint64) bool, dst []SearchResult) ([]SearchResult, error) {
	return idx.searchFilteredCore(query, k, ef, nil, filter, nil, false, dst)
}

// SearchFilteredWithScratch finds up to k approximate nearest neighbors matching
// filter using caller-owned scratch memory (or pooled scratch when scratch == nil).
// Using a caller-owned SearchScratch eliminates cross-goroutine pool contention
// and runs with 0 B/op, 0 allocs/op once warmed.
func (idx *Index) SearchFilteredWithScratch(query []float32, k, ef int, filter func(docID uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error) {
	return idx.searchFilteredCore(query, k, ef, nil, filter, scratch, false, dst)
}

// SearchCoarseFilteredWithScratch runs quantized HNSW graph traversal without
// local exact float32 reranking, intended for Phase 1 of 2-phase distributed
// scatter-gather reranking where exact float32 scoring runs only on global winners.
// For QuantNone indexes, behaves identically to SearchFilteredWithScratch.
func (idx *Index) SearchCoarseFilteredWithScratch(query []float32, k, ef int, filter func(docID uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error) {
	return idx.searchFilteredCore(query, k, ef, nil, filter, scratch, true, dst)
}

// ScoreExactBatchWithScratch computes exact distances (using float32 when
// Config.KeepFloat32 is true, or asymmetric quantized scoring otherwise) for a
// batch of docIDs under a single RLock acquisition with 0 B/op, 0 allocs/op.
// outDists and outFound must each have length >= len(docIDs).
func (idx *Index) ScoreExactBatchWithScratch(query []float32, docIDs []uint64, scratch *SearchScratch, outDists []float32, outFound []bool) error {
	if err := validateVector(query, idx.dim); err != nil {
		return err
	}
	if len(outDists) < len(docIDs) || len(outFound) < len(docIDs) {
		return ErrInvalidConfig
	}
	if len(docIDs) == 0 {
		return nil
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	qf := query
	if idx.cfg.Metric == MetricCosine {
		s := scratch
		if s == nil {
			s = idx.acquireScratch(0)
			defer idx.releaseScratch(s)
		} else {
			s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
		}
		normalizeL2Into(query, s.queryF32[:idx.dim])
		qf = s.queryF32[:idx.dim]
	}

	var sumQ float32
	if !idx.store.keepF32 && idx.cfg.Metric != MetricL2 {
		var s64 float64
		for _, v := range qf {
			s64 += float64(v)
		}
		sumQ = float32(s64)
	}

	for i, docID := range docIDs {
		nodeID, ok := idx.idToNode.get(docID)
		if !ok {
			outFound[i] = false
			outDists[i] = 0
			continue
		}
		outFound[i] = true
		var raw float32
		if idx.store.keepF32 {
			raw = idx.store.distQueryF32(qf, nodeID)
		} else if idx.cfg.Quantization == QuantSQ4 {
			raw = idx.store.distQuerySQ4Asymmetric(qf, sumQ, nodeID)
		} else {
			raw = idx.store.distQuerySQ8Asymmetric(qf, sumQ, nodeID)
		}
		outDists[i] = idx.store.finalizeDistance(raw)
	}
	return nil
}

func (idx *Index) searchFilteredCore(query []float32, k, ef int, fs *filterset.FilterSet, filter func(docID uint64) bool, scratch *SearchScratch, coarse bool, dst []SearchResult) ([]SearchResult, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	if err := validateVector(query, idx.dim); err != nil {
		return nil, err
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	dst = dst[:0]
	live := idx.store.count - idx.deletedCount
	if live <= 0 || idx.entryPoint < 0 || (fs != nil && fs.Popcount() == 0) {
		return dst, nil
	}

	s := scratch
	if s == nil {
		s = idx.acquireScratch(idx.store.count)
		defer idx.releaseScratch(s)
	} else {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
	}

	top, outN := idx.runSearchCoreLocked(query, k, ef, fs, filter, coarse, s)
	if outN == 0 {
		return dst, nil
	}
	if cap(dst) < outN {
		dst = make([]SearchResult, outN)
	} else {
		dst = dst[:outN]
	}
	docIDs := idx.docIDs
	for i := 0; i < outN; i++ {
		dst[i] = SearchResult{
			ID:       docIDs[top[i].id],
			Distance: idx.store.finalizeDistance(top[i].dist),
		}
	}
	sortResults(dst)
	return dst, nil
}

func (idx *Index) runSearchCoreLocked(query []float32, k, ef int, fs *filterset.FilterSet, filter func(docID uint64) bool, coarse bool, s *SearchScratch) ([]candidate, int) {
	if ef <= 0 {
		ef = idx.cfg.EfSearch
	}
	if ef < k {
		ef = k
	}

	quant := idx.cfg.Quantization
	rerankF32 := !coarse && (quant == QuantSQ8 || quant == QuantSQ4) && idx.cfg.KeepFloat32
	rerankAsymSQ8 := !coarse && quant == QuantSQ8 && !idx.cfg.KeepFloat32
	rerankAsymSQ4Cand := !coarse && quant == QuantSQ4 && !idx.cfg.KeepFloat32 && idx.cfg.Metric != MetricL2

	rerankK := k
	if rerankF32 {
		if k > math.MaxInt/idx.cfg.RerankFactor {
			rerankK = math.MaxInt
		} else {
			rerankK = k * idx.cfg.RerankFactor
		}
		if ef < rerankK {
			ef = rerankK
		}
	} else if rerankAsymSQ8 {
		// Asymmetric exact-query reranking of top min(ef, k*3) candidates removes
		// query quantization noise with zero extra RAM or disk footprint.
		if k > math.MaxInt/3 {
			rerankK = math.MaxInt
		} else {
			rerankK = k * 3
		}
		if rerankK < 24 {
			rerankK = 24
		}
		if ef < rerankK {
			ef = rerankK
		}
	} else if rerankAsymSQ4Cand {
		// Asymmetric exact-query reranking of top min(ef, k*4) candidates removes
		// symmetric int8 query quantization noise with zero extra RAM or disk footprint.
		if k > math.MaxInt/4 {
			rerankK = math.MaxInt
		} else {
			rerankK = k * 4
		}
		if rerankK < 32 {
			rerankK = 32
		}
		if ef < rerankK {
			ef = rerankK
		}
	}

	// Prepare query representation in scratch buffers (0 allocs).
	var q searchQuery
	q.dimF = idx.store.dimF
	if idx.cfg.Metric == MetricCosine {
		qf := s.queryF32[:idx.dim]
		normalizeL2Into(query, qf)
		q.f32 = qf
	} else {
		q.f32 = query
	}
	switch quant {
	case QuantSQ8:
		qSQ8 := s.querySQ8[:idx.dim]
		q.meta = quantizeSQ8Signed(q.f32, qSQ8)
		if idx.cfg.Metric == MetricCosine {
			q.meta = q.meta.normalizeUnit(idx.dim)
		}
		q.sq8 = qSQ8
		q.dimOa = q.dimF * q.meta.offset
	case QuantSQ4:
		if idx.cfg.Metric != MetricL2 {
			stride := idx.store.sq4Stride
			qEven := s.querySQ4Even[:stride]
			qOdd := s.querySQ4Odd[:stride]
			scale, sumQ, scaledSumQ8, ok := quantizeQuerySymI8Split(q.f32, qEven, qOdd)
			q.sumQ = sumQ
			if ok {
				q.sq4Even = qEven
				q.sq4Odd = qOdd
				q.sq4QScale = scale
				q.sq4QSum = scaledSumQ8
				q.sq4UseI8 = true
			}
		}
	}

	// Only run Phase-3 asymmetric SQ4 rerank if traversal actually used int8 query quantization.
	rerankAsymSQ4 := rerankAsymSQ4Cand && q.sq4UseI8

	// Phase 1: Greedy descent on upper layers maxLevel..1.
	currObj := uint32(idx.entryPoint)
	currDist := idx.store.distQuery(&q, currObj)
	for lc := int(idx.maxLevel); lc > 0; lc-- {
		currObj, currDist = idx.greedyDescentLayer(&q, currObj, currDist, lc)
	}

	// Phase 2: Base layer (layer 0) beam search.
	if fs == nil && filter == nil && idx.deletedCount == 0 {
		idx.searchLayer0Fast(&q, currObj, currDist, ef, s)
	} else {
		resCap := rerankK
		if resCap < k {
			resCap = k
		}
		idx.searchLayer0Filtered(&q, currObj, currDist, ef, resCap, fs, filter, s)
	}

	items := s.results.items
	n := len(items)
	if n == 0 {
		return nil, 0
	}

	// Phase 3: Rerank top rerankK quantized candidates using exact float32 (if kept)
	// or exact float32 query vs quantized codes (pure SQ8/SQ4 mode).
	if rerankF32 || rerankAsymSQ8 || rerankAsymSQ4 {
		sortCandidates(items)
		m := n
		if m > rerankK {
			m = rerankK
		}
		top := items[:m]
		if rerankF32 {
			for i := range top {
				top[i].dist = idx.store.distQueryF32(q.f32, top[i].id)
			}
		} else if rerankAsymSQ4 {
			for i := range top {
				top[i].dist = idx.store.distQuerySQ4Asymmetric(q.f32, q.sumQ, top[i].id)
			}
		} else {
			var sumQ float32
			if idx.cfg.Metric != MetricL2 {
				var s64 float64
				for _, v := range q.f32 {
					s64 += float64(v)
				}
				sumQ = float32(s64)
			}
			for i := range top {
				top[i].dist = idx.store.distQuerySQ8Asymmetric(q.f32, sumQ, top[i].id)
			}
		}
		sortCandidates(top)
		outN := m
		if outN > k {
			outN = k
		}
		return top[:outN], outN
	}

	// Standard path: shrink max-heap down to top k, then extract sorted ascending.
	for s.results.len() > k {
		s.results.pop()
	}
	outN := s.results.len()
	if cap(s.rerankBuf) < outN {
		s.rerankBuf = make([]candidate, outN)
	} else {
		s.rerankBuf = s.rerankBuf[:outN]
	}
	for i := outN - 1; i >= 0; i-- {
		s.rerankBuf[i] = s.results.pop()
	}
	return s.rerankBuf[:outN], outN
}

// greedyDescentLayer walks greedily on layer lc (>= 1) until reaching a local minimum.
func (idx *Index) greedyDescentLayer(q *searchQuery, currObj uint32, currDist float32, lc int) (uint32, float32) {
	upperOffset := idx.upperOffset
	upperNeighbors := idx.upperNeighbors
	upperCounts := idx.upperCounts
	maxM := idx.maxM
	lcMinus1 := lc - 1

	for {
		changed := false
		slot := int(upperOffset[currObj]) + lcMinus1
		base := slot * maxM
		end := base + int(upperCounts[slot])
		for _, nb := range upperNeighbors[base:end] {
			d := idx.store.distQuery(q, nb)
			if d < currDist {
				currDist = d
				currObj = nb
				changed = true
			}
		}
		if !changed {
			return currObj, currDist
		}
	}
}

// searchLayer0Fast runs the zero-alloc unfiltered Layer-0 HNSW beam search
// when no tombstones and no filter predicate are present.
func (idx *Index) searchLayer0Fast(q *searchQuery, ep uint32, epDist float32, ef int, s *SearchScratch) {
	gen := s.nextVisitGen(idx.store.count)
	visited := s.visited
	cands := &s.candidates
	res := &s.results
	l0Neighbors := idx.l0Neighbors
	l0Count := idx.l0Count
	maxM0 := idx.maxM0

	cands.reset()
	res.reset()
	visited[ep] = gen
	cands.push(ep, epDist)
	res.push(ep, epDist)

	for cands.len() > 0 {
		c := cands.pop()
		if res.len() >= ef && c.dist > res.topDist() {
			break
		}
		base := int(c.id) * maxM0
		end := base + int(l0Count[c.id])
		for _, nb := range l0Neighbors[base:end] {
			if visited[nb] == gen {
				continue
			}
			visited[nb] = gen
			d := idx.store.distQuery(q, nb)
			if res.len() < ef {
				cands.push(nb, d)
				res.push(nb, d)
			} else if d < res.topDist() {
				cands.push(nb, d)
				res.replaceTop(nb, d)
			}
		}
	}
}

// searchLayer0Filtered runs two-heap Layer-0 HNSW beam search with tombstone
// exclusion and optional user filter predicate.
//
// Maintaining a separate overall navigation beam (width ef) alongside the
// matching-result heap (capacity resCap) prevents premature local-minima
// termination while avoiding full-graph scans on moderately selective filters.
func (idx *Index) searchLayer0Filtered(q *searchQuery, ep uint32, epDist float32, ef, resCap int, fs *filterset.FilterSet, filter func(docID uint64) bool, s *SearchScratch) {
	gen := s.nextVisitGen(idx.store.count)
	visited := s.visited
	cands := &s.candidates
	res := &s.results
	beam := &s.beam
	l0Neighbors := idx.l0Neighbors
	l0Count := idx.l0Count
	maxM0 := idx.maxM0
	docIDs := idx.docIDs
	deleted := idx.deleted
	hasDeleted := idx.deletedCount > 0

	cands.reset()
	res.reset()
	beam.reset()

	visited[ep] = gen
	cands.push(ep, epDist)
	beam.push(ep, epDist)
	epLive := !hasDeleted || (deleted[ep>>6]&(uint64(1)<<(ep&63))) == 0
	if epLive && (fs == nil || fs.Has(ep)) && (filter == nil || filter(docIDs[ep])) {
		res.push(ep, epDist)
	}

	for cands.len() > 0 {
		c := cands.pop()
		if res.len() >= resCap && beam.len() >= ef {
			stopBound := res.topDist()
			if bt := beam.topDist(); bt > stopBound {
				stopBound = bt
			}
			if c.dist > stopBound {
				break
			}
		}
		base := int(c.id) * maxM0
		end := base + int(l0Count[c.id])
		for _, nb := range l0Neighbors[base:end] {
			if visited[nb] == gen {
				continue
			}
			visited[nb] = gen
			d := idx.store.distQuery(q, nb)

			inBeam := beam.len() < ef || d < beam.topDist()
			if inBeam {
				if beam.len() < ef {
					beam.push(nb, d)
				} else {
					beam.replaceTop(nb, d)
				}
			}

			needMoreRes := res.len() < resCap
			betterRes := !needMoreRes && d < res.topDist()
			if needMoreRes || betterRes || inBeam {
				cands.push(nb, d)
				if needMoreRes || betterRes {
					nbLive := !hasDeleted || (deleted[nb>>6]&(uint64(1)<<(nb&63))) == 0
					if nbLive && (fs == nil || fs.Has(nb)) && (filter == nil || filter(docIDs[nb])) {
						if res.len() < resCap {
							res.push(nb, d)
						} else {
							res.replaceTop(nb, d)
						}
					}
				}
			}
		}
	}
}
