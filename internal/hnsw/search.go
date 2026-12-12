package hnsw

// acquireScratch retrieves a reusable searchScratch via a 1-slot lock-free
// atomic cache (immune to GC clearing) with sync.Pool overflow for concurrent readers.
func (idx *Index) acquireScratch(numNodes int) *searchScratch {
	if s := idx.fastScratch.Swap(nil); s != nil {
		return s
	}
	if v := idx.scratchPool.Get(); v != nil {
		return v.(*searchScratch)
	}
	return newSearchScratch(idx.dim, idx.cfg.Quantization == QuantSQ8, numNodes)
}

func (idx *Index) releaseScratch(s *searchScratch) {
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
	if live <= 0 || idx.entryPoint < 0 {
		return dst, nil
	}

	if ef <= 0 {
		ef = idx.cfg.EfSearch
	}
	if ef < k {
		ef = k
	}

	rerankF32 := idx.cfg.Quantization == QuantSQ8 && idx.cfg.KeepFloat32
	rerankAsymSQ8 := idx.cfg.Quantization == QuantSQ8 && !idx.cfg.KeepFloat32
	rerankK := k
	if rerankF32 {
		rerankK = k * idx.cfg.RerankFactor
		if rerankK < k {
			rerankK = k
		}
		if ef < rerankK {
			ef = rerankK
		}
	} else if rerankAsymSQ8 {
		// Asymmetric exact-query reranking of top min(ef, k*3) candidates removes
		// query quantization noise with zero extra RAM or disk footprint.
		rerankK = k * 3
		if rerankK < 24 {
			rerankK = 24
		}
		if ef < rerankK {
			ef = rerankK
		}
	}

	s := idx.acquireScratch(idx.store.count)
	defer idx.releaseScratch(s)

	// Prepare query representation in pooled scratch buffers (0 allocs).
	var q searchQuery
	q.dimF = idx.store.dimF
	if idx.cfg.Metric == MetricCosine {
		normalizeL2Into(query, s.queryF32)
		q.f32 = s.queryF32
	} else {
		q.f32 = query
	}
	if idx.cfg.Quantization == QuantSQ8 {
		q.meta = quantizeSQ8Signed(q.f32, s.querySQ8)
		if idx.cfg.Metric == MetricCosine {
			q.meta = q.meta.normalizeUnit(idx.dim)
		}
		q.sq8 = s.querySQ8
		q.dimOa = q.dimF * q.meta.offset
	}

	// Phase 1: Greedy descent on upper layers maxLevel..1.
	currObj := uint32(idx.entryPoint)
	currDist := idx.store.distQuery(&q, currObj)
	for lc := int(idx.maxLevel); lc > 0; lc-- {
		currObj, currDist = idx.greedyDescentLayer(&q, currObj, currDist, lc)
	}

	// Phase 2: Base layer (layer 0) beam search.
	if filter == nil && idx.deletedCount == 0 {
		idx.searchLayer0Fast(&q, currObj, currDist, ef, s)
	} else {
		resCap := rerankK
		if resCap < k {
			resCap = k
		}
		idx.searchLayer0Filtered(&q, currObj, currDist, ef, resCap, filter, s)
	}

	items := s.results.items
	n := len(items)
	if n == 0 {
		return dst, nil
	}

	// Phase 3: Rerank top rerankK SQ8 candidates using exact float32 (if kept)
	// or exact float32 query vs 1-byte SQ8 codes (pure SQ8 mode).
	if rerankF32 || rerankAsymSQ8 {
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
		docIDs := idx.docIDs
		for i := 0; i < outN; i++ {
			dst = append(dst, SearchResult{
				ID:       docIDs[top[i].id],
				Distance: idx.store.finalizeDistance(top[i].dist),
			})
		}
		sortResults(dst)
		return dst, nil
	}

	// Standard path: shrink max-heap down to top k, then extract sorted ascending.
	for s.results.len() > k {
		s.results.pop()
	}
	outN := s.results.len()
	if cap(dst) < outN {
		dst = make([]SearchResult, outN)
	} else {
		dst = dst[:outN]
	}
	docIDs := idx.docIDs
	for i := outN - 1; i >= 0; i-- {
		c := s.results.pop()
		dst[i] = SearchResult{
			ID:       docIDs[c.id],
			Distance: idx.store.finalizeDistance(c.dist),
		}
	}
	sortResults(dst)
	return dst, nil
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
func (idx *Index) searchLayer0Fast(q *searchQuery, ep uint32, epDist float32, ef int, s *searchScratch) {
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
func (idx *Index) searchLayer0Filtered(q *searchQuery, ep uint32, epDist float32, ef, resCap int, filter func(docID uint64) bool, s *searchScratch) {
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
	if epLive && (filter == nil || filter(docIDs[ep])) {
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
					if nbLive && (filter == nil || filter(docIDs[nb])) {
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
