package hnsw

import "github.com/thesyncim/vibedb/internal/filterset"

// searchDocs resolves external IDs while the graph owner holds a read lock or
// a mapping pin. A narrow filter can skip the graph and its visited bitmap.
func (idx *searchGraph) searchDocs(
	query []float32, k, ef int, docIDs []uint64, fs *filterset.FilterSet,
	filter func(uint64) bool, opts FilterSearchOptions, coarse bool,
	s *SearchScratch, dst []SearchResult,
) []SearchResult {
	live := idx.store.count - idx.deletedCount
	if live <= 0 || idx.entryPoint < 0 || (fs != nil && fs.Popcount() == 0) {
		return dst[:0]
	}
	exact := fs != nil && shouldUseExactScan(fs.Popcount(), live, opts)
	if s == nil {
		nodes := idx.store.count
		if exact {
			nodes = 0
		}
		s = idx.acquireScratch(nodes)
		defer idx.releaseScratch(s)
	} else {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
	}

	if !exact {
		if fs != nil {
			ef = effectiveFilteredEf(ef, idx.cfg.EfSearch, k, fs.Popcount(), live)
		}
		top := idx.runSearchCore(query, k, ef, docIDs, fs, filter, nil, coarse, s)
		if filter != nil || !retryExact(fs, len(top), k, opts) {
			if cap(dst) < len(top) {
				dst = make([]SearchResult, len(top))
			}
			dst = dst[:len(top)]
			for i, c := range top {
				dst[i] = SearchResult{ID: docIDs[c.id], Distance: idx.store.finalizeDistance(c.dist)}
			}
			sortResults(dst)
			return dst
		}
	}

	n := idx.exactScanFilterSet(query, docIDs, k, fs, filter, s)
	if cap(dst) < n {
		dst = make([]SearchResult, n)
	}
	dst = dst[:n]
	for i := n - 1; i >= 0; i-- {
		c := s.results.pop()
		dst[i] = SearchResult{ID: docIDs[c.id], Distance: c.dist}
	}
	sortResults(dst)
	return dst
}

// retryExact backfills a short graph result only for a bounded filter and
// only when the caller has not explicitly forced graph traversal.
func retryExact(fs *filterset.FilterSet, found, k int, opts FilterSearchOptions) bool {
	return fs != nil && found < k && opts.ExactScanThreshold >= 0 &&
		fs.Popcount() <= exactScanSelectivityCap && fs.Popcount() > found
}

func (idx *searchGraph) searchOrdinals(
	query []float32, k, ef int, docIDs []uint64, fs *filterset.FilterSet,
	ordFilter func(uint32) bool, opts FilterSearchOptions,
	s *SearchScratch, dst []OrdinalResult,
) []OrdinalResult {
	live := idx.store.count - idx.deletedCount
	if live <= 0 || idx.entryPoint < 0 || (fs != nil && fs.Popcount() == 0) {
		return dst[:0]
	}
	exact := fs != nil && shouldUseExactScan(fs.Popcount(), live, opts)
	if s == nil {
		nodes := idx.store.count
		if exact {
			nodes = 0
		}
		s = idx.acquireScratch(nodes)
		defer idx.releaseScratch(s)
	} else {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
	}

	if !exact {
		if fs != nil {
			ef = effectiveFilteredEf(ef, idx.cfg.EfSearch, k, fs.Popcount(), live)
		}
		top := idx.runSearchCore(query, k, ef, docIDs, fs, nil, ordFilter, false, s)
		if !retryExact(fs, len(top), k, opts) {
			if cap(dst) < len(top) {
				dst = make([]OrdinalResult, len(top))
			}
			dst = dst[:len(top)]
			for i, c := range top {
				dst[i] = OrdinalResult{Ordinal: c.id, DocID: docIDs[c.id], Distance: idx.store.finalizeDistance(c.dist)}
			}
			sortOrdinalResults(dst)
			return dst
		}
	}

	n := idx.exactScanFilterSet(query, docIDs, k, fs, nil, s)
	if cap(dst) < n {
		dst = make([]OrdinalResult, n)
	}
	dst = dst[:n]
	for i := n - 1; i >= 0; i-- {
		c := s.results.pop()
		dst[i] = OrdinalResult{Ordinal: c.id, DocID: docIDs[c.id], Distance: c.dist}
	}
	sortOrdinalResults(dst)
	return dst
}
