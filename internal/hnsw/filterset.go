package hnsw

import (
	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// ExactScanThreshold is the default FilterSet survivor count below which
	// SearchFilterSetInto routes directly to exact SIMD batch scoring instead of
	// HNSW graph traversal (100% exact recall and sub-millisecond narrow scans).
	ExactScanThreshold = 10000

	// exactScanMinSelectivityDenom routes default FilterSet searches to exact
	// scan when selectivity (popcount / live) is below 1/50 (2%), capped at
	// exactScanSelectivityCap survivors so large corpora transition smoothly
	// to selectivity-scaled HNSW traversal without a recall cliff.
	exactScanMinSelectivityDenom = 50
	exactScanSelectivityCap      = 50000

	exactScanBatchSize = 1024
)

// FilterSearchOptions configures 2-band FilterSet routing in HNSW search.
type FilterSearchOptions struct {
	// ExactScanThreshold overrides the default ExactScanThreshold (10000):
	//   - 0:   use default 2-band policy (popcount < 10000 OR selectivity < 2% up to 50k survivors)
	//   - > 0: route to exact SIMD batch scoring when fs.Popcount() < ExactScanThreshold
	//   - < 0: force HNSW graph traversal with FilterSet pushdown regardless of popcount
	ExactScanThreshold int
}

func resolveExactThreshold(opts FilterSearchOptions) int {
	if opts.ExactScanThreshold == 0 {
		return ExactScanThreshold
	}
	return opts.ExactScanThreshold
}

func shouldUseExactScan(pop, live int, opts FilterSearchOptions) bool {
	if opts.ExactScanThreshold < 0 {
		return false
	}
	if pop < resolveExactThreshold(opts) {
		return true
	}
	if opts.ExactScanThreshold == 0 && live > 0 && pop < exactScanSelectivityCap && pop*exactScanMinSelectivityDenom < live {
		return true
	}
	return false
}

func effectiveFilteredEf(ef, defaultEf, k, pop, live int) int {
	eff := ef
	if eff <= 0 {
		eff = defaultEf
	}
	if eff < k {
		eff = k
	}
	if pop <= 0 || live <= 0 || pop >= live {
		return eff
	}
	maxEf := eff * 8
	if maxEf < 512 {
		maxEf = 512
	}
	if maxEf > 2048 {
		maxEf = 2048
	}
	if maxEf > live {
		maxEf = live
	}
	scaled := (int64(eff)*int64(live) + int64(pop) - 1) / int64(pop)
	if scaled > int64(maxEf) {
		scaled = int64(maxEf)
	}
	if int(scaled) > eff {
		eff = int(scaled)
	}
	return eff
}

// WithOrdinalView invokes fn under a shared RLock with read-only views of the
// index's dense external IDs and tombstone bitset (nil when no tombstones exist)
// without copying. Callers must not retain the slices after fn returns.
func (idx *Index) WithOrdinalView(fn func(extIDs []uint64, deleted []uint64) error) error {
	if idx == nil || fn == nil {
		return nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	var del []uint64
	if idx.deletedCount > 0 {
		del = idx.deleted
	}
	return fn(idx.docIDs[:idx.store.count], del)
}

// OrdinalSnapshot returns defensive copies of the index's dense ordinal-to-external-ID
// table and tombstone bitset (nil when no tombstones exist).
func (idx *Index) OrdinalSnapshot() (extIDs []uint64, deleted []uint64) {
	if idx == nil {
		return nil, nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	n := idx.store.count
	if n > 0 {
		extIDs = make([]uint64, n)
		copy(extIDs, idx.docIDs[:n])
	}
	if idx.deletedCount > 0 && len(idx.deleted) > 0 {
		deleted = make([]uint64, len(idx.deleted))
		copy(deleted, idx.deleted)
	}
	return extIDs, deleted
}

// ResolveOrdinal resolves an external uint64 docID to its live dense uint32
// ordinal in O(1), returning (0, false) if absent or tombstoned.
func (idx *Index) ResolveOrdinal(docID uint64) (uint32, bool) {
	if idx == nil {
		return 0, false
	}
	idx.mu.RLock()
	ord, ok := idx.idToNode.get(docID)
	idx.mu.RUnlock()
	return ord, ok
}

// ScoreExactOrdinalsBatchWithScratch computes exact distances (float32 when
// KeepFloat32 is true, or asymmetric SQ8/SQ4 scoring otherwise) for a batch of
// dense uint32 ordinals under a single RLock acquisition with 0 B/op, 0 allocs/op.
// outDists and outFound must each have length >= len(ordinals).
func (idx *Index) ScoreExactOrdinalsBatchWithScratch(
	query []float32,
	ordinals []uint32,
	scratch *SearchScratch,
	outDists []float32,
	outFound []bool,
) error {
	if err := validateVector(query, idx.dim); err != nil {
		return err
	}
	if len(outDists) < len(ordinals) || len(outFound) < len(ordinals) {
		return ErrInvalidConfig
	}
	if len(ordinals) == 0 {
		return nil
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	s := scratch
	if idx.cfg.Metric == MetricCosine {
		if s == nil {
			s = idx.acquireScratch(0)
			defer idx.releaseScratch(s)
		} else {
			s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
		}
	}
	qf, sumQ := idx.prepareExactQueryLocked(query, s)
	idx.scoreExactOrdinalsLocked(qf, sumQ, ordinals, outDists, outFound)
	return nil
}

func (idx *Index) prepareExactQueryLocked(query []float32, s *SearchScratch) (qf []float32, sumQ float32) {
	qf = query
	if idx.cfg.Metric == MetricCosine {
		normalizeL2Into(query, s.queryF32[:idx.dim])
		qf = s.queryF32[:idx.dim]
	}
	if !idx.store.keepF32 && idx.cfg.Metric != MetricL2 {
		var s64 float64
		for _, v := range qf {
			s64 += float64(v)
		}
		sumQ = float32(s64)
	}
	return qf, sumQ
}

func (idx *Index) scoreExactOrdinalsLocked(
	qf []float32,
	sumQ float32,
	ordinals []uint32,
	outDists []float32,
	outFound []bool,
) {
	count := uint32(idx.store.count)
	hasDeleted := idx.deletedCount > 0
	deleted := idx.deleted
	for i, ord := range ordinals {
		if ord >= count || (hasDeleted && (deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0) {
			outFound[i] = false
			outDists[i] = 0
			continue
		}
		outFound[i] = true
		var raw float32
		if idx.store.keepF32 {
			raw = idx.store.distQueryF32(qf, ord)
		} else if idx.cfg.Quantization == QuantSQ4 {
			raw = idx.store.distQuerySQ4Asymmetric(qf, sumQ, ord)
		} else {
			raw = idx.store.distQuerySQ8Asymmetric(qf, sumQ, ord)
		}
		outDists[i] = idx.store.finalizeDistance(raw)
	}
}

// SearchFilterSetInto runs 2-band filtered search over dense ordinals in fs:
//   - fs == nil: unfiltered HNSW traversal
//   - fs.Popcount() == 0: immediate empty return (0 work, 0 allocs)
//   - fs.Popcount() < ExactScanThreshold: exact SIMD batch scan (100% recall)
//   - fs.Popcount() >= ExactScanThreshold: HNSW traversal with direct fs.Has pushdown
//
// Warm calls with a caller-owned SearchScratch and sufficient dst capacity
// execute with 0 B/op, 0 allocs/op.
func (idx *Index) SearchFilterSetInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	scratch *SearchScratch,
	dst []SearchResult,
) ([]SearchResult, error) {
	return idx.SearchFilterSetWithOptionsInto(query, k, ef, fs, nil, FilterSearchOptions{}, scratch, dst)
}

// SearchFilterSetWithOptionsInto runs 2-band filtered search with configurable
// ExactScanThreshold and optional legacy closure filter (applied as logical AND
// alongside fs when both are non-nil).
func (idx *Index) SearchFilterSetWithOptionsInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	filter func(docID uint64) bool,
	opts FilterSearchOptions,
	scratch *SearchScratch,
	dst []SearchResult,
) ([]SearchResult, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	if err := validateVector(query, idx.dim); err != nil {
		return nil, err
	}
	dst = dst[:0]
	if fs == nil {
		return idx.searchFilteredCore(query, k, ef, nil, filter, scratch, false, dst)
	}
	if fs.Popcount() == 0 {
		return dst, nil
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	live := idx.store.count - idx.deletedCount
	if live <= 0 || idx.entryPoint < 0 {
		return dst, nil
	}

	pop := fs.Popcount()
	useExact := shouldUseExactScan(pop, live, opts)

	s := scratch
	if s == nil {
		initNodes := 0
		if !useExact {
			initNodes = idx.store.count
		}
		s = idx.acquireScratch(initNodes)
		defer idx.releaseScratch(s)
	} else {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
	}

	if !useExact {
		effEf := effectiveFilteredEf(ef, idx.cfg.EfSearch, k, pop, live)
		top, outN := idx.runSearchCoreLocked(query, k, effEf, fs, filter, false, s)
		if filter == nil && outN < k && opts.ExactScanThreshold >= 0 && pop <= exactScanSelectivityCap && pop > outN {
			useExact = true
		} else {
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
	}

	outN := idx.exactScanFilterSetLocked(query, k, fs, filter, s)
	if outN == 0 {
		return dst, nil
	}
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
			Distance: c.dist, // already finalized by scoreExactOrdinalsLocked
		}
	}
	sortResults(dst)
	return dst, nil
}

// SearchFilterSetOrdinalsInto runs 2-band filtered search returning dense
// uint32 ordinals and resolved external uint64 DocIDs into dst[:0].
func (idx *Index) SearchFilterSetOrdinalsInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	scratch *SearchScratch,
	dst []OrdinalResult,
) ([]OrdinalResult, error) {
	return idx.SearchFilterSetOrdinalsWithOptionsInto(query, k, ef, fs, FilterSearchOptions{}, scratch, dst)
}

// SearchFilterSetOrdinalsWithOptionsInto runs 2-band ordinal search with
// configurable ExactScanThreshold and 0 allocs/op on warm calls.
func (idx *Index) SearchFilterSetOrdinalsWithOptionsInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	opts FilterSearchOptions,
	scratch *SearchScratch,
	dst []OrdinalResult,
) ([]OrdinalResult, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	if err := validateVector(query, idx.dim); err != nil {
		return nil, err
	}
	dst = dst[:0]
	if fs != nil && fs.Popcount() == 0 {
		return dst, nil
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	live := idx.store.count - idx.deletedCount
	if live <= 0 || idx.entryPoint < 0 {
		return dst, nil
	}

	s := scratch
	if s == nil {
		s = idx.acquireScratch(idx.store.count)
		defer idx.releaseScratch(s)
	} else {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
	}

	useExact := fs != nil && shouldUseExactScan(fs.Popcount(), live, opts)
	if !useExact {
		effEf := ef
		if fs != nil {
			effEf = effectiveFilteredEf(ef, idx.cfg.EfSearch, k, fs.Popcount(), live)
		}
		top, outN := idx.runSearchCoreLocked(query, k, effEf, fs, nil, false, s)
		if fs != nil && outN < k && opts.ExactScanThreshold >= 0 && fs.Popcount() <= exactScanSelectivityCap && fs.Popcount() > outN {
			useExact = true
		} else {
			if outN == 0 {
				return dst, nil
			}
			if cap(dst) < outN {
				dst = make([]OrdinalResult, outN)
			} else {
				dst = dst[:outN]
			}
			docIDs := idx.docIDs
			for i := 0; i < outN; i++ {
				dst[i] = OrdinalResult{
					Ordinal:  top[i].id,
					DocID:    docIDs[top[i].id],
					Distance: idx.store.finalizeDistance(top[i].dist),
				}
			}
			sortOrdinalResults(dst)
			return dst, nil
		}
	}

	outN := idx.exactScanFilterSetLocked(query, k, fs, nil, s)
	if outN == 0 {
		return dst, nil
	}
	if cap(dst) < outN {
		dst = make([]OrdinalResult, outN)
	} else {
		dst = dst[:outN]
	}
	docIDs := idx.docIDs
	for i := outN - 1; i >= 0; i-- {
		c := s.results.pop()
		dst[i] = OrdinalResult{
			Ordinal:  c.id,
			DocID:    docIDs[c.id],
			Distance: c.dist,
		}
	}
	sortOrdinalResults(dst)
	return dst, nil
}

func (idx *Index) exactScanFilterSetLocked(
	query []float32,
	k int,
	fs *filterset.FilterSet,
	filter func(docID uint64) bool,
	s *SearchScratch,
) int {
	count := uint32(idx.store.count)
	if count == 0 || fs.Popcount() == 0 {
		s.results.reset()
		return 0
	}
	batchCap := exactScanBatchSize
	if pop := fs.Popcount(); pop < batchCap {
		batchCap = pop
	}
	s.ensureExactBuffers(batchCap)

	qf, sumQ := idx.prepareExactQueryLocked(query, s)
	res := &s.results
	res.reset()

	hasDeleted := idx.deletedCount > 0
	deleted := idx.deleted
	docIDs := idx.docIDs
	ordsBuf := s.exactOrds[:batchCap]
	distsBuf := s.exactDists[:batchCap]
	foundBuf := s.exactFound[:batchCap]

	cur := uint32(0)
	for cur < count {
		n := 0
		for n < batchCap {
			ord, ok := fs.NextSet(cur)
			if !ok || ord >= count {
				cur = count
				break
			}
			cur = ord + 1
			if hasDeleted && (deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0 {
				continue
			}
			if filter != nil && !filter(docIDs[ord]) {
				continue
			}
			ordsBuf[n] = ord
			n++
		}
		if n == 0 {
			break
		}
		idx.scoreExactOrdinalsLocked(qf, sumQ, ordsBuf[:n], distsBuf[:n], foundBuf[:n])
		for i := 0; i < n; i++ {
			if !foundBuf[i] {
				continue
			}
			d := distsBuf[i]
			ord := ordsBuf[i]
			if res.len() < k {
				res.push(ord, d)
			} else if d < res.topDist() {
				res.replaceTop(ord, d)
			}
		}
	}
	return res.len()
}

// WithOrdinalView pins the underlying mmap region for the duration of fn and
// invokes fn with read-only views of the dense external IDs and tombstone bitset
// (nil when no tombstones exist) without copying. Callers must not retain the
// slices after fn returns.
func (idx *SealedIndexV2) WithOrdinalView(fn func(extIDs []uint64, deleted []uint64) error) error {
	if fn == nil {
		return nil
	}
	if !idx.pin() {
		return storeio.ErrSealedClosed
	}
	defer idx.unpin()
	var del []uint64
	if idx.deletedCount > 0 {
		del = idx.deleted
	}
	return fn(idx.ordinals.ExternalIDs(), del)
}

// OrdinalSnapshot returns defensive copies of the sealed index's dense
// ordinal-to-external-ID table and tombstone bitset (nil when no tombstones
// exist) while pinned, so callers never retain mmap-aliasing slices.
func (idx *SealedIndexV2) OrdinalSnapshot() (extIDs []uint64, deleted []uint64) {
	if !idx.pin() {
		return nil, nil
	}
	defer idx.unpin()
	n := idx.store.count
	if n > 0 {
		extIDs = make([]uint64, n)
		for i := 0; i < n; i++ {
			extIDs[i] = idx.ordinals.MustExternalID(uint32(i))
		}
	}
	if idx.deletedCount > 0 && len(idx.deleted) > 0 {
		deleted = make([]uint64, len(idx.deleted))
		copy(deleted, idx.deleted)
	}
	return extIDs, deleted
}

// ResolveOrdinal resolves an external uint64 docID to its live dense uint32
// ordinal while holding a lock-free reader pin. Identity detection and reverse
// map construction are performed lazily on the first call (zero eager page
// faults at OpenSealedV2). For identity-mapped ordinal tables (extIDs[i] == i),
// resolution runs in O(1) with zero map construction and zero allocations.
func (idx *SealedIndexV2) ResolveOrdinal(docID uint64) (uint32, bool) {
	if !idx.pin() {
		return 0, false
	}
	defer idx.unpin()
	mode := idx.idMode.Load()
	if mode == 0 {
		mode = idx.initIDModePinned()
	}
	if mode == 1 {
		if docID >= uint64(idx.store.count) {
			return 0, false
		}
		ord := uint32(docID)
		if idx.deletedCount > 0 && (idx.deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0 {
			return 0, false
		}
		return ord, true
	}
	m := idx.idToOrd.Load()
	if m == nil {
		return 0, false
	}
	return m.get(docID)
}

func (idx *SealedIndexV2) initIDModePinned() uint32 {
	idx.idMapMu.Lock()
	defer idx.idMapMu.Unlock()
	if m := idx.idMode.Load(); m != 0 {
		return m
	}
	if idx.idToOrd.Load() != nil {
		idx.idMode.Store(2)
		return 2
	}
	extIDs := idx.ordinals.ExternalIDs()
	identity := true
	for i, id := range extIDs {
		if id != uint64(i) {
			identity = false
			break
		}
	}
	if identity {
		idx.idMode.Store(1)
		return 1
	}
	live := idx.store.count - idx.deletedCount
	m := newU64ToU32Table(live)
	hasDel := idx.deletedCount > 0
	for u := 0; u < idx.store.count; u++ {
		if hasDel && (idx.deleted[u>>6]&(uint64(1)<<(u&63))) != 0 {
			continue
		}
		did := extIDs[u]
		if _, dup := m.set(did, uint32(u)); dup {
			idx.idMode.Store(2)
			return 2
		}
	}
	idx.idToOrd.Store(m)
	idx.idMode.Store(2)
	return 2
}

// SearchFilterSetInto runs 2-band filtered search over dense ordinals in fs on
// the immutable mmap-backed SealedIndexV2 with 0 B/op, 0 allocs/op on warm calls.
func (idx *SealedIndexV2) SearchFilterSetInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	scratch *SearchScratch,
	dst []SearchResult,
) ([]SearchResult, error) {
	return idx.SearchFilterSetWithOptionsInto(query, k, ef, fs, nil, FilterSearchOptions{}, scratch, dst)
}

// SearchFilterSetWithOptionsInto runs 2-band filtered search on SealedIndexV2
// with configurable ExactScanThreshold and optional legacy closure filter.
func (idx *SealedIndexV2) SearchFilterSetWithOptionsInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	filter func(docID uint64) bool,
	opts FilterSearchOptions,
	scratch *SearchScratch,
	dst []SearchResult,
) ([]SearchResult, error) {
	if !idx.pin() {
		return nil, storeio.ErrSealedClosed
	}
	defer idx.unpin()
	if k < 1 {
		return nil, ErrInvalidK
	}
	if err := validateVector(query, idx.dim); err != nil {
		return nil, err
	}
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

	useExact := fs != nil && shouldUseExactScan(fs.Popcount(), live, opts)
	if !useExact {
		effEf := ef
		if fs != nil {
			effEf = effectiveFilteredEf(ef, idx.cfg.EfSearch, k, fs.Popcount(), live)
		}
		top, outN := idx.runSearchCore(query, k, effEf, fs, filter, nil, s)
		if fs != nil && filter == nil && outN < k && opts.ExactScanThreshold >= 0 && fs.Popcount() <= exactScanSelectivityCap && fs.Popcount() > outN {
			useExact = true
		} else {
			if outN == 0 {
				return dst, nil
			}
			if cap(dst) < outN {
				dst = make([]SearchResult, outN)
			} else {
				dst = dst[:outN]
			}
			for i := 0; i < outN; i++ {
				dst[i] = SearchResult{
					ID:       idx.ordinals.MustExternalID(top[i].id),
					Distance: idx.store.finalizeDistance(top[i].dist),
				}
			}
			sortResults(dst)
			return dst, nil
		}
	}

	outN, err := idx.exactScanFilterSet(query, k, fs, filter, s)
	if err != nil {
		return nil, err
	}
	if outN == 0 {
		return dst, nil
	}
	if cap(dst) < outN {
		dst = make([]SearchResult, outN)
	} else {
		dst = dst[:outN]
	}
	for i := outN - 1; i >= 0; i-- {
		c := s.results.pop()
		dst[i] = SearchResult{
			ID:       idx.ordinals.MustExternalID(c.id),
			Distance: c.dist, // already finalized by ScoreExactOrdinalsBatchWithScratch
		}
	}
	sortResults(dst)
	return dst, nil
}

// SearchFilterSetOrdinalsInto runs 2-band filtered search returning dense
// uint32 ordinals and resolved external uint64 DocIDs into dst[:0].
func (idx *SealedIndexV2) SearchFilterSetOrdinalsInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	scratch *SearchScratch,
	dst []OrdinalResult,
) ([]OrdinalResult, error) {
	return idx.SearchFilterSetOrdinalsWithOptionsInto(query, k, ef, fs, FilterSearchOptions{}, scratch, dst)
}

// SearchFilterSetOrdinalsWithOptionsInto runs 2-band ordinal search on
// SealedIndexV2 with configurable ExactScanThreshold and 0 allocs/op warm.
func (idx *SealedIndexV2) SearchFilterSetOrdinalsWithOptionsInto(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	opts FilterSearchOptions,
	scratch *SearchScratch,
	dst []OrdinalResult,
) ([]OrdinalResult, error) {
	if !idx.pin() {
		return nil, storeio.ErrSealedClosed
	}
	defer idx.unpin()
	if k < 1 {
		return nil, ErrInvalidK
	}
	if err := validateVector(query, idx.dim); err != nil {
		return nil, err
	}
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

	useExact := fs != nil && shouldUseExactScan(fs.Popcount(), live, opts)
	if !useExact {
		effEf := ef
		if fs != nil {
			effEf = effectiveFilteredEf(ef, idx.cfg.EfSearch, k, fs.Popcount(), live)
		}
		top, outN := idx.runSearchCore(query, k, effEf, fs, nil, nil, s)
		if fs != nil && outN < k && opts.ExactScanThreshold >= 0 && fs.Popcount() <= exactScanSelectivityCap && fs.Popcount() > outN {
			useExact = true
		} else {
			if outN == 0 {
				return dst, nil
			}
			if cap(dst) < outN {
				dst = make([]OrdinalResult, outN)
			} else {
				dst = dst[:outN]
			}
			for i := 0; i < outN; i++ {
				dst[i] = OrdinalResult{
					Ordinal:  top[i].id,
					DocID:    idx.ordinals.MustExternalID(top[i].id),
					Distance: idx.store.finalizeDistance(top[i].dist),
				}
			}
			sortOrdinalResults(dst)
			return dst, nil
		}
	}

	outN, err := idx.exactScanFilterSet(query, k, fs, nil, s)
	if err != nil {
		return nil, err
	}
	if outN == 0 {
		return dst, nil
	}
	if cap(dst) < outN {
		dst = make([]OrdinalResult, outN)
	} else {
		dst = dst[:outN]
	}
	for i := outN - 1; i >= 0; i-- {
		c := s.results.pop()
		dst[i] = OrdinalResult{
			Ordinal:  c.id,
			DocID:    idx.ordinals.MustExternalID(c.id),
			Distance: c.dist,
		}
	}
	sortOrdinalResults(dst)
	return dst, nil
}

func (idx *SealedIndexV2) exactScanFilterSet(
	query []float32,
	k int,
	fs *filterset.FilterSet,
	filter func(docID uint64) bool,
	s *SearchScratch,
) (int, error) {
	count := uint32(idx.store.count)
	if count == 0 || fs.Popcount() == 0 {
		s.results.reset()
		return 0, nil
	}
	batchCap := exactScanBatchSize
	if pop := fs.Popcount(); pop < batchCap {
		batchCap = pop
	}
	s.ensureExactBuffers(batchCap)

	res := &s.results
	res.reset()

	hasDeleted := idx.deletedCount > 0
	deleted := idx.deleted
	ordsBuf := s.exactOrds[:batchCap]
	distsBuf := s.exactDists[:batchCap]
	foundBuf := s.exactFound[:batchCap]

	qf := query
	if idx.cfg.Metric == MetricCosine {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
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

	cur := uint32(0)
	for cur < count {
		n := 0
		for n < batchCap {
			ord, ok := fs.NextSet(cur)
			if !ok || ord >= count {
				cur = count
				break
			}
			cur = ord + 1
			if hasDeleted && (deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0 {
				continue
			}
			if filter != nil && !filter(idx.ordinals.MustExternalID(ord)) {
				continue
			}
			ordsBuf[n] = ord
			n++
		}
		if n == 0 {
			break
		}
		idx.scoreExactOrdinalsBatchPinned(qf, sumQ, ordsBuf[:n], distsBuf[:n], foundBuf[:n])
		for i := 0; i < n; i++ {
			if !foundBuf[i] {
				continue
			}
			d := distsBuf[i]
			ord := ordsBuf[i]
			if res.len() < k {
				res.push(ord, d)
			} else if d < res.topDist() {
				res.replaceTop(ord, d)
			}
		}
	}
	return res.len(), nil
}
