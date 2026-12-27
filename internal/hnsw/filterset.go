package hnsw

import (
	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/idxutil"
	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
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
	ord, ok := idx.idToNode.Get(docID)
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

	idx.scoreOrdinals(query, ordinals, scratch, outDists, outFound)
	return nil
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
	if fs != nil && fs.Popcount() == 0 {
		return dst[:0], nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.searchDocs(query, k, ef, idx.docIDs, fs, filter, opts, false, scratch, dst), nil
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
	if fs != nil && fs.Popcount() == 0 {
		return dst[:0], nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.searchOrdinals(query, k, ef, idx.docIDs, fs, nil, opts, scratch, dst), nil
}

func (idx *searchGraph) exactScanFilterSet(
	query []float32,
	docIDs []uint64,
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
	batchCap := min(exactScanBatchSize, fs.Popcount())
	s.ensureExactBuffers(batchCap)

	qf, sumQ := idx.prepareExactQuery(query, s)
	res := &s.results
	res.reset()

	hasDeleted := idx.deletedCount > 0
	deleted := idx.deleted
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
		idx.scoreExactOrdinals(qf, sumQ, ordsBuf[:n], distsBuf[:n], foundBuf[:n])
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
	if idx == nil {
		return storeio.ErrSealedClosed
	}
	return sealed.WithOrdinalView(idx.container, &idx.ordinals, idx.deleted, idx.deletedCount, fn)
}

// OrdinalSnapshot returns defensive copies of the sealed index's dense
// ordinal-to-external-ID table and tombstone bitset (nil when no tombstones
// exist) while pinned, so callers never retain mmap-aliasing slices.
func (idx *SealedIndexV2) OrdinalSnapshot() (extIDs []uint64, deleted []uint64) {
	if idx == nil {
		return nil, nil
	}
	return sealed.OrdinalSnapshot(idx.container, &idx.ordinals, idx.deleted, idx.deletedCount)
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
	return m.Get(docID)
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
	if idxutil.IdentityIDs(extIDs) {
		idx.idMode.Store(1)
		return 1
	}
	// A duplicate leaves the reverse map unpublished. ResolveOrdinal then
	// fails closed, while an explicit BuildDocIDLookup reports the duplicate.
	idx.buildDocIDLookupLocked(extIDs)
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
	return idx.searchDocs(query, k, ef, idx.ordinals.ExternalIDs(), fs, filter, opts, false, scratch, dst), nil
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
	return idx.searchOrdinals(query, k, ef, idx.ordinals.ExternalIDs(), fs, nil, opts, scratch, dst), nil
}
