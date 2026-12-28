package sparsevec

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/idxutil"
)

const (
	sentinelDoc uint32 = math.MaxUint32
	// searchWinSize is the L1-resident docID window width (4096 * 4B = 16 KiB)
	// for SIMD Windowed Block-Max MaxScore accumulation.
	searchWinSize uint32 = 4096
)

// SearchScratch holds caller-owned reusable query staging buffers so warm
// SearchInto and SearchWithOptionsInto calls execute with 0 B/op, 0 allocs/op.
// A SearchScratch is not safe for concurrent use; give each goroutine its own
// instance or pool them externally.
type SearchScratch struct {
	cursors      []listCursor
	sealedLists  []postingList
	prefixMax    []float32
	winPrefixMax []float32
	actIdx       []uint32
	actMax       []float32
	scores       [searchWinSize]float32
	chunkMaxes   [searchWinSize >> 4]float32
	cands        []windowCand
	heap         []Hit
	hits         []Hit
}

// clearSealedRefs zeroes cursor and staged postingList headers across full
// backing-array capacity so a reused SearchScratch never retains mmap-aliasing
// slices after a sealed search returns.
func (s *SearchScratch) clearSealedRefs() {
	if cap(s.cursors) > 0 {
		clear(s.cursors[:cap(s.cursors)])
		s.cursors = s.cursors[:0]
	}
	if cap(s.sealedLists) > 0 {
		clear(s.sealedLists[:cap(s.sealedLists)])
		s.sealedLists = s.sealedLists[:0]
	}
}

// NewSearchScratch allocates a reusable SearchScratch sized for typical queries.
// sealedLists and cands are allocated lazily only when sealed queries or the
// deferred non-essential candidate path run.
func NewSearchScratch() *SearchScratch {
	return &SearchScratch{
		cursors:      make([]listCursor, 0, 128),
		prefixMax:    make([]float32, 0, 128),
		winPrefixMax: make([]float32, 0, 128),
		actIdx:       make([]uint32, 0, 128),
		actMax:       make([]float32, 0, 128),
		heap:         make([]Hit, 0, 64),
		hits:         make([]Hit, 0, 64),
	}
}

// Search finds the top-k highest inner-product documents matching query using
// exact SIMD Windowed Block-Max MaxScore / WAND retrieval.
func (idx *SparseIndex) Search(query SparseVec, k int) ([]Hit, error) {
	scratch := NewSearchScratch()
	hits, err := idx.SearchInto(query, k, nil, scratch)
	if err != nil {
		return nil, err
	}
	out := make([]Hit, len(hits))
	copy(out, hits)
	return out, nil
}

// SearchInto finds the top-k highest inner-product documents matching query
// (and optional filter) using exact SIMD Windowed Block-Max MaxScore / WAND
// retrieval. The returned slice aliases scratch.hits and executes with
// 0 B/op, 0 allocs/op once scratch is warmed up and filter does not escape.
func (idx *SparseIndex) SearchInto(query SparseVec, k int, filter func(docID uint64) bool, scratch *SearchScratch) ([]Hit, error) {
	return idx.SearchWithOptionsInto(query, k, filter, SearchOptions{}, scratch)
}

// ResolveOrdinal resolves an external uint64 docID to its live dense uint32
// ordinal in O(1), returning (0, false) if absent or tombstoned.
func (idx *SparseIndex) ResolveOrdinal(docID uint64) (uint32, bool) {
	if idx == nil {
		return 0, false
	}
	idx.mu.RLock()
	ord, ok := idx.docIDToInternal.Get(docID)
	idx.mu.RUnlock()
	return ord, ok
}

// WithOrdinalView invokes fn under a shared RLock with read-only views of the
// index's dense external DocID table and tombstone bitset (nil when no
// tombstones exist) without copying. Callers must not retain the slices after
// fn returns.
func (idx *SparseIndex) WithOrdinalView(fn func(extIDs []uint64, deleted []uint64) error) error {
	if idx == nil || fn == nil {
		return nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	var del []uint64
	if idx.deletedCount > 0 {
		del = idx.deleted
	}
	return fn(idx.docIDs, del)
}

// OrdinalSnapshot returns copies of idx's dense external DocID table and
// tombstone bitmap under RLock for canonical ordinal-space verification.
func (idx *SparseIndex) OrdinalSnapshot() (extIDs []uint64, deleted []uint64) {
	if idx == nil {
		return nil, nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	extIDs = make([]uint64, len(idx.docIDs))
	copy(extIDs, idx.docIDs)
	if idx.deletedCount > 0 && len(idx.deleted) > 0 {
		words := (len(idx.docIDs) + 63) / 64
		if words > len(idx.deleted) {
			words = len(idx.deleted)
		}
		deleted = make([]uint64, words)
		copy(deleted, idx.deleted[:words])
	}
	return extIDs, deleted
}

// SearchWithOptionsInto finds the top-k highest inner-product documents matching
// query using SIMD Windowed Block-Max MaxScore / WAND with configurable
// Seismic / BMW-alpha pruning options. Warm calls execute with 0 B/op, 0 allocs/op.
func (idx *SparseIndex) SearchWithOptionsInto(query SparseVec, k int, filter func(docID uint64) bool, opts SearchOptions, scratch *SearchScratch) ([]Hit, error) {
	return idx.SearchFilterSetWithOptionsInto(query, k, nil, filter, opts, scratch)
}

// SearchFilterSetInto finds the top-k highest inner-product documents whose
// dense ordinals are set in fs (or all live documents when fs == nil), pushing
// fs directly into the 4096-doc window loop and 128-doc block skipper at
// 0 B/op, 0 allocs/op on warm calls.
func (idx *SparseIndex) SearchFilterSetInto(query SparseVec, k int, fs *filterset.FilterSet, scratch *SearchScratch) ([]Hit, error) {
	return idx.SearchFilterSetWithOptionsInto(query, k, fs, nil, SearchOptions{}, scratch)
}

// SearchFilterSetWithOptionsInto runs Block-Max MaxScore / WAND search pushing
// fs into the 4096-doc window loop alongside optional legacy filter and opts.
func (idx *SparseIndex) SearchFilterSetWithOptionsInto(query SparseVec, k int, fs *filterset.FilterSet, filter func(docID uint64) bool, opts SearchOptions, scratch *SearchScratch) ([]Hit, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	if query.Dim != idx.cfg.Dim {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrDimMismatch, query.Dim, idx.cfg.Dim)
	}
	if len(query.Indices) != len(query.Values) {
		return nil, ErrInvalidSparseVec
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	scratch.hits = scratch.hits[:0]
	numDocs := uint32(len(idx.docIDs))
	if int(numDocs)-idx.deletedCount <= 0 || len(query.Indices) == 0 || (fs != nil && fs.Popcount() == 0) {
		return scratch.hits, nil
	}

	cursors := scratch.cursors[:0]
	queryHasNeg := false
	var totalQMass float32

	for i, termID := range query.Indices {
		qv := query.Values[i]
		if qv == 0 {
			continue
		}
		if !isFiniteF32(qv) {
			return nil, ErrInvalidValue
		}
		if qv < 0 {
			queryHasNeg = true
		}
		pl := idx.lookupListLocked(termID)
		if pl == nil || len(pl.docIDs) == 0 {
			continue
		}
		var c listCursor
		c.init(pl, qv)
		cursors = append(cursors, c)
		if qv > 0 {
			totalQMass += qv
		}
	}
	scratch.cursors = cursors

	return searchCursorsInto(
		numDocs,
		idx.docIDs,
		idx.deleted,
		idx.deletedCount > 0,
		idx.quant,
		idx.hasNegative,
		queryHasNeg,
		totalQMass,
		k,
		fs,
		filter,
		opts,
		scratch,
	), nil
}

// searchCursorsInto executes SIMD Windowed Block-Max MaxScore/WAND (or exact
// signed DAAT when negative weights exist) over scratch.cursors with 0 allocs/op.
// Shared identically by SparseIndex and SealedIndexV2 to guarantee exact parity.
func searchCursorsInto(
	numDocs uint32,
	docIDs []uint64,
	deleted []uint64,
	hasDeleted bool,
	quant Quantization,
	hasNegative bool,
	queryHasNeg bool,
	totalQMass float32,
	k int,
	fs *filterset.FilterSet,
	filter func(docID uint64) bool,
	opts SearchOptions,
	scratch *SearchScratch,
) []Hit {
	defer scratch.clearSealedRefs()
	cursors := scratch.cursors
	if len(cursors) == 0 || (fs != nil && fs.Popcount() == 0) {
		return scratch.hits
	}

	// If index or query has negative weights, upper-bound pruning is invalid;
	// run exact DAAT accumulation with 0 allocs.
	if hasNegative || queryHasNeg {
		return searchExactSignedCursors(docIDs, deleted, hasDeleted, quant, k, fs, filter, scratch)
	}

	// Optional Seismic-style query term pruning (QueryMassCut / MaxQueryTerms).
	if (opts.QueryMassCut > 0 && opts.QueryMassCut < 1.0) || (opts.MaxQueryTerms > 0 && opts.MaxQueryTerms < len(cursors)) {
		sortCursorsByQValDesc(cursors)
		keep := len(cursors)
		if opts.MaxQueryTerms > 0 && opts.MaxQueryTerms < keep {
			keep = opts.MaxQueryTerms
		}
		if opts.QueryMassCut > 0 && opts.QueryMassCut < 1.0 && totalQMass > 0 {
			targetMass := totalQMass * opts.QueryMassCut
			var acc float32
			cut := 0
			for cut < keep {
				acc += cursors[cut].qVal
				cut++
				if acc >= targetMass {
					break
				}
			}
			keep = cut
		}
		if keep < 1 {
			keep = 1
		}
		cursors = cursors[:keep]
		scratch.cursors = cursors
	}

	// Sort cursors ascending by global upper bound (listMax = qVal * maxWeight)
	// for MaxScore partitioning into non-essential [0..nonEss) and essential [nonEss..T).
	sortCursorsByListMaxAsc(cursors)

	T := len(cursors)
	if cap(scratch.prefixMax) < T {
		scratch.prefixMax = make([]float32, T)
	}
	if cap(scratch.winPrefixMax) < T {
		scratch.winPrefixMax = make([]float32, T)
	}
	prefixMax := scratch.prefixMax[:T]
	winPrefixMax := scratch.winPrefixMax[:T]
	var runMax float32
	for i := 0; i < T; i++ {
		runMax += cursors[i].listMax
		prefixMax[i] = runMax
	}

	alpha := opts.PruningFactor
	if !(alpha > 0 && alpha <= 1.0) {
		alpha = 1.0
	}

	heap := scratch.heap[:0]

	nonEss := 0
	var pruneThresh float32

	for nonEss < T {
		// Jump directly to the earliest docID among essential lists (skips empty docID gaps).
		wStart := sentinelDoc
		for i := nonEss; i < T; i++ {
			if d := cursors[i].curDoc; d < wStart {
				wStart = d
			}
		}
		if wStart == sentinelDoc {
			break
		}
		if fs != nil {
			// 4096-doc (64-word) window filter check + filter-as-lead-cursor leapfrog:
			// find the first surviving ordinal >= wStart. If none exists, stop;
			// if the entire window (or at least one full block) has zero survivors,
			// advance essential cursors directly to nextSet and leapfrog.
			nextSet, ok := fs.NextSet(wStart)
			if !ok || nextSet >= numDocs {
				break
			}
			if nextSet-wStart >= BlockSize {
				for i := nonEss; i < T; i++ {
					if cursors[i].curDoc < nextSet {
						cursors[i].advanceGE(nextSet)
					}
				}
				continue
			}
			wStart = nextSet
		}
		wEnd := wStart + searchWinSize
		if wEnd < wStart || wEnd > numDocs {
			wEnd = numDocs
		}
		winLen := int(wEnd - wStart)
		winNonEss := nonEss

		// Compute tight per-window Block-Max upper bounds for non-essential lists,
		// keeping only lists that actually overlap [wStart, wEnd) sorted by
		// window-local upper bound ascending (so the heaviest active lists are
		// checked first during candidate refinement).
		var winNonEssMax float32
		if cap(scratch.actIdx) < winNonEss {
			scratch.actIdx = make([]uint32, winNonEss)
		}
		if cap(scratch.actMax) < winNonEss {
			scratch.actMax = make([]float32, winNonEss)
		}
		actIdx := scratch.actIdx[:0]
		actMax := scratch.actMax[:0]
		if winNonEss > 0 {
			for i := 0; i < winNonEss; i++ {
				wm := cursors[i].windowMaxUpper(wStart, wEnd)
				if wm > 0 {
					actIdx = append(actIdx, uint32(i))
					actMax = append(actMax, wm)
				}
			}
			nAct := len(actIdx)
			for i := 1; i < nAct; i++ {
				km := actMax[i]
				ki := actIdx[i]
				j := i - 1
				for j >= 0 && actMax[j] > km {
					actMax[j+1] = actMax[j]
					actIdx[j+1] = actIdx[j]
					j--
				}
				actMax[j+1] = km
				actIdx[j+1] = ki
			}
			for i := 0; i < nAct; i++ {
				winNonEssMax += actMax[i]
				winPrefixMax[i] = winNonEssMax
			}
		}
		nActive := len(actIdx)
		if len(heap) == k && pruneThresh > 0 {
			var winEssMax float32
			pruned := true
			for i := winNonEss; i < T; i++ {
				winEssMax += cursors[i].windowMaxUpper(wStart, wEnd)
				if winEssMax+winNonEssMax > pruneThresh {
					pruned = false
					break
				}
			}
			if pruned {
				for i := winNonEss; i < T; i++ {
					cursors[i].advanceGE(wEnd)
				}
				continue
			}
		}

		scores := scratch.scores[:winLen]

		// Adaptive Windowed Strategy:
		// If deferring non-essential lists yields a strong SIMD cutoff, scatter
		// ONLY essential lists and refine the few surviving candidates against
		// active non-essential lists. Otherwise (including weak cutoffs where
		// candidate refinement via gallopGE costs more than sequential L1 scatter),
		// scatter ALL lists in one L1-hot pass and extract top-K via SIMD
		// dynamic-threshold scanning with zero binary searches.
		if nActive == 0 || len(heap) < k || pruneThresh <= winNonEssMax ||
			(pruneThresh-winNonEssMax)*3 < pruneThresh {
			var blkSkipEps float32
			if alpha < 1.0 && len(heap) == k && pruneThresh > 0 {
				// Bounded per-term Seismic block-max threshold: guarantees total
				// skipped mass across all T terms <= (1-alpha)*heapRoot.
				blkSkipEps = (1.0 - alpha) * heap[0].Score / float32(T)
			}
			if fs == nil {
				for i := 0; i < T; i++ {
					cursors[i].scatterWindowFiltered(wStart, wEnd, scores, quant, blkSkipEps)
				}
			} else {
				for i := 0; i < T; i++ {
					cursors[i].scatterWindowFilterSet(wStart, wEnd, scores, quant, blkSkipEps, fs)
				}
			}

			// Dynamic-threshold SIMD top-K scan over L1-resident scores[0..winLen):
			// one vectorized pass computes all 16-doc chunk maxima in ~120ns, then
			// raises liveCut as heap[0].Score climbs while zeroing scores in-place!
			var liveCut float32
			if len(heap) == k {
				liveCut = heap[0].Score
			}
			numChunks := winLen >> 4
			chunkMaxes := scratch.chunkMaxes[:numChunks]
			chunkMaxes16Impl(scores, chunkMaxes)
			for cIdx := 0; cIdx < numChunks; cIdx++ {
				m := chunkMaxes[cIdx]
				if m > 0 {
					base := cIdx << 4
					chunk := scores[base : base+16 : base+16]
					if m >= liveCut {
						for j := 0; j < 16; j++ {
							s := chunk[j]
							if s <= 0 {
								continue
							}
							if len(heap) == k && s < liveCut {
								continue
							}
							doc := wStart + uint32(base+j)
							if hasDeleted && (deleted[doc>>6]&(uint64(1)<<(doc&63))) != 0 {
								continue
							}
							if fs != nil && !fs.Has(doc) {
								continue
							}
							if filter != nil && !filter(docIDs[doc]) {
								continue
							}
							candHit := Hit{DocID: docIDs[doc], Score: s}
							if len(heap) < k {
								heap = idxutil.NaNLast.Push(heap, candHit)
								if len(heap) == k {
									liveCut = heap[0].Score
									pruneThresh = computePruneThresh(liveCut, alpha)
								}
							} else if idxutil.NaNLast.Better(candHit, heap[0]) {
								idxutil.NaNLast.ReplaceRoot(heap, candHit)
								liveCut = heap[0].Score
								pruneThresh = computePruneThresh(liveCut, alpha)
							}
						}
					}
					*(*[16]float32)(chunk) = [16]float32{}
				} else if m != 0 || m != m {
					base := cIdx << 4
					*(*[16]float32)(scores[base : base+16 : base+16]) = [16]float32{}
				}
			}
			for i := numChunks << 4; i < winLen; i++ {
				s := scores[i]
				if s == 0 {
					continue
				}
				scores[i] = 0
				if len(heap) == k && s < liveCut {
					continue
				}
				doc := wStart + uint32(i)
				if hasDeleted && (deleted[doc>>6]&(uint64(1)<<(doc&63))) != 0 {
					continue
				}
				if fs != nil && !fs.Has(doc) {
					continue
				}
				if filter != nil && !filter(docIDs[doc]) {
					continue
				}
				candHit := Hit{DocID: docIDs[doc], Score: s}
				if len(heap) < k {
					heap = idxutil.NaNLast.Push(heap, candHit)
					if len(heap) == k {
						liveCut = heap[0].Score
						pruneThresh = computePruneThresh(liveCut, alpha)
					}
				} else if idxutil.NaNLast.Better(candHit, heap[0]) {
					idxutil.NaNLast.ReplaceRoot(heap, candHit)
					liveCut = heap[0].Score
					pruneThresh = computePruneThresh(liveCut, alpha)
				}
			}
		} else {
			// Deferred non-essential path (tight positive essCutoff > 0).
			var blkSkipEps float32
			if alpha < 1.0 && pruneThresh > 0 {
				blkSkipEps = (1.0 - alpha) * heap[0].Score / float32(T)
			}
			if fs == nil {
				for i := winNonEss; i < T; i++ {
					cursors[i].scatterWindowFiltered(wStart, wEnd, scores, quant, blkSkipEps)
				}
			} else {
				for i := winNonEss; i < T; i++ {
					cursors[i].scatterWindowFilterSet(wStart, wEnd, scores, quant, blkSkipEps, fs)
				}
			}

			essCutoff := pruneThresh - winNonEssMax
			if essCutoff != essCutoff {
				essCutoff = 0
			}
			if cap(scratch.cands) < winLen {
				scratch.cands = make([]windowCand, 0, searchWinSize)
			}
			cands := collectCandsImpl(scores, essCutoff, scratch.cands[:0])
			scratch.cands = cands

			for ci := range cands {
				doc := wStart + cands[ci].off
				if hasDeleted && (deleted[doc>>6]&(uint64(1)<<(doc&63))) != 0 {
					continue
				}
				if fs != nil && !fs.Has(doc) {
					continue
				}
				if filter != nil && !filter(docIDs[doc]) {
					continue
				}

				score := cands[ci].score
				if score+winNonEssMax <= pruneThresh {
					continue
				}
				skipDoc := false
				for j := nActive - 1; j >= 0; j-- {
					var remWinUpper float32
					if j > 0 {
						remWinUpper = winPrefixMax[j-1]
					}
					if score+winPrefixMax[j] <= pruneThresh {
						skipDoc = true
						break
					}
					c := &cursors[actIdx[j]]
					var blkMax float32
					if c.curDoc == sentinelDoc || doc < c.curDoc {
						blkMax = 0
					} else if doc > c.curBlockMaxDoc {
						blkMax = c.blockUpperAt(doc)
					} else {
						blkMax = c.qVal * c.pl.blockMaxW[c.blkIdx]
					}
					if blkMax == 0 {
						if score+remWinUpper <= pruneThresh {
							skipDoc = true
							break
						}
						continue
					}
					if score+blkMax+remWinUpper <= pruneThresh {
						skipDoc = true
						break
					}
					if doc == c.curDoc {
						score += c.curScore(quant)
					} else if c.seekInCurrentBlock(doc) {
						score += c.curScore(quant)
					}
				}
				if skipDoc {
					continue
				}

				candHit := Hit{DocID: docIDs[doc], Score: score}
				if idxutil.NaNLast.Better(candHit, heap[0]) {
					idxutil.NaNLast.ReplaceRoot(heap, candHit)
					pruneThresh = computePruneThresh(heap[0].Score, alpha)
				}
			}
		}

		// Promote newly non-essential lists at window boundary (after all current
		// window candidates are finished so no list is ever double-counted).
		if len(heap) == k {
			for nonEss < T && prefixMax[nonEss] <= pruneThresh {
				nonEss++
			}
		}
	}

	scratch.heap = heap[:0]
	scratch.hits = idxutil.NaNLast.DrainInto(scratch.hits, heap)
	return scratch.hits
}

// searchExactSignedCursors runs exact DAAT accumulation across all matching
// lists without upper-bound pruning when negative weights are present.
func searchExactSignedCursors(docIDs []uint64, deleted []uint64, hasDeleted bool, quant Quantization, k int, fs *filterset.FilterSet, filter func(docID uint64) bool, scratch *SearchScratch) []Hit {
	cursors := scratch.cursors
	T := len(cursors)
	heap := scratch.heap[:0]

	for {
		candDoc := sentinelDoc
		for i := 0; i < T; i++ {
			if d := cursors[i].curDoc; d < candDoc {
				candDoc = d
			}
		}
		if candDoc == sentinelDoc {
			break
		}
		if fs != nil && !fs.Has(candDoc) {
			nextSet, ok := fs.NextSet(candDoc)
			if !ok {
				break
			}
			for i := 0; i < T; i++ {
				if cursors[i].curDoc < nextSet {
					cursors[i].advanceGE(nextSet)
				}
			}
			continue
		}
		var score float32
		for i := 0; i < T; i++ {
			if cursors[i].curDoc == candDoc {
				score += cursors[i].curScore(quant)
				cursors[i].next()
			}
		}
		if hasDeleted && (deleted[candDoc>>6]&(uint64(1)<<(candDoc&63))) != 0 {
			continue
		}
		if filter != nil && !filter(docIDs[candDoc]) {
			continue
		}
		candHit := Hit{DocID: docIDs[candDoc], Score: score}
		if len(heap) < k {
			heap = idxutil.NaNLast.Push(heap, candHit)
		} else if idxutil.NaNLast.Better(candHit, heap[0]) {
			idxutil.NaNLast.ReplaceRoot(heap, candHit)
		}
	}
	scratch.heap = heap[:0]
	scratch.hits = idxutil.NaNLast.DrainInto(scratch.hits, heap)
	return scratch.hits
}

func computePruneThresh(heapRoot float32, alpha float32) float32 {
	if heapRoot <= 0 || heapRoot != heapRoot {
		return 0
	}
	if alpha >= 1.0 {
		// Small conservative margin prevents float32 accumulation rounding from
		// skipping any true top-K hit or boundary tie.
		return heapRoot * (1.0 - 1e-5)
	}
	res := heapRoot / alpha
	if math.IsInf(float64(res), 1) {
		return math.MaxFloat32
	}
	return res
}

func sortCursorsByListMaxAsc(c []listCursor) {
	for i := 1; i < len(c); i++ {
		key := c[i]
		j := i - 1
		for j >= 0 && c[j].listMax > key.listMax {
			c[j+1] = c[j]
			j--
		}
		c[j+1] = key
	}
}

func sortCursorsByQValDesc(c []listCursor) {
	for i := 1; i < len(c); i++ {
		key := c[i]
		j := i - 1
		for j >= 0 && c[j].qVal < key.qVal {
			c[j+1] = c[j]
			j--
		}
		c[j+1] = key
	}
}
