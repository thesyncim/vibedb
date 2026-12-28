package hybrid

import (
	"github.com/thesyncim/vibedb/internal/memlife"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/idxutil"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// DocFilter restricts filtered hybrid retrieval using zero-allocation bitmap
// lookups. When multiple fields are set, a document must match all of them
// (logical AND intersection).
type DocFilter struct {
	// FilterSet restricts candidates to dense ordinals/docIDs set in the bitset.
	FilterSet *filterset.FilterSet
	// Roaring restricts candidates to uint32 docIDs contained in the Roaring bitmap.
	Roaring *storeio.RoaringView
	// DocBitset restricts candidates to docIDs with bit (id&63) set in DocBitset[id>>6].
	DocBitset []uint64
}

// HasAny reports whether at least one filter constraint is configured.
func (f DocFilter) HasAny() bool {
	return f.FilterSet != nil || f.Roaring != nil || f.DocBitset != nil
}

// IsEmpty reports whether any configured filter provably matches zero documents.
func (f DocFilter) IsEmpty() bool {
	if f.FilterSet != nil && f.FilterSet.IsEmpty() {
		return true
	}
	if f.Roaring != nil && f.Roaring.Count() == 0 {
		return true
	}
	if f.DocBitset != nil {
		for _, w := range f.DocBitset {
			if w != 0 {
				return false
			}
		}
		return true
	}
	return false
}

// Allows reports whether docID satisfies every active filter constraint.
func (f DocFilter) Allows(docID uint64) bool {
	if f.FilterSet != nil && !f.FilterSet.HasUint64(docID) {
		return false
	}
	if f.Roaring != nil {
		if docID > math.MaxUint32 || !f.Roaring.Contains(uint32(docID)) {
			return false
		}
	}
	if f.DocBitset != nil {
		wi := docID >> 6
		if wi >= uint64(len(f.DocBitset)) {
			return false
		}
		if f.DocBitset[wi]&(uint64(1)<<uint(docID&63)) == 0 {
			return false
		}
	}
	return true
}

// FilteredFusionEngine unifies RaBitQ-ex dense FastScan (*hnsw.RaBitQExStore or
// *hnsw.IVFRaBitQEx), BP128 BM25 full-text (*pgfts.BP128Index), and BP128-backed
// sparse vector WAND (SparseSearcher) into a single zero-allocation filtered
// hybrid RRF / weighted linear fusion pipeline.
type FilteredFusionEngine struct {
	RaBitQ    *hnsw.RaBitQExStore
	IVFRaBitQ *hnsw.IVFRaBitQEx
	BM25      *pgfts.BP128Index
	Sparse    SparseSearcher
}

// FilteredFusionQuery configures one filtered multi-signal fusion request.
type FilteredFusionQuery struct {
	// Dense query vector (used when RaBitQ or IVFRaBitQ is attached).
	Dense []float32
	// IVFNProbe controls coarse cluster probes for IVFRaBitQ (0 probes all lists).
	IVFNProbe int
	// Sparse lexical vector (used when Engine.Sparse is attached).
	Sparse        sparsevec.SparseVec
	SparseOptions sparsevec.SearchOptions
	// BM25Query is a pre-parsed pgfts query (used when Engine.BM25 is attached).
	BM25Query *pgfts.TSQuery
	// BM25FilterFetchK optionally overrides candidate over-fetch when filtering
	// BP128 BM25 postings (0 defaults to min(NumDocs, max(BM25K*8, 256))).
	// Set to BM25.NumDocs() to guarantee exact full-corpus filtered BM25 recall
	// under highly selective filters.
	BM25FilterFetchK int

	// Filter restricts all stages via zero-allocation bitmap intersection.
	Filter DocFilter

	// Per-stage candidate counts (0 defaults to max(TopK*4, 64)).
	DenseK  int
	SparseK int
	BM25K   int
	TopK    int

	// Fusion settings.
	Fusion       FusionMode
	ScoreNorm    ScoreNorm
	KRRf         float32 // default DefaultRRFK (60)
	DenseWeight  float32
	SparseWeight float32
	BM25Weight   float32
}

// flatFilterMaxWords caps the materialized pointer-free word bitset scratch at
// 32 KiB (262,144 docs). Larger sparse Roaring bitmaps fall back seamlessly to
// DocFilter.Allows so memory stays strictly bounded.
const flatFilterMaxWords = 4096

// FilteredFusionScratch holds reusable flat buffers so warm SearchInto calls
// execute with 0 B/op, 0 allocs/op. Not safe for concurrent use by multiple
// goroutines; use AcquireFilteredFusionScratch / ReleaseFilteredFusionScratch
// for pooled concurrent access.
type FilteredFusionScratch struct {
	rbqQuery      hnsw.RaBitQExQuery
	rbqDists      []float32
	rbqIDs        []int
	rbqTopDists   []float32
	rbqIVFScratch hnsw.IVFRaBitQExScratch
	rbqIVFOut     []hnsw.SearchResult

	bm25Scratch pgfts.BP128Scratch
	bm25Hits    []pgfts.BM25Hit

	sparseScratch *sparsevec.SearchScratch

	fuseScratch  *FuseScratch
	roaringIDs   []uint32
	filterWords  []uint64
	activeWords  []uint64
	hasFastWords bool
	denseHeap    []Hit
	listBufs     [3][]Hit
	stageLists   [][]Hit
	stageWeights []float32

	// Pre-bound closure avoids per-query heap escape when passing a filter to
	// IVFRaBitQ.SearchInto or SparseSearcher.
	activeFilter DocFilter
	filterFn     func(docID uint64) bool
}

// NewFilteredFusionScratch allocates a reusable FilteredFusionScratch sized for
// typical multi-signal filtered top-K queries.
func NewFilteredFusionScratch() *FilteredFusionScratch {
	sc := &FilteredFusionScratch{
		rbqIDs:        make([]int, 0, 128),
		rbqTopDists:   make([]float32, 0, 128),
		rbqIVFOut:     make([]hnsw.SearchResult, 0, 128),
		bm25Hits:      make([]pgfts.BM25Hit, 0, 256),
		sparseScratch: sparsevec.NewSearchScratch(),
		fuseScratch:   NewFuseScratch(),
		roaringIDs:    make([]uint32, 0, 256),
		filterWords:   make([]uint64, 0, 128),
		denseHeap:     make([]Hit, 0, 128),
		listBufs: [3][]Hit{
			make([]Hit, 0, 128),
			make([]Hit, 0, 128),
			make([]Hit, 0, 128),
		},
		stageLists:   make([][]Hit, 0, 3),
		stageWeights: make([]float32, 0, 3),
	}
	sc.filterFn = sc.allowActive
	return sc
}

func (sc *FilteredFusionScratch) allowActive(docID uint64) bool {
	if sc.hasFastWords {
		wi := docID >> 6
		if wi >= uint64(len(sc.activeWords)) {
			return false
		}
		return sc.activeWords[wi]&(uint64(1)<<uint(docID&63)) != 0
	}
	return sc.activeFilter.Allows(docID)
}

// prepareFastFilter compiles q.Filter into a reusable pointer-free []uint64
// bitmap when beneficial (any RoaringView or multi-bitmap intersection bounded
// within flatFilterMaxWords*64 docs), turning per-candidate Roaring lookups
// across all 3 stages into a single L1 word load. Returns empty=true when the
// compiled intersection provably matches zero documents.
func (sc *FilteredFusionScratch) prepareFastFilter(f DocFilter) (empty bool) {
	sc.activeFilter = f
	sc.hasFastWords = false
	sc.activeWords = nil
	if !f.HasAny() {
		return false
	}
	if f.Roaring == nil {
		// Single FilterSet or DocBitset already supports O(1) word access.
		if f.FilterSet != nil && f.DocBitset != nil {
			fsWords := f.FilterSet.Words()
			nWords := len(fsWords)
			if maxW := (int(f.FilterSet.MaxOrd()) + 63) >> 6; maxW < nWords {
				nWords = maxW
			}
			if len(f.DocBitset) < nWords {
				nWords = len(f.DocBitset)
			}
			if nWords == 0 {
				return true
			}
			if nWords <= flatFilterMaxWords {
				if cap(sc.filterWords) < nWords {
					sc.filterWords = make([]uint64, nWords)
				} else {
					sc.filterWords = sc.filterWords[:nWords]
				}
				var any uint64
				for i := range nWords - 1 {
					w := fsWords[i] & f.DocBitset[i]
					sc.filterWords[i] = w
					any |= w
				}
				last := fsWords[nWords-1] & f.DocBitset[nWords-1]
				if rem := f.FilterSet.MaxOrd() & 63; rem != 0 && uint64(nWords)<<6 > uint64(f.FilterSet.MaxOrd()) {
					last &= (uint64(1) << rem) - 1
				}
				sc.filterWords[nWords-1] = last
				any |= last
				if any == 0 {
					return true
				}
				sc.activeWords = sc.filterWords
				sc.hasFastWords = true
			}
		}
		return false
	}

	// RoaringView present: decode once instead of calling efContainsU16 per doc
	// across dense, sparse, and BM25 stages.
	const maxDocExclusive = uint64(flatFilterMaxWords) << 6
	var otherLimit uint64 = math.MaxUint64
	if f.FilterSet != nil {
		if mo := uint64(f.FilterSet.MaxOrd()); mo < otherLimit {
			otherLimit = mo
		}
	}
	if f.DocBitset != nil {
		if bsLen := uint64(len(f.DocBitset)) << 6; bsLen < otherLimit {
			otherLimit = bsLen
		}
	}

	ids := f.Roaring.AppendIDsInto(sc.roaringIDs[:0])
	sc.roaringIDs = ids
	if len(ids) == 0 {
		return true
	}
	if otherLimit != math.MaxUint64 {
		// Trim only against the true upper bound enforced by FilterSet/DocBitset.
		n := len(ids)
		for n > 0 && uint64(ids[n-1]) >= otherLimit {
			n--
		}
		if n == 0 {
			return true
		}
		ids = ids[:n]
	}
	maxID := uint64(ids[len(ids)-1])
	if maxID >= maxDocExclusive {
		return false
	}
	nWords := int(maxID>>6) + 1
	if cap(sc.filterWords) < nWords {
		sc.filterWords = make([]uint64, nWords)
	} else {
		sc.filterWords = sc.filterWords[:nWords]
		clear(sc.filterWords)
	}
	words := sc.filterWords
	for _, id := range ids {
		words[id>>6] |= uint64(1) << uint(id&63)
	}
	if f.FilterSet != nil {
		fsWords := f.FilterSet.Words()
		for i := range nWords {
			words[i] &= fsWords[i]
		}
		if rem := f.FilterSet.MaxOrd() & 63; rem != 0 && uint64(nWords)<<6 > uint64(f.FilterSet.MaxOrd()) {
			words[nWords-1] &= (uint64(1) << rem) - 1
		}
	}
	if f.DocBitset != nil {
		for i := range nWords {
			words[i] &= f.DocBitset[i]
		}
	}
	var any uint64
	for _, w := range words {
		any |= w
	}
	if any == 0 {
		return true
	}
	sc.activeWords = words
	sc.hasFastWords = true
	return false
}

const (
	maxPooledFusionDists  = 16384
	maxPooledFusionHits   = 4096
	maxPooledFusionStages = 8
)

func (sc *FilteredFusionScratch) resetForPool() bool {
	sc.activeFilter = DocFilter{}
	sc.activeWords = nil
	sc.hasFastWords = false
	sc.rbqDists = memlife.ReuseCap(sc.rbqDists, maxPooledFusionDists)
	sc.rbqIDs = memlife.ReuseCap(sc.rbqIDs, maxPooledFusionHits)
	sc.rbqTopDists = memlife.ReuseCap(sc.rbqTopDists, maxPooledFusionHits)
	sc.rbqIVFOut = memlife.ReuseCap(sc.rbqIVFOut, maxPooledFusionHits)
	sc.bm25Hits = memlife.ReuseCap(sc.bm25Hits, maxPooledFusionHits)
	sc.roaringIDs = memlife.ReuseCap(sc.roaringIDs, maxPooledFusionHits)
	sc.filterWords = memlife.ReuseCap(sc.filterWords, flatFilterMaxWords)
	sc.denseHeap = memlife.ReuseCap(sc.denseHeap, maxPooledFusionHits)
	sc.stageLists = memlife.ResetSlice(sc.stageLists, maxPooledFusionStages)
	sc.stageWeights = memlife.ReuseCap(sc.stageWeights, maxPooledFusionStages)
	return true
}

var filteredFusionScratchPool = memlife.NewPool(NewFilteredFusionScratch, (*FilteredFusionScratch).resetForPool)

// AcquireFilteredFusionScratch retrieves a reusable scratch from the pool.
func AcquireFilteredFusionScratch() *FilteredFusionScratch {
	return filteredFusionScratchPool.Get()
}

// ReleaseFilteredFusionScratch clears borrowed filter references and returns
// sc to the pool.
func ReleaseFilteredFusionScratch(sc *FilteredFusionScratch) {
	filteredFusionScratchPool.Put(sc)
}

// SearchInto executes the filtered multi-signal fusion query and returns up to
// q.TopK hits ordered descending by Score (ties broken by ascending DocID).
// The returned slice aliases sc's internal output buffer. Warm calls allocate
// 0 B/op, 0 allocs/op.
func (e *FilteredFusionEngine) SearchInto(q *FilteredFusionQuery, sc *FilteredFusionScratch) ([]Hit, error) {
	if q == nil || q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	if sc == nil {
		sc = AcquireFilteredFusionScratch()
		defer ReleaseFilteredFusionScratch(sc)
	}
	sc.fuseScratch.out = sc.fuseScratch.out[:0]
	if q.Filter.IsEmpty() {
		return sc.fuseScratch.out, nil
	}

	if sc.prepareFastFilter(q.Filter) {
		sc.activeFilter = DocFilter{}
		sc.activeWords = nil
		sc.hasFastWords = false
		return sc.fuseScratch.out, nil
	}
	defer func() {
		sc.activeFilter = DocFilter{}
		sc.activeWords = nil
		sc.hasFastWords = false
	}()

	defaultK := max(q.TopK*4, 64)
	denseK := q.DenseK
	if denseK <= 0 {
		denseK = defaultK
	}
	sparseK := q.SparseK
	if sparseK <= 0 {
		sparseK = defaultK
	}
	bm25K := q.BM25K
	if bm25K <= 0 {
		bm25K = defaultK
	}

	denseW := q.DenseWeight
	if denseW == 0 {
		denseW = 1.0
	}
	sparseW := q.SparseWeight
	if sparseW == 0 {
		sparseW = 1.0
	}
	bm25W := q.BM25Weight
	if bm25W == 0 {
		bm25W = 1.0
	}

	hasFilter := q.Filter.HasAny()
	var filterFn func(uint64) bool
	if hasFilter {
		filterFn = sc.filterFn
	}

	stageLists := sc.stageLists[:0]
	stageWeights := sc.stageWeights[:0]

	// Stage 1: Dense RaBitQ-ex FastScan (IVFRaBitQEx preferred when both set).
	if len(q.Dense) > 0 && (e.IVFRaBitQ != nil || e.RaBitQ != nil) {
		denseList := sc.listBufs[0][:0]
		if e.IVFRaBitQ != nil {
			res, err := e.IVFRaBitQ.SearchInto(q.Dense, q.IVFNProbe, denseK, filterFn, &sc.rbqIVFScratch, sc.rbqIVFOut[:0])
			if err != nil {
				return nil, err
			}
			sc.rbqIVFOut = res
			if cap(denseList) < len(res) {
				denseList = make([]Hit, len(res))
			} else {
				denseList = denseList[:len(res)]
			}
			for i, r := range res {
				denseList[i] = Hit{DocID: r.ID, Score: -r.Distance}
			}
		} else if e.RaBitQ.Len() > 0 {
			if err := e.RaBitQ.PrepareQueryInto(&sc.rbqQuery, q.Dense); err != nil {
				return nil, err
			}
			var bitset []uint64
			useDirectTopK := false
			switch {
			case sc.hasFastWords:
				bitset = sc.activeWords
				useDirectTopK = true
			case q.Filter.FilterSet != nil && q.Filter.Roaring == nil && q.Filter.DocBitset == nil:
				bitset = q.Filter.FilterSet.Words()
				useDirectTopK = true
			case q.Filter.DocBitset != nil && q.Filter.FilterSet == nil && q.Filter.Roaring == nil:
				bitset = q.Filter.DocBitset
				useDirectTopK = true
			case !hasFilter:
				useDirectTopK = true
			}
			if useDirectTopK {
				var ids []int
				var topDists []float32
				if bitset != nil {
					ids, topDists = e.RaBitQ.TopKBitsetInto(&sc.rbqQuery, bitset, denseK, sc.rbqIDs[:0], sc.rbqTopDists[:0])
				} else {
					ids, topDists = e.RaBitQ.TopKInto(&sc.rbqQuery, denseK, sc.rbqIDs[:0], sc.rbqTopDists[:0])
				}
				sc.rbqIDs = ids
				sc.rbqTopDists = topDists
				if cap(denseList) < len(ids) {
					denseList = make([]Hit, len(ids))
				} else {
					denseList = denseList[:len(ids)]
				}
				for i, id := range ids {
					denseList[i] = Hit{DocID: uint64(id), Score: -topDists[i]}
				}
			} else {
				dists := e.RaBitQ.BatchDistancesInto(sc.rbqDists, &sc.rbqQuery)
				sc.rbqDists = dists
				denseList, sc.roaringIDs = selectFilteredTopKFromDists(dists, q.Filter, hasFilter, denseK, sc.denseHeap[:0], denseList, sc.roaringIDs[:0])
				sc.denseHeap = sc.denseHeap[:0]
			}
		}
		sc.listBufs[0] = denseList
		if len(denseList) > 0 {
			stageLists = append(stageLists, denseList)
			stageWeights = append(stageWeights, denseW)
		}
	}

	// Stage 2: Sparse BP128-persisted WAND.
	// Always filter via external uint64 docID predicate so DocFilter matches
	// identically regardless of sparse internal ordinal assignment or deletes.
	if e.Sparse != nil && q.Sparse.NNZ() > 0 {
		hits, err := e.Sparse.SearchWithOptionsInto(q.Sparse, sparseK, filterFn, q.SparseOptions, sc.sparseScratch)
		if err != nil {
			return nil, err
		}
		sparseList := sc.listBufs[1][:0]
		if cap(sparseList) < len(hits) {
			sparseList = make([]Hit, len(hits))
		} else {
			sparseList = sparseList[:len(hits)]
		}
		for i, h := range hits {
			sparseList[i] = Hit{DocID: h.DocID, Score: h.Score}
		}
		sc.listBufs[1] = sparseList
		if len(sparseList) > 0 {
			stageLists = append(stageLists, sparseList)
			stageWeights = append(stageWeights, sparseW)
		}
	}

	// Stage 3: BP128 BM25 Block-Max WAND.
	if e.BM25 != nil && q.BM25Query != nil && e.BM25.NumDocs() > 0 {
		fetchK := bm25K
		if hasFilter {
			if q.BM25FilterFetchK > 0 {
				fetchK = q.BM25FilterFetchK
			} else {
				fetchK = max(bm25K*8, 256)
			}
			if n := e.BM25.NumDocs(); fetchK > n {
				fetchK = n
			}
		}
		var raw []pgfts.BM25Hit
		var err error
		if pgfts.SupportsExactBP128Query(q.BM25Query) {
			var exactOK bool
			raw, exactOK, err = e.BM25.SearchBM25ExactInto(q.BM25Query, fetchK, sc.bm25Hits[:0], &sc.bm25Scratch)
			if err == nil && !exactOK {
				raw, err = e.BM25.SearchBM25Into(q.BM25Query, fetchK, sc.bm25Hits[:0], &sc.bm25Scratch)
			}
		} else {
			raw, err = e.BM25.SearchBM25Into(q.BM25Query, fetchK, sc.bm25Hits[:0], &sc.bm25Scratch)
		}
		if err != nil {
			return nil, err
		}
		sc.bm25Hits = raw
		bm25List := sc.listBufs[2][:0]
		if cap(bm25List) < bm25K {
			bm25List = make([]Hit, 0, bm25K)
		}
		for _, h := range raw {
			id := uint64(h.DocID)
			if hasFilter && !sc.allowActive(id) {
				continue
			}
			bm25List = append(bm25List, Hit{DocID: id, Score: h.Score})
			if len(bm25List) == bm25K {
				break
			}
		}
		sc.listBufs[2] = bm25List
		if len(bm25List) > 0 {
			stageLists = append(stageLists, bm25List)
			stageWeights = append(stageWeights, bm25W)
		}
	}

	sc.stageLists = stageLists
	sc.stageWeights = stageWeights
	if len(stageLists) == 0 {
		return sc.fuseScratch.out, nil
	}

	if q.Fusion == FusionWeighted {
		return FuseWeightedInto(stageLists, stageWeights, q.ScoreNorm, q.TopK, sc.fuseScratch), nil
	}
	return FuseWeightedRRFInto(stageLists, stageWeights, q.KRRf, q.TopK, sc.fuseScratch), nil
}

func pushTopKFromBitset(heap []Hit, words []uint64, dists []float32, limit, k int) []Hit {
	for wi, w := range words {
		base := wi << 6
		if base >= limit {
			break
		}
		for w != 0 {
			bit := w & -w
			id := base + bits.TrailingZeros64(w)
			w ^= bit
			if id >= limit {
				break
			}
			item := Hit{DocID: uint64(id), Score: -dists[id]}
			if len(heap) < k {
				heap = idxutil.FloatOrder.Push(heap, item)
			} else if idxutil.FloatOrder.Better(item, heap[0]) {
				idxutil.FloatOrder.ReplaceRoot(heap, item)
			}
		}
	}
	return heap
}

// selectFilteredTopKFromDists picks the topK closest filtered documents from
// a dense distance slice (sim = -dist), maintaining deterministic ascending
// DocID tie-breaking with 0 B/op, 0 allocs/op warm.
func selectFilteredTopKFromDists(dists []float32, filter DocFilter, hasFilter bool, k int, heap, dst []Hit, roaringBuf []uint32) ([]Hit, []uint32) {
	if k <= 0 || len(dists) == 0 {
		return dst[:0], roaringBuf
	}
	if !hasFilter {
		for i, d := range dists {
			item := Hit{DocID: uint64(i), Score: -d}
			if len(heap) < k {
				heap = idxutil.FloatOrder.Push(heap, item)
			} else if idxutil.FloatOrder.Better(item, heap[0]) {
				idxutil.FloatOrder.ReplaceRoot(heap, item)
			}
		}
	} else if filter.FilterSet != nil && filter.Roaring == nil && filter.DocBitset == nil {
		limit := len(dists)
		if maxOrd := int(filter.FilterSet.MaxOrd()); uint64(filter.FilterSet.MaxOrd()) < uint64(limit) {
			limit = maxOrd
		}
		heap = pushTopKFromBitset(heap, filter.FilterSet.Words(), dists, limit, k)
	} else if filter.Roaring != nil && filter.FilterSet == nil && filter.DocBitset == nil {
		if filter.Roaring.Count()*4 < uint64(len(dists)) {
			roaringBuf = filter.Roaring.AppendIDsInto(roaringBuf[:0])
			for _, id32 := range roaringBuf {
				if uint64(id32) >= uint64(len(dists)) {
					break
				}
				item := Hit{DocID: uint64(id32), Score: -dists[id32]}
				if len(heap) < k {
					heap = idxutil.FloatOrder.Push(heap, item)
				} else if idxutil.FloatOrder.Better(item, heap[0]) {
					idxutil.FloatOrder.ReplaceRoot(heap, item)
				}
			}
		} else {
			for i, d := range dists {
				if uint64(i) > math.MaxUint32 {
					break
				}
				if !filter.Roaring.Contains(uint32(i)) {
					continue
				}
				item := Hit{DocID: uint64(i), Score: -d}
				if len(heap) < k {
					heap = idxutil.FloatOrder.Push(heap, item)
				} else if idxutil.FloatOrder.Better(item, heap[0]) {
					idxutil.FloatOrder.ReplaceRoot(heap, item)
				}
			}
		}
	} else if filter.DocBitset != nil && filter.FilterSet == nil && filter.Roaring == nil {
		heap = pushTopKFromBitset(heap, filter.DocBitset, dists, len(dists), k)
	} else {
		for i, d := range dists {
			id := uint64(i)
			if !filter.Allows(id) {
				continue
			}
			item := Hit{DocID: id, Score: -d}
			if len(heap) < k {
				heap = idxutil.FloatOrder.Push(heap, item)
			} else if idxutil.FloatOrder.Better(item, heap[0]) {
				idxutil.FloatOrder.ReplaceRoot(heap, item)
			}
		}
	}

	return idxutil.FloatOrder.DrainInto(dst, heap), roaringBuf
}
