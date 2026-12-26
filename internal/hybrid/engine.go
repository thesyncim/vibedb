package hybrid

import (
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

// FusionMode chooses how first-stage Dense, Sparse, BM25, and ExtraLists are merged.
type FusionMode uint8

const (
	// FusionRRF merges candidate lists via Reciprocal Rank Fusion (default).
	FusionRRF FusionMode = iota
	// FusionWeighted merges candidate lists via weighted linear combination
	// with configurable ScoreNorm.
	FusionWeighted
)

// ErrInvalidTopK is returned when Query.TopK < 1.
var ErrInvalidTopK = errors.New("hybrid: TopK must be >= 1")

// DenseSearcher is the minimal dense vector retrieval interface satisfied by
// both in-memory *hnsw.Index and mmap-backed *hnsw.SealedIndexV2.
type DenseSearcher interface {
	Config() hnsw.Config
	Len() int
	ResolveOrdinal(docID uint64) (uint32, bool)
	WithOrdinalView(fn func(extIDs []uint64, deleted []uint64) error) error
	SearchFilteredInto(query []float32, k, ef int, filter func(docID uint64) bool, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error)
	SearchFilterSetWithOptionsInto(query []float32, k, ef int, fs *filterset.FilterSet, filter func(docID uint64) bool, opts hnsw.FilterSearchOptions, scratch *hnsw.SearchScratch, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error)
}

// SparseSearcher is the minimal sparse vector retrieval interface satisfied by
// both in-memory *sparsevec.SparseIndex and mmap-backed *sparsevec.SealedIndexV2.
type SparseSearcher interface {
	Config() sparsevec.Config
	Len() int
	ResolveOrdinal(docID uint64) (uint32, bool)
	WithOrdinalView(fn func(extIDs []uint64, deleted []uint64) error) error
	SearchWithOptionsInto(query sparsevec.SparseVec, k int, filter func(docID uint64) bool, opts sparsevec.SearchOptions, scratch *sparsevec.SearchScratch) ([]sparsevec.Hit, error)
	SearchFilterSetWithOptionsInto(query sparsevec.SparseVec, k int, fs *filterset.FilterSet, filter func(docID uint64) bool, opts sparsevec.SearchOptions, scratch *sparsevec.SearchScratch) ([]sparsevec.Hit, error)
}

// TextSearcher is the minimal full-text BM25 retrieval interface satisfied
// directly by both in-memory *tin.Index and layered *tin.Layered.
type TextSearcher interface {
	Docs() int
	ForEachLiveDocID(fn func(tin.DocID) bool)
	ParseTINQL(input string) (tin.Query, error)
	ParseNaturalQuery(text string) tin.Query
	ScoreFilteredInto(q tin.Query, topK int, fs *filterset.FilterSet, res tin.OrdinalResolver, scratch *tin.SealedReadScratch, out []tin.Scored) ([]tin.Scored, error)
}

// ColBERTReranker is the minimal late-interaction reranking interface satisfied
// by *colbert.Index and *SealedColBERTAdapter (wrapping *colbert.SealedIndexV2).
type ColBERTReranker interface {
	Len() int
	RerankInto(queryTokens []float32, candidateDocIDs []uint64, k int, scratch *colbert.SearchScratch) ([]colbert.Hit, error)
}

// Compile-time interface satisfaction checks.
var (
	_ DenseSearcher   = (*hnsw.Index)(nil)
	_ DenseSearcher   = (*hnsw.SealedIndexV2)(nil)
	_ SparseSearcher  = (*sparsevec.SparseIndex)(nil)
	_ SparseSearcher  = (*sparsevec.SealedIndexV2)(nil)
	_ TextSearcher    = (*tin.Index)(nil)
	_ TextSearcher    = (*tin.Layered)(nil)
	_ ColBERTReranker = (*colbert.Index)(nil)
	_ ColBERTReranker = (*SealedColBERTAdapter)(nil)
)

// Engine composes VibeDB's multi-representation retrieval engines into a single
// zero-allocation hybrid search & late-interaction reranking pipeline.
// Prefer NewEngine to construct an Engine with typed-nil normalization and a
// verified canonical OrdinalSpace.
type Engine struct {
	Dense    DenseSearcher
	Sparse   SparseSearcher
	Text     TextSearcher
	ColBERT  ColBERTReranker
	Ordinals *OrdinalSpace
}

// NewEngine constructs an Engine normalizing any typed-nil sub-index interfaces
// and attaching a lazy canonical OrdinalSpace across all attached sidecars.
func NewEngine(dense DenseSearcher, sparse SparseSearcher, text TextSearcher, col ColBERTReranker) Engine {
	d := nonNilDense(dense)
	s := nonNilSparse(sparse)
	t := nonNilText(text)
	c := nonNilColBERT(col)
	return Engine{
		Dense:    d,
		Sparse:   s,
		Text:     t,
		ColBERT:  c,
		Ordinals: BuildOrdinalSpace(d, s, c, t),
	}
}

// Query configures one multi-signal hybrid retrieval request.
type Query struct {
	// Dense embedding vector (optional; used when Engine.Dense != nil).
	Dense   []float32
	DenseEf int
	// DenseExactScanThreshold optionally overrides hnsw.ExactScanThreshold (10000)
	// when FilterSet is supplied (0 uses default; < 0 forces HNSW traversal).
	DenseExactScanThreshold int

	// Sparse lexical vector (optional; used when Engine.Sparse != nil).
	Sparse        sparsevec.SparseVec
	SparseOptions sparsevec.SearchOptions

	// BM25Query is an optional pre-parsed TIN query (zero-alloc when supplied).
	// Alternatively, callers may pass pre-computed BM25Hits directly.
	BM25Query *tin.Query
	BM25Hits  []Hit

	// ExtraLists supplies optional pre-ranked external candidate lists (for
	// example, graph propagation scores or exact key lookups) to fuse alongside
	// Dense, Sparse, and BM25 in Stage-1 RRF or weighted fusion.
	ExtraLists [][]Hit
	// ExtraWeights optionally assigns per-list fusion weights for ExtraLists.
	// Unspecified entries default to 1.0.
	ExtraWeights []float32

	// ColBERTTokens holds flat packed (nQ * dim) multi-vector query token
	// embeddings for Stage-2 MaxSim late-interaction reranking.
	ColBERTTokens []float32

	// FilterSet optionally restricts all retrieval stages to dense ordinals set
	// in the bitset via direct zero-alloc pushdown.
	FilterSet *filterset.FilterSet

	// Filter optionally restricts all retrieval stages via a legacy predicate
	// closure. When both FilterSet and Filter are set, both are applied (AND).
	Filter func(docID uint64) bool

	// Per-stage candidate counts (0 defaults to max(TopK*4, RerankK)).
	DenseK  int
	SparseK int
	BM25K   int

	// RerankK is the number of fused Stage-1 candidates passed to ColBERT MaxSim.
	// Defaults to max(TopK*5, 50) when ColBERT reranking is active.
	RerankK int

	// TopK is the final number of results returned (required, >= 1).
	TopK int

	// First-stage fusion settings.
	Fusion       FusionMode
	ScoreNorm    ScoreNorm
	KRRf         float32 // default 60
	DenseWeight  float32
	SparseWeight float32
	BM25Weight   float32

	// ColBERTWeight controls Stage-2 reranking behavior:
	//   - 0 (default): pure ColBERT MaxSim ranking of the fused candidate pool
	//   - (0, 1):      weighted blend of normalized Stage-1 fused score (1-w)
	//                  and normalized ColBERT MaxSim score (w)
	ColBERTWeight float32
}

// SearchScratch holds reusable per-goroutine buffers across all four engines so
// warm Engine.SearchInto calls execute with 0 B/op, 0 allocs/op.
type SearchScratch struct {
	hnswScratch    *hnsw.SearchScratch
	denseOut       []hnsw.SearchResult
	sparseScratch  *sparsevec.SearchScratch
	tinScratch     *tin.SealedReadScratch
	tinOut         []tin.Scored
	colbertScratch *colbert.SearchScratch
	fuseScratch    *FuseScratch
	blendScratch   *FuseScratch

	listBufs     [3][]Hit
	extraFlat    []Hit
	stageLists   [][]Hit
	stageWeights []float32
	candIDs      []uint64
	candOrds     []uint32
	stage1Copy   []Hit
	colbertHits  []Hit
	blendLists   [2][]Hit
	blendWeights [2]float32
	out          []Hit
}

// NewSearchScratch allocates a reusable SearchScratch pre-sized for typical
// multi-signal hybrid queries.
func NewSearchScratch() *SearchScratch {
	return &SearchScratch{
		hnswScratch:    hnsw.NewSearchScratch(0, hnsw.QuantNone, 64),
		denseOut:       make([]hnsw.SearchResult, 0, 128),
		sparseScratch:  sparsevec.NewSearchScratch(),
		tinScratch:     &tin.SealedReadScratch{},
		tinOut:         make([]tin.Scored, 0, 128),
		colbertScratch: colbert.NewSearchScratch(),
		fuseScratch:    NewFuseScratch(),
		blendScratch:   NewFuseScratch(),
		listBufs: [3][]Hit{
			make([]Hit, 0, 128),
			make([]Hit, 0, 128),
			make([]Hit, 0, 128),
		},
		extraFlat:    make([]Hit, 0, 256),
		stageLists:   make([][]Hit, 0, 8),
		stageWeights: make([]float32, 0, 8),
		candIDs:      make([]uint64, 0, 128),
		candOrds:     make([]uint32, 0, 128),
		stage1Copy:   make([]Hit, 0, 128),
		colbertHits:  make([]Hit, 0, 128),
		out:          make([]Hit, 0, 64),
	}
}

// Search runs the multi-representation hybrid query and returns an owned slice
// of up to q.TopK hits.
func (e *Engine) Search(q *Query) ([]Hit, error) {
	sc := NewSearchScratch()
	hits, err := e.SearchInto(q, sc)
	if err != nil {
		return nil, err
	}
	out := make([]Hit, len(hits))
	copy(out, hits)
	return out, nil
}

// resolveCanonicalOrdinal resolves docID in ONE authoritative ordinal space
// without falling back across sidecars on a miss: unknown or tombstoned DocIDs
// are always rejected.
func (e *Engine) resolveCanonicalOrdinal(
	docID uint64,
	dense DenseSearcher,
	sparse SparseSearcher,
	col ColBERTReranker,
) (uint32, bool) {
	if e.Ordinals != nil {
		return e.Ordinals.ResolveOrdinal(docID)
	}
	if dense != nil {
		return dense.ResolveOrdinal(docID)
	}
	if sparse != nil {
		return sparse.ResolveOrdinal(docID)
	}
	if adapter, ok := col.(*SealedColBERTAdapter); ok && adapter != nil {
		return adapter.ResolveOrdinal(docID)
	}
	if docID > math.MaxUint32 {
		return 0, false
	}
	return uint32(docID), true
}

func (e *Engine) acceptsHit(q *Query, docID uint64, dense DenseSearcher, sparse SparseSearcher, col ColBERTReranker) bool {
	if q.FilterSet != nil && !e.filterSetAcceptsDocID(q.FilterSet, docID, dense, sparse, col) {
		return false
	}
	return q.Filter == nil || q.Filter(docID)
}

func (e *Engine) filterSetAcceptsDocID(
	fs *filterset.FilterSet,
	docID uint64,
	dense DenseSearcher,
	sparse SparseSearcher,
	col ColBERTReranker,
) bool {
	if fs == nil {
		return true
	}
	if fs.Popcount() == 0 {
		return false
	}
	ord, ok := e.resolveCanonicalOrdinal(docID, dense, sparse, col)
	return ok && fs.Has(ord)
}

func (e *Engine) tinResolver(
	dense DenseSearcher,
	sparse SparseSearcher,
	col ColBERTReranker,
) tin.OrdinalResolver {
	if e.Ordinals != nil {
		return e.Ordinals.TinResolver()
	}
	if dense != nil {
		return dense
	}
	if sparse != nil {
		return sparse
	}
	if adapter, ok := col.(*SealedColBERTAdapter); ok && adapter != nil {
		return adapter
	}
	return nil
}

// SearchInto executes Dense HNSW + Sparse WAND + BM25 TIN retrieval plus
// optional ExtraLists, fuses candidate lists with RRF or weighted fusion, and
// optionally reranks the top RerankK candidates using ColBERT SIMD MaxSim.
//
// The returned slice aliases scratch.out. On warm calls with pre-parsed BM25Query
// (or no BM25) and FilterSet (or non-escaping Filter), SearchInto executes with
// 0 B/op, 0 allocs/op.
func (e *Engine) SearchInto(q *Query, scratch *SearchScratch) ([]Hit, error) {
	if q == nil || q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]

	// Fail closed whenever FilterSet pushdown is requested on an engine whose
	// attached sidecars have incompatible ordinal spaces.
	if q.FilterSet != nil && e.Ordinals != nil && e.Ordinals.Err() != nil {
		return nil, e.Ordinals.Err()
	}

	// Empty FilterSet short-circuits every stage in O(1) with zero allocs.
	if q.FilterSet != nil && q.FilterSet.Popcount() == 0 {
		return scratch.out, nil
	}

	dense := nonNilDense(e.Dense)
	sparse := nonNilSparse(e.Sparse)
	text := nonNilText(e.Text)
	col := nonNilColBERT(e.ColBERT)

	useColBERT := col != nil && len(q.ColBERTTokens) > 0
	stage1K := q.TopK
	if useColBERT {
		rerankK := q.RerankK
		if rerankK <= 0 {
			rerankK = q.TopK * 5
			if rerankK < 50 {
				rerankK = 50
			}
		}
		if rerankK > stage1K {
			stage1K = rerankK
		}
	}

	defaultSignalK := q.TopK * 4
	if defaultSignalK < stage1K {
		defaultSignalK = stage1K
	}

	// Core signal weights default to (1, 1, 1) independently of ExtraWeights so
	// supplying ExtraWeights never zeroes out Dense/Sparse/BM25.
	wDense := q.DenseWeight
	wSparse := q.SparseWeight
	wBM25 := q.BM25Weight
	if wDense == 0 && wSparse == 0 && wBM25 == 0 {
		wDense, wSparse, wBM25 = 1, 1, 1
	}

	stageLists := scratch.stageLists[:0]
	stageWeights := scratch.stageWeights[:0]

	// Signal 1: Dense HNSW vector retrieval (2-band FilterSet pushdown).
	if dense != nil && len(q.Dense) > 0 {
		dk := q.DenseK
		if dk <= 0 {
			dk = defaultSignalK
		}
		var (
			res []hnsw.SearchResult
			err error
		)
		if q.FilterSet != nil || q.DenseExactScanThreshold != 0 {
			res, err = dense.SearchFilterSetWithOptionsInto(
				q.Dense,
				dk,
				q.DenseEf,
				q.FilterSet,
				q.Filter,
				hnsw.FilterSearchOptions{ExactScanThreshold: q.DenseExactScanThreshold},
				scratch.hnswScratch,
				scratch.denseOut[:0],
			)
		} else {
			res, err = dense.SearchFilteredInto(q.Dense, dk, q.DenseEf, q.Filter, scratch.denseOut[:0])
		}
		if err != nil {
			return nil, err
		}
		scratch.denseOut = res
		metric := dense.Config().Metric
		buf := scratch.listBufs[0][:0]
		for _, r := range res {
			buf = append(buf, Hit{
				DocID: r.ID,
				Score: denseDistanceToSim(r.Distance, metric),
			})
		}
		scratch.listBufs[0] = buf
		if len(buf) > 0 {
			stageLists = append(stageLists, buf)
			stageWeights = append(stageWeights, wDense)
		}
	}

	// Signal 2: Sparse Block-Max WAND retrieval (4096-doc window FilterSet pushdown).
	if sparse != nil && q.Sparse.NNZ() > 0 {
		sk := q.SparseK
		if sk <= 0 {
			sk = defaultSignalK
		}
		var (
			res []sparsevec.Hit
			err error
		)
		if q.FilterSet != nil {
			res, err = sparse.SearchFilterSetWithOptionsInto(
				q.Sparse,
				sk,
				q.FilterSet,
				q.Filter,
				q.SparseOptions,
				scratch.sparseScratch,
			)
		} else {
			res, err = sparse.SearchWithOptionsInto(q.Sparse, sk, q.Filter, q.SparseOptions, scratch.sparseScratch)
		}
		if err != nil {
			return nil, err
		}
		buf := scratch.listBufs[1][:0]
		for _, h := range res {
			buf = append(buf, Hit{DocID: h.DocID, Score: h.Score})
		}
		scratch.listBufs[1] = buf
		if len(buf) > 0 {
			stageLists = append(stageLists, buf)
			stageWeights = append(stageWeights, wSparse)
		}
	}

	// Signal 3: BM25 full-text TIN retrieval (or caller-supplied BM25Hits).
	if len(q.BM25Hits) > 0 {
		buf := scratch.listBufs[2][:0]
		for _, h := range q.BM25Hits {
			if !e.acceptsHit(q, h.DocID, dense, sparse, col) {
				continue
			}
			buf = append(buf, h)
		}
		scratch.listBufs[2] = buf
		if len(buf) > 0 {
			stageLists = append(stageLists, buf)
			stageWeights = append(stageWeights, wBM25)
		}
	} else if text != nil && q.BM25Query != nil {
		bk := q.BM25K
		if bk <= 0 {
			bk = defaultSignalK
		}
		fetchK := bk
		if q.Filter != nil {
			fetchK = bk * 4
		}
		var tinRes tin.OrdinalResolver
		if q.FilterSet != nil {
			tinRes = e.tinResolver(dense, sparse, col)
		}
		scored, err := text.ScoreFilteredInto(*q.BM25Query, fetchK, q.FilterSet, tinRes, scratch.tinScratch, scratch.tinOut[:0])
		if err != nil {
			return nil, err
		}
		scratch.tinOut = scored
		buf := scratch.listBufs[2][:0]
		for _, sc := range scored {
			id := uint64(sc.Doc)
			if q.Filter != nil && !q.Filter(id) {
				continue
			}
			buf = append(buf, Hit{DocID: id, Score: float32(sc.Score)})
			if len(buf) >= bk {
				break
			}
		}
		scratch.listBufs[2] = buf
		if len(buf) > 0 {
			stageLists = append(stageLists, buf)
			stageWeights = append(stageWeights, wBM25)
		}
	}

	// Signal 4+: Pre-ranked ExtraLists (graph propagation, exact lookups, etc.).
	if len(q.ExtraLists) > 0 {
		extraFlat := scratch.extraFlat[:0]
		needFilter := q.FilterSet != nil || q.Filter != nil
		for i, extra := range q.ExtraLists {
			if len(extra) == 0 {
				continue
			}
			wExtra := float32(1.0)
			if i < len(q.ExtraWeights) {
				wExtra = q.ExtraWeights[i]
			}
			if !needFilter {
				stageLists = append(stageLists, extra)
				stageWeights = append(stageWeights, wExtra)
				continue
			}
			start := len(extraFlat)
			for _, h := range extra {
				if !e.acceptsHit(q, h.DocID, dense, sparse, col) {
					continue
				}
				extraFlat = append(extraFlat, h)
			}
			if len(extraFlat) > start {
				stageLists = append(stageLists, extraFlat[start:len(extraFlat)])
				stageWeights = append(stageWeights, wExtra)
			}
		}
		scratch.extraFlat = extraFlat
	}

	scratch.stageLists = stageLists
	scratch.stageWeights = stageWeights

	if len(stageLists) == 0 {
		clear(stageLists)
		scratch.stageLists = stageLists[:0]
		return scratch.out, nil
	}

	// Stage-1 Fusion: RRF or Weighted linear combination.
	var fused []Hit
	if q.Fusion == FusionWeighted {
		fused = FuseWeightedInto(stageLists, stageWeights, q.ScoreNorm, stage1K, scratch.fuseScratch)
	} else {
		uniform := false
		if len(stageWeights) > 0 && stageWeights[0] == 1.0 {
			uniform = true
			for _, w := range stageWeights[1:] {
				if w != 1.0 {
					uniform = false
					break
				}
			}
		}
		if uniform {
			fused = FuseRRFInto(stageLists, q.KRRf, stage1K, scratch.fuseScratch)
		} else {
			fused = FuseWeightedRRFInto(stageLists, stageWeights, q.KRRf, stage1K, scratch.fuseScratch)
		}
	}

	// Drop slice headers referencing caller ExtraLists before returning.
	clear(stageLists)
	scratch.stageLists = stageLists[:0]

	if !useColBERT || len(fused) == 0 {
		outN := len(fused)
		if outN > q.TopK {
			outN = q.TopK
		}
		scratch.out = append(scratch.out[:0], fused[:outN]...)
		return scratch.out, nil
	}

	// Stage-2 Late-Interaction Rerank: ColBERT SIMD MaxSim.
	// Stage-1 candidates are already filtered by FilterSet and Filter.
	candIDs := scratch.candIDs[:0]
	for _, h := range fused {
		candIDs = append(candIDs, h.DocID)
	}
	scratch.candIDs = candIDs
	if len(candIDs) == 0 {
		return scratch.out, nil
	}

	rerankOutK := q.TopK
	blend := q.ColBERTWeight > 0 && q.ColBERTWeight < 1
	if blend {
		rerankOutK = len(candIDs)
	}

	var (
		colHits []colbert.Hit
		err     error
	)
	if sealedCol, ok := col.(*SealedColBERTAdapter); ok && sealedCol != nil {
		scratch.candOrds, colHits, err = sealedCol.RerankFilteredInto(
			q.ColBERTTokens,
			candIDs,
			rerankOutK,
			nil,
			scratch.candOrds[:0],
			scratch.colbertScratch,
		)
	} else {
		colHits, err = col.RerankInto(q.ColBERTTokens, candIDs, rerankOutK, scratch.colbertScratch)
	}
	if err != nil {
		return nil, err
	}

	if !blend {
		out := scratch.out[:0]
		for _, ch := range colHits {
			out = append(out, Hit{DocID: ch.DocID, Score: ch.Score})
		}
		scratch.out = out
		return scratch.out, nil
	}

	// Blend normalized Stage-1 fused score with normalized ColBERT MaxSim score.
	scratch.stage1Copy = append(scratch.stage1Copy[:0], fused...)
	cbuf := scratch.colbertHits[:0]
	for _, ch := range colHits {
		cbuf = append(cbuf, Hit{DocID: ch.DocID, Score: ch.Score})
	}
	scratch.colbertHits = cbuf
	scratch.blendLists[0] = scratch.stage1Copy
	scratch.blendLists[1] = cbuf
	scratch.blendWeights[0] = 1.0 - q.ColBERTWeight
	scratch.blendWeights[1] = q.ColBERTWeight
	blended := FuseWeightedInto(scratch.blendLists[:], scratch.blendWeights[:], NormMinMax, q.TopK, scratch.blendScratch)
	scratch.out = append(scratch.out[:0], blended...)
	return scratch.out, nil
}

func denseDistanceToSim(dist float32, metric hnsw.Metric) float32 {
	switch metric {
	case hnsw.MetricCosine:
		return 1.0 - dist
	case hnsw.MetricInnerProduct:
		return -dist
	case hnsw.MetricL2:
		return 1.0 / (1.0 + dist)
	default:
		return -dist
	}
}
