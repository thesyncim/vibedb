package hybrid

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

// FusionMode chooses how first-stage Dense, Sparse, and BM25 lists are merged.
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

// Engine composes VibeDB's multi-representation retrieval engines into a single
// zero-allocation BGE-M3 hybrid search & late-interaction reranking pipeline.
// Any nil sub-index is cleanly skipped.
type Engine struct {
	Dense   *hnsw.Index
	Sparse  *sparsevec.SparseIndex
	Text    *tin.Index
	ColBERT *colbert.Index
}

// Query configures one multi-signal hybrid retrieval request.
type Query struct {
	// Dense embedding vector (optional; used when Engine.Dense != nil).
	Dense   []float32
	DenseEf int

	// Sparse BGE-M3 lexical vector (optional; used when Engine.Sparse != nil).
	Sparse        sparsevec.SparseVec
	SparseOptions sparsevec.SearchOptions

	// BM25Query is an optional pre-parsed TIN query (zero-alloc when supplied).
	// Alternatively, callers may pass pre-computed BM25Hits directly.
	BM25Query *tin.Query
	BM25Hits  []Hit

	// ColBERTTokens holds flat packed (nQ * dim) multi-vector query token
	// embeddings for Stage-2 MaxSim late-interaction reranking.
	ColBERTTokens []float32

	// Filter optionally restricts all retrieval stages to matching document IDs.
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
	denseOut       []hnsw.SearchResult
	sparseScratch  *sparsevec.SearchScratch
	tinOut         []tin.Scored
	colbertScratch *colbert.SearchScratch
	fuseScratch    *FuseScratch
	blendScratch   *FuseScratch

	listBufs     [3][]Hit
	stageLists   [3][]Hit
	stageWeights [3]float32
	candIDs      []uint64
	stage1Copy   []Hit
	colbertHits  []Hit
	blendLists   [2][]Hit
	blendWeights [2]float32
	out          []Hit
}

// NewSearchScratch allocates a reusable SearchScratch pre-sized for typical
// hybrid BGE-M3 queries.
func NewSearchScratch() *SearchScratch {
	return &SearchScratch{
		denseOut:       make([]hnsw.SearchResult, 0, 128),
		sparseScratch:  sparsevec.NewSearchScratch(),
		tinOut:         make([]tin.Scored, 0, 128),
		colbertScratch: colbert.NewSearchScratch(),
		fuseScratch:    NewFuseScratch(),
		blendScratch:   NewFuseScratch(),
		listBufs: [3][]Hit{
			make([]Hit, 0, 128),
			make([]Hit, 0, 128),
			make([]Hit, 0, 128),
		},
		candIDs:     make([]uint64, 0, 128),
		stage1Copy:  make([]Hit, 0, 128),
		colbertHits: make([]Hit, 0, 128),
		out:         make([]Hit, 0, 64),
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

// SearchInto executes Dense HNSW + Sparse WAND + BM25 TIN retrieval, fuses
// their candidate lists with RRF or weighted fusion, and optionally reranks the
// top RerankK candidates using ColBERT SIMD MaxSim.
//
// The returned slice aliases scratch.out. On warm calls with pre-parsed BM25Query
// (or no BM25) and non-escaping Filter, SearchInto executes with 0 B/op, 0 allocs/op.
func (e *Engine) SearchInto(q *Query, scratch *SearchScratch) ([]Hit, error) {
	if q == nil || q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]

	useColBERT := e.ColBERT != nil && len(q.ColBERTTokens) > 0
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

	wDense := q.DenseWeight
	wSparse := q.SparseWeight
	wBM25 := q.BM25Weight
	allWeightsZero := wDense == 0 && wSparse == 0 && wBM25 == 0
	if allWeightsZero {
		wDense, wSparse, wBM25 = 1, 1, 1
	}

	nLists := 0

	// Signal 1: Dense HNSW vector retrieval.
	if e.Dense != nil && len(q.Dense) > 0 {
		dk := q.DenseK
		if dk <= 0 {
			dk = defaultSignalK
		}
		res, err := e.Dense.SearchFilteredInto(q.Dense, dk, q.DenseEf, q.Filter, scratch.denseOut[:0])
		if err != nil {
			return nil, err
		}
		scratch.denseOut = res
		metric := e.Dense.Config().Metric
		buf := scratch.listBufs[0][:0]
		for _, r := range res {
			buf = append(buf, Hit{
				DocID: r.ID,
				Score: denseDistanceToSim(r.Distance, metric),
			})
		}
		scratch.listBufs[0] = buf
		if len(buf) > 0 {
			scratch.stageLists[nLists] = buf
			scratch.stageWeights[nLists] = wDense
			nLists++
		}
	}

	// Signal 2: Sparse BGE-M3 Block-Max WAND retrieval.
	if e.Sparse != nil && q.Sparse.NNZ() > 0 {
		sk := q.SparseK
		if sk <= 0 {
			sk = defaultSignalK
		}
		res, err := e.Sparse.SearchWithOptionsInto(q.Sparse, sk, q.Filter, q.SparseOptions, scratch.sparseScratch)
		if err != nil {
			return nil, err
		}
		buf := scratch.listBufs[1][:0]
		for _, h := range res {
			buf = append(buf, Hit{DocID: h.DocID, Score: h.Score})
		}
		scratch.listBufs[1] = buf
		if len(buf) > 0 {
			scratch.stageLists[nLists] = buf
			scratch.stageWeights[nLists] = wSparse
			nLists++
		}
	}

	// Signal 3: BM25 full-text TIN retrieval (or caller-supplied BM25Hits).
	if len(q.BM25Hits) > 0 {
		buf := scratch.listBufs[2][:0]
		for _, h := range q.BM25Hits {
			if q.Filter != nil && !q.Filter(h.DocID) {
				continue
			}
			buf = append(buf, h)
		}
		scratch.listBufs[2] = buf
		if len(buf) > 0 {
			scratch.stageLists[nLists] = buf
			scratch.stageWeights[nLists] = wBM25
			nLists++
		}
	} else if e.Text != nil && q.BM25Query != nil {
		bk := q.BM25K
		if bk <= 0 {
			bk = defaultSignalK
		}
		fetchK := bk
		if q.Filter != nil {
			fetchK = bk * 4
		}
		scored := e.Text.Score(*q.BM25Query, fetchK, scratch.tinOut[:0])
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
			scratch.stageLists[nLists] = buf
			scratch.stageWeights[nLists] = wBM25
			nLists++
		}
	}

	if nLists == 0 {
		return scratch.out, nil
	}

	// Stage-1 Fusion: RRF or Weighted linear combination.
	var fused []Hit
	activeLists := scratch.stageLists[:nLists]
	activeWeights := scratch.stageWeights[:nLists]
	if q.Fusion == FusionWeighted {
		fused = FuseWeightedInto(activeLists, activeWeights, q.ScoreNorm, stage1K, scratch.fuseScratch)
	} else if allWeightsZero || (wDense == wSparse && wSparse == wBM25) {
		fused = FuseRRFInto(activeLists, q.KRRf, stage1K, scratch.fuseScratch)
	} else {
		fused = FuseWeightedRRFInto(activeLists, activeWeights, q.KRRf, stage1K, scratch.fuseScratch)
	}

	if !useColBERT || len(fused) == 0 {
		outN := len(fused)
		if outN > q.TopK {
			outN = q.TopK
		}
		scratch.out = append(scratch.out[:0], fused[:outN]...)
		return scratch.out, nil
	}

	// Stage-2 Late-Interaction Rerank: ColBERT SIMD MaxSim.
	candIDs := scratch.candIDs[:0]
	for _, h := range fused {
		candIDs = append(candIDs, h.DocID)
	}
	scratch.candIDs = candIDs

	rerankOutK := q.TopK
	blend := q.ColBERTWeight > 0 && q.ColBERTWeight < 1
	if blend {
		rerankOutK = len(candIDs)
	}

	colHits, err := e.ColBERT.RerankInto(q.ColBERTTokens, candIDs, rerankOutK, scratch.colbertScratch)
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
