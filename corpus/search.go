package corpus

import (
	"fmt"
	"github.com/thesyncim/vibedb/internal/memlife"

	"github.com/thesyncim/vibegraph/graph"
	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

// SearchScratch holds caller-owned reusable scratch buffers across all retrieval
// signals so warm Snapshot.SearchInto and single-signal Search*Into calls
// execute with 0 B/op, 0 allocs/op.
//
// A SearchScratch is not safe for concurrent use; retain one per worker or pool
// via memlife.Pool. SearchInto clears query-borrowed pointers before returning so
// a pooled scratch never retains caller closures, FilterSets, or query slices.
type SearchScratch struct {
	hybrid      *hybrid.SearchScratch
	hybridQuery hybrid.Query
	parsedText  tin.Query
	textHits    []hybrid.Hit
	extraFlat   []hybrid.Hit
	extraLists  [][]hybrid.Hit

	hnswScratch *hnsw.SearchScratch
	denseOut    []hnsw.SearchResult
	sparse      *sparsevec.SearchScratch
	tinScratch  *tin.SealedReadScratch
	textOut     []tin.Scored
	colbert     *colbert.SearchScratch
	colbertOrds []uint32
	colbertIDs  []uint64
	out         []SearchResult
}

// NewSearchScratch allocates a reusable SearchScratch pre-sized for typical
// multi-signal retrieval workloads.
func NewSearchScratch() *SearchScratch {
	return &SearchScratch{
		hybrid:      hybrid.NewSearchScratch(),
		textHits:    make([]hybrid.Hit, 0, 128),
		extraFlat:   make([]hybrid.Hit, 0, 256),
		extraLists:  make([][]hybrid.Hit, 0, 8),
		hnswScratch: hnsw.NewSearchScratch(0, hnsw.QuantNone, 64),
		denseOut:    make([]hnsw.SearchResult, 0, 128),
		sparse:      sparsevec.NewSearchScratch(),
		tinScratch:  &tin.SealedReadScratch{},
		textOut:     make([]tin.Scored, 0, 128),
		colbert:     colbert.NewSearchScratch(),
		colbertOrds: make([]uint32, 0, 128),
		colbertIDs:  make([]uint64, 0, 128),
		out:         make([]SearchResult, 0, 64),
	}
}

func (sc *SearchScratch) resetTransient() {
	sc.hybridQuery = hybrid.Query{}
	sc.parsedText = tin.Query{}
	sc.textHits = sc.textHits[:0]
	clear(sc.extraLists)
	sc.extraLists = sc.extraLists[:0]
	sc.extraFlat = sc.extraFlat[:0]
}

// ParseTextQuery compiles a TINQL full-text query string against s's full-text
// index. The returned TextQuery is bound to s via a lightweight identity token
// (retaining no pointer to any retired Snapshot or index) and can be reused
// concurrently across SearchInto and SearchTextInto calls on s with zero
// allocations.
func (s *Snapshot) ParseTextQuery(tinql string) (TextQuery, error) {
	if !s.enter() {
		return TextQuery{}, ErrSnapshotClosed
	}
	defer s.Release()

	if s.engine.Text == nil {
		return TextQuery{}, ErrNoTextIndex
	}
	q, err := s.engine.Text.ParseTINQL(tinql)
	if err != nil {
		return TextQuery{}, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	return TextQuery{raw: q, sourceID: s.textSourceID, valid: true}, nil
}

// ParseNaturalTextQuery builds a BM25 OR TextQuery from free-text input bound
// to s's full-text index. Returns an invalid TextQuery if s has no full-text
// index or is already released.
func (s *Snapshot) ParseNaturalTextQuery(text string) TextQuery {
	if !s.enter() {
		return TextQuery{}
	}
	defer s.Release()

	if s.engine.Text == nil {
		return TextQuery{}
	}
	return TextQuery{
		raw:      s.engine.Text.ParseNaturalQuery(text),
		sourceID: s.textSourceID,
		valid:    true,
	}
}

const (
	maxPooledSearchHits  = 4096
	maxPooledSearchLists = 64
)

var searchScratchPool = memlife.NewPool(NewSearchScratch, func(sc *SearchScratch) bool {
	sc.resetTransient()
	return cap(sc.textHits) <= maxPooledSearchHits &&
		cap(sc.extraFlat) <= maxPooledSearchHits &&
		cap(sc.extraLists) <= maxPooledSearchLists &&
		cap(sc.denseOut) <= maxPooledSearchHits &&
		cap(sc.textOut) <= maxPooledSearchHits &&
		cap(sc.colbertOrds) <= maxPooledSearchHits &&
		cap(sc.colbertIDs) <= maxPooledSearchHits &&
		cap(sc.out) <= maxPooledSearchHits
})

// Search executes a multi-signal hybrid query and returns an owned slice of up
// to q.TopK ranked SearchResult hits.
func (s *Snapshot) Search(q *Query) ([]SearchResult, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()

	sc := searchScratchPool.Get()
	hits, err := s.searchIntoPinned(q, sc)
	var out []SearchResult
	if err == nil {
		out = make([]SearchResult, len(hits))
		copy(out, hits)
	}
	searchScratchPool.Put(sc)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// SearchInto executes multi-signal Dense HNSW + Sparse WAND + BM25 Full-Text
// retrieval plus optional ExtraLists, fuses Stage-1 candidates, and optionally
// reranks top RerankK candidates with ColBERT MaxSim.
//
// The returned slice aliases scratch.out. On warm calls using Query.ParsedText
// (or no text parsing) and FilterSet (or a non-escaping Filter), SearchInto
// runs with 0 B/op, 0 allocs/op.
func (s *Snapshot) SearchInto(q *Query, scratch *SearchScratch) ([]SearchResult, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()

	return s.searchIntoPinned(q, scratch)
}

func (s *Snapshot) searchIntoPinned(q *Query, scratch *SearchScratch) ([]SearchResult, error) {
	if q == nil {
		return nil, ErrInvalidQuery
	}
	if q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	fusion, err := q.Fusion.toInternal()
	if err != nil {
		return nil, err
	}
	scoreNorm, err := q.ScoreNorm.toInternal()
	if err != nil {
		return nil, err
	}
	if err := s.validateFilterSet(q.FilterSet); err != nil {
		return nil, err
	}
	if q.TextHits == nil && q.ParsedText != nil {
		if !q.ParsedText.valid {
			return nil, ErrInvalidQuery
		}
		if s.textSourceID == 0 || q.ParsedText.sourceID != s.textSourceID {
			return nil, ErrTextQueryMismatch
		}
	}
	if s.engine.Sparse != nil && len(q.Sparse.Indices) == 0 && len(q.Sparse.Values) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, ErrInvalidSparseVector)
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}

	hq := &scratch.hybridQuery
	defer scratch.resetTransient()

	*hq = hybrid.Query{
		Dense:                   q.Dense,
		DenseEf:                 q.DenseEf,
		DenseExactScanThreshold: q.DenseExactScanThreshold,
		Sparse:                  q.Sparse.toInternal(),
		SparseOptions:           q.SparseOptions.toInternal(),
		ExtraWeights:            q.ExtraWeights,
		ColBERTTokens:           q.ColBERTTokens,
		FilterSet:               q.FilterSet.internal(),
		Filter:                  q.Filter,
		DenseK:                  q.DenseK,
		SparseK:                 q.SparseK,
		BM25K:                   q.TextK,
		RerankK:                 q.RerankK,
		TopK:                    q.TopK,
		Fusion:                  fusion,
		ScoreNorm:               scoreNorm,
		KRRf:                    q.RRFK,
		DenseWeight:             q.Weights.Dense,
		SparseWeight:            q.Weights.Sparse,
		BM25Weight:              q.Weights.Text,
		ColBERTWeight:           q.Weights.ColBERT,
	}

	switch {
	case q.TextHits != nil:
		// An explicit non-nil TextHits slice (even when empty) takes precedence
		// and suppresses falling through to full-text index evaluation.
		if len(q.TextHits) > 0 {
			buf := scratch.textHits[:0]
			for _, h := range q.TextHits {
				buf = append(buf, hybrid.Hit{DocID: h.DocID, Score: h.Score})
			}
			scratch.textHits = buf
			hq.BM25Hits = buf
		}
	case q.ParsedText != nil:
		if s.engine.Text != nil {
			hq.BM25Query = &q.ParsedText.raw
		}
	case q.Text != "" && s.engine.Text != nil:
		scratch.parsedText = s.engine.Text.ParseNaturalQuery(q.Text)
		hq.BM25Query = &scratch.parsedText
	}

	if len(q.ExtraLists) > 0 {
		totalExtra := 0
		for _, list := range q.ExtraLists {
			totalExtra += len(list)
		}
		if cap(scratch.extraFlat) < totalExtra {
			scratch.extraFlat = make([]hybrid.Hit, 0, totalExtra)
		}
		flat := scratch.extraFlat[:0]
		lists := scratch.extraLists[:0]
		for _, list := range q.ExtraLists {
			start := len(flat)
			for _, h := range list {
				flat = append(flat, hybrid.Hit{DocID: h.DocID, Score: h.Score})
			}
			lists = append(lists, flat[start:len(flat)])
		}
		scratch.extraFlat = flat
		scratch.extraLists = lists
		hq.ExtraLists = lists
	}

	hits, err := s.engine.SearchInto(hq, scratch.hybrid)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	out := scratch.out[:0]
	for _, h := range hits {
		out = append(out, SearchResult{DocID: h.DocID, Score: h.Score})
	}
	scratch.out = out
	return scratch.out, nil
}

// SearchDenseInto queries only the dense HNSW sub-index and converts distances
// into higher-is-better similarity scores consistent with hybrid fusion.
// The returned slice aliases scratch.out.
func (s *Snapshot) SearchDenseInto(q *DenseQuery, scratch *SearchScratch) ([]SearchResult, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()

	if q == nil {
		return nil, ErrInvalidQuery
	}
	if q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	if err := s.validateFilterSet(q.FilterSet); err != nil {
		return nil, err
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if s.engine.Dense == nil || len(q.Vector) == 0 {
		return scratch.out, nil
	}
	var (
		res []hnsw.SearchResult
		err error
	)
	if q.FilterSet != nil || q.ExactScanThreshold != 0 {
		res, err = s.engine.Dense.SearchFilterSetWithOptionsInto(
			q.Vector,
			q.TopK,
			q.Ef,
			q.FilterSet.internal(),
			q.Filter,
			hnsw.FilterSearchOptions{ExactScanThreshold: q.ExactScanThreshold},
			scratch.hnswScratch,
			scratch.denseOut[:0],
		)
	} else {
		res, err = s.engine.Dense.SearchFilteredInto(q.Vector, q.TopK, q.Ef, q.Filter, scratch.denseOut[:0])
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	scratch.denseOut = res
	metric := s.engine.Dense.Config().Metric
	out := scratch.out[:0]
	for _, r := range res {
		out = append(out, SearchResult{
			DocID: r.ID,
			Score: denseDistanceToSim(r.Distance, metric),
		})
	}
	scratch.out = out
	return scratch.out, nil
}

// SearchSparseInto queries only the sparse Block-Max WAND sub-index.
// The returned slice aliases scratch.out.
func (s *Snapshot) SearchSparseInto(q *SparseQuery, scratch *SearchScratch) ([]SearchResult, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()

	if q == nil {
		return nil, ErrInvalidQuery
	}
	if q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	if err := s.validateFilterSet(q.FilterSet); err != nil {
		return nil, err
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if s.engine.Sparse == nil || (len(q.Vector.Indices) == 0 && len(q.Vector.Values) == 0) {
		return scratch.out, nil
	}
	var (
		res []sparsevec.Hit
		err error
	)
	if q.FilterSet != nil {
		res, err = s.engine.Sparse.SearchFilterSetWithOptionsInto(
			q.Vector.toInternal(),
			q.TopK,
			q.FilterSet.internal(),
			q.Filter,
			q.Options.toInternal(),
			scratch.sparse,
		)
	} else {
		res, err = s.engine.Sparse.SearchWithOptionsInto(
			q.Vector.toInternal(),
			q.TopK,
			q.Filter,
			q.Options.toInternal(),
			scratch.sparse,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	out := scratch.out[:0]
	for _, h := range res {
		out = append(out, SearchResult{DocID: h.DocID, Score: h.Score})
	}
	scratch.out = out
	return scratch.out, nil
}

// SearchTextInto queries only the BM25 full-text sub-index using a pre-parsed
// TextQuery bound to s. When FilterSet is provided, filtering is pushed down
// directly before BM25 scoring with zero over-fetching. When legacy Filter is
// non-nil, SearchTextInto expands the candidate window safely (without
// overflowing 32-bit int) until TopK matching hits are collected or exhausted.
// The returned slice aliases scratch.out.
func (s *Snapshot) SearchTextInto(q *TextSearchQuery, scratch *SearchScratch) ([]SearchResult, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()

	if q == nil {
		return nil, ErrInvalidQuery
	}
	if q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	if !q.Query.valid {
		return nil, ErrInvalidQuery
	}
	if err := s.validateFilterSet(q.FilterSet); err != nil {
		return nil, err
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if s.textSourceID == 0 || q.Query.sourceID != s.textSourceID {
		return nil, ErrTextQueryMismatch
	}
	fs := q.FilterSet.internal()
	if fs != nil && fs.Popcount() == 0 {
		return scratch.out, nil
	}

	totalDocs := s.engine.Text.Docs()
	if totalDocs == 0 {
		return scratch.out, nil
	}
	fetchK := q.TopK
	if fetchK > totalDocs {
		fetchK = totalDocs
	}
	if q.Filter != nil && fetchK < totalDocs {
		if fetchK <= totalDocs/4 {
			fetchK *= 4
		} else {
			fetchK = totalDocs
		}
	}

	var tinRes tin.OrdinalResolver
	if fs != nil {
		tinRes = s.engine.Ordinals.TinResolver()
	}

	for {
		scored, err := s.engine.Text.ScoreFilteredInto(q.Query.raw, fetchK, fs, tinRes, scratch.tinScratch, scratch.textOut[:0])
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
		}
		scratch.textOut = scored
		out := scratch.out[:0]
		for _, sc := range scored {
			id := uint64(sc.Doc)
			if q.Filter != nil && !q.Filter(id) {
				continue
			}
			out = append(out, SearchResult{DocID: id, Score: float32(sc.Score)})
			if len(out) >= q.TopK {
				break
			}
		}
		scratch.out = out
		if len(out) >= q.TopK || q.Filter == nil || len(scored) < fetchK || fetchK >= totalDocs {
			return scratch.out, nil
		}
		if fetchK > totalDocs/2 {
			fetchK = totalDocs
		} else {
			fetchK *= 2
		}
	}
}

// RerankColBERTInto scores q.CandidateDocIDs against q.QueryTokens using
// ColBERT SIMD MaxSim late interaction. The returned slice aliases scratch.out.
func (s *Snapshot) RerankColBERTInto(q *ColBERTQuery, scratch *SearchScratch) ([]SearchResult, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()

	if q == nil {
		return nil, ErrInvalidQuery
	}
	if q.TopK < 1 {
		return nil, ErrInvalidTopK
	}
	if err := s.validateFilterSet(q.FilterSet); err != nil {
		return nil, err
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if s.engine.ColBERT == nil || len(q.QueryTokens) == 0 || len(q.CandidateDocIDs) == 0 {
		return scratch.out, nil
	}
	fs := q.FilterSet.internal()
	if fs != nil && fs.Popcount() == 0 {
		return scratch.out, nil
	}

	var (
		hits []colbert.Hit
		err  error
	)
	if sealedCol, ok := s.engine.ColBERT.(*hybrid.SealedColBERTAdapter); ok && sealedCol != nil {
		scratch.colbertOrds, hits, err = sealedCol.RerankFilteredInto(
			q.QueryTokens,
			q.CandidateDocIDs,
			q.TopK,
			fs,
			scratch.colbertOrds[:0],
			scratch.colbert,
		)
	} else if fs != nil {
		candIDs := scratch.colbertIDs[:0]
		for _, id := range q.CandidateDocIDs {
			if ord, ok := s.engine.Ordinals.ResolveOrdinal(id); ok && fs.Has(ord) {
				candIDs = append(candIDs, id)
			}
		}
		scratch.colbertIDs = candIDs
		if len(candIDs) == 0 {
			return scratch.out, nil
		}
		hits, err = s.engine.ColBERT.RerankInto(q.QueryTokens, candIDs, q.TopK, scratch.colbert)
	} else {
		hits, err = s.engine.ColBERT.RerankInto(q.QueryTokens, q.CandidateDocIDs, q.TopK, scratch.colbert)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	out := scratch.out[:0]
	for _, h := range hits {
		out = append(out, SearchResult{DocID: h.DocID, Score: h.Score})
	}
	scratch.out = out
	return scratch.out, nil
}

// LookupDatePointInto appends all document IDs whose indexed DateRange contains
// finite day to dst and returns the extended slice. Non-finite days (including
// graph.UnknownDay) return dst unchanged.
func (s *Snapshot) LookupDatePointInto(day graph.Day, dst []uint64) []uint64 {
	if !day.IsFinite() || !s.enter() {
		return dst
	}
	defer s.Release()

	if s.rangeIdx == nil {
		return dst
	}
	return s.rangeIdx.LookupPointInto(int32(day), dst)
}

// LookupDateOverlapInto appends all document IDs whose indexed DateRange
// overlaps r to dst and returns the extended slice.
func (s *Snapshot) LookupDateOverlapInto(r DateRange, dst []uint64) []uint64 {
	if !s.enter() {
		return dst
	}
	defer s.Release()

	if s.rangeIdx == nil {
		return dst
	}
	return s.rangeIdx.LookupOverlapInto(rangeidx.DateRange{Lower: r.Lower, Upper: r.Upper}, dst)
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
