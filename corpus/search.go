package corpus

import (
	"fmt"

	"github.com/thesyncim/vibedb/graph"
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
// via sync.Pool. SearchInto clears query-borrowed pointers before returning so
// a pooled scratch never retains caller closures or query slices.
type SearchScratch struct {
	hybrid      *hybrid.SearchScratch
	hybridQuery hybrid.Query
	parsedText  tin.Query
	textHits    []hybrid.Hit

	denseOut []hnsw.SearchResult
	sparse   *sparsevec.SearchScratch
	textOut  []tin.Scored
	colbert  *colbert.SearchScratch
	out      []SearchResult
}

// NewSearchScratch allocates a reusable SearchScratch pre-sized for typical
// multi-signal retrieval workloads.
func NewSearchScratch() *SearchScratch {
	return &SearchScratch{
		hybrid:   hybrid.NewSearchScratch(),
		textHits: make([]hybrid.Hit, 0, 128),
		denseOut: make([]hnsw.SearchResult, 0, 128),
		sparse:   sparsevec.NewSearchScratch(),
		textOut:  make([]tin.Scored, 0, 128),
		colbert:  colbert.NewSearchScratch(),
		out:      make([]SearchResult, 0, 64),
	}
}

func (sc *SearchScratch) resetTransient() {
	sc.hybridQuery = hybrid.Query{}
	sc.parsedText = tin.Query{}
	sc.textHits = sc.textHits[:0]
}

// ParseTextQuery compiles a TINQL full-text query string against s's full-text
// index. The returned TextQuery is bound to s and can be reused concurrently
// across SearchInto and SearchTextInto calls on s with zero allocations.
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
	return TextQuery{raw: q, source: s.engine.Text, valid: true}, nil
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
		raw:    s.engine.Text.ParseNaturalQuery(text),
		source: s.engine.Text,
		valid:  true,
	}
}

// Search executes a multi-signal hybrid query and returns an owned slice of up
// to q.TopK ranked SearchResult hits.
func (s *Snapshot) Search(q *Query) ([]SearchResult, error) {
	if !s.enter() {
		return nil, ErrSnapshotClosed
	}
	defer s.Release()

	sc := NewSearchScratch()
	hits, err := s.searchIntoPinned(q, sc)
	if err != nil {
		return nil, err
	}
	out := make([]SearchResult, len(hits))
	copy(out, hits)
	return out, nil
}

// SearchInto executes multi-signal Dense HNSW + Sparse WAND + BM25 Full-Text
// retrieval, fuses Stage-1 candidates, and optionally reranks top RerankK
// candidates with ColBERT MaxSim.
//
// The returned slice aliases scratch.out. On warm calls using Query.ParsedText
// (or no text parsing) and a non-escaping Filter, SearchInto runs with 0 B/op,
// 0 allocs/op.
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
	if q.TextHits == nil && q.ParsedText != nil {
		if !q.ParsedText.valid {
			return nil, ErrInvalidQuery
		}
		if q.ParsedText.source != s.engine.Text {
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
		Dense:         q.Dense,
		DenseEf:       q.DenseEf,
		Sparse:        q.Sparse.toInternal(),
		SparseOptions: q.SparseOptions.toInternal(),
		ColBERTTokens: q.ColBERTTokens,
		Filter:        q.Filter,
		DenseK:        q.DenseK,
		SparseK:       q.SparseK,
		BM25K:         q.TextK,
		RerankK:       q.RerankK,
		TopK:          q.TopK,
		Fusion:        fusion,
		ScoreNorm:     scoreNorm,
		KRRf:          q.RRFK,
		DenseWeight:   q.Weights.Dense,
		SparseWeight:  q.Weights.Sparse,
		BM25Weight:    q.Weights.Text,
		ColBERTWeight: q.Weights.ColBERT,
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
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if s.engine.Dense == nil || len(q.Vector) == 0 {
		return scratch.out, nil
	}
	res, err := s.engine.Dense.SearchFilteredInto(q.Vector, q.TopK, q.Ef, q.Filter, scratch.denseOut[:0])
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
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if s.engine.Sparse == nil || (len(q.Vector.Indices) == 0 && len(q.Vector.Values) == 0) {
		return scratch.out, nil
	}
	res, err := s.engine.Sparse.SearchWithOptionsInto(
		q.Vector.toInternal(),
		q.TopK,
		q.Filter,
		q.Options.toInternal(),
		scratch.sparse,
	)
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
// TextQuery bound to s. When Filter is non-nil, SearchTextInto expands the
// candidate window safely (without overflowing 32-bit int) until TopK matching
// hits are collected or all matching documents are exhausted.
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
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if q.Query.source != s.engine.Text {
		return nil, ErrTextQueryMismatch
	}
	if s.engine.Text == nil {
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

	for {
		scored := s.engine.Text.Score(q.Query.raw, fetchK, scratch.textOut[:0])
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
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.out = scratch.out[:0]
	if s.engine.ColBERT == nil || len(q.QueryTokens) == 0 || len(q.CandidateDocIDs) == 0 {
		return scratch.out, nil
	}
	hits, err := s.engine.ColBERT.RerankInto(q.QueryTokens, q.CandidateDocIDs, q.TopK, scratch.colbert)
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
