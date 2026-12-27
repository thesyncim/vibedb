package tin

import "github.com/thesyncim/vibedb/internal/filterset"

// Match appends every live document matching q, ascending: the base
// layer's live matches and the delta's, merged. Warm calls with a reused
// scratch allocate nothing for term, boolean, and phrase trees.
func (l *Layered) Match(q Query, scratch *SealedReadScratch, out []DocID) ([]DocID, error) {
	if l.plain() {
		return l.base.Match(q, scratch, out)
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	base := len(out)
	out = matchInto(rs.bindLayered(l), &rs.qs, q, out)
	if _, err := rs.unbindLayered(); err != nil {
		return out[:base], err
	}
	return out, nil
}

// RefreshScoreStats pins q's SCORE() statistics over the live view, as a
// fresh index over the same documents would.
func (l *Layered) RefreshScoreStats(q Query, st *ScoreStats, scratch *SealedReadScratch) (*ScoreStats, error) {
	if l.plain() {
		return l.base.RefreshScoreStats(q, st, scratch)
	}
	if st == nil {
		st = &ScoreStats{}
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	refreshScoreStats(rs.bindLayered(l), &rs.qs, q, st)
	if _, err := rs.unbindLayered(); err != nil {
		return st, err
	}
	return st, nil
}

// Score appends q's BM25 ranking over the live view, truncated to topK
// when topK > 0, with the bits and order a fresh build returns. Terms,
// all-term ORs and ANDs, and phrases run per-layer top-K (pruned,
// dead-skipping base kernels; the generic evaluator over the delta) under
// the combined statistics and merge exactly; every other shape runs the
// generic evaluator over the layered source.
func (l *Layered) Score(q Query, topK int, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	return l.ScoreFilteredWithResolver(q, topK, nil, nil, scratch, out)
}

// ScoreFiltered appends q's BM25 ranking over the live view restricted to
// ordinals set in fs (nil means unfiltered), pruning dead and filtered-out
// ordinals before BM25 scoring and heap insertion with 0 allocs/op warm.
func (l *Layered) ScoreFiltered(q Query, topK int, fs *filterset.FilterSet, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	return l.ScoreFilteredWithResolver(q, topK, fs, nil, scratch, out)
}

// ScoreFilteredWithResolver appends q's BM25 ranking over the live view
// restricted to documents permitted by (fs, res). When res == nil, uint64(DocID)
// is tested directly as the FilterSet ordinal (identity mode).
func (l *Layered) ScoreFilteredWithResolver(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	if fs != nil && fs.Popcount() == 0 {
		return out, StreamStats{}, nil
	}
	if l.plain() {
		return l.base.ScoreFilteredWithResolver(q, topK, fs, res, scratch, out)
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	ls := rs.bindLayered(l)
	base := len(out)
	var kst StreamStats
	var kerr error
	handled := false
	if topK > 0 {
		switch q.Op {
		case OpTerm:
			out, kst, kerr = ls.topKTerm(q, topK, fs, res, out)
			handled = true
		case OpOr, OpAnd:
			if len(q.Kids) > 0 && allTerms(q.Kids) {
				out, kst, kerr = ls.topKTerms(q, topK, fs, res, out)
				handled = true
			}
		case OpPhrase:
			out, kst, kerr = ls.topKPhrase(q, topK, fs, res, out)
			handled = true
		}
	}
	if !handled {
		qs := &rs.qs
		qs.scratchS = qs.scratchS[:0]
		scoreIntoWithScratch(ls, qs, q, &qs.scratchS)
		filtered := filterScoredByFilterSet(qs.scratchS, fs, res)
		out = append(out, topKScored(filtered, topK)...)
		qs.scratchS = qs.scratchS[:0]
	}
	stats, err := rs.unbindLayered()
	stats.BlocksTotal += kst.BlocksTotal
	stats.BlocksRead += kst.BlocksRead
	stats.BlocksSkipped += kst.BlocksSkipped
	stats.BytesRead += kst.BytesRead
	if err == nil {
		err = kerr
	}
	if err != nil {
		return out[:base], stats, err
	}
	return out, stats, nil
}

// ScoreFilteredInto implements hybrid.TextSearcher directly on *Layered with
// zero wrapper allocations.
func (l *Layered) ScoreFilteredInto(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, scratch *SealedReadScratch, out []Scored) ([]Scored, error) {
	scored, _, err := l.ScoreFilteredWithResolver(q, topK, fs, res, scratch, out)
	return scored, err
}

// ParseNaturalQuery builds a BM25 OR query from free-text input using the
// default analyzer (matching SealedReader, which always uses AnalyzerDefault).
func (l *Layered) ParseNaturalQuery(text string) Query {
	return parseNaturalDefault(text)
}

// deltaTopK appends the delta layer's top-K for q under the pinned
// statistics, rank ordered, into the layered scratch.
func (s *layeredSource) deltaTopK(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver) []Scored {
	lay := &s.rs.lay
	lay.scored = lay.scored[:0]
	if s.l.delta == nil || s.l.delta.nDocs == 0 || (fs != nil && fs.Popcount() == 0) {
		return lay.scored
	}
	scoreIntoWithScratch(&lay.delta, &s.rs.qs, q, &lay.scored)
	filtered := filterScoredByFilterSet(lay.scored, fs, res)
	return topKScored(filtered, topK)
}

func (s *layeredSource) topKTerm(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, StreamStats, error) {
	var st StreamStats
	nDocs, tokens := s.l.corpus()
	if nDocs == 0 {
		return out, st, nil
	}
	df := s.df(q.Term)
	if df == 0 || s.base.err != nil {
		return out, st, nil
	}
	mark := len(out)
	out, st, err := s.l.base.topKTermStats(q.Term, idf(nDocs, df), float64(tokens)/float64(nDocs),
		q.boostOf(), topK, s.base.dead, fs, res, s.rs, out)
	if err != nil {
		return out[:mark], st, err
	}
	return s.rs.lay.mergeTopK(out, mark, s.deltaTopK(q, topK, fs, res), topK), st, nil
}

// topKTerms serves all-term ORs (Block-Max WAND) and ANDs: one live
// frequency per kid, staged before the base kernel runs.
func (s *layeredSource) topKTerms(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, StreamStats, error) {
	var st StreamStats
	nDocs, tokens := s.l.corpus()
	if nDocs == 0 {
		return out, st, nil
	}
	rs := s.rs
	dfs := rs.kidDF[:0]
	for _, k := range q.Kids {
		dfs = append(dfs, s.df(k.Term))
	}
	rs.kidDF = dfs
	if s.base.err != nil {
		return out, st, nil
	}
	avg := float64(tokens) / float64(nDocs)
	mark := len(out)
	var err error
	if q.Op == OpOr {
		out, st, err = s.l.base.topKOrWAND(q.Kids, q.boostOf(), topK, nDocs, avg, dfs, s.base.dead, fs, res, rs, out)
	} else {
		out, st, err = s.l.base.topKAnd(q.Kids, q.boostOf(), topK, nDocs, avg, dfs, s.base.dead, fs, res, rs, out)
	}
	if err != nil {
		return out[:mark], st, err
	}
	return rs.lay.mergeTopK(out, mark, s.deltaTopK(q, topK, fs, res), topK), st, nil
}

// topKPhrase counts both layers' live matches before scoring either: the
// phrase idf is over the combined match count.
func (s *layeredSource) topKPhrase(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, StreamStats, error) {
	var st StreamStats
	nDocs, tokens := s.l.corpus()
	if len(q.Phrase) == 0 || nDocs == 0 {
		return out, st, nil
	}
	base := s.l.base
	rs := s.rs
	var mb []DocID
	var tfb, dlb []float64
	if base.nDocs > 0 {
		if !base.hasPositions {
			return out, st, errNoPositions
		}
		var err error
		mb, tfb, dlb, err = base.phraseCollect(q.Phrase, q.Slop, s.base.dead, rs, &st)
		if err != nil {
			return out, st, err
		}
	}
	lay := &rs.lay
	md, tfd, dld := lay.docs[:0], lay.tf[:0], lay.dl[:0]
	if d := s.l.delta; d != nil {
		md, tfd, dld = d.phraseCounts(&rs.qs, q.Phrase, q.Slop, md, tfd, dld)
	}
	lay.docs, lay.tf, lay.dl = md[:0], tfd[:0], dld[:0]
	totalMatched := len(mb) + len(md)
	if totalMatched == 0 {
		return out, st, nil
	}
	idfV, avg, boost := idf(nDocs, totalMatched), float64(tokens)/float64(nDocs), q.boostOf()
	h := rs.heap[:0]
	if fs != nil {
		w := 0
		for i, doc := range mb {
			if filterAllowsDoc(fs, res, doc) {
				mb[w], tfb[w], dlb[w] = doc, tfb[i], dlb[i]
				w++
			}
		}
		mb, tfb, dlb = mb[:w], tfb[:w], dlb[:w]
		w = 0
		for i, doc := range md {
			if filterAllowsDoc(fs, res, doc) {
				md[w], tfd[w], dld[w] = doc, tfd[i], dld[i]
				w++
			}
		}
		md, tfd, dld = md[:w], tfd[:w], dld[:w]
	}
	if len(mb) > 0 {
		scores := bm25Scores(idfV, avg, boost, tfb, dlb, rs.sc[:0])
		for i, doc := range mb {
			h = append(h, Scored{Doc: doc, Score: scores[i]})
		}
		rs.sc = scores[:0]
	}
	if len(md) > 0 {
		scores := bm25Scores(idfV, avg, boost, tfd, dld, lay.sc[:0])
		for i, doc := range md {
			h = append(h, Scored{Doc: doc, Score: scores[i]})
		}
		lay.sc = scores[:0]
	}
	h = topKScored(h, topK)
	rs.heap = h[:0]
	return append(out, h...), st, nil
}
