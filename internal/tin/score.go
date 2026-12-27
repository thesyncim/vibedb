package tin

import (
	"cmp"
	"slices"

	"github.com/thesyncim/vibedb/internal/filterset"
)

// Score appends BM25-scored hits for q, descending by score (ties by DocID),
// truncated to topK when topK > 0. It takes the shared read lock and reuses
// pooled per-query scratch; a warmed call allocates only when out must grow.
func (ix *Index) Score(q Query, topK int, out []Scored) []Scored {
	return ix.ScoreFiltered(q, topK, nil, out)
}

// ScoreFiltered appends BM25-scored hits for q restricted to ordinals set in
// fs (nil means unfiltered), pruning non-matching documents before BM25
// scoring and heap insertion with 0 allocs/op on warm calls.
func (ix *Index) ScoreFiltered(q Query, topK int, fs *filterset.FilterSet, out []Scored) []Scored {
	return ix.ScoreFilteredWithResolver(q, topK, fs, nil, out)
}

// ScoreFilteredWithResolver appends BM25-scored hits for q restricted to
// documents permitted by (fs, res). When res == nil, uint64(DocID) is tested
// directly as the FilterSet ordinal (identity mode).
func (ix *Index) ScoreFilteredWithResolver(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) []Scored {
	if fs != nil && fs.Popcount() == 0 {
		return out
	}
	ix.rlockSorted()
	defer ix.mu.RUnlock()
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	if topK > 0 {
		switch q.Op {
		case OpTerm:
			if s, ok := ix.scoreSingleTopKFiltered(sc, q.Term, q.boostOf(), topK, fs, res, out); ok {
				return s
			}
		case OpAnd:
			if s, ok := ix.scoreAndTopKFiltered(sc, q, topK, fs, res, out); ok {
				return s
			}
		case OpOr:
			if s, ok := ix.scoreOrTopKFiltered(sc, q, topK, fs, res, out); ok {
				return s
			}
		}
	}
	sc.scratchS = sc.scratchS[:0]
	scoreIntoWithScratch(ix, sc, q, &sc.scratchS)
	s := filterScoredByFilterSet(sc.scratchS, fs, res)
	s = topKScored(s, topK)
	out = append(out, s...)
	sc.scratchS = sc.scratchS[:0]
	return out
}

// ScoreFilteredInto implements hybrid.TextSearcher directly on *Index with
// zero wrapper allocations.
func (ix *Index) ScoreFilteredInto(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, _ *SealedReadScratch, out []Scored) ([]Scored, error) {
	return ix.ScoreFilteredWithResolver(q, topK, fs, res, out), nil
}

// scoreIntoWithScratch appends q's BM25 over its matching documents to acc.
// Terms and phrases score from posting frequencies; proximity, relations,
// filters, and thresholds score their resulting span counts as occurrence
// frequencies; booleans sum their children. Every level scales by its boost.
//
// Canonical score: for any query, a document's score is the left fold
// (from 0) of its matching kids' contributions in query-kid order, times
// the node's boost, evaluated recursively — a term contributes
// bm25One(idf, avg, termBoost, tf, dl). It never depends on DocID
// assignment, list lengths, gates, or which path ran: this streaming
// pipeline, the AND cores (score_and.go), WAND (score_wand.go), the
// sealed stream readers, and ScoreSingle all produce these bits, so
// rankings from several layers or shards merge exactly.
//
// Each call appends only to acc[len(acc):] and leaves a document-ascending
// run with one entry per matching document: boolean nodes work on their
// own suffix, so nesting never merges, filters, or scales a sibling's
// contributions.
func scoreIntoWithScratch(src postingSource, sc *queryScratch, q Query, acc *[]Scored) {
	base := len(*acc)
	switch q.Op {
	case OpTerm:
		src.scoreTerm(sc, q.Term, q.boostOf(), acc)
	case OpPhrase:
		scorePhrase(src, sc, q.Phrase, q.Slop, q.boostOf(), acc)
	case OpAnd:
		if len(q.Kids) == 0 {
			return
		}
		scoreKids(src, sc, q.Kids, acc)
		// Summation ranges over the union; AND ranks only the
		// intersection, staged on the document stack.
		mark := len(sc.docStack)
		pushMatch(src, sc, q)
		filterScored(acc, base, sc.docStack[mark:])
		sc.docStack = sc.docStack[:mark]
		scaleScores((*acc)[base:], q.boostOf())
	case OpOr:
		scoreKids(src, sc, q.Kids, acc)
		scaleScores((*acc)[base:], q.boostOf())
	case OpAndNot:
		if len(q.Kids) == 0 {
			return
		}
		scoreIntoWithScratch(src, sc, q.Kids[0], acc)
		mark := len(sc.docStack)
		for _, k := range q.Kids[1:] {
			pushMatch(src, sc, k)
		}
		banned := sc.docStack[mark:]
		sortDocIDs(banned)
		subtractScored(acc, base, dedupeInto(banned))
		sc.docStack = sc.docStack[:mark]
		scaleScores((*acc)[base:], q.boostOf())
	case OpAll:
		mark := len(sc.docStack)
		sc.docStack = src.appendAllDocs(sc.docStack)
		for _, id := range sc.docStack[mark:] {
			*acc = append(*acc, Scored{Doc: id, Score: q.boostOf()})
		}
		sc.docStack = sc.docStack[:mark]
	case OpAtLeast:
		scoreKids(src, sc, q.Kids, acc)
		// Keep only documents matching enough kids: every kid's match
		// run stacks back to back, then one sort counts them.
		mark := len(sc.docStack)
		for _, k := range q.Kids {
			pushMatch(src, sc, k)
		}
		filterScored(acc, base, atLeastRuns(sc.docStack[mark:], q.Threshold))
		sc.docStack = sc.docStack[:mark]
		scaleScores((*acc)[base:], q.boostOf())
	default:
		scoreSpans(src, sc, evalIntoWithScratch(src, sc, q, nil), q.boostOf(), acc)
	}
}

// scoreKids appends every kid's run in query order, then folds the runs
// into one document-ascending run whose per-document sums add kid
// contributions in kid order (the canonical fold). Run boundaries ride a
// scratch stack, so nested booleans push above their parent's marks.
func scoreKids(src postingSource, sc *queryScratch, kids []Query, acc *[]Scored) {
	base := len(*acc)
	mark := len(sc.runEnds)
	for _, k := range kids {
		scoreIntoWithScratch(src, sc, k, acc)
		sc.runEnds = append(sc.runEnds, len(*acc))
	}
	sc.mergeRuns(acc, base, sc.runEnds[mark:])
	sc.runEnds = sc.runEnds[:mark]
}

// runHead is one kid run's cursor in mergeRuns: next row, end, and kid
// index, the tie-break that makes equal documents pop in kid order.
type runHead struct {
	pos, end, kid int
}

// mergeRuns k-way merges the document-ascending, duplicate-free runs
// acc[base:ends[0]], acc[ends[0]:ends[1]], ... into one run at acc[base:],
// summing a document's entries from 0 in run (kid) order. A heap keyed by
// (doc, kid) pops every entry of one document consecutively and in kid
// order, so the sums are exactly the canonical left fold, in O(n log k)
// with no allocation once mergeOut and runHeads are warm. One non-empty
// run is already canonical and stays in place.
func (sc *queryScratch) mergeRuns(acc *[]Scored, base int, ends []int) {
	s := *acc
	h := sc.runHeads[:0]
	start := base
	for k, e := range ends {
		if e > start {
			h = append(h, runHead{pos: start, end: e, kid: k})
		}
		start = e
	}
	if len(h) < 2 {
		sc.runHeads = h[:0]
		return
	}
	less := func(a, b runHead) bool {
		da, db := s[a.pos].Doc, s[b.pos].Doc
		return da < db || (da == db && a.kid < b.kid)
	}
	down := func(i int) {
		for {
			m, l, r := i, 2*i+1, 2*i+2
			if l < len(h) && less(h[l], h[m]) {
				m = l
			}
			if r < len(h) && less(h[r], h[m]) {
				m = r
			}
			if m == i {
				return
			}
			h[i], h[m] = h[m], h[i]
			i = m
		}
	}
	for i := len(h)/2 - 1; i >= 0; i-- {
		down(i)
	}
	out := sc.mergeOut[:0]
	for len(h) > 0 {
		e := s[h[0].pos]
		if n := len(out); n > 0 && out[n-1].Doc == e.Doc {
			out[n-1].Score += e.Score
		} else {
			out = append(out, Scored{Doc: e.Doc, Score: 0 + e.Score})
		}
		if h[0].pos++; h[0].pos == h[0].end {
			h[0] = h[len(h)-1]
			h = h[:len(h)-1]
		}
		down(0)
	}
	*acc = append(s[:base], out...)
	sc.mergeOut, sc.runHeads = out[:0], h[:0]
}

// filterScored keeps acc[base:] hits whose document is in keep. The run
// must be document-ordered and keep ascending.
func filterScored(acc *[]Scored, base int, keep []DocID) {
	s := *acc
	w, j := base, 0
	for _, h := range s[base:] {
		for j < len(keep) && keep[j] < h.Doc {
			j++
		}
		if j < len(keep) && keep[j] == h.Doc {
			s[w] = h
			w++
		}
	}
	*acc = s[:w]
}

// subtractScored drops acc[base:] hits whose document is in banned; both
// ascending.
func subtractScored(acc *[]Scored, base int, banned []DocID) {
	s := *acc
	w, j := base, 0
	for _, h := range s[base:] {
		for j < len(banned) && banned[j] < h.Doc {
			j++
		}
		if j < len(banned) && banned[j] == h.Doc {
			continue
		}
		s[w] = h
		w++
	}
	*acc = s[:w]
}

// scaleScores multiplies one node's run by its boost.
func scaleScores(run []Scored, boost float64) {
	if boost == 1 {
		return
	}
	for i := range run {
		run[i].Score *= boost
	}
}

// scoreTerm adds one term's BM25 contribution over its posting list. It
// gathers frequencies and lengths into reused scratch, then runs the (wide
// or scalar) kernel over the flat arrays.
func (ix *Index) scoreTerm(qsc *queryScratch, term uint64, boost float64, acc *[]Scored) {
	p := ix.postingsOf(term)
	if p == nil || ix.nDocs == 0 {
		return
	}
	ix.scoreTermPinned(qsc, p, boost, idf(ix.nDocs, p.docCount()), float64(ix.tokens)/float64(ix.nDocs), acc)
}

// scoreTermPinned appends p's BM25 run under caller-pinned (idf, avg): the
// index's own statistics (scoreTerm), or the layered view's combined ones
// when this index is a delta layer, which must never score with its local
// document count, length average, or frequency.
func (ix *Index) scoreTermPinned(qsc *queryScratch, p *postings, boost, idf, avg float64, acc *[]Scored) {
	tf, dl, sc := qsc.scoreTF[:0], qsc.scoreDL[:0], qsc.scoreOut[:0]
	var ids []DocID
	if p.sealed == nil {
		ids = p.ids
		for i, id := range p.ids {
			tf = append(tf, float64(p.off[i+1]-p.off[i]))
			dl = append(dl, float64(qsc.docLength(ix, id)))
		}
	} else {
		ids, tf, dl = ix.sealedScoreGather(qsc, p.sealed, tf, dl)
	}
	sc = bm25Scores(idf, avg, boost, tf, dl, sc)
	for i, id := range ids {
		*acc = append(*acc, Scored{Doc: id, Score: sc[i]})
	}
	qsc.scoreTF, qsc.scoreDL, qsc.scoreOut = tf[:0], dl[:0], sc[:0]
}

// scorePhrase scores phrase occurrences like a term whose frequency is the
// occurrence count.
func scorePhrase(src postingSource, qsc *queryScratch, ph []PhrasePos, slop int, boost float64, acc *[]Scored) {
	if nDocs, _ := src.corpus(); len(ph) == 0 || nDocs == 0 {
		return
	}
	spans := src.phraseSpans(qsc, ph, slop, nil)
	scoreSpans(src, qsc, spans, boost, acc)
}

// scoreSpans scores span hits with BM25 over occurrence counts: tf is the
// document's span count, df the number of spanned documents.
func scoreSpans(src postingSource, qsc *queryScratch, spans []spanHit, boost float64, acc *[]Scored) {
	nDocs, tokens := src.corpus()
	if len(spans) == 0 || nDocs == 0 {
		return
	}
	// The phrase walk has released its candidates. Reuse that lane for
	// the document projection and accumulate frequencies in the same pass.
	matched := qsc.matchCands[:0]
	tf, dl, sc := qsc.scoreTF[:0], qsc.scoreDL[:0], qsc.scoreOut[:0]
	for i := 0; i < len(spans); {
		j := skipDoc(spans, i)
		matched = append(matched, spans[i].doc)
		tf = append(tf, float64(j-i))
		i = j
	}
	qsc.matchCands = matched[:0]
	idf := idf(nDocs, len(matched))
	avg := float64(tokens) / float64(nDocs)
	dl = src.appendDocLens(qsc, matched, dl)
	sc = bm25Scores(idf, avg, boost, tf, dl, sc)
	for k, d := range matched {
		*acc = append(*acc, Scored{Doc: d, Score: sc[k]})
	}
	qsc.scoreTF, qsc.scoreDL, qsc.scoreOut = tf[:0], dl[:0], sc[:0]
}

// The sorts below use slices.SortFunc with package-level comparators: unlike
// sort.Slice, nothing boxes through any or reflect, so sorting allocates
// nothing and stays off the hot path's budget.
func sortScored(s []Scored) {
	slices.SortFunc(s, cmpScoredDesc)
}

// topKScored returns s's best topK hits in rank order: quickselect
// partition by the same total order sortScored uses, then sort the prefix.
// Bit-identical to sorting all and truncating (the comparator breaks every
// tie by DocID, so the top-K set and its order are unique), at O(n)
// average instead of O(n log n). topK <= 0 keeps every hit, sorted.
func topKScored(s []Scored, topK int) []Scored {
	if topK <= 0 || topK >= len(s) {
		sortScored(s)
		return s
	}
	quickselectScored(s, topK)
	prefix := s[:topK]
	sortScored(prefix)
	return prefix
}

// quickselectScored rearranges s so its first k elements are its k best
// (unordered). Deterministic middle pivot, three-way partition, in place.
// The equal band matters: under this comparator equal entries are
// identical (Doc, Score) pairs, hence interchangeable, and a zero-boost
// query scores everything equal — two-way schemes degrade to quadratic
// there while this one returns in one pass.
func quickselectScored(s []Scored, k int) {
	lo, hi := 0, len(s)
	for hi-lo > 1 {
		p := s[lo+(hi-lo)/2]
		lt, i, gt := lo, lo, hi-1
		for i <= gt {
			switch c := cmpScoredDesc(s[i], p); {
			case c < 0:
				s[lt], s[i] = s[i], s[lt]
				lt++
				i++
			case c > 0:
				s[i], s[gt] = s[gt], s[i]
				gt--
			default:
				i++
			}
		}
		// [lo,lt) outranks everything else in range; [lt,gt] ties the
		// pivot (identical pairs); (gt,hi) ranks below.
		switch {
		case k <= lt-lo:
			hi = lt
		case k <= gt-lo+1:
			return
		default:
			k -= gt - lo + 1
			lo = gt + 1
		}
	}
}

func cmpScoredDesc(a, b Scored) int {
	if a.Score != b.Score {
		if a.Score > b.Score {
			return -1
		}
		return 1
	}
	return cmp.Compare(a.Doc, b.Doc)
}
