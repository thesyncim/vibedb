package tin

import "math/bits"

// layeredScratch is one layered query's staging inside SealedReadScratch:
// the two source views and the delta layer's runs before they merge.
type layeredScratch struct {
	src    layeredSource
	delta  deltaSource
	docs   []DocID
	spans  []spanHit
	scored []Scored
	merge  []Scored
	tf     []float64
	dl     []float64
	sc     []float64
	ords   []DocID
}

// bindLayered points rs at l for one query. The base source filters by
// l's tombstones; the shared queryScratch drops any length cache another
// index left behind.
func (rs *SealedReadScratch) bindLayered(l *Layered) *layeredSource {
	rs.src = sealedSource{sr: l.base, rs: rs, dead: l.liveDead()}
	rs.qs.dropRefs()
	lay := &rs.lay
	lay.src = layeredSource{l: l, base: &rs.src, rs: rs}
	lay.delta = deltaSource{Index: l.delta, ls: &lay.src}
	return &lay.src
}

// unbindLayered drops every reference the query took, returning its
// latched error and block statistics.
func (rs *SealedReadScratch) unbindLayered() (StreamStats, error) {
	st, err := rs.unbind()
	rs.lay.src = layeredSource{}
	rs.lay.delta = deltaSource{}
	rs.qs.dropRefs()
	return st, err
}

// layeredSource is the live view as one postingSource: every leaf runs on
// the base layer (dead filtered) and the delta, and merges the two
// ascending runs by DocID. Documents are disjoint across layers, so the
// merge never sees a tie.
type layeredSource struct {
	l    *Layered
	base *sealedSource
	rs   *SealedReadScratch
}

var _ postingSource = (*layeredSource)(nil)

func (s *layeredSource) corpus() (int, uint64) { return s.l.corpus() }

func (s *layeredSource) termDocCount(term uint64) int { return s.df(term) }

// df resolves term's live frequency, latching an I/O error into the base
// source like any leaf.
func (s *layeredSource) df(term uint64) int {
	if s.base.err != nil {
		return 0
	}
	n, err := s.l.liveDF(term, s.rs)
	if err != nil {
		s.base.fail(err)
		return 0
	}
	return n
}

func (s *layeredSource) appendTermDocs(sc *queryScratch, term uint64, out []DocID) []DocID {
	mark := len(out)
	out = s.base.appendTermDocs(sc, term, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.appendTermDocs(sc, term, lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

func (s *layeredSource) appendTermSpans(sc *queryScratch, term uint64, out []spanHit) []spanHit {
	mark := len(out)
	out = s.base.appendTermSpans(sc, term, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.spans = d.appendTermSpans(sc, term, lay.spans[:0])
		out = mergeSpansTail(out, mark, lay.spans)
	}
	return out
}

// scoreTerm scores both layers under the combined statistics: the base
// run dead-filtered, the delta run through the pinned kernel (never the
// delta's own N, avg, or df).
func (s *layeredSource) scoreTerm(sc *queryScratch, term uint64, boost float64, acc *[]Scored) {
	nDocs, tokens := s.l.corpus()
	if nDocs == 0 {
		return
	}
	df := s.df(term)
	if df == 0 {
		return
	}
	idfV, avg := idf(nDocs, df), float64(tokens)/float64(nDocs)
	mark := len(*acc)
	s.base.scoreTermWith(sc, term, boost, idfV, avg, acc)
	if d := s.l.delta; d != nil {
		if p := d.postingsOf(term); p != nil {
			lay := &s.rs.lay
			lay.scored = lay.scored[:0]
			d.scoreTermPinned(sc, p, boost, idfV, avg, &lay.scored)
			*acc = mergeScoredTail(*acc, mark, lay.scored)
		}
	}
}

func (s *layeredSource) matchTermsIntoWithScratch(sc *queryScratch, kids []Query, out []DocID) []DocID {
	mark := len(out)
	out = s.base.matchTermsIntoWithScratch(sc, kids, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.matchTermsIntoWithScratch(sc, kids, lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

func (s *layeredSource) matchPhraseDocsWithScratch(sc *queryScratch, ph []PhrasePos, slop int, out []DocID) []DocID {
	mark := len(out)
	out = s.base.matchPhraseDocsWithScratch(sc, ph, slop, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.matchPhraseDocsWithScratch(sc, ph, slop, lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

func (s *layeredSource) phraseSpans(sc *queryScratch, ph []PhrasePos, slop int, out []spanHit) []spanHit {
	mark := len(out)
	out = s.base.phraseSpans(sc, ph, slop, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.spans = d.phraseSpans(sc, ph, slop, lay.spans[:0])
		out = mergeSpansTail(out, mark, lay.spans)
	}
	return out
}

func (s *layeredSource) appendAllDocs(out []DocID) []DocID {
	mark := len(out)
	out = s.base.appendAllDocs(out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.appendAllDocs(lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

// appendAllSpans keeps the leaf's contract that all of out ends sorted
// (earlier contents included), as both underlying leaves do.
func (s *layeredSource) appendAllSpans(out []spanHit) []spanHit {
	out = s.base.appendAllSpans(out)
	if d := s.l.delta; d != nil {
		for gi := range d.docs.groups {
			gr := &d.docs.groups[gi]
			occ := u64MatchOccupied(gr.ctrl)
			for occ != 0 {
				slot := bits.TrailingZeros64(occ) >> 3
				occ &= occ - 1
				out = append(out, spanHit{doc: DocID(gr.keys[slot]), start: 0, end: gr.vals[slot].length})
			}
		}
		sortSpanHits(out)
	}
	return out
}

func (s *layeredSource) filterSpans(f FilterSpec, in, out []spanHit) []spanHit {
	for _, sp := range in {
		if length, ok := s.l.docLen(sp.doc); ok {
			if window := filterWindowLen(f, length); sp.start >= window[0] && sp.end <= window[1] {
				out = append(out, sp)
			}
		}
	}
	return out
}

func (s *layeredSource) appendDocLens(_ *queryScratch, docs []DocID, dl []float64) []float64 {
	for _, d := range docs {
		length, _ := s.l.docLen(d)
		dl = append(dl, float64(length))
	}
	return dl
}

// deltaSource is the delta layer alone under the layered view's pinned
// statistics: the per-layer top-K paths run the generic evaluator over it.
// Every leaf but the statistics and term scoring is the Index's own.
type deltaSource struct {
	*Index
	ls *layeredSource
}

var _ postingSource = (*deltaSource)(nil)

func (d *deltaSource) corpus() (int, uint64) { return d.ls.l.corpus() }

func (d *deltaSource) termDocCount(term uint64) int { return d.ls.df(term) }

func (d *deltaSource) scoreTerm(sc *queryScratch, term uint64, boost float64, acc *[]Scored) {
	p := d.postingsOf(term)
	if p == nil {
		return
	}
	nDocs, tokens := d.ls.l.corpus()
	if nDocs == 0 {
		return
	}
	d.scoreTermPinned(sc, p, boost, idf(nDocs, d.ls.df(term)), float64(tokens)/float64(nDocs), acc)
}

// mergeDocsTail merges the ascending run b into the ascending run
// out[mark:] in place, back to front: out grows by len(b) and every write
// lands at or above the next unread element. b must not alias out.
func mergeDocsTail(out []DocID, mark int, b []DocID) []DocID {
	if len(b) == 0 {
		return out
	}
	n := len(out)
	if n == mark || out[n-1] < b[0] {
		return append(out, b...)
	}
	out = append(out, b...)
	i, j := n-1, len(b)-1
	for k := len(out) - 1; j >= 0; k-- {
		if i >= mark && out[i] > b[j] {
			out[k] = out[i]
			i--
		} else {
			out[k] = b[j]
			j--
		}
	}
	return out
}

// mergeSpansTail is mergeDocsTail over (doc, start) ordered spans whose
// documents are disjoint between the runs, so the document decides.
func mergeSpansTail(out []spanHit, mark int, b []spanHit) []spanHit {
	if len(b) == 0 {
		return out
	}
	n := len(out)
	if n == mark || out[n-1].doc < b[0].doc {
		return append(out, b...)
	}
	out = append(out, b...)
	i, j := n-1, len(b)-1
	for k := len(out) - 1; j >= 0; k-- {
		if i >= mark && out[i].doc > b[j].doc {
			out[k] = out[i]
			i--
		} else {
			out[k] = b[j]
			j--
		}
	}
	return out
}

// mergeScoredTail is mergeDocsTail over document-ascending scored runs.
func mergeScoredTail(out []Scored, mark int, b []Scored) []Scored {
	if len(b) == 0 {
		return out
	}
	n := len(out)
	if n == mark || out[n-1].Doc < b[0].Doc {
		return append(out, b...)
	}
	out = append(out, b...)
	i, j := n-1, len(b)-1
	for k := len(out) - 1; j >= 0; k-- {
		if i >= mark && out[i].Doc > b[j].Doc {
			out[k] = out[i]
			i--
		} else {
			out[k] = b[j]
			j--
		}
	}
	return out
}

// mergeTopK merges the rank-ordered run b into the rank-ordered run
// out[mark:] and keeps the best topK (all when topK <= 0) under the
// single-index order (score desc, DocID asc), through merge staging.
func (lay *layeredScratch) mergeTopK(out []Scored, mark int, b []Scored, topK int) []Scored {
	if len(b) == 0 {
		return out
	}
	a := append(lay.merge[:0], out[mark:]...)
	out = out[:mark]
	i, j := 0, 0
	for (i < len(a) || j < len(b)) && (topK <= 0 || len(out)-mark < topK) {
		if j == len(b) || (i < len(a) && cmpScoredDesc(a[i], b[j]) < 0) {
			out = append(out, a[i])
			i++
		} else {
			out = append(out, b[j])
			j++
		}
	}
	lay.merge = a[:0]
	return out
}
