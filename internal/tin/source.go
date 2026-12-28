package tin

import "math/bits"

// Evaluation sources. The generic evaluators — matchInto and pushMatch for
// documents, evalIntoWithScratch for spans, scoreIntoWithScratch for BM25,
// refreshScoreStats for transient-scoring statistics — walk the query tree
// over a postingSource. *Index and the streaming reader's per-query
// sealedSource (sealed_source.go) both implement it, so one tree walk, and
// therefore one canonical fold, serves the heap index and the on-disk
// sidecar: a document's score is the same left fold of the same kid
// contributions whichever source holds the postings.
//
// Granularity is the contract that keeps the heap paths where they were:
// every method consumes or produces one whole leaf — a term's posting run,
// a phrase's span run, an all-term conjunction, a batch of document
// lengths — and runs its per-posting loop concretely inside the source.
// Dynamic dispatch therefore costs one call per query node, never one per
// posting. Leaves report only what the heap leaf reported: an absent term
// appends nothing, a document absent from the length table is not a
// document for `*`, phrases, or filters, and scores length 0 elsewhere.
//
// Index methods run under ix.mu held for reading, exactly like the
// evaluators that call them.
type postingSource interface {
	// corpus reports the document count and total token count BM25
	// normalizes by.
	corpus() (nDocs int, tokens uint64)
	// termDocCount reports term's document frequency (0 when absent).
	termDocCount(term uint64) int
	// appendTermDocs appends term's documents, ascending.
	appendTermDocs(sc *queryScratch, term uint64, out []DocID) []DocID
	// appendTermSpans appends one span per occurrence of term, (doc,
	// start) ascending.
	appendTermSpans(sc *queryScratch, term uint64, out []spanHit) []spanHit
	// scoreTerm appends term's BM25 run, document ascending.
	scoreTerm(sc *queryScratch, term uint64, boost float64, acc *[]Scored)
	// matchTermsIntoWithScratch appends the documents holding every
	// (term) kid, ascending.
	matchTermsIntoWithScratch(sc *queryScratch, kids []Query, out []DocID) []DocID
	// matchPhraseDocsWithScratch appends the documents a phrase matches,
	// ascending.
	matchPhraseDocsWithScratch(sc *queryScratch, ph []PhrasePos, slop int, out []DocID) []DocID
	// phraseSpans appends one span per matching anchor occurrence.
	phraseSpans(sc *queryScratch, ph []PhrasePos, slop int, out []spanHit) []spanHit
	// appendAllDocs appends every document of the length table, ascending.
	appendAllDocs(out []DocID) []DocID
	// appendAllSpans appends every document's whole extent, ascending.
	appendAllSpans(out []spanHit) []spanHit
	// filterSpans appends the spans of in lying inside f's window of
	// their document.
	filterSpans(f FilterSpec, in, out []spanHit) []spanHit
	// appendDocLens appends each document's length as a float64.
	appendDocLens(sc *queryScratch, docs []DocID, dl []float64) []float64
}

var _ postingSource = (*Index)(nil)

func (ix *Index) corpus() (int, uint64) { return ix.nDocs, ix.tokens }

func (ix *Index) termDocCount(term uint64) int {
	if p := ix.postingsOf(term); p != nil {
		return p.docCount()
	}
	return 0
}

func (ix *Index) appendTermDocs(_ *queryScratch, term uint64, out []DocID) []DocID {
	if p := ix.postingsOf(term); p != nil {
		out = ix.appendList(out, p)
	}
	return out
}

func (ix *Index) appendTermSpans(_ *queryScratch, term uint64, out []spanHit) []spanHit {
	p := ix.postingsOf(term)
	if p == nil {
		return out
	}
	if p.sealed != nil {
		return p.sealed.appendSpans(out)
	}
	for i, id := range p.ids {
		for _, pos := range p.positions(i) {
			out = append(out, spanHit{doc: id, start: pos, end: pos + 1})
		}
	}
	return out
}

func (ix *Index) appendAllDocs(out []DocID) []DocID {
	base := len(out)
	for gi := range ix.docs.groups {
		gr := &ix.docs.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			out = append(out, DocID(gr.keys[slot]))
		}
	}
	// Table order is hash-ordered; every run contract wants ascending documents.
	sortDocIDs(out[base:])
	return out
}

func (ix *Index) appendAllSpans(out []spanHit) []spanHit {
	for gi := range ix.docs.groups {
		gr := &ix.docs.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			out = append(out, spanHit{doc: DocID(gr.keys[slot]), start: 0, end: gr.vals[slot].length})
		}
	}
	sortSpanHits(out)
	return out
}

func (ix *Index) filterSpans(f FilterSpec, in, out []spanHit) []spanHit {
	for _, s := range in {
		if window, ok := ix.filterWindow(f, s.doc); ok && s.start >= window[0] && s.end <= window[1] {
			out = append(out, s)
		}
	}
	return out
}

func (ix *Index) appendDocLens(sc *queryScratch, docs []DocID, dl []float64) []float64 {
	for _, d := range docs {
		dl = append(dl, float64(sc.docLength(ix, d)))
	}
	return dl
}
