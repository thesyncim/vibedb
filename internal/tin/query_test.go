package tin

import "testing"

func TestSealedPhraseScratchZeroAlloc(t *testing.T) {
	const n = 2*sealedBlockRows + 1
	ix := NewIndex()
	for i := range n {
		text := "apple gap banana"
		if i%2 == 0 {
			text = "prefix apple gap banana apple gap banana"
		}
		ix.Add(DocID(3*i+1), text)
	}
	ix.Seal()
	a, b := mustHash(t, "apple"), mustHash(t, "banana")
	if p := ix.postingsOf(a); p == nil || p.sealed == nil {
		t.Fatal("expected sealed postings")
	}

	// Repeating an alternative should not double the hit count.
	ph := []PhrasePos{{Alts: []uint64{a, a}}, {Any: true}, {Alts: []uint64{b}}}
	var sc queryScratch
	var terms, spans []spanHit
	var docs []DocID
	var tf, dl []float64
	allocs := testing.AllocsPerRun(20, func() {
		terms = ix.appendTermSpans(&sc, a, terms[:0])
		spans = ix.phraseSpans(&sc, ph, 0, spans[:0])
		docs, tf, dl = ix.phraseCounts(&sc, ph, 0, docs[:0], tf[:0], dl[:0])
	})
	if allocs != 0 {
		t.Fatalf("warm sealed spans and phrase counts allocated %g times", allocs)
	}
	if len(docs) != n || len(tf) != n || len(dl) != n || len(terms) != n+(n+1)/2 || len(spans) != len(terms) {
		t.Fatalf("docs=%d tf=%d dl=%d terms=%d spans=%d", len(docs), len(tf), len(dl), len(terms), len(spans))
	}
	k := 0
	for i, doc := range docs {
		count, length, start := 1, 3, uint32(0)
		if i%2 == 0 {
			count, length, start = 2, 7, 1
		}
		if doc != DocID(3*i+1) || tf[i] != float64(count) || dl[i] != float64(length) {
			t.Fatalf("row %d got doc=%d tf=%g dl=%g", i, doc, tf[i], dl[i])
		}
		for range count {
			if terms[k] != (spanHit{doc, start, start + 1}) || spans[k] != (spanHit{doc, start, start + 3}) {
				t.Fatalf("hit %d got term=%v phrase=%v", k, terms[k], spans[k])
			}
			start += 3
			k++
		}
	}
}

// Tests that exercise individual evaluator paths use the same scratch
// lifecycle as Match and Score, bypassing their dispatch and locking.
func (ix *Index) matchTermsInto(kids []Query, out []DocID) []DocID {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.matchTermsIntoWithScratch(sc, kids, out)
}

func (ix *Index) evalInto(q Query, out []spanHit) []spanHit {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return evalIntoWithScratch(ix, sc, q, out)
}

func (ix *Index) matchPhraseDocs(ph []PhrasePos, slop int, out []DocID) []DocID {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.matchPhraseDocsWithScratch(sc, ph, slop, out)
}

func (ix *Index) matchExactPairDocs(ha, hb uint64, out []DocID) []DocID {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.matchExactPairDocsWithScratch(sc, ha, hb, out)
}

func (ix *Index) scoreInto(q Query, acc *[]Scored) {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	scoreIntoWithScratch(ix, sc, q, acc)
}

func (ix *Index) sealedRowPositions(s *sealedPostings, doc DocID, stage []uint32) ([]uint32, []uint32, bool) {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.sealedRowPositionsWithScratch(sc, s, doc, stage)
}

func (ix *Index) scoreOrTopK(q Query, topK int, out []Scored) ([]Scored, bool) {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.scoreOrTopKWithScratch(sc, q, topK, out)
}

func (ix *Index) scoreOrTopKWithScratch(sc *queryScratch, q Query, topK int, out []Scored) ([]Scored, bool) {
	return ix.scoreOrTopKFiltered(sc, q, topK, nil, nil, out)
}

func (ix *Index) scoreAndTopK(sc *queryScratch, q Query, topK int, out []Scored) ([]Scored, bool) {
	return ix.scoreAndTopKFiltered(sc, q, topK, nil, nil, out)
}
