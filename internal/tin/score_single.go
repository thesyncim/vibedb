package tin

// Transient single-document BM25 scoring. ScoreSingle answers what
// ix.Score attributes to one document, without touching the index: the
// caller pins collection statistics once per execution (ScoreStats) and
// scores rows lock-free against them. SQL SCORE() runs on this.
//
// The mirror rule: every arm below must produce bit-identical output to
// the corresponding scoreInto arm for the same document, given the same
// statistics. Term frequencies come from the row's own spans (positions
// for terms, span counts otherwise — exactly what scoreInto feeds the
// kernel), document frequency from the pinned per-node idf, length from
// the row's token count. TestScoreSingleAgreesWithScore proves the mirror
// over the whole operator corpus; any divergence there is a bug here, not
// drift, so the two switches must stay structurally identical — including
// the explicit operator lists, never `default`, so adding an operator to
// one forces a compile-time-adjacent decision in the other.

// ScoreStats pins a query's collection statistics for transient scoring.
// Refresh it per execution: dictionaries move between generations, and so
// do frequencies. Buffers persist across refreshes, so warm executions
// allocate nothing.
type ScoreStats struct {
	avg   float64
	nDocs int
	idfs  []float64
	buf   []DocID
}

// RefreshScoreStats recomputes st for q: average length plus one idf per
// idf-bearing node in preorder. Nodes that score by summing children
// (And, Or, AndNot, AtLeast) and OpAll carry no idf. The preorder must
// match scoreSingleInto's consumption order exactly.
func (ix *Index) RefreshScoreStats(q Query, st *ScoreStats) *ScoreStats {
	if st == nil {
		st = &ScoreStats{}
	}
	ix.rlockSorted()
	defer ix.mu.RUnlock()
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	refreshScoreStats(ix, sc, q, st)
	return st
}

// refreshScoreStats recomputes st for q over src: the walk Index and
// SealedReader share, so both pin identical statistics for identical
// postings.
func refreshScoreStats(src postingSource, sc *queryScratch, q Query, st *ScoreStats) {
	nDocs, tokens := src.corpus()
	st.nDocs = nDocs
	if nDocs == 0 {
		st.avg = 0
	} else {
		st.avg = float64(tokens) / float64(nDocs)
	}
	st.idfs = st.idfs[:0]
	refreshScoreWalk(src, sc, q, st)
}

// refreshScoreWalk pins one idf per idf-bearing node in preorder.
func refreshScoreWalk(src postingSource, sc *queryScratch, q Query, st *ScoreStats) {
	switch q.Op {
	case OpTerm:
		// A term's document frequency is its postings count: the same
		// length a full Match would append, without walking the list.
		st.idfs = append(st.idfs, idf(st.nDocs, src.termDocCount(q.Term)))
	case OpPhrase,
		OpThen, OpNear, OpWithin,
		OpEncloses, OpEnclosedBy, OpOverlapping, OpBefore, OpAfter,
		OpFilter:
		st.buf = matchInto(src, sc, q, st.buf[:0])
		st.idfs = append(st.idfs, idf(st.nDocs, len(st.buf)))
	}
	for _, k := range q.Kids {
		refreshScoreWalk(src, sc, k, st)
	}
}

// RefreshSegmentedStats recomputes st for q over shards exactly as
// RefreshScoreStats would over their union: document and token totals
// sum, term frequencies sum postings counts, and span nodes merge their
// per-shard matches. The preorder — and therefore every idf — matches
// scoreSingleInto's consumption order exactly, so per-row SCORE() values
// stay bit-identical to the single index. Buffers persist across
// refreshes, so warm executions allocate nothing beyond the merge's
// shard-bounded heap.
func RefreshSegmentedStats(shards []Shard, q Query, st *ScoreStats) *ScoreStats {
	if st == nil {
		st = &ScoreStats{}
	}
	nDocs := 0
	var tokens uint64
	for i := range shards {
		ix := shards[i].Ix
		if ix == nil {
			continue
		}
		ix.mu.RLock()
		nDocs += ix.nDocs
		tokens += ix.tokens
		ix.mu.RUnlock()
	}
	st.nDocs = nDocs
	if nDocs == 0 {
		st.avg = 0
	} else {
		st.avg = float64(tokens) / float64(nDocs)
	}
	st.idfs = st.idfs[:0]
	var walk func(q Query)
	walk = func(q Query) {
		switch q.Op {
		case OpTerm:
			n := 0
			for i := range shards {
				ix := shards[i].Ix
				if ix == nil {
					continue
				}
				ix.mu.RLock()
				if p := ix.postingsOf(q.Term); p != nil {
					n += p.docCount()
				}
				ix.mu.RUnlock()
			}
			st.idfs = append(st.idfs, idf(nDocs, n))
		case OpPhrase,
			OpThen, OpNear, OpWithin,
			OpEncloses, OpEnclosedBy, OpOverlapping, OpBefore, OpAfter,
			OpFilter:
			st.buf = MatchGathered(shards, q, st.buf[:0])
			st.idfs = append(st.idfs, idf(nDocs, len(st.buf)))
		}
		for _, k := range q.Kids {
			walk(k)
		}
	}
	walk(q)
	return st
}

// ScoreSingle reports text's BM25 score for q under the pinned statistics,
// with the same value ix.Score attributes to the document. A row that does
// not match scores 0 (like an unscored document, which simply has no
// entry). Warm scratch makes the call allocation-free: spans reuse the
// scratch arena, and the BM25 math is scalar.
func ScoreSingle(text string, q Query, st *ScoreStats, scratch *TextScratch) float64 {
	if st == nil {
		return 0
	}
	pairs := scanPairs(text, scratch.pairs[:0])
	if !needsPositions(q) {
		view := docView{pairs: pairs, length: uint32(len(pairs)), scratch: scratch}
		cur := scoreCursor{st: st}
		score, _ := view.scoreSingleUnsorted(q, &cur)
		scratch.pairs = pairs[:0]
		return score
	}
	sortTokPos(pairs)
	view := docView{pairs: pairs, length: uint32(len(pairs)), scratch: scratch}
	scratch.arena = scratch.arena[:0]
	cur := scoreCursor{st: st}
	score, _ := view.scoreSingleInto(q, &cur)
	scratch.pairs = pairs[:0]
	return score
}

// ScoreSingleBytes is ScoreSingle over a caller-owned buffer: same lanes,
// bit-identical scores, no string conversion. SQL SCORE() drives this lane;
// ScoreSingle stays for string owners.
func ScoreSingleBytes(buf []byte, q Query, st *ScoreStats, scratch *TextScratch) float64 {
	if st == nil {
		return 0
	}
	pairs := scanPairsBytes(buf, scratch.pairs[:0])
	if !needsPositions(q) {
		view := docView{pairs: pairs, length: uint32(len(pairs)), scratch: scratch}
		cur := scoreCursor{st: st}
		score, _ := view.scoreSingleUnsorted(q, &cur)
		scratch.pairs = pairs[:0]
		return score
	}
	sortTokPos(pairs)
	view := docView{pairs: pairs, length: uint32(len(pairs)), scratch: scratch}
	scratch.arena = scratch.arena[:0]
	cur := scoreCursor{st: st}
	score, _ := view.scoreSingleInto(q, &cur)
	scratch.pairs = pairs[:0]
	return score
}

// scoreSingleUnsorted mirrors scoreSingleInto over unsorted pairs for
// queries that never observe positions: term frequencies are linear
// counts, and the tree walk consumes pinned idfs in the same preorder,
// so values are bit-identical to the sorted path. Positional operators
// cannot reach here (needsPositions gates); the default arm still
// consumes idfs exactly like RefreshScoreStats' walk, so the cursor
// stays in sync even if the two ever disagree.
func (v docView) scoreSingleUnsorted(q Query, cur *scoreCursor) (float64, bool) {
	st := cur.st
	dl := float64(len(v.pairs))
	count := func(term uint64) float64 {
		n := 0
		for _, tp := range v.pairs {
			if tp.hash == term {
				n++
			}
		}
		return float64(n)
	}
	switch q.Op {
	case OpTerm:
		idf := cur.nextIdf()
		if st.nDocs == 0 {
			return 0, false
		}
		tf := count(q.Term)
		if tf == 0 {
			return 0, false
		}
		return bm25One(idf, st.avg, q.boostOf(), tf, dl), true
	case OpAnd:
		if len(q.Kids) == 0 {
			return 0, false
		}
		var sum float64
		matched := true
		for _, k := range q.Kids {
			s, ok := v.scoreSingleUnsorted(k, cur)
			if !ok {
				matched = false
				continue
			}
			sum += s
		}
		if !matched {
			return 0, false
		}
		return sum * q.boostOf(), true
	case OpOr:
		var sum float64
		matched := false
		for _, k := range q.Kids {
			s, ok := v.scoreSingleUnsorted(k, cur)
			if ok {
				matched = true
				sum += s
			}
		}
		if !matched {
			return 0, false
		}
		return sum * q.boostOf(), true
	case OpAndNot:
		if len(q.Kids) == 0 {
			return 0, false
		}
		// No short-circuit, as for AND: every kid consumes its pinned
		// idfs, or later siblings would read the wrong ones.
		s, ok := v.scoreSingleUnsorted(q.Kids[0], cur)
		for _, k := range q.Kids[1:] {
			if _, banned := v.scoreSingleUnsorted(k, cur); banned {
				ok = false
			}
		}
		if !ok {
			return 0, false
		}
		return s * q.boostOf(), true
	case OpAll:
		return q.boostOf(), true
	case OpAtLeast:
		var sum float64
		matched := 0
		for _, k := range q.Kids {
			s, ok := v.scoreSingleUnsorted(k, cur)
			if ok {
				matched++
				sum += s
			}
		}
		if matched < q.Threshold {
			return 0, false
		}
		return sum * q.boostOf(), true
	default:
		switch q.Op {
		case OpTerm, OpPhrase,
			OpThen, OpNear, OpWithin,
			OpEncloses, OpEnclosedBy, OpOverlapping, OpBefore, OpAfter,
			OpFilter:
			cur.nextIdf()
		}
		for _, k := range q.Kids {
			v.scoreSingleUnsorted(k, cur)
		}
		return 0, false
	}
}

// scoreCursor walks the pinned idfs in preorder, mirroring
// RefreshScoreStats' walk.
type scoreCursor struct {
	st *ScoreStats
	at int
}

// nextIdf consumes the next pinned idf.
func (c *scoreCursor) nextIdf() float64 {
	idf := c.st.idfs[c.at]
	c.at++
	return idf
}

// skipKids consumes the idfs RefreshScoreStats pinned for kids' subtrees
// without scoring them: a span node scores its own spans, but the walk
// pinned its kids' idfs too, and later siblings must not read them.
func (c *scoreCursor) skipKids(kids []Query) {
	for _, k := range kids {
		switch k.Op {
		case OpTerm, OpPhrase,
			OpThen, OpNear, OpWithin,
			OpEncloses, OpEnclosedBy, OpOverlapping, OpBefore, OpAfter,
			OpFilter:
			c.at++
		}
		c.skipKids(k.Kids)
	}
}

// scoreSingleInto mirrors scoreInto for one document: it returns the row's
// score contribution and whether the row matches. Term frequencies are the
// row's own span counts; membership is non-empty spans, the same test
// MatchSingle uses.
func (v docView) scoreSingleInto(q Query, cur *scoreCursor) (float64, bool) {
	st := cur.st
	dl := float64(len(v.pairs))
	switch q.Op {
	case OpTerm:
		idf := cur.nextIdf()
		if st.nDocs == 0 {
			return 0, false
		}
		tf := float64(len(v.positions(q.Term)))
		if tf == 0 {
			return 0, false
		}
		return bm25One(idf, st.avg, q.boostOf(), tf, dl), true
	case OpPhrase:
		idf := cur.nextIdf()
		if st.nDocs == 0 {
			return 0, false
		}
		s := v.scratch
		spans := v.phraseSpans(q.Phrase, q.Slop, s.arena[len(s.arena):len(s.arena)])
		s.arena = spans
		tf := float64(len(spans))
		if tf == 0 {
			return 0, false
		}
		return bm25One(idf, st.avg, q.boostOf(), tf, dl), true
	case OpAnd:
		if len(q.Kids) == 0 {
			return 0, false
		}
		// No short-circuit: every kid consumes its pinned idfs in
		// preorder, matched or not, so the cursor stays in sync.
		var sum float64
		matched := true
		for _, k := range q.Kids {
			s, ok := v.scoreSingleInto(k, cur)
			if !ok {
				matched = false
				continue
			}
			sum += s
		}
		if !matched {
			return 0, false
		}
		return sum * q.boostOf(), true
	case OpOr:
		var sum float64
		matched := false
		for _, k := range q.Kids {
			s, ok := v.scoreSingleInto(k, cur)
			if ok {
				matched = true
				sum += s
			}
		}
		if !matched {
			return 0, false
		}
		return sum * q.boostOf(), true
	case OpAndNot:
		if len(q.Kids) == 0 {
			return 0, false
		}
		// No short-circuit, as for AND: every kid consumes its pinned
		// idfs, or later siblings would read the wrong ones.
		s, ok := v.scoreSingleInto(q.Kids[0], cur)
		for _, k := range q.Kids[1:] {
			if _, banned := v.scoreSingleInto(k, cur); banned {
				ok = false
			}
		}
		if !ok {
			return 0, false
		}
		return s * q.boostOf(), true
	case OpAll:
		return q.boostOf(), true
	case OpAtLeast:
		var sum float64
		matched := 0
		for _, k := range q.Kids {
			s, ok := v.scoreSingleInto(k, cur)
			if ok {
				matched++
				sum += s
			}
		}
		if matched < q.Threshold {
			return 0, false
		}
		return sum * q.boostOf(), true
	case OpThen, OpNear, OpWithin,
		OpEncloses, OpEnclosedBy, OpOverlapping, OpBefore, OpAfter,
		OpFilter:
		idf := cur.nextIdf()
		cur.skipKids(q.Kids)
		if st.nDocs == 0 {
			return 0, false
		}
		s := v.scratch
		spans := v.evalInto(q, s.arena[len(s.arena):len(s.arena)])
		s.arena = spans
		tf := float64(len(spans))
		if tf == 0 {
			return 0, false
		}
		return bm25One(idf, st.avg, q.boostOf(), tf, dl), true
	default:
		// Unknown operator: consume the subtree's idfs in preorder so
		// the cursor stays in sync, then report no match.
		for _, k := range q.Kids {
			v.scoreSingleInto(k, cur)
		}
		return 0, false
	}
}
