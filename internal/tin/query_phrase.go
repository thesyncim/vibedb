package tin

import "math/bits"

import "slices"

// phraseAnchor returns the first constrained slot with a posting list.
func phraseAnchor(ph []PhrasePos) int {
	for i, slot := range ph {
		if !slot.Any && len(slot.Alts) > 0 {
			return i
		}
	}
	return -1
}

func (ix *Index) phraseSpans(sc *queryScratch, ph []PhrasePos, slop int, out []spanHit) []spanHit {
	result := phraseResult{spans: out}
	ix.collectPhrase(sc, ph, slop, phraseAllSpans, &result)
	return result.spans
}

func (ix *Index) matchPhraseDocsWithScratch(sc *queryScratch, ph []PhrasePos, slop int, out []DocID) []DocID {
	// Exact pairs bypass the candidate union and chain walk.
	if slop == 0 && len(ph) == 2 && !ph[0].Any && !ph[1].Any &&
		len(ph[0].Alts) == 1 && len(ph[1].Alts) == 1 {
		return ix.matchExactPairDocsWithScratch(sc, ph[0].Alts[0], ph[1].Alts[0], out)
	}
	result := phraseResult{docs: out}
	ix.collectPhrase(sc, ph, slop, phraseDocsOnly, &result)
	return result.docs
}

// phraseCounts supplies the delta layer's top-K input directly in document order.
func (ix *Index) phraseCounts(sc *queryScratch, ph []PhrasePos, slop int, docs []DocID, tf, dl []float64) ([]DocID, []float64, []float64) {
	// As in the sealed base's phraseCollect, a hand-built constrained
	// slot with no alternatives makes the whole phrase unsatisfiable.
	for _, slot := range ph {
		if !slot.Any && len(slot.Alts) == 0 {
			return docs, tf, dl
		}
	}
	result := phraseResult{docs: docs, tf: tf, dl: dl}
	ix.collectPhrase(sc, ph, slop, phraseFrequencies, &result)
	return result.docs, result.tf, result.dl
}

type phraseMode uint8

const (
	phraseAllSpans phraseMode = iota
	phraseDocsOnly
	phraseFrequencies
)

// Each output slice belongs to the caller. Only the positions for the
// current document borrow scratch or alias an open posting list.
type phraseResult struct {
	spans  []spanHit
	docs   []DocID
	tf, dl []float64
}

// collectPhrase visits each anchor document once. Each successful chain
// contributes one span or one occurrence. A document match can stop early.
func (ix *Index) collectPhrase(sc *queryScratch, ph []PhrasePos, slop int, mode phraseMode, out *phraseResult) {
	if len(ph) == 0 {
		return
	}
	anchor := phraseAnchor(ph)
	if anchor < 0 {
		ix.phraseWindows(uint32(len(ph)), mode, out)
		return
	}

	cands := sc.matchCands[:0]
	for _, h := range ph[anchor].Alts {
		cands = ix.appendTermDocs(sc, h, cands)
	}
	sortDocIDs(cands)
	cands = dedupeInto(cands)
	lists := extendN(sc.matchSlotLists[:0], len(ph))
	stage := sc.matchPosStage[:0]
candidates:
	for _, doc := range cands {
		meta, ok := ix.docs.Get(uint64(doc))
		if !ok {
			continue
		}
		stage = stage[:0]
		for t, slot := range ph {
			if slot.Any {
				continue
			}
			lists[t], stage = ix.slotPositions(sc, slot.Alts, doc, stage)
			if len(lists[t]) == 0 {
				continue candidates
			}
		}
		hits := 0
		for _, a := range lists[anchor] {
			start, end, ok := chainFrom(ph, lists, meta.length, anchor, a, slop)
			if !ok {
				continue
			}
			switch mode {
			case phraseDocsOnly:
				out.docs = append(out.docs, doc)
				continue candidates
			case phraseAllSpans:
				out.spans = append(out.spans, spanHit{doc: doc, start: start, end: end + 1})
			case phraseFrequencies:
				hits++
			}
		}
		if hits > 0 {
			out.docs = append(out.docs, doc)
			out.tf = append(out.tf, float64(hits))
			out.dl = append(out.dl, float64(meta.length))
		}
	}
	clear(lists)
	sc.matchCands, sc.matchSlotLists, sc.matchPosStage = cands[:0], lists[:0], stage[:0]
}

// With no anchor, every window of width n matches.
func (ix *Index) phraseWindows(n uint32, mode phraseMode, out *phraseResult) {
	if mode == phraseAllSpans {
		for gi := range ix.docs.groups {
			gr := &ix.docs.groups[gi]
			occ := u64MatchOccupied(gr.ctrl)
			for occ != 0 {
				slot := bits.TrailingZeros64(occ) >> 3
				occ &= occ - 1
				id := DocID(gr.keys[slot])
				length := gr.vals[slot].length
				for start := uint32(0); start+n <= length && length > 0; start++ {
					out.spans = append(out.spans, spanHit{doc: id, start: start, end: start + n})
				}
			}
		}
		sortSpanHits(out.spans)
		return
	}
	base := len(out.docs)
	for gi := range ix.docs.groups {
		gr := &ix.docs.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			if n <= gr.vals[slot].length {
				out.docs = append(out.docs, DocID(gr.keys[slot]))
			}
		}
	}
	sortDocIDs(out.docs[base:])
	if mode == phraseFrequencies {
		for _, id := range out.docs[base:] {
			meta, _ := ix.docs.Get(uint64(id))
			length := meta.length
			out.tf = append(out.tf, float64(length-n+1))
			out.dl = append(out.dl, float64(length))
		}
	}
}

// slotPositions returns the ascending union of alts' positions in doc, or
// nil when none occur there, plus the extended stage. Open single-term
// lookups alias the posting list (no copy, as before); every other shape
// decodes into the caller's stage tail, which stays valid until the caller
// resets the stage.
func (ix *Index) slotPositions(sc *queryScratch, alts []uint64, doc DocID, stage []uint32) ([]uint32, []uint32) {
	if len(alts) == 1 {
		if p := ix.postingsOf(alts[0]); p != nil {
			if p.sealed == nil {
				lo := lowerBoundDocID(p.ids, 0, len(p.ids), doc)
				if lo < len(p.ids) && p.ids[lo] == doc {
					return p.positions(lo), stage
				}
				return nil, stage
			}
			if tail, stage2, ok := ix.sealedRowPositionsWithScratch(sc, p.sealed, doc, stage); ok {
				return tail, stage2
			}
		}
		return nil, stage
	}
	base := len(stage)
	for _, h := range alts {
		p := ix.postingsOf(h)
		if p == nil {
			continue
		}
		if p.sealed == nil {
			lo := lowerBoundDocID(p.ids, 0, len(p.ids), doc)
			if lo < len(p.ids) && p.ids[lo] == doc {
				stage = append(stage, p.positions(lo)...)
			}
			continue
		}
		if _, stage2, ok := ix.sealedRowPositionsWithScratch(sc, p.sealed, doc, stage); ok {
			stage = stage2
		}
	}
	// Positions are a set: alternatives repeated in one slot (a parse can
	// emit them) must not count one occurrence twice, matching the
	// single-document union ScoreSingle scores.
	tail := stage[base:]
	slices.Sort(tail)
	tail = slices.Compact(tail)
	return tail, stage[:base+len(tail)]
}

// chainFrom verifies the slot chain around one anchor occurrence. Forward
// slots take the earliest reachable position and backward slots the latest
// reachable one; both greeds are complete because position lists ascend, so
// the extremal reachable choice always leaves maximal room for the rest.
// Only the two endpoints survive the walk.
func chainFrom(ph []PhrasePos, lists [][]uint32, docLen uint32, anchor int, anchorPos uint32, slop int) (uint32, uint32, bool) {
	cur := anchorPos
	for t := anchor + 1; t < len(ph); t++ {
		if ph[t].Any {
			cur++
			if cur >= docLen {
				return 0, 0, false
			}
			continue
		}
		next, ok := earliestAfter(lists[t], cur, slop)
		if !ok {
			return 0, 0, false
		}
		cur = next
	}
	end := cur
	cur = anchorPos
	for t := anchor - 1; t >= 0; t-- {
		if ph[t].Any {
			if cur == 0 {
				return 0, 0, false
			}
			cur--
			continue
		}
		prev, ok := latestBefore(lists[t], cur, slop)
		if !ok {
			return 0, 0, false
		}
		cur = prev
	}
	return cur, end, true
}

// Merge two open lists directly. For a sealed list, drive from the
// shorter side and probe the other in ascending document order.
func (ix *Index) matchExactPairDocsWithScratch(sc *queryScratch, ha, hb uint64, out []DocID) []DocID {
	pa := ix.postingsOf(ha)
	pb := ix.postingsOf(hb)
	if pa == nil || pb == nil {
		return out
	}
	if pa == pb {
		return ix.matchSelfPairDocs(sc, pa, out)
	}
	if pa.sealed == nil && pb.sealed == nil {
		i, j := 0, 0
		ai, bj := pa.ids, pb.ids
		for i < len(ai) && j < len(bj) {
			a, b := ai[i], bj[j]
			if a != b {
				if a < b {
					i++
				} else {
					j++
				}
				continue
			}
			if ix.docs.Has(uint64(a)) && adjacentPair(pa.positions(i), pb.positions(j)) {
				out = append(out, a)
			}
			i++
			j++
		}
		return out
	}
	drive, probe := pa, pb
	if pb.docCount() < pa.docCount() {
		drive, probe = pb, pa
	}
	stage := sc.matchPosStage[:0]
	if drive.sealed == nil {
		// The open/open case already returned, so the probe is sealed.
		for i, doc := range drive.ids {
			var other []uint32
			var ok bool
			other, stage, ok = ix.sealedRowPositionsWithScratch(sc, probe.sealed, doc, stage[:0])
			if !ok {
				continue
			}
			mine := drive.positions(i)
			if drive != pa {
				mine, other = other, mine
			}
			if ix.docs.Has(uint64(doc)) && adjacentPair(mine, other) {
				out = append(out, doc)
			}
		}
		sc.matchPosStage = stage[:0]
		return out
	}
	// Drive block rows by index, refetching the block's ids per document:
	// a sealedBlock result aliases the query's 4-entry decoded-block cache
	// and must never be held across the sealedRowAt/sealedRowPositions
	// calls below, which evict it. The refetch is a tag hit.
	for b := range drive.sealed.blk {
		rows := drive.sealed.blk[b].rows
		for k := uint32(0); k < rows; k++ {
			ids, _, _ := ix.sealedBlock(sc, drive.sealed, b)
			doc := ids[k]
			stage = ix.sealedRowAt(sc, drive.sealed, b, int(k), stage[:0])
			mine := stage
			var other []uint32
			if probe.sealed != nil {
				var ok bool
				other, stage, ok = ix.sealedRowPositionsWithScratch(sc, probe.sealed, doc, stage)
				if !ok {
					continue
				}
			} else {
				lo := lowerBoundDocID(probe.ids, 0, len(probe.ids), doc)
				if lo >= len(probe.ids) || probe.ids[lo] != doc {
					continue
				}
				other = probe.positions(lo)
			}
			if drive != pa {
				mine, other = other, mine
			}
			if ix.docs.Has(uint64(doc)) && adjacentPair(mine, other) {
				out = append(out, doc)
			}
		}
	}
	sc.matchPosStage = stage[:0]
	return out
}

// matchSelfPairDocs appends the documents where one term occurs at two
// adjacent positions: the "x x" phrase, where both slots share a postings
// list. One ordered walk, one two-pointer self-adjacency check per row.
func (ix *Index) matchSelfPairDocs(sc *queryScratch, p *postings, out []DocID) []DocID {
	if p.sealed == nil {
		for i, doc := range p.ids {
			pos := p.positions(i)
			if ix.docs.Has(uint64(doc)) && adjacentPair(pos, pos) {
				out = append(out, doc)
			}
		}
		return out
	}
	stage := sc.matchPosStage[:0]
	// Same no-hold rule as the pair drive above: refetch per document.
	for b := range p.sealed.blk {
		rows := p.sealed.blk[b].rows
		for k := uint32(0); k < rows; k++ {
			ids, _, _ := ix.sealedBlock(sc, p.sealed, b)
			doc := ids[k]
			stage = ix.sealedRowAt(sc, p.sealed, b, int(k), stage[:0])
			if ix.docs.Has(uint64(doc)) && adjacentPair(stage, stage) {
				out = append(out, doc)
			}
		}
	}
	sc.matchPosStage = stage[:0]
	return out
}

// adjacentPair reports whether b holds a+1 for some a in a: a single
// two-pointer walk over ascending position lists, exiting on the first
// adjacency. The MaxUint32 guard keeps the +1 exact; no document reaches
// a 4-billion-word length, so it never fires.
func adjacentPair(a, b []uint32) bool {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i] == ^uint32(0) {
			i++
			continue
		}
		want := a[i] + 1
		if bj := b[j]; bj < want {
			j++
		} else if bj > want {
			i++
		} else {
			return true
		}
	}
	return false
}

// earliestAfter returns the first slot position in (cur, cur+1+slop].
func earliestAfter(slots []uint32, cur uint32, slop int) (uint32, bool) {
	lo, hi := 0, len(slots)
	for lo < hi {
		m := lo + (hi-lo)/2
		if slots[m] <= cur {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(slots) && int64(slots[lo])-int64(cur) <= int64(slop)+1 {
		return slots[lo], true
	}
	return 0, false
}

// latestBefore returns the last slot position in [cur-1-slop, cur-1].
func latestBefore(slots []uint32, cur uint32, slop int) (uint32, bool) {
	if cur == 0 {
		return 0, false
	}
	lo, hi := 0, len(slots)
	for lo < hi {
		m := lo + (hi-lo)/2
		if slots[m] < cur {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo == 0 {
		return 0, false
	}
	if s := slots[lo-1]; int64(cur)-int64(s) <= int64(slop)+1 {
		return s, true
	}
	return 0, false
}

// positions returns the position slice for one posting row.
func (p *postings) positions(row int) []uint32 {
	return p.pos[p.off[row]:p.off[row+1]]
}
