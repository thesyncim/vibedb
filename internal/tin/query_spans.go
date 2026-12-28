package tin

import (
	"cmp"
	"slices"
)

// evalIntoWithScratch appends q's span hits over src sorted by (doc,
// start). Intermediate levels allocate bounded by the query shape; leaves
// append into out directly.
func evalIntoWithScratch(src postingSource, sc *queryScratch, q Query, out []spanHit) []spanHit {
	switch q.Op {
	case OpTerm:
		return src.appendTermSpans(sc, q.Term, out)
	case OpAll:
		return src.appendAllSpans(out)
	case OpPhrase:
		return src.phraseSpans(sc, q.Phrase, q.Slop, out)
	case OpAnd:
		if len(q.Kids) == 0 {
			return out
		}
		acc := evalIntoWithScratch(src, sc, q.Kids[0], nil)
		for _, k := range q.Kids[1:] {
			other := evalIntoWithScratch(src, sc, k, nil)
			acc = joinDocs(acc, other)
		}
		return append(out, acc...)
	case OpOr:
		var res []spanHit
		for _, k := range q.Kids {
			res = evalIntoWithScratch(src, sc, k, res)
		}
		sortSpanHits(res)
		return append(out, res...)
	case OpAndNot:
		if len(q.Kids) == 0 {
			return out
		}
		acc := evalIntoWithScratch(src, sc, q.Kids[0], nil)
		for _, k := range q.Kids[1:] {
			other := evalIntoWithScratch(src, sc, k, nil)
			acc = subtractDocs(acc, projectDocs(other))
		}
		return append(out, acc...)
	case OpThen:
		if len(q.Kids) != 2 {
			return out
		}
		return proximitySpans(src, sc, q.Kids[0], q.Kids[1], q.Dist, out)
	case OpNear:
		if len(q.Kids) != 2 {
			return out
		}
		out = proximitySpans(src, sc, q.Kids[0], q.Kids[1], q.Dist, out)
		out = proximitySpans(src, sc, q.Kids[1], q.Kids[0], q.Dist, out)
		sortSpanHits(out)
		return out
	case OpWithin:
		if len(q.Kids) != 1 {
			return out
		}
		for _, s := range evalIntoWithScratch(src, sc, q.Kids[0], nil) {
			if int(s.end-s.start) <= q.Dist {
				out = append(out, s)
			}
		}
		return out
	case OpEncloses, OpEnclosedBy, OpOverlapping, OpBefore, OpAfter:
		if len(q.Kids) != 2 {
			return out
		}
		return relateSpans(q.Op, q.Neg, evalIntoWithScratch(src, sc, q.Kids[0], nil), evalIntoWithScratch(src, sc, q.Kids[1], nil), out)
	case OpFilter:
		if len(q.Kids) != 1 {
			return out
		}
		return src.filterSpans(q.Filter, evalIntoWithScratch(src, sc, q.Kids[0], nil), out)
	case OpAtLeast:
		return atLeastSpans(src, sc, q, out)
	default:
		return out
	}
}

// joinDocs keeps spans of a whose document also occurs in b, concatenating
// both sides' spans per document (the union a boolean AND denotes over span
// sets). Inputs must be (doc, start) ordered; output is too.
func joinDocs(a, b []spanHit) []spanHit {
	// Fresh output: interleaving both sides' spans per document pushes the
	// write head past the read head, so aliasing a clobbers unread spans.
	out := make([]spanHit, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i].doc < b[j].doc:
			i = skipDoc(a, i)
		case a[i].doc > b[j].doc:
			j = skipDoc(b, j)
		default:
			d := a[i].doc
			for i < len(a) && a[i].doc == d {
				out = append(out, a[i])
				i++
			}
			for j < len(b) && b[j].doc == d {
				out = append(out, b[j])
				j++
			}
		}
	}
	// Restore start order inside documents concatenated from both sides.
	tidyDocSpans(out)
	return out
}

// skipDoc advances past one document's run.
func skipDoc(s []spanHit, i int) int {
	d := s[i].doc
	for i < len(s) && s[i].doc == d {
		i++
	}
	return i
}

// tidyDocSpans sorts each document's run by start (runs arrive ordered from
// each side but interleaved across sides).
func tidyDocSpans(s []spanHit) {
	start := 0
	for start < len(s) {
		end := skipDoc(s, start)
		slices.SortFunc(s[start:end], cmpSpanStart)
		start = end
	}
}

func cmpSpanStart(a, b spanHit) int {
	if a.start != b.start {
		return cmp.Compare(a.start, b.start)
	}
	return cmp.Compare(a.end, b.end)
}

func sortSpanHits(s []spanHit) {
	slices.SortFunc(s, func(a, b spanHit) int {
		if a.doc != b.doc {
			return cmp.Compare(a.doc, b.doc)
		}
		return cmpSpanStart(a, b)
	})
}

// subtractDocs drops whole documents listed in banned (ascending).
func subtractDocs(spans []spanHit, banned []DocID) []spanHit {
	out := spans[:0]
	j := 0
	for _, s := range spans {
		for j < len(banned) && banned[j] < s.doc {
			j++
		}
		if j < len(banned) && banned[j] == s.doc {
			continue
		}
		out = append(out, s)
	}
	return out
}

// pairSpans pairs a-spans with the earliest b-span starting at most dist
// words after the a-span ends (gap = b.start - a.end, so adjacency is gap
// 0), emitting covering spans. Both lists address one document and ascend by
// start. Each a-span searches from the list head (binary search): ends need
// not ascend with starts, so a shared cursor would miss pairs.
func pairSpans(aSpans, bSpans []spanHit, dist int, out []spanHit) []spanHit {
	for _, a := range aSpans {
		lo, hi := 0, len(bSpans)
		for lo < hi {
			m := lo + (hi-lo)/2
			if int64(bSpans[m].start) < int64(a.end) {
				lo = m + 1
			} else {
				hi = m
			}
		}
		if lo < len(bSpans) && int64(bSpans[lo].start)-int64(a.end) <= int64(dist) {
			out = append(out, spanHit{doc: a.doc, start: a.start, end: bSpans[lo].end})
		}
	}
	return out
}

// proximitySpans pairs per-document span groups with pairSpans.
func proximitySpans(src postingSource, sc *queryScratch, aq, bq Query, dist int, out []spanHit) []spanHit {
	a := evalIntoWithScratch(src, sc, aq, nil)
	b := evalIntoWithScratch(src, sc, bq, nil)
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i].doc < b[j].doc:
			i = skipDoc(a, i)
		case a[i].doc > b[j].doc:
			j = skipDoc(b, j)
		default:
			d := a[i].doc
			ai := i
			for ai < len(a) && a[ai].doc == d {
				ai++
			}
			jj := j
			for j < len(b) && b[j].doc == d {
				j++
			}
			out = pairSpans(a[i:ai], b[jj:j], dist, out)
			i = ai
		}
	}
	return out
}

// relateSpans filters left spans by their relation to right spans of the
// same document. BEFORE/AFTER compare starts existentially: an a-span is
// kept when some b-span starts later/earlier.
func relateSpans(op Op, neg bool, left, right []spanHit, out []spanHit) []spanHit {
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		switch {
		case left[i].doc < right[j].doc:
			if neg {
				out = append(out, left[i])
			}
			i++
		case left[i].doc > right[j].doc:
			j = skipDoc(right, j)
		default:
			d := left[i].doc
			jj := j
			for j < len(right) && right[j].doc == d {
				j++
			}
			b := right[jj:j]
			for i < len(left) && left[i].doc == d {
				if relateOne(op, left[i], b) != neg {
					out = append(out, left[i])
				}
				i++
			}
		}
	}
	if neg {
		for ; i < len(left); i++ {
			out = append(out, left[i])
		}
	}
	return out
}

// relateOne tests one left span against its document's right spans.
func relateOne(op Op, a spanHit, b []spanHit) bool {
	switch op {
	case OpEncloses:
		for _, s := range b {
			if s.start >= a.start && s.end <= a.end {
				return true
			}
		}
		return false
	case OpEnclosedBy:
		for _, s := range b {
			if a.start >= s.start && a.end <= s.end {
				return true
			}
		}
		return false
	case OpOverlapping:
		for _, s := range b {
			if a.start < s.end && s.start < a.end {
				return true
			}
		}
		return false
	case OpBefore:
		for _, s := range b {
			if a.start < s.start {
				return true
			}
		}
		return false
	case OpAfter:
		for _, s := range b {
			if a.start > s.start {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// filterWindow resolves a FilterSpec to the inclusive-exclusive [lo, hi)
// token window for doc. ok is false for an unknown document.
func (ix *Index) filterWindow(f FilterSpec, doc DocID) (window [2]uint32, ok bool) {
	meta, ok := ix.docs.Get(uint64(doc))
	if !ok {
		return window, false
	}
	return filterWindowLen(f, meta.length), true
}

// filterWindowLen resolves a FilterSpec against a known document length in
// words. It is the sharable core of filterWindow for cursors (like transient
// matching) that know lengths without the document table.
func filterWindowLen(f FilterSpec, length uint32) [2]uint32 {
	l := int(length)
	switch f.Kind {
	case FilterFirstWords:
		return [2]uint32{0, uint32(min(f.N, l))}
	case FilterFirstPct:
		return [2]uint32{0, uint32(pctOf(l, f.N))}
	case FilterLastWords:
		return [2]uint32{uint32(max(l-f.N, 0)), uint32(l)}
	case FilterLastPct:
		k := pctOf(l, f.N)
		return [2]uint32{uint32(max(l-k, 0)), uint32(l)}
	case FilterMiddlePct:
		k := pctOf(l, f.N)
		s := (l - k) / 2
		return [2]uint32{uint32(s), uint32(s + k)}
	case FilterWords:
		lo := min(max(f.Lo, 0), l)
		hi := min(max(f.Hi+1, 0), l)
		if hi < lo {
			hi = lo
		}
		return [2]uint32{uint32(lo), uint32(hi)}
	default:
		return [2]uint32{}
	}
}

// pctOf rounds a percentage of l up: a 25% window of a 3-word document still
// covers its first word.
func pctOf(l, pct int) int {
	if pct <= 0 || l <= 0 {
		return 0
	}
	return (l*pct + 99) / 100
}

// atLeastDocs returns ascending documents occurring in at least threshold
// of the per-kid ascending doc lists. Counting sorted runs replaces a hash
// map: one slice allocation, no buckets, no pointer chasing.
func atLeastDocs(lists [][]DocID, threshold int) []DocID {
	var all []DocID
	for _, l := range lists {
		all = append(all, l...)
	}
	return atLeastRuns(all, threshold)
}

// atLeastRuns sorts the concatenated per-kid lists in all and compacts, in
// place, the documents occurring at least threshold times: atLeastDocs
// over lists already staged back to back.
func atLeastRuns(all []DocID, threshold int) []DocID {
	sortDocIDs(all)
	// Compact qualifying run heads in place; the write head trails the read
	// head, so this is safe.
	w, i := 0, 0
	for i < len(all) {
		j := i + 1
		for j < len(all) && all[j] == all[i] {
			j++
		}
		if j-i >= threshold {
			all[w] = all[i]
			w++
		}
		i = j
	}
	return all[:w]
}

// atLeastSpans keeps documents matching at least Threshold kids,
// concatenating the contributing spans.
func atLeastSpans(src postingSource, sc *queryScratch, q Query, out []spanHit) []spanHit {
	kids := make([][]spanHit, 0, len(q.Kids))
	lists := make([][]DocID, 0, len(q.Kids))
	for _, k := range q.Kids {
		spans := evalIntoWithScratch(src, sc, k, nil)
		kids = append(kids, spans)
		lists = append(lists, projectDocs(spans))
	}
	qual := atLeastDocs(lists, q.Threshold)
	for _, spans := range kids {
		i, j := 0, 0
		for i < len(spans) && j < len(qual) {
			switch {
			case spans[i].doc < qual[j]:
				i = skipDoc(spans, i)
			case spans[i].doc > qual[j]:
				j++
			default:
				out = append(out, spans[i])
				i++
			}
		}
	}
	sortSpanHits(out)
	return out
}
