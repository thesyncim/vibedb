package tin

import (
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/filterset"
)

// Query evaluation over span sets. Every TINQL expression denotes a set of
// spans (position ranges); boolean and span-relation operators combine them,
// and Match projects the final set to documents while Score weights it with
// BM25. Queries are plain values over term hashes — ParseTINQL compiles
// surface syntax down to this AST, and the SQL ==> operator will lower to it
// too.
//
// Layout note for distribution and persistence: evaluation only reads sorted
// posting lists, the term dictionary, and document lengths — all plain
// slices and maps with deterministic order — so an index shard encodes,
// ships, and merges without pointer fixups (a later slice adds Encode/Merge).

// Op tags a Query node.
type Op uint8

const (
	// OpTerm matches documents containing Term; each occurrence is a span.
	OpTerm Op = iota
	// OpPhrase matches the ordered Phrase slots; see PhrasePos. Slop allows
	// up to Slop extra words between consecutive slots.
	OpPhrase
	// OpAnd keeps documents matching every kid; spans union per document.
	OpAnd
	// OpOr keeps documents matching any kid; spans concatenate.
	OpOr
	// OpAndNot keeps documents matching Kids[0] and no later kid.
	OpAndNot
	// OpAll matches every document with its whole extent as one span (TIN's
	// standalone `*`).
	OpAll
	// OpThen is ordered proximity: pairs of Kids[0]/Kids[1] spans with
	// 0..Dist extra words between, emitted as covering spans.
	OpThen
	// OpNear is OpThen in either order.
	OpNear
	// OpWithin keeps Kids[0] spans of width at most Dist words.
	OpWithin
	// OpEncloses keeps Kids[0] spans containing a Kids[1] span (or
	// containing none, when Neg holds).
	OpEncloses
	// OpEnclosedBy keeps Kids[0] spans inside a Kids[1] span (or inside
	// none, when Neg holds).
	OpEnclosedBy
	// OpOverlapping keeps Kids[0] spans sharing a position with a Kids[1]
	// span (or sharing none, when Neg holds).
	OpOverlapping
	// OpBefore keeps Kids[0] spans starting before a Kids[1] span's start.
	OpBefore
	// OpAfter keeps Kids[0] spans starting after a Kids[1] span's start.
	OpAfter
	// OpFilter keeps Kids[0] spans fully inside Filter's window.
	OpFilter
	// OpAtLeast keeps documents matching at least Threshold kids, with the
	// contributing spans concatenated.
	OpAtLeast
)

// PhrasePos is one phrase slot: one of Alts must occur there, or (when Any)
// any single word. An empty Alts without Any never matches.
type PhrasePos struct {
	Alts []uint64
	Any  bool
}

// FilterKind tags a positional window; positions are 0-based.
type FilterKind uint8

const (
	// FilterFirstWords keeps spans in the first N tokens.
	FilterFirstWords FilterKind = iota
	// FilterFirstPct keeps spans in the first N percent of the document.
	FilterFirstPct
	// FilterLastWords keeps spans in the last N tokens.
	FilterLastWords
	// FilterLastPct keeps spans in the last N percent of the document.
	FilterLastPct
	// FilterMiddlePct keeps spans in the middle N percent of the document.
	FilterMiddlePct
	// FilterWords keeps spans in the inclusive range [Lo, Hi].
	FilterWords
)

// FilterSpec is one IN-filter window.
type FilterSpec struct {
	Kind FilterKind
	N    int
	Lo   int
	Hi   int
}

// Query is one evaluator node. Only the fields its Op reads are meaningful.
type Query struct {
	Op     Op
	Term   uint64
	Phrase []PhrasePos
	Slop   int
	Kids   []Query
	Boost  float32
	// Dist bounds OpThen/OpNear gaps and OpWithin widths, in words.
	Dist int
	// Neg selects the NOT form of the span relations.
	Neg bool
	// Filter windows OpFilter.
	Filter FilterSpec
	// Threshold counts OpAtLeast kids (percentages resolved at parse).
	Threshold int
	// Expanded reports dictionary expansion shaped the query: a
	// wildcard, fuzzy, MATCHES, or range operator generated alternatives
	// from the parsed index's vocabulary, so the same pattern may lower
	// differently on another index. Segmented top-K serves only
	// unexpanded queries from one parse.
	Expanded bool
}

// boostOf normalizes the unset/zero boost to 1.
func (q Query) boostOf() float64 {
	if q.Boost == 0 {
		return 1
	}
	return float64(q.Boost)
}

// spanHit is one [start, end) span in doc; end is exclusive so a single
// occurrence at p is {p, p+1} and a whole document of L words is {0, L}.
type spanHit struct {
	doc        DocID
	start, end uint32
}

// Match appends every document matching q, ascending, and returns out.
// Term, match-all, and boolean queries run on document fast paths; phrases,
// proximity, relations, filters, and thresholds evaluate span sets and
// project. Boolean levels combine on the query's document stack, so a warm
// boolean tree allocates nothing; span levels allocate bounded by the query
// shape, never by the data size.
func (ix *Index) Match(q Query, out []DocID) []DocID {
	ix.rlockSorted()
	defer ix.mu.RUnlock()
	switch q.Op {
	case OpTerm:
		// Scratch-free leaves skip the scratch round trip.
		return ix.appendTermDocs(nil, q.Term, out)
	case OpAll:
		return ix.appendAllDocs(out)
	}
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return matchInto(ix, sc, q, out)
}

// gallopRatioGate selects probing over decoding: a list this many times
// longer than the current driver is probed per driver element (block index
// plus cached binary search, or plain binary search when open) instead of
// decoded and merged. A probe costs ~100ns; a merge step ~3.5ns, so the
// gate pays off whenever it fires — and equal-size conjunctions never
// reach it, keeping the streaming merge.
const gallopRatioGate = 64

// allTerms reports whether every kid is a plain term.
func allTerms(kids []Query) bool {
	for _, k := range kids {
		if k.Op != OpTerm {
			return false
		}
	}
	return true
}

// matchTermsInto is a convenience wrapper for tests calling matchTermsInto directly.
func (ix *Index) matchTermsInto(kids []Query, out []DocID) []DocID {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.matchTermsIntoWithScratch(sc, kids, out)
}

// matchTermsIntoWithScratch intersects all-term kids layout-aware. The shortest list
// drives: siblings near its size decode and merge (streaming, as before),
// while hugely longer siblings are probed per driver element, so a rare
// term never pays the common term's full decode. The driver appends into
// out and filters in place; termLists stages the resolved postings in
// query-owned scratch.
func (ix *Index) matchTermsIntoWithScratch(sc *queryScratch, kids []Query, out []DocID) []DocID {
	if len(kids) == 0 {
		return out
	}
	lists := sc.termLists[:0]
	for _, k := range kids {
		p := ix.postingsOf(k.Term)
		if p == nil {
			sc.termLists = lists
			return out
		}
		lists = append(lists, p)
	}
	sc.termLists = lists
	short := 0
	for i := range lists {
		if lists[i].docCount() < lists[short].docCount() {
			short = i
		}
	}
	lists[0], lists[short] = lists[short], lists[0]
	base := len(out)
	out = ix.appendList(out, lists[0])
	driver := out[base:]
	for _, l := range lists[1:] {
		if len(driver) == 0 {
			break
		}
		if l.docCount() >= gallopRatioGate*len(driver) {
			w := 0
			for _, d := range driver {
				if ix.listContains(sc, l, d) {
					driver[w] = d
					w++
				}
			}
			driver = driver[:w]
			continue
		}
		// Sibling decodes ride query-owned scratch, warm across calls:
		// a rare term must never pay the common term's allocation.
		other := ix.appendList(sc.matchOther[:0], l)
		driver = intersectScalar(driver, other, driver[:0])
		sc.matchOther = other
	}
	return out[:base+len(driver)]
}

// appendList appends one posting list's ids in either layout.
func (ix *Index) appendList(out []DocID, p *postings) []DocID {
	if p.sealed == nil {
		return append(out, p.ids...)
	}
	return p.sealed.sealedAppendIDs(out)
}

// listContains probes one document's membership in either layout: binary
// search over the open array, block index plus cached binary search sealed.
func (ix *Index) listContains(sc *queryScratch, p *postings, doc DocID) bool {
	if p.sealed == nil {
		lo, hi := 0, len(p.ids)
		for lo < hi {
			m := lo + (hi-lo)/2
			if p.ids[m] < doc {
				lo = m + 1
			} else {
				hi = m
			}
		}
		return lo < len(p.ids) && p.ids[lo] == doc
	}
	_, ok := ix.sealedFindRow(sc, p.sealed, doc)
	return ok
}

// matchInto appends every document matching q over src, ascending: the
// document evaluator Index.Match and SealedReader.Match share. Leaves that
// have a whole-run document fast path append straight into out; every
// other shape evaluates on the document stack and copies its result out.
func matchInto(src postingSource, sc *queryScratch, q Query, out []DocID) []DocID {
	switch q.Op {
	case OpTerm:
		return src.appendTermDocs(sc, q.Term, out)
	case OpAll:
		return src.appendAllDocs(out)
	case OpPhrase:
		return src.matchPhraseDocsWithScratch(sc, q.Phrase, q.Slop, out)
	case OpAnd:
		if len(q.Kids) > 0 && allTerms(q.Kids) {
			// The keep set stages straight into caller-owned out:
			// no intermediate array to copy and drop.
			return src.matchTermsIntoWithScratch(sc, q.Kids, out)
		}
	}
	mark := len(sc.docStack)
	pushMatch(src, sc, q)
	out = append(out, sc.docStack[mark:]...)
	sc.docStack = sc.docStack[:mark]
	return out
}

// pushMatch pushes q's ascending distinct documents onto sc.docStack. A
// boolean level evaluates its kids into consecutive stack runs above its
// own mark and combines them in place there — the write head never passes
// the read head, and a later kid's run lies above the accumulator — so
// nesting stages nothing outside the stack. Levels hold offsets, never
// stack slices, across recursion: a kid may grow (move) the stack. Terms
// stay on the document fast path even under booleans: span expansion
// would decode positions no boolean needs.
func pushMatch(src postingSource, sc *queryScratch, q Query) {
	switch q.Op {
	case OpTerm:
		sc.docStack = src.appendTermDocs(sc, q.Term, sc.docStack)
	case OpAll:
		sc.docStack = src.appendAllDocs(sc.docStack)
	case OpPhrase:
		// Phrases match at document level without span
		// materialization: same verdicts, O(width) staging.
		sc.docStack = src.matchPhraseDocsWithScratch(sc, q.Phrase, q.Slop, sc.docStack)
	case OpAnd:
		if len(q.Kids) == 0 {
			return
		}
		if allTerms(q.Kids) {
			sc.docStack = src.matchTermsIntoWithScratch(sc, q.Kids, sc.docStack)
			return
		}
		mark := len(sc.docStack)
		pushMatch(src, sc, q.Kids[0])
		for _, k := range q.Kids[1:] {
			mid := len(sc.docStack)
			pushMatch(src, sc, k)
			s := sc.docStack
			acc := intersectInto(s[mark:mid], s[mid:], s[mark:mark])
			sc.docStack = s[:mark+len(acc)]
		}
	case OpOr:
		mark := len(sc.docStack)
		for _, k := range q.Kids {
			pushMatch(src, sc, k)
		}
		run := sc.docStack[mark:]
		sortDocIDs(run)
		sc.docStack = sc.docStack[:mark+len(dedupeInto(run))]
	case OpAndNot:
		if len(q.Kids) == 0 {
			return
		}
		mark := len(sc.docStack)
		pushMatch(src, sc, q.Kids[0])
		for _, k := range q.Kids[1:] {
			mid := len(sc.docStack)
			pushMatch(src, sc, k)
			s := sc.docStack
			acc := differenceInto(s[mark:mid], s[mid:], s[mark:mark])
			sc.docStack = s[:mark+len(acc)]
		}
	default:
		spans := evalIntoWithScratch(src, sc, q, nil)
		sc.docStack = appendProjectDocs(sc.docStack, spans)
	}
}

// projectDocs extracts ascending distinct documents from (doc, start)
// ordered spans.
func projectDocs(spans []spanHit) []DocID {
	return appendProjectDocs(nil, spans)
}

// appendProjectDocs appends the ascending distinct documents of (doc,
// start) ordered spans to out.
func appendProjectDocs(out []DocID, spans []spanHit) []DocID {
	base := len(out)
	for _, s := range spans {
		if n := len(out); n == base || out[n-1] != s.doc {
			out = append(out, s.doc)
		}
	}
	return out
}

// evalInto is a convenience wrapper for tests calling evalInto directly.
func (ix *Index) evalInto(q Query, out []spanHit) []spanHit {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return evalIntoWithScratch(ix, sc, q, out)
}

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
			acc = subtractDocs(acc, projectDocSet(other))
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

// projectDocSet extracts ascending distinct documents.
func projectDocSet(spans []spanHit) []DocID {
	var out []DocID
	for _, s := range spans {
		if n := len(out); n == 0 || out[n-1] != s.doc {
			out = append(out, s.doc)
		}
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
	meta, ok := ix.docs[doc]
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
		lists = append(lists, projectDocSet(spans))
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

// phraseSpans matches an ordered slot chain with slop tolerance. Any slots
// advance exactly one word and must land inside the document; after them a
// constrained slot may sit 1..1+slop steps beyond, so explicit `_` gaps and
// slop compose instead of conflicting.
func (ix *Index) phraseSpans(sc *queryScratch, ph []PhrasePos, slop int, out []spanHit) []spanHit {
	if len(ph) == 0 {
		return out
	}
	anchor := -1
	for i, slot := range ph {
		if !slot.Any && len(slot.Alts) > 0 {
			anchor = i
			break
		}
	}
	if anchor == -1 {
		// All-Any: every window of len(ph) words in every document.
		for id, meta := range ix.docs {
			for s := uint32(0); s+uint32(len(ph)) <= meta.length && meta.length > 0; s++ {
				out = append(out, spanHit{doc: id, start: s, end: s + uint32(len(ph))})
			}
		}
		sortSpanHits(out)
		return out
	}
	// Candidate documents hold the anchor slot: union its alternatives.
	altKids := make([]Query, 0, len(ph[anchor].Alts))
	for _, h := range ph[anchor].Alts {
		altKids = append(altKids, Query{Op: OpTerm, Term: h})
	}
	cands := matchInto(ix, sc, Query{Op: OpOr, Kids: altKids}, nil)
	slots := make([]uint32, len(ph))
	// posStage carries every slot's positions for one candidate document:
	// tails append sequentially and stay valid through the chain check,
	// then reset for the next document. One buffer per phrase query.
	var posStage []uint32
	for _, doc := range cands {
		meta, ok := ix.docs[doc]
		if !ok {
			continue
		}
		lists := make([][]uint32, len(ph))
		stage := posStage[:0]
		complete := true
		for t, slot := range ph {
			if slot.Any {
				continue
			}
			var tail []uint32
			tail, stage = ix.slotPositions(sc, slot.Alts, doc, stage)
			lists[t] = tail
			if len(lists[t]) == 0 {
				complete = false
				break
			}
		}
		posStage = stage
		if !complete {
			continue
		}
		for _, a := range lists[anchor] {
			if s0, s1, ok := chainFrom(ph, lists, meta.length, anchor, a, slop, slots); ok {
				out = append(out, spanHit{doc: doc, start: s0, end: s1 + 1})
			}
		}
	}
	return out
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
				lo, hi := 0, len(p.ids)
				for lo < hi {
					m := lo + (hi-lo)/2
					if p.ids[m] < doc {
						lo = m + 1
					} else {
						hi = m
					}
				}
				if lo < len(p.ids) && p.ids[lo] == doc {
					return positionsOf(p, lo), stage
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
			lo, hi := 0, len(p.ids)
			for lo < hi {
				m := lo + (hi-lo)/2
				if p.ids[m] < doc {
					lo = m + 1
				} else {
					hi = m
				}
			}
			if lo < len(p.ids) && p.ids[lo] == doc {
				stage = append(stage, positionsOf(p, lo)...)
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

// matchPhraseDocs is a convenience wrapper for tests calling matchPhraseDocs directly.
func (ix *Index) matchPhraseDocs(ph []PhrasePos, slop int, out []DocID) []DocID {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.matchPhraseDocsWithScratch(sc, ph, slop, out)
}

// matchPhraseDocsWithScratch appends the documents matching a phrase query without
// materializing per-occurrence span hits.
func (ix *Index) matchPhraseDocsWithScratch(sc *queryScratch, ph []PhrasePos, slop int, out []DocID) []DocID {
	if len(ph) == 0 {
		return out
	}
	anchor := -1
	for i, slot := range ph {
		if !slot.Any && len(slot.Alts) > 0 {
			anchor = i
			break
		}
	}
	base := len(out)
	if anchor == -1 {
		// All-Any: every document with room for the window, ascending.
		for id, meta := range ix.docs {
			if uint32(len(ph)) <= meta.length {
				out = append(out, id)
			}
		}
		sortDocIDs(out[base:])
		return out
	}
	// The hot exact shape — slop-0, two slots, one alternative each —
	// skips the union/sort/dedupe/chain lanes for the pair merge.
	if slop == 0 && len(ph) == 2 && !ph[0].Any && !ph[1].Any &&
		len(ph[0].Alts) == 1 && len(ph[1].Alts) == 1 {
		return ix.matchExactPairDocsWithScratch(sc, ph[0].Alts[0], ph[1].Alts[0], out)
	}
	// Anchor alternatives union (a document holds the slot when it
	// holds any alternative): the same union matchInto serves the span
	// path, staged into the candidate lane.
	cands := extendN(sc.matchCands[:0], 0)
	for _, h := range ph[anchor].Alts {
		if p := ix.postingsOf(h); p != nil {
			cands = ix.appendList(cands, p)
		}
	}
	sortDocIDs(cands)
	cands = dedupeInto(cands)
	lists := extendN(sc.matchSlotLists[:0], len(ph))
	slots := extendN(sc.matchChainSlots[:0], len(ph))
	stage := extendN(sc.matchPosStage[:0], 0)
	for _, doc := range cands {
		meta, ok := ix.docs[doc]
		if !ok {
			continue
		}
		stage = stage[:0]
		complete := true
		for t, slot := range ph {
			if slot.Any {
				lists[t] = nil
				continue
			}
			var tail []uint32
			tail, stage = ix.slotPositions(sc, slot.Alts, doc, stage)
			lists[t] = tail
			if len(lists[t]) == 0 {
				complete = false
				break
			}
		}
		if !complete {
			continue
		}
		for _, a := range lists[anchor] {
			if _, _, ok := chainFrom(ph, lists, meta.length, anchor, a, slop, slots); ok {
				out = append(out, doc)
				break
			}
		}
	}
	sc.matchCands = cands[:0]
	sc.matchSlotLists = lists
	sc.matchChainSlots = slots
	sc.matchPosStage = stage
	return out
}

// chainFrom verifies the slot chain around one anchor occurrence. Forward
// slots take the earliest reachable position and backward slots the latest
// reachable one; both greeds are complete because position lists ascend, so
// the extremal reachable choice always leaves maximal room for the rest.
// slots is caller scratch with one entry per slot.
func chainFrom(ph []PhrasePos, lists [][]uint32, docLen uint32, anchor int, anchorPos uint32, slop int, slots []uint32) (uint32, uint32, bool) {
	slots[anchor] = anchorPos
	cur := anchorPos
	for t := anchor + 1; t < len(ph); t++ {
		if ph[t].Any {
			cur++
			if cur >= docLen {
				return 0, 0, false
			}
			slots[t] = cur
			continue
		}
		next, ok := earliestAfter(lists[t], cur, slop)
		if !ok {
			return 0, 0, false
		}
		cur = next
		slots[t] = cur
	}
	cur = anchorPos
	for t := anchor - 1; t >= 0; t-- {
		if ph[t].Any {
			if cur == 0 {
				return 0, 0, false
			}
			cur--
			slots[t] = cur
			continue
		}
		prev, ok := latestBefore(lists[t], cur, slop)
		if !ok {
			return 0, 0, false
		}
		cur = prev
		slots[t] = cur
	}
	return slots[0], slots[len(ph)-1], true
}

// matchExactPairDocs appends the documents where term hb occurs exactly one
// position after ha: the slop-0, two-slot, single-alternative phrase, which
// is the hot exact-phrase shape (a quoted two-word query). It skips the
// generic lane's candidate union, sort, dedupe, per-slot union sorts, and
// chain generality: a doc-level merge when both sides are open, otherwise a
// walk of the smaller side in ascending order probing the other, then one
// two-pointer adjacency walk per shared document. Verdicts equal
// matchPhraseDocs on this shape: same postings, same slot positions
// (positionsOf / sealedRowPositions), same ascending order, one hit per
// document on the first adjacency. Open/open stages nothing and allocates
// nothing; sealed sides decode into the match position stage. The keep set
// rides caller-owned out, as in the generic lane.
// matchExactPairDocs is a convenience wrapper for tests calling matchExactPairDocs directly.
func (ix *Index) matchExactPairDocs(ha, hb uint64, out []DocID) []DocID {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	return ix.matchExactPairDocsWithScratch(sc, ha, hb, out)
}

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
			if _, ok := ix.docs[a]; ok && adjacentPair(positionsOf(pa, i), positionsOf(pb, j)) {
				out = append(out, a)
			}
			i++
			j++
		}
		return out
	}
	drive, probe := pa, pb
	driveSealed, probeSealed := pa.sealed != nil, pb.sealed != nil
	if pairDocCount(pb) < pairDocCount(pa) {
		drive, probe = pb, pa
		driveSealed, probeSealed = probeSealed, driveSealed
	}
	stage := extendN(sc.matchPosStage[:0], 0)
	if !driveSealed {
		for i, doc := range drive.ids {
			var other []uint32
			if probeSealed {
				var st2 []uint32
				var ok bool
				other, st2, ok = ix.sealedRowPositionsWithScratch(sc, probe.sealed, doc, stage)
				if !ok {
					stage = st2
					continue
				}
				stage = st2
			} else {
				lo, hi := 0, len(probe.ids)
				for lo < hi {
					m := lo + (hi-lo)/2
					if probe.ids[m] < doc {
						lo = m + 1
					} else {
						hi = m
					}
				}
				if lo >= len(probe.ids) || probe.ids[lo] != doc {
					continue
				}
				other = positionsOf(probe, lo)
			}
			// Order follows the query, not the walk: when the rarer side
			// won the drive, its positions sit in other.
			mine := positionsOf(drive, i)
			if _, ok := ix.docs[doc]; ok {
				if isHa := drive == pa; (isHa && adjacentPair(mine, other)) ||
					(!isHa && adjacentPair(other, mine)) {
					out = append(out, doc)
				}
			}
		}
		sc.matchPosStage = stage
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
			base := len(stage)
			stage = ix.sealedRowAt(sc, drive.sealed, b, int(k), stage)
			mine := stage[base:]
			var other []uint32
			if probeSealed {
				var st2 []uint32
				var ok bool
				other, st2, ok = ix.sealedRowPositionsWithScratch(sc, probe.sealed, doc, stage)
				if !ok {
					stage = st2
					continue
				}
				stage = st2
			} else {
				lo, hi := 0, len(probe.ids)
				for lo < hi {
					m := lo + (hi-lo)/2
					if probe.ids[m] < doc {
						lo = m + 1
					} else {
						hi = m
					}
				}
				if lo >= len(probe.ids) || probe.ids[lo] != doc {
					continue
				}
				other = positionsOf(probe, lo)
			}
			if _, ok := ix.docs[doc]; ok {
				if isHa := drive == pa; (isHa && adjacentPair(mine, other)) ||
					(!isHa && adjacentPair(other, mine)) {
					out = append(out, doc)
				}
			}
		}
	}
	sc.matchPosStage = stage
	return out
}

// pairDocCount estimates a postings list's document count for drive-side
// choice: open length or sealed row total.
func pairDocCount(p *postings) int {
	if p.sealed == nil {
		return len(p.ids)
	}
	return int(p.sealed.n)
}

// matchSelfPairDocs appends the documents where one term occurs at two
// adjacent positions: the "x x" phrase, where both slots share a postings
// list. One ordered walk, one two-pointer self-adjacency check per row.
func (ix *Index) matchSelfPairDocs(sc *queryScratch, p *postings, out []DocID) []DocID {
	if p.sealed == nil {
		for i, doc := range p.ids {
			pos := positionsOf(p, i)
			if _, ok := ix.docs[doc]; ok && adjacentPair(pos, pos) {
				out = append(out, doc)
			}
		}
		return out
	}
	stage := extendN(sc.matchPosStage[:0], 0)
	// Same no-hold rule as the pair drive above: refetch per document.
	for b := range p.sealed.blk {
		rows := p.sealed.blk[b].rows
		for k := uint32(0); k < rows; k++ {
			ids, _, _ := ix.sealedBlock(sc, p.sealed, b)
			doc := ids[k]
			base := len(stage)
			stage = ix.sealedRowAt(sc, p.sealed, b, int(k), stage)
			if _, ok := ix.docs[doc]; ok && adjacentPair(stage[base:], stage[base:]) {
				out = append(out, doc)
			}
		}
	}
	sc.matchPosStage = stage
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

// positionsOf returns the position slice for one posting row.
func positionsOf(p *postings, row int) []uint32 {
	return p.pos[p.off[row]:p.off[row+1]]
}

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

// scoreInto is a convenience wrapper for tests calling scoreInto directly.
func (ix *Index) scoreInto(q Query, acc *[]Scored) {
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	scoreIntoWithScratch(ix, sc, q, acc)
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
	matched := projectDocSet(spans)
	idf := idf(nDocs, len(matched))
	avg := float64(tokens) / float64(nDocs)
	tf, dl, sc := qsc.scoreTF[:0], qsc.scoreDL[:0], qsc.scoreOut[:0]
	i := 0
	for i < len(spans) {
		d := spans[i].doc
		j := i
		for j < len(spans) && spans[j].doc == d {
			j++
		}
		tf = append(tf, float64(j-i))
		i = j
	}
	dl = src.appendDocLens(qsc, matched, dl)
	sc = bm25Scores(idf, avg, boost, tf, dl, sc)
	for k, d := range matched {
		*acc = append(*acc, Scored{Doc: d, Score: sc[k]})
	}
	qsc.scoreTF, qsc.scoreDL, qsc.scoreOut = tf[:0], dl[:0], sc[:0]
}

// idf is BM25's smoothed (Lucene) inverse document frequency,
// ln(1 + (N - df + 0.5) / (df + 0.5)): always positive, and decreasing in df.
func idf(nDocs, df int) float64 {
	return math.Log1p((float64(nDocs-df) + 0.5) / (float64(df) + 0.5))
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

func sortScoredByDoc(s []Scored) {
	slices.SortFunc(s, cmpScoredDoc)
}

func cmpScoredDoc(a, b Scored) int {
	return cmp.Compare(a.Doc, b.Doc)
}

func sortDocIDs(s []DocID) {
	slices.Sort(s)
}

func dedupeInto(s []DocID) []DocID {
	if len(s) < 2 {
		return s
	}
	w := 0
	for r := 1; r < len(s); r++ {
		if s[r] != s[w] {
			w++
			s[w] = s[r]
		}
	}
	return s[:w+1]
}

// differenceInto keeps elements of sorted a absent from sorted b.
func differenceInto(a, b []DocID, out []DocID) []DocID {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case a[i] > b[j]:
			j++
		default:
			i++
			j++
		}
	}
	return append(out, a[i:]...)
}
