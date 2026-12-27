package tin

import (
	"math"
	"slices"
)

// Query evaluation over span sets. Every TINQL expression denotes a set of
// spans (position ranges); boolean and span-relation operators combine them,
// and Match projects the final set to documents while Score weights it with
// BM25. ParseTINQL compiles the SQL ==> operand into a query tree of
// plain values over term hashes.
//
// Layout note for distribution and persistence: evaluation only reads sorted
// posting lists, the term dictionary, and document lengths — all plain
// slices and maps with deterministic order — so an index shard encodes,
// ships, and merges without pointer fixups.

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
	// wildcard, fuzzy, MATCHES, or range operator produced alternatives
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
		lo := lowerBoundDocID(p.ids, 0, len(p.ids), doc)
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

// idf is BM25's smoothed (Lucene) inverse document frequency,
// ln(1 + (N - df + 0.5) / (df + 0.5)): always positive, and decreasing in df.
func idf(nDocs, df int) float64 {
	return math.Log1p((float64(nDocs-df) + 0.5) / (float64(df) + 0.5))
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
