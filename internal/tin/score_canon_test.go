package tin

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

// Canonical-score differential. The oracle below is independent of every
// engine path: per document it walks the boolean tree for membership and
// scores it as
//
//	term     bm25One(idf(N, df), avg, termBoost, tf, dl)
//	AND/OR/AtLeast  (((0 + s_0) + s_1) + ... ) * nodeBoost  over matching kids
//	AND NOT  s_0 * nodeBoost
//	*        nodeBoost
//
// with a zero Boost meaning 1 (Query.boostOf). Kids fold left in query
// order; nothing depends on DocIDs, list lengths, or which path ran. Every
// engine entry point must return exactly these bits.

var canonVocab = []string{"apple", "banana", "cherry", "date", "elder", "fig"}

// canonCorpus: n documents, each holding a random subset of canonVocab with
// random frequencies plus filler, so multi-kid sums see every overlap
// pattern and many distinct lengths.
func canonCorpus(n int, seed uint64) []string {
	rng := seed | 1
	next := func() uint64 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return rng
	}
	texts := make([]string, n)
	var words []string
	for i := range texts {
		words = words[:0]
		for _, w := range canonVocab {
			if next()%3 == 0 {
				continue
			}
			for f := 1 + int(next()%4); f > 0; f-- {
				words = append(words, w)
			}
		}
		for f := int(next() % 9); f > 0; f-- {
			words = append(words, "filler")
		}
		// A rare term (~3% of documents) keeps the selective AND and
		// WAND fast paths inside their gates.
		if next()%32 == 0 {
			for f := 1 + int(next()%3); f > 0; f-- {
				words = append(words, "gem")
			}
		}
		// Deterministic shuffle: positions never affect boolean scores,
		// but they keep the corpus honest for span paths.
		for j := len(words) - 1; j > 0; j-- {
			k := int(next() % uint64(j+1))
			words[j], words[k] = words[k], words[j]
		}
		if len(words) == 0 {
			words = append(words, "filler")
		}
		texts[i] = strings.Join(words, " ")
	}
	return texts
}

// canonOracle holds statistics computed from raw texts, never from an
// index.
type canonOracle struct {
	nDocs int
	avg   float64
	df    map[uint64]int
	tf    []map[uint64]int
	dl    []float64
}

func newCanonOracle(t testing.TB, texts []string) *canonOracle {
	o := &canonOracle{nDocs: len(texts), df: map[uint64]int{}}
	tokens := 0
	for _, text := range texts {
		m := map[uint64]int{}
		ws := strings.Fields(text)
		for _, w := range ws {
			m[mustHash(t, w)]++
		}
		for h := range m {
			o.df[h]++
		}
		tokens += len(ws)
		o.tf = append(o.tf, m)
		o.dl = append(o.dl, float64(len(ws)))
	}
	if o.nDocs > 0 {
		o.avg = float64(tokens) / float64(o.nDocs)
	}
	return o
}

// eval scores document i (an index into the oracle's texts) under q.
func (o *canonOracle) eval(q Query, i int) (float64, bool) {
	b := q.boostOf()
	switch q.Op {
	case OpTerm:
		f := o.tf[i][q.Term]
		if f == 0 {
			return 0, false
		}
		return bm25One(idf(o.nDocs, o.df[q.Term]), o.avg, b, float64(f), o.dl[i]), true
	case OpAll:
		return b, true
	case OpAnd:
		if len(q.Kids) == 0 {
			return 0, false
		}
		sum := 0.0
		for _, k := range q.Kids {
			s, ok := o.eval(k, i)
			if !ok {
				return 0, false
			}
			sum += s
		}
		return sum * b, true
	case OpOr:
		sum, any := 0.0, false
		for _, k := range q.Kids {
			if s, ok := o.eval(k, i); ok {
				sum += s
				any = true
			}
		}
		return sum * b, any
	case OpAtLeast:
		sum, n := 0.0, 0
		for _, k := range q.Kids {
			if s, ok := o.eval(k, i); ok {
				sum += s
				n++
			}
		}
		return sum * b, n >= q.Threshold && n > 0
	case OpAndNot:
		if len(q.Kids) == 0 {
			return 0, false
		}
		s, ok := o.eval(q.Kids[0], i)
		if !ok {
			return 0, false
		}
		for _, k := range q.Kids[1:] {
			if _, ok := o.eval(k, i); ok {
				return 0, false
			}
		}
		return s * b, true
	}
	panic(fmt.Sprintf("oracle: unsupported op %d", q.Op))
}

// rank returns the oracle's full ranking over ids (ids[i] names text i).
func (o *canonOracle) rank(q Query, ids []DocID) []Scored {
	var out []Scored
	for i, id := range ids {
		if s, ok := o.eval(q, i); ok {
			out = append(out, Scored{Doc: id, Score: s})
		}
	}
	sortScored(out)
	return out
}

func cT(t testing.TB, w string) Query  { return Query{Op: OpTerm, Term: mustHash(t, w)} }
func cB(q Query, b float32) Query      { q.Boost = b; return q }
func cAnd(k ...Query) Query            { return Query{Op: OpAnd, Kids: k} }
func cOr(k ...Query) Query             { return Query{Op: OpOr, Kids: k} }
func cNot(k ...Query) Query            { return Query{Op: OpAndNot, Kids: k} }
func cAtLeast(n int, k ...Query) Query { return Query{Op: OpAtLeast, Threshold: n, Kids: k} }

type canonShape struct {
	name string
	q    Query
}

// flatTerms reports an all-term AND or OR: the shapes every pinned,
// distributed, and sealed-stream path must serve.
func flatTerms(q Query) bool {
	return (q.Op == OpAnd || q.Op == OpOr) && len(q.Kids) > 0 && allTerms(q.Kids)
}

// hasRareKid reports a flat shape holding the rare term, which keeps the
// selective AND core and WAND inside their gates.
func hasRareKid(t testing.TB, q Query) bool {
	if !flatTerms(q) {
		return false
	}
	g := mustHash(t, "gem")
	for _, k := range q.Kids {
		if k.Term == g {
			return true
		}
	}
	return false
}

// canonShapes covers nesting, boosts at every level, three-level trees,
// and flat 3–6 kid booleans.
func canonShapes(t testing.TB) []canonShape {
	a, b, c, d, e, f := cT(t, "apple"), cT(t, "banana"), cT(t, "cherry"),
		cT(t, "date"), cT(t, "elder"), cT(t, "fig")
	g := cT(t, "gem")
	all := Query{Op: OpAll}
	return []canonShape{
		{"a|(b&c)", cOr(a, cAnd(b, c))},
		{"(a&b)|c", cOr(cAnd(a, b), c)},
		{"a&(b|c)", cAnd(a, cOr(b, c))},
		{"a|(b&!c)", cOr(a, cNot(b, c))},
		{"(a&!b)|(c&d)", cOr(cNot(a, b), cAnd(c, d))},
		{"a^2|(b&c)^3", cOr(cB(a, 2), cB(cAnd(b, c), 3))},
		{"(a|b)^0.5&c^2", cAnd(cB(cOr(a, b), 0.5), cB(c, 2))},
		{"a|(b|c)^2", cOr(a, cB(cOr(b, c), 2))},
		{"a&(b&!c)^2", cAnd(a, cB(cNot(b, c), 2))},
		{"(a|(b&c))^1.5", cB(cOr(a, cAnd(b, c)), 1.5)},
		{"a|(b&(c|d))", cOr(a, cAnd(b, cOr(c, d)))},
		{"(a&(b|(c&!d)))^1.5|e", cOr(cB(cAnd(a, cOr(b, cNot(c, d))), 1.5), e)},
		{"(a|b)&(c|d)&(e|f)", cAnd(cOr(a, b), cOr(c, d), cOr(e, f))},
		{"a|b|c", cOr(a, b, c)},
		{"c|a|b", cOr(c, a, b)},
		{"a|b|c|d", cOr(a, b, c, d)},
		{"f|e|d|c|b|a", cOr(f, e, d, c, b, a)},
		{"a^3|b^0.25|c|d^7", cOr(cB(a, 3), cB(b, 0.25), c, cB(d, 7))},
		{"a&b&c", cAnd(a, b, c)},
		{"c&b&a", cAnd(c, b, a)},
		{"f&a&c&b", cAnd(f, a, c, b)},
		{"a^2&b^3&c^0.5&d", cAnd(cB(a, 2), cB(b, 3), cB(c, 0.5), d)},
		{"(a&b&c)^2", cB(cAnd(a, b, c), 2)},
		{"atleast2(a,b,c)", cAtLeast(2, a, b, c)},
		{"a|atleast2(b,c,d)", cOr(a, cAtLeast(2, b, c, d))},
		{"atleast2(a,b&c,d|e)", cAtLeast(2, a, cAnd(b, c), cOr(d, e))},
		{"a|(b&c)|(d&e)|f", cOr(a, cAnd(b, c), cAnd(d, e), f)},
		{"(a|*)&b", cAnd(cOr(a, all), b)},
		{"a|b&!(c|d)", cOr(a, cNot(b, cOr(c, d)))},
		// Rare kid at index >= 1: the selective AND core and WAND
		// serve these inside their gates, with the rare list driving.
		{"a&g&b", cAnd(a, g, b)},
		{"b&c&g&a", cAnd(b, c, g, a)},
		{"a^2&b&g^3&c^0.5&d&e", cAnd(cB(a, 2), b, cB(g, 3), cB(c, 0.5), d, e)},
		{"a|g|b", cOr(a, g, b)},
		{"g^2|a|b^0.5|c", cOr(cB(g, 2), a, cB(b, 0.5), c)},
		{"a|(g&b)|c", cOr(a, cAnd(g, b), c)},
	}
}

// canonCase is one corpus under one DocID assignment and one layout.
type canonCase struct {
	texts []string
	ids   []DocID // ids[i] names texts[i]
	seal  bool
}

func (cc canonCase) build() *Index {
	ix := NewIndex()
	for i, text := range cc.texts {
		ix.Add(cc.ids[i], text)
	}
	if cc.seal {
		ix.Seal()
	}
	return ix
}

// shards splits the case into n shard indexes by text index.
func (cc canonCase) shards(n int) ([]Shard, [][]int) {
	shards := make([]Shard, n)
	members := make([][]int, n)
	for s := range shards {
		shards[s].Ix = NewIndex()
	}
	for i, text := range cc.texts {
		s := i % n
		shards[s].Ix.Add(cc.ids[i], text)
		members[s] = append(members[s], i)
	}
	if cc.seal {
		for s := range shards {
			shards[s].Ix.Seal()
		}
	}
	return shards, members
}

// canonDiff reports the first difference between got and want, exact
// bits, or "" when identical.
func canonDiff(got, want []Scored) string {
	if r := canonRankDiff(got, want); r != "" {
		// Rank-free detail alongside: it separates wrong hit sets from
		// wrong bits. Top-K cuts legitimately differ in membership when
		// scores differ, so the doc view is informational there.
		return r + " | " + canonDocDiff(got, want)
	}
	return ""
}

func canonRankDiff(got, want []Scored) string {
	for i := 0; i < len(got) && i < len(want); i++ {
		if got[i].Doc != want[i].Doc {
			return fmt.Sprintf("rank %d: doc %d (%v), want doc %d (%v)", i, got[i].Doc, got[i].Score, want[i].Doc, want[i].Score)
		}
		if math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
			return fmt.Sprintf("rank %d doc %d: score %v, want %v (Δ=%g)", i, got[i].Doc, got[i].Score, want[i].Score, got[i].Score-want[i].Score)
		}
	}
	if len(got) != len(want) {
		return fmt.Sprintf("len %d, want %d", len(got), len(want))
	}
	return ""
}

// canonDocDiff compares rankings as doc -> score maps (rank-free), naming
// missing, extra, and mis-scored documents.
func canonDocDiff(got, want []Scored) string {
	gm := map[DocID]float64{}
	for _, s := range got {
		gm[s.Doc] = s.Score
	}
	wm := map[DocID]float64{}
	for _, s := range want {
		wm[s.Doc] = s.Score
	}
	var missing, extra, wrong int
	var first string
	for d, w := range wm {
		g, ok := gm[d]
		switch {
		case !ok:
			missing++
			if first == "" {
				first = fmt.Sprintf("doc %d missing (want %v)", d, w)
			}
		case math.Float64bits(g) != math.Float64bits(w):
			wrong++
			if first == "" {
				first = fmt.Sprintf("doc %d score %v, want %v (rel %g)", d, g, w, (g-w)/w)
			}
		}
	}
	for d, g := range gm {
		if _, ok := wm[d]; !ok {
			extra++
			if first == "" {
				first = fmt.Sprintf("doc %d extra (%v)", d, g)
			}
		}
	}
	if missing+extra+wrong == 0 {
		return ""
	}
	return fmt.Sprintf("missing=%d extra=%d wrongScore=%d; first: %s", missing, extra, wrong, first)
}

func topOf(s []Scored, k int) []Scored {
	if k > 0 && k < len(s) {
		return s[:k]
	}
	return s
}

func sealedReaderOf(t testing.TB, ix *Index) *SealedReader {
	t.Helper()
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	return sr
}

// canonCheck runs q through every scoring entry point that accepts it and
// returns one failure line per (path, mismatch).
func canonCheck(t testing.TB, cc canonCase, ix *Index, sr *SealedReader, q Query) []string {
	o := newCanonOracle(t, cc.texts)
	want := o.rank(q, cc.ids)
	var fails []string
	fail := func(path, msg string) {
		if msg != "" {
			fails = append(fails, path+": "+msg)
		}
	}

	// Hit set: Match and MatchSingle against oracle membership.
	var wantSet []DocID
	for _, s := range want {
		wantSet = append(wantSet, s.Doc)
	}
	slices.Sort(wantSet)
	if got := ix.Match(q, nil); !slices.Equal(got, wantSet) {
		fail("Match", fmt.Sprintf("got %d docs, want %d", len(got), len(wantSet)))
	}
	var ts TextScratch
	for i, text := range cc.texts {
		_, ok := o.eval(q, i)
		if MatchSingle(text, q, &ts) != ok {
			fail("MatchSingle", fmt.Sprintf("doc %d verdict %v", cc.ids[i], !ok))
			break
		}
	}

	// Heap: full ranking and every top-K cut.
	fail("Score(0)", canonDiff(ix.Score(q, 0, nil), want))
	for _, k := range []int{1, 3, 10, 50} {
		fail(fmt.Sprintf("Score(%d)", k), canonDiff(ix.Score(q, k, nil), topOf(want, k)))
	}
	var acc []Scored
	ix.scoreInto(q, &acc)
	sortScored(acc)
	fail("scoreInto", canonDiff(acc, want))

	// Fast paths called directly, so the bits above cannot come from a
	// gate decline: a rare-kid AND must be served by the selective core,
	// a rare-kid OR by WAND, and every all-term AND by the full core.
	if flatTerms(q) {
		ix.rlockSorted()
		sc := ix.getQueryScratch()
		for _, k := range []int{1, 10} {
			if !hasRareKid(t, q) {
				break
			}
			var got []Scored
			var ok bool
			if q.Op == OpAnd {
				got, ok = ix.scoreAndTopK(sc, q, k, nil)
			} else {
				got, ok = ix.scoreOrTopKWithScratch(sc, q, k, nil)
			}
			if !ok {
				fail(fmt.Sprintf("fastTopK(%d)", k), "declined")
			}
			fail(fmt.Sprintf("fastTopK(%d)", k), canonDiff(got, topOf(want, k)))
		}
		if q.Op == OpAnd {
			got, ok := ix.scoreAndFull(sc, q.Kids, q.boostOf(), nil, ix.nDocs,
				float64(ix.tokens)/float64(ix.nDocs), func(term uint64) int {
					if p := ix.postingsOf(term); p != nil {
						return p.docCount()
					}
					return 0
				})
			if !ok {
				fail("scoreAndFull", "declined")
			}
			fail("scoreAndFull", canonDiff(got, want))
		}
		ix.putQueryScratch(sc)
		ix.mu.RUnlock()
	}

	// Transient single-document scoring.
	st := ix.RefreshScoreStats(q, nil)
	for i, text := range cc.texts {
		ws, ok := o.eval(q, i)
		if !ok {
			ws = 0
		}
		if g := ScoreSingle(text, q, st, &ts); math.Float64bits(g) != math.Float64bits(ws) {
			fail("ScoreSingle", fmt.Sprintf("doc %d: %v, want %v", cc.ids[i], g, ws))
			break
		}
	}

	// Gathered: per-shard statistics (Lucene-segment semantics), so the
	// oracle runs per shard; the merge must reproduce each shard's bits.
	shards, members := cc.shards(3)
	for _, k := range []int{0, 10} {
		var runs []Scored
		for s := range shards {
			sub := canonCase{ids: make([]DocID, 0, len(members[s]))}
			for _, i := range members[s] {
				sub.texts = append(sub.texts, cc.texts[i])
				sub.ids = append(sub.ids, cc.ids[i])
			}
			runs = append(runs, newCanonOracle(t, sub.texts).rank(q, sub.ids)...)
		}
		sortScored(runs)
		fail(fmt.Sprintf("ScoreGathered(%d)", k), canonDiff(ScoreGathered(shards, q, k, nil), topOf(runs, k)))
	}
	// Segmented under one shared view: global oracle bits.
	if got, ok := ScoreSegmented(shards, q, 10, nil); ok {
		fail("ScoreSegmented(10)", canonDiff(got, topOf(want, 10)))
	}
	if got, ok := ScoreSegmentedFull(shards, q, nil); ok {
		fail("ScoreSegmentedFull", canonDiff(got, want))
	} else if q.Op == OpAnd && flatTerms(q) {
		fail("ScoreSegmentedFull", "declined")
	}
	sst := RefreshSegmentedStats(shards, q, nil)
	for i, text := range cc.texts {
		ws, ok := o.eval(q, i)
		if !ok {
			ws = 0
		}
		if g := ScoreSingle(text, q, sst, &ts); math.Float64bits(g) != math.Float64bits(ws) {
			fail("ScoreSingle(segmented)", fmt.Sprintf("doc %d: %v, want %v", cc.ids[i], g, ws))
			break
		}
	}
	if got := MatchGathered(shards, q, nil); !slices.Equal(got, wantSet) {
		fail("MatchGathered", fmt.Sprintf("got %d docs, want %d", len(got), len(wantSet)))
	}
	// Distributed shard search under merged global statistics.
	terms, _ := extractQueryTerms(q, nil)
	stats := make([]ShardStats, len(shards))
	for s := range shards {
		CollectShardStats(uint32(s), shards[s].Ix, terms, &stats[s])
	}
	var gs GlobalStats
	MergeGlobalStats(stats, &gs)
	var dist [][]Scored
	handled := true
	for s := range shards {
		r, ok := SearchShardWithGlobalStats(shards[s].Ix, q, 10, &gs, nil)
		handled = handled && ok
		dist = append(dist, r)
	}
	if handled {
		var m DistributedTopKMerger
		fail("SearchShardWithGlobalStats", canonDiff(m.MergeScored(dist, 10, nil), topOf(want, 10)))
	} else if flatTerms(q) {
		fail("SearchShardWithGlobalStats", "declined")
	}

	// Sealed stream reader: every shape, dedicated streams and the shared
	// evaluator alike, against the oracle.
	if sr != nil {
		for _, k := range []int{0, 10} {
			got, _, err := sr.Score(q, k, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			fail(fmt.Sprintf("SealedReader.Score(%d)", k), canonDiff(got, topOf(want, k)))
			gen, _, err := sr.scoreGeneric(q, k, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			fail(fmt.Sprintf("SealedReader.scoreGeneric(%d)", k), canonDiff(gen, topOf(want, k)))
		}
		if got, err := sr.Match(q, nil, nil); err != nil || !slices.Equal(got, wantSet) {
			fail("SealedReader.Match", fmt.Sprintf("got %d docs (%v), want %d", len(got), err, len(wantSet)))
		}
		srt, err := sr.RefreshScoreStats(q, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i, text := range cc.texts {
			ws, ok := o.eval(q, i)
			if !ok {
				ws = 0
			}
			if g := ScoreSingle(text, q, srt, &ts); math.Float64bits(g) != math.Float64bits(ws) {
				fail("ScoreSingle(sealed stats)", fmt.Sprintf("doc %d: %v, want %v", cc.ids[i], g, ws))
				break
			}
		}
	}
	return fails
}

func canonIDs(n int, perm func(i int) DocID) []DocID {
	ids := make([]DocID, n)
	for i := range ids {
		ids[i] = perm(i)
	}
	return ids
}

// TestScoreCanonicalNested proves every entry point returns the oracle's
// hit set and bits for nested, boosted, and flat multi-kid shapes, on
// open and sealed postings.
func TestScoreCanonicalNested(t *testing.T) {
	for _, n := range []int{40, 400} {
		texts := canonCorpus(n, 0x5eed+uint64(n))
		for _, seal := range []bool{false, true} {
			cc := canonCase{texts: texts, ids: canonIDs(n, func(i int) DocID { return DocID(i + 1) }), seal: seal}
			ix := cc.build()
			sr := sealedReaderOf(t, ix)
			for _, sh := range canonShapes(t) {
				for _, f := range canonCheck(t, cc, ix, sr, sh.q) {
					t.Errorf("n=%d seal=%v %s: %s", n, seal, sh.name, f)
				}
			}
		}
	}
}

// canonScores runs q through every path and returns, per path, each text's
// score bits keyed by text index (absent documents stay unset). Paths
// under the global view share one key space; gathered runs use per-shard
// statistics and are compared only across DocID assignments.
func canonScores(t testing.TB, cc canonCase, ix *Index, sr *SealedReader, q Query) (global, gathered map[string]map[int]uint64) {
	slot := make(map[DocID]int, len(cc.ids))
	for i, id := range cc.ids {
		slot[id] = i
	}
	global, gathered = map[string]map[int]uint64{}, map[string]map[int]uint64{}
	put := func(into map[string]map[int]uint64, path string, hits []Scored) {
		m := map[int]uint64{}
		for _, h := range hits {
			m[slot[h.Doc]] = math.Float64bits(h.Score)
		}
		into[path] = m
	}
	n := len(cc.texts)
	put(global, "Score(0)", ix.Score(q, 0, nil))
	// topK covers every match, so the cut never splits a tie group.
	put(global, "Score(n)", ix.Score(q, n, nil))
	st := ix.RefreshScoreStats(q, nil)
	var ts TextScratch
	single := map[int]uint64{}
	for i, text := range cc.texts {
		if MatchSingle(text, q, &ts) {
			single[i] = math.Float64bits(ScoreSingle(text, q, st, &ts))
		}
	}
	global["ScoreSingle"] = single
	shards, _ := cc.shards(3)
	if got, ok := ScoreSegmentedFull(shards, q, nil); ok {
		put(global, "ScoreSegmentedFull", got)
	}
	if got, ok := ScoreSegmented(shards, q, n, nil); ok {
		put(global, "ScoreSegmented(n)", got)
	}
	if flatTerms(q) {
		ix.rlockSorted()
		sc := ix.getQueryScratch()
		if q.Op == OpAnd {
			if got, ok := ix.scoreAndTopK(sc, q, n, nil); ok {
				put(global, "scoreAndTopK(n)", got)
			}
		} else if got, ok := ix.scoreOrTopKWithScratch(sc, q, n, nil); ok {
			put(global, "scoreOrTopK(n)", got)
		}
		ix.putQueryScratch(sc)
		ix.mu.RUnlock()
	}
	if sr != nil {
		got, _, err := sr.Score(q, 0, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		put(global, "SealedReader.Score(0)", got)
	}
	put(gathered, "ScoreGathered(0)", ScoreGathered(shards, q, 0, nil))
	return global, gathered
}

// TestScoreCanonicalPermutedDocIDs proves scores are a pure function of
// the query and corpus statistics: the same corpus indexed under two
// DocID assignments (dense ascending, and scattered with gaps) gives
// every document bit-identical scores, across assignments and across
// every path.
func TestScoreCanonicalPermutedDocIDs(t *testing.T) {
	const n = 400
	texts := canonCorpus(n, 0xd0c1d)
	assignments := []func(i int) DocID{
		func(i int) DocID { return DocID(i + 1) },
		// 7919 is prime and coprime to n: a bijection that scatters
		// neighbours, then gaps and offsets the ids.
		func(i int) DocID { return DocID((i*7919)%n)*13 + 1000 },
	}
	for _, seal := range []bool{false, true} {
		var refG, refS []map[string]map[int]uint64
		for ai, perm := range assignments {
			cc := canonCase{texts: texts, ids: canonIDs(n, perm), seal: seal}
			ix := cc.build()
			var sr *SealedReader
			if seal {
				sr = sealedReaderOf(t, ix)
			}
			for si, sh := range canonShapes(t) {
				global, gathered := canonScores(t, cc, ix, sr, sh.q)
				ref := global["Score(0)"]
				for path, m := range global {
					if d := bitsDiff(m, ref); d != "" {
						t.Errorf("seal=%v assignment %d %s: %s vs Score(0): %s", seal, ai, sh.name, path, d)
					}
				}
				if ai == 0 {
					refG = append(refG, global)
					refS = append(refS, gathered)
					continue
				}
				for path, m := range global {
					if base, ok := refG[si][path]; ok {
						if d := bitsDiff(m, base); d != "" {
							t.Errorf("seal=%v %s %s: assignment %d vs 0: %s", seal, sh.name, path, ai, d)
						}
					}
				}
				for path, m := range gathered {
					if d := bitsDiff(m, refS[si][path]); d != "" {
						t.Errorf("seal=%v %s %s: assignment %d vs 0: %s", seal, sh.name, path, ai, d)
					}
				}
			}
		}
	}
}

// TestScoreCanonicalWarmZeroAlloc pins the canonical fold's budget: the
// k-way run merge and the boolean match levels ride query scratch, so warm
// streaming ORs, all-term ANDs, ORs of all-term ANDs, AND NOT, AtLeast,
// and the AND/WAND fast paths allocate nothing.
func TestScoreCanonicalWarmZeroAlloc(t *testing.T) {
	a, b, c, d, g := cT(t, "apple"), cT(t, "banana"), cT(t, "cherry"), cT(t, "date"), cT(t, "gem")
	shapes := []struct {
		name string
		q    Query
		topK int
	}{
		{"or4", cOr(a, b, c, d), 0},
		{"or4^2", cB(cOr(cB(a, 2), b, c, d), 2), 10},
		{"and3", cAnd(a, b, c), 0},
		{"(a&b)|c|(d&a)", cOr(cAnd(a, b), c, cAnd(d, a)), 10},
		{"and-fast", cAnd(a, g, b), 10},
		{"wand", cOr(a, g, b), 10},
		{"atleast-flat", cAtLeast(2, a, b, c), 0},
		{"a&!(b|c)", cNot(a, cOr(b, c)), 10},
		{"(a|b)&(c|d)", cAnd(cOr(a, b), cOr(c, d)), 0},
	}
	texts := canonCorpus(400, 0xa110c)
	for _, seal := range []bool{false, true} {
		ix := canonCase{texts: texts, ids: canonIDs(len(texts), func(i int) DocID { return DocID(i + 1) }), seal: seal}.build()
		for _, sh := range shapes {
			out := ix.Score(sh.q, sh.topK, nil)
			n := testing.AllocsPerRun(20, func() { out = ix.Score(sh.q, sh.topK, out[:0]) })
			if n != 0 {
				t.Fatalf("seal=%v %s: %v allocs/op, want 0", seal, sh.name, n)
			}
		}
	}
}

func bitsDiff(got, want map[int]uint64) string {
	if len(got) != len(want) {
		return fmt.Sprintf("%d docs, want %d", len(got), len(want))
	}
	for k, w := range want {
		if g, ok := got[k]; !ok || g != w {
			return fmt.Sprintf("text %d: %v, want %v", k, math.Float64frombits(g), math.Float64frombits(w))
		}
	}
	return ""
}
