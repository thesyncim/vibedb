package tin

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Source differential: the streaming reader against the heap index built
// from the same documents. Parsed ASTs, Match sets, Score bits (full,
// generic, and every top-K cut), and pinned SCORE() statistics must be
// identical; ScoreSingle under the reader's statistics is the independent
// third leg, since both sources share the tree walk and a shared bug would
// otherwise hide.

// sourceQueries spans every operator family over the canon vocabulary:
// terms, booleans and their nestings, boosts, match-all, thresholds,
// phrases (gaps, slop, alternatives, duplicates), proximity, relations,
// positional filters, expansions with zero, one, and many hits, absent
// terms, and span nodes under booleans.
var sourceQueries = []string{
	`apple`, `gem`, `zzz`, `apple^2`,
	`apple AND banana`, `apple OR zzz`, `zzz AND apple`, `apple AND NOT banana`,
	`apple AND NOT zzz`, `zzz AND NOT apple`,
	`(apple OR banana) AND NOT (cherry AND date)`,
	`apple AND (banana OR cherry) AND NOT fig`,
	`((apple AND banana) OR (cherry AND NOT date)) AND elder`,
	`(apple^2 OR banana^0.5)^1.5 AND (cherry OR gem^3)`,
	`apple OR (banana AND (cherry OR (date AND NOT elder)))`,
	`*`, `* AND NOT apple`, `(apple OR *) AND banana`, `gem OR *`,
	`AT LEAST 2 OF [apple banana cherry gem]`, `ALL OF [apple fig]`,
	`AT LEAST 50% OF [apple banana cherry date]`, `apple OR AT LEAST 3 OF [banana cherry date elder]`,
	`AT LEAST 2 OF [apple (banana AND cherry) (date OR elder)]`,
	`"apple banana"`, `"apple apple"`, `"apple _ banana"`, `"apple banana"~2`,
	`"[apple cherry] banana"`, `"[apple apple] banana"`, `"_ apple"`, `"_ _"`, `"_"`,
	`"zzz apple"`, `"filler filler filler"`, `"apple _ _ fig"~1`, `"gem [apple banana]"`,
	`apple NEAR/2 banana`, `apple THEN/1 cherry`, `apple THEN/0 apple`, `zzz NEAR/3 apple`,
	`(apple NEAR/3 banana) WITHIN 3`, `apple WITHIN 1`, `apple BEFORE banana`, `apple AFTER banana`,
	`(apple NEAR/5 banana) ENCLOSES cherry`, `cherry ENCLOSED BY (apple NEAR/5 banana)`,
	`(apple NEAR/5 banana) NOT ENCLOSES cherry`, `apple NOT OVERLAPPING (banana NEAR/1 apple)`,
	`(apple NEAR/2 banana) OVERLAPPING cherry`,
	`apple IN FIRST 3 WORDS`, `apple IN LAST 2 WORDS`, `apple IN FIRST 25%`, `apple IN LAST 25%`,
	`apple IN MIDDLE 50%`, `apple IN WORDS 2 TO 4`, `(apple OR gem) IN FIRST 2 WORDS`,
	`"apple banana" IN FIRST 5 WORDS`,
	`app*`, `a*`, `zz*`, `gem*`, `aple~1`, `apple~2`, `MATCHES [ab].*`, `MATCHES q.*`,
	`apple TO cherry`, `zzz TO zzzz`, `app* AND NOT apple`, `"app* banana"`, `"[b* c*] apple"`,
	`(apple NEAR/2 banana) OR cherry`, `gem AND NOT (apple THEN/0 banana)`,
	`("apple banana" OR gem) AND NOT fig`, `(apple IN FIRST 2 WORDS)^2 OR "cherry date"^3`,
	`AT LEAST 2 OF [(apple NEAR/1 banana) cherry "date elder"]`,
}

// sourceCorpus is the canon corpus with sentence-like filler, plus extra
// edge documents: empty, punctuation-only, and single-word.
func sourceCorpus(n int, seed uint64) []string {
	texts := canonCorpus(n, seed)
	texts = append(texts, "", "!!", "apple", "gem gem gem gem")
	return texts
}

func buildSourceIndex(texts []string, ids []DocID, seal bool) *Index {
	ix := NewIndex()
	for i, text := range texts {
		ix.Add(ids[i], text)
	}
	if seal {
		ix.Seal()
	}
	return ix
}

func scoredBitsEqual(got, want []Scored) string {
	if len(got) != len(want) {
		return fmt.Sprintf("len %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Doc != want[i].Doc || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
			return fmt.Sprintf("rank %d: %+v, want %+v", i, got[i], want[i])
		}
	}
	return ""
}

// checkSourceParity runs q through every reader entry point against ix.
// texts (keyed by DocID) enables the ScoreSingle leg.
func checkSourceParity(t *testing.T, label string, ix *Index, sr *SealedReader, q Query, texts map[DocID]string) {
	t.Helper()
	wantM := ix.Match(q, nil)
	gotM, err := sr.Match(q, nil, nil)
	if err != nil {
		t.Fatalf("%s: Match: %v", label, err)
	}
	if !slices.Equal(gotM, wantM) {
		t.Fatalf("%s: Match %v, want %v", label, gotM, wantM)
	}
	want := ix.Score(q, 0, nil)
	got, _, err := sr.Score(q, 0, nil, nil)
	if err != nil {
		t.Fatalf("%s: Score: %v", label, err)
	}
	if d := scoredBitsEqual(got, want); d != "" {
		t.Fatalf("%s: Score(0): %s", label, d)
	}
	// The generic evaluator serves every shape, fast ones included.
	gen, _, err := sr.scoreGeneric(q, 0, nil, nil)
	if err != nil {
		t.Fatalf("%s: scoreGeneric: %v", label, err)
	}
	if d := scoredBitsEqual(gen, want); d != "" {
		t.Fatalf("%s: scoreGeneric(0): %s", label, d)
	}
	// DocID breaks every score tie, so each cut is unique.
	for _, k := range []int{1, 3, 10, len(want) + 1} {
		got, _, err := sr.Score(q, k, nil, nil)
		if err != nil {
			t.Fatalf("%s: Score(%d): %v", label, k, err)
		}
		if d := scoredBitsEqual(got, ix.Score(q, k, nil)); d != "" {
			t.Fatalf("%s: Score(%d): %s", label, k, d)
		}
	}
	wantSt := ix.RefreshScoreStats(q, nil)
	gotSt, err := sr.RefreshScoreStats(q, nil, nil)
	if err != nil {
		t.Fatalf("%s: RefreshScoreStats: %v", label, err)
	}
	if gotSt.nDocs != wantSt.nDocs || math.Float64bits(gotSt.avg) != math.Float64bits(wantSt.avg) ||
		len(gotSt.idfs) != len(wantSt.idfs) {
		t.Fatalf("%s: stats %+v, want %+v", label, gotSt, wantSt)
	}
	for i := range wantSt.idfs {
		if math.Float64bits(gotSt.idfs[i]) != math.Float64bits(wantSt.idfs[i]) {
			t.Fatalf("%s: idf %d %v, want %v", label, i, gotSt.idfs[i], wantSt.idfs[i])
		}
	}
	if texts == nil {
		return
	}
	scores := make(map[DocID]float64, len(want))
	for _, s := range want {
		scores[s.Doc] = s.Score
	}
	var ts TextScratch
	for id, text := range texts {
		if g, w := ScoreSingle(text, q, gotSt, &ts), scores[id]; math.Float64bits(g) != math.Float64bits(w) {
			t.Fatalf("%s: ScoreSingle doc %d (%q) = %v, reader Score %v", label, id, text, g, w)
		}
	}
}

// checkSourceQueries parses every source query against both sides
// (identical ASTs, or both errors) and checks the parity of each.
func checkSourceQueries(t *testing.T, label string, ix *Index, sr *SealedReader, texts map[DocID]string) {
	t.Helper()
	for _, input := range sourceQueries {
		qi, errI := ix.ParseTINQL(input)
		qs, errS := sr.ParseTINQL(input)
		if (errI == nil) != (errS == nil) {
			t.Fatalf("%s %q: parse errors heap %v, reader %v", label, input, errI, errS)
		}
		if errI != nil {
			continue
		}
		if !reflect.DeepEqual(qi, qs) {
			t.Fatalf("%s %q: reader AST %+v, heap %+v", label, input, qs, qi)
		}
		checkSourceParity(t, label+" "+input, ix, sr, qi, texts)
	}
}

func textsByID(texts []string, ids []DocID) map[DocID]string {
	m := make(map[DocID]string, len(texts))
	for i, text := range texts {
		m[ids[i]] = text
	}
	return m
}

// TestSealedSourceParity covers dense and scattered DocIDs (contiguous and
// sparse length tables), open and sealed heap layouts, and the index the
// reader itself materializes.
func TestSealedSourceParity(t *testing.T) {
	texts := sourceCorpus(300, 0x50dce)
	dense := canonIDs(len(texts), func(i int) DocID { return DocID(i) })
	scattered := canonIDs(len(texts), func(i int) DocID { return DocID((i*7919)%len(texts))*13 + 1000 })
	for _, ids := range [][]DocID{dense, scattered} {
		for _, seal := range []bool{false, true} {
			ix := buildSourceIndex(texts, ids, seal)
			sr := sealedReaderOf(t, ix)
			label := fmt.Sprintf("contig=%v seal=%v", sr.lenContig, seal)
			checkSourceQueries(t, label, ix, sr, textsByID(texts, ids))
			mat, err := sr.MaterializeIndex()
			if err != nil {
				t.Fatal(err)
			}
			checkSourceQueries(t, label+" materialized", mat, sr, nil)
		}
	}
}

// TestSealedSourceEdgeCorpora covers the empty corpus, a single document,
// an all-empty corpus, and posting lists straddling block boundaries.
func TestSealedSourceEdgeCorpora(t *testing.T) {
	corpora := map[string][]string{
		"empty":  nil,
		"single": {"apple banana apple cherry"},
		"blank":  {"", "", "!!"},
	}
	for _, n := range []int{127, 128, 129, 256, 257} {
		var texts []string
		for i := 0; i < n+40; i++ {
			switch {
			case i < n && i%3 == 0:
				texts = append(texts, "apple banana filler apple")
			case i < n:
				texts = append(texts, "apple cherry date")
			default:
				texts = append(texts, "banana fig filler")
			}
		}
		corpora[fmt.Sprintf("block%d", n)] = texts
	}
	for name, texts := range corpora {
		ids := canonIDs(len(texts), func(i int) DocID { return DocID(i) })
		for _, seal := range []bool{false, true} {
			ix := buildSourceIndex(texts, ids, seal)
			sr := sealedReaderOf(t, ix)
			checkSourceQueries(t, fmt.Sprintf("%s seal=%v", name, seal), ix, sr, textsByID(texts, ids))
		}
	}
}

// TestSealedSourceMissingDocLengths drops documents that hold postings
// from the reader's length table (both table modes) and checks the reader
// against the index it materializes from that same table: a document the
// table lacks is no document for `*`, phrases, and filters, and scores
// length 0 elsewhere, on both sides.
func TestSealedSourceMissingDocLengths(t *testing.T) {
	texts := sourceCorpus(200, 0x1e57)
	for _, sparse := range []bool{false, true} {
		ids := canonIDs(len(texts), func(i int) DocID {
			if sparse {
				return DocID(i*3 + 7)
			}
			return DocID(i)
		})
		sr := sealedReaderOf(t, buildSourceIndex(texts, ids, true))
		if sr.lenContig == sparse {
			t.Fatalf("sparse=%v: length table contiguous=%v", sparse, sr.lenContig)
		}
		if sparse {
			// Drop rows 5 and 17.
			for _, i := range []int{17, 5} {
				sr.lenIDs = slices.Delete(sr.lenIDs, i, i+1)
				sr.lenVals = slices.Delete(sr.lenVals, i, i+1)
			}
		} else {
			// Contiguous tables can only lose their tail.
			sr.lenVals = sr.lenVals[:len(sr.lenVals)-8]
		}
		mat, err := sr.MaterializeIndex()
		if err != nil {
			t.Fatal(err)
		}
		checkSourceQueries(t, fmt.Sprintf("sparse=%v", sparse), mat, sr, nil)
	}
}

// TestSealedSourceWidePhraseExpansion runs phrases whose slots expand to
// hundreds of alternatives: parity with the heap, and warm phrase top-K
// and Match stay allocation-free (alternatives resolve to caches once per
// phrase, never per document).
func TestSealedSourceWidePhraseExpansion(t *testing.T) {
	rng := uint64(0x3a7e)
	var texts []string
	for i := 0; i < 600; i++ {
		var sb strings.Builder
		for w := 0; w < 12; w++ {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			if w > 0 {
				sb.WriteByte(' ')
			}
			fmt.Fprintf(&sb, "w%03d", rng%400)
		}
		texts = append(texts, sb.String())
	}
	ids := canonIDs(len(texts), func(i int) DocID { return DocID(i) })
	ix := buildSourceIndex(texts, ids, true)
	sr := sealedReaderOf(t, ix)
	inputs := []string{`"w* w00*"`, `"w1* _ w2*"~1`, `"[w0* w00*] w3*"`, `w* NEAR/1 w01*`}
	for _, input := range inputs {
		q, err := ix.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		checkSourceParity(t, input, ix, sr, q, textsByID(texts, ids))
	}
	var scratch SealedReadScratch
	var out []Scored
	var docs []DocID
	for _, input := range inputs[:3] {
		q, _ := sr.ParseTINQL(input)
		out, _, _ = sr.Score(q, 10, &scratch, out[:0])
		docs, _ = sr.Match(q, &scratch, docs[:0])
		if n := testing.AllocsPerRun(5, func() { out, _, _ = sr.Score(q, 10, &scratch, out[:0]) }); n != 0 {
			t.Errorf("TopKPhrase(%q): %v allocs/op, want 0", input, n)
		}
		if n := testing.AllocsPerRun(5, func() { docs, _ = sr.Match(q, &scratch, docs[:0]) }); n != 0 {
			t.Errorf("Match(%q): %v allocs/op, want 0", input, n)
		}
	}
}

// TestSealedSourceCorruptBlockFailsClosed corrupts one id/count payload
// (re-signing the file CRC so the open succeeds) and reaches it through
// the generic evaluator: Match, Score, and RefreshScoreStats return the
// block CRC error and no partial result.
func TestSealedSourceCorruptBlockFailsClosed(t *testing.T) {
	texts := sourceCorpus(300, 0xbad)
	ix := buildSourceIndex(texts, canonIDs(len(texts), func(i int) DocID { return DocID(i) }), true)
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatal(err)
	}
	b := buf.Bytes()
	sr, err := OpenSealedAt(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := sr.findTerm(mustHash(t, "banana"))
	if !ok {
		t.Fatal("banana missing")
	}
	_, hdrs, _, err := sr.readBlockHeaders(entry, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if hdrs[0].idsWords+hdrs[0].cntsWords == 0 {
		t.Fatal("banana block 0 has no id/count payload")
	}
	off := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize + uint64(hdrs[0].payloadRelOff)
	b[off] ^= 0x10
	resignStreamCRC(b)
	sr, err = OpenSealedAt(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatalf("re-signed stream must open: %v", err)
	}
	for _, input := range []string{
		`apple AND NOT banana`, `(apple OR cherry) AND (banana OR date)`, `banana NEAR/2 apple`,
		`"apple banana"`, `AT LEAST 2 OF [apple banana cherry]`, `banana IN FIRST 3 WORDS`,
	} {
		q, err := sr.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		out := []DocID{42}
		got, err := sr.Match(q, nil, out)
		if err == nil || !strings.Contains(err.Error(), "crc mismatch") {
			t.Fatalf("%q: Match err %v, want block crc mismatch", input, err)
		}
		if len(got) != 1 || got[0] != 42 {
			t.Fatalf("%q: Match left partial output %v", input, got)
		}
		if _, _, err := sr.scoreGeneric(q, 10, nil, nil); err == nil || !strings.Contains(err.Error(), "crc mismatch") {
			t.Fatalf("%q: Score err %v, want block crc mismatch", input, err)
		}
		if q.Op != OpAnd {
			if _, _, err := sr.Score(q, 10, nil, nil); err == nil {
				t.Fatalf("%q: Score succeeded over a corrupt block", input)
			}
		}
		wrapped := Query{Op: OpOr, Kids: []Query{{Op: OpNear, Dist: 1, Kids: []Query{q, q}}, q}}
		if _, err := sr.RefreshScoreStats(wrapped, nil, nil); err == nil {
			t.Fatalf("%q: RefreshScoreStats succeeded over a corrupt block", input)
		}
	}
}

// TestSealedSourceWarmZeroAlloc pins the streaming budget: warm Match for
// the fast shapes and a nested boolean, warm RefreshScoreStats, and warm
// phrase top-K allocate nothing with caller-owned scratch. Span shapes
// build per-level span lists exactly as on the heap; their counts are
// logged, not pinned.
func TestSealedSourceWarmZeroAlloc(t *testing.T) {
	texts := sourceCorpus(400, 0xa11)
	ix := buildSourceIndex(texts, canonIDs(len(texts), func(i int) DocID { return DocID(i) }), true)
	sr := sealedReaderOf(t, ix)
	parse := func(input string) Query {
		q, err := sr.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	var scratch SealedReadScratch
	zero := []string{
		`apple`, `apple AND banana AND gem`, `apple OR banana OR cherry`, `"apple banana"`, `"[apple cherry] _ banana"~1`,
		`(apple OR banana) AND NOT (cherry AND date)`, `((apple AND banana) OR (cherry AND NOT date)) AND elder`, `*`,
	}
	var ids []DocID
	for _, input := range zero {
		q := parse(input)
		ids, _ = sr.Match(q, &scratch, ids[:0])
		if n := testing.AllocsPerRun(20, func() { ids, _ = sr.Match(q, &scratch, ids[:0]) }); n != 0 {
			t.Errorf("Match(%q): %v allocs/op, want 0", input, n)
		}
	}
	var st ScoreStats
	for _, input := range []string{`apple`, `(apple OR banana) AND NOT gem`, `"apple banana" OR (cherry AND "date elder")`} {
		q := parse(input)
		_, _ = sr.RefreshScoreStats(q, &st, &scratch)
		if n := testing.AllocsPerRun(20, func() { _, _ = sr.RefreshScoreStats(q, &st, &scratch) }); n != 0 {
			t.Errorf("RefreshScoreStats(%q): %v allocs/op, want 0", input, n)
		}
	}
	var out []Scored
	for _, input := range []string{`"apple banana"`, `"[apple cherry] _ banana"~1`, `"_ _"`} {
		q := parse(input)
		out, _, _ = sr.Score(q, 10, &scratch, out[:0])
		if n := testing.AllocsPerRun(20, func() { out, _, _ = sr.Score(q, 10, &scratch, out[:0]) }); n != 0 {
			t.Errorf("TopKPhrase(%q): %v allocs/op, want 0", input, n)
		}
	}
	for _, input := range []string{
		`(apple OR banana) AND NOT (cherry AND date)`, `AT LEAST 2 OF [apple banana cherry]`, `apple NEAR/2 banana`,
	} {
		q := parse(input)
		out, _, _ = sr.Score(q, 10, &scratch, out[:0])
		n := testing.AllocsPerRun(20, func() { out, _, _ = sr.Score(q, 10, &scratch, out[:0]) })
		t.Logf("generic Score(%q): %v allocs/op", input, n)
	}
}
