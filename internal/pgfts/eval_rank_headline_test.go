package pgfts

import (
	"math"
	"strings"
	"sync"
	"testing"
)

func TestMatchBooleanWeightsPrefixAndStripped(t *testing.T) {
	var title, body, doc TSVector
	ToTSVectorInto(&title, ConfigPortuguese, "Responsabilidade Civil e Indemnizações")
	SetWeightInto(&title, &title, WeightA)
	ToTSVectorInto(&body, ConfigPortuguese, "Resolução de contratos de arrendamento urbano por incumprimento nos termos do artigo 483 do Código Civil")
	SetWeightInto(&body, &body, WeightB)
	ConcatInto(&doc, &title, &body)

	cases := []struct {
		expr string
		want bool
	}{
		{"responsabilidade & indemnização", true},
		{"responsabilidade:A & contrato:B", true},
		{"responsabilidade:B", false},
		{"contrato:A", false},
		{"contrato:AB", true},
		{"indemniz:* & arrend:*", true},
		{"indemniz:*A", true},
		{"indemniz:*B", false},
		{"hipoteca | prescrição | contrato", true},
		{"hipoteca | prescrição", false},
		{"contrato & !penal", true},
		{"contrato & !arrendamento", false},
		{"!penal", true},
		{"!!contrato", true},
		{"483 & código", true},
		{"", false},
	}
	var q TSQuery
	for _, tc := range cases {
		if err := ToTSQueryInto(&q, ConfigPortuguese, tc.expr); err != nil {
			t.Fatalf("ToTSQueryInto(%q): %v", tc.expr, err)
		}
		if got := Match(&doc, &q); got != tc.want {
			t.Errorf("Match(%q) = %v, want %v (doc=%s, q=%s)", tc.expr, got, tc.want, doc.String(), q.String())
		}
	}

	// Stripped tsvector matches unweighted boolean queries, rejects weights & phrases.
	var stripped TSVector
	StripInto(&stripped, &doc)
	for _, tc := range []struct {
		expr string
		want bool
	}{
		{"responsabilidade & contrato", true},
		{"indemniz:*", true},
		{"responsabilidade:A", false},
		{"arrendamento <-> urbano", false},
		{"!alpha <-> !beta", false},
	} {
		if err := ToTSQueryInto(&q, ConfigPortuguese, tc.expr); err != nil {
			t.Fatalf("ToTSQueryInto(%q): %v", tc.expr, err)
		}
		if got := Match(&stripped, &q); got != tc.want {
			t.Errorf("stripped Match(%q) = %v, want %v", tc.expr, got, tc.want)
		}
	}
}

func TestMatchPhrasesNestedAndNegated(t *testing.T) {
	var v TSVector
	ToTSVectorInto(&v, ConfigSimple, "the quick brown fox jumps over the lazy brown dog")

	cases := []struct {
		expr string
		want bool
	}{
		{"quick <-> brown", true},
		{"brown <-> quick", false},
		{"quick <-> brown <-> fox", true},
		{"quick <-> (brown <-> fox)", true},
		{"(quick <-> brown) <2> jumps", true},
		{"quick <2> fox", true},
		{"quick <3> fox", false},
		{"quick <3> jumps", true},
		{"(quick <-> brown) <3> (over <-> the)", true}, // brown@3, over@6 -> 6-3=3
		{"(quick <-> brown) <2> (over <-> the)", false},
		{"(slow | quick) <-> brown", true},
		{"(slow | fast) <-> brown", false},
		{"quick <-> (brown | (fox <-> jumps))", true},
		{"the <-> (lazy | (brown <-> fox))", true},  // the@1, brown@3? no; the@7, lazy@8!
		{"quick <-> (fox | (brown <-> fox))", true}, // quick@2, brown@3, fox@4
		{"quick <-> (fox | (lazy <-> dog))", false},
		{"brown <-> !fox", true},    // brown@9 followed by dog@10 (not fox)
		{"quick <-> !brown", false}, // quick@2 IS followed by brown@3
		{"!the <-> quick", false},   // quick@2 IS preceded by the@1
		{"!cat <-> the", true},      // the@1 preceded by pos 0 (not cat)
		{"qu:* <-> br:*", true},
		{"fox <0> fox", true},
		{"fox <0> dog", false},
		{"!zzz <-> !yyy", true},
	}
	var q TSQuery
	for _, tc := range cases {
		if err := ToTSQueryInto(&q, ConfigSimple, tc.expr); err != nil {
			t.Fatalf("ToTSQueryInto(%q): %v", tc.expr, err)
		}
		if got := Match(&v, &q); got != tc.want {
			t.Errorf("Match(%q) = %v, want %v", tc.expr, got, tc.want)
		}
	}

	// Portuguese phrase across stopword ('resolução de contrato' -> 'resol' <2> 'contrat').
	var ptDoc TSVector
	ToTSVectorInto(&ptDoc, ConfigPortuguese, "Ação de resolução de contrato de arrendamento urbano")
	PhraseToTSQueryInto(&q, ConfigPortuguese, "resolução de contrato")
	if !Match(&ptDoc, &q) {
		t.Fatalf("expected Portuguese phrase across stopword to match: doc=%s q=%s", ptDoc.String(), q.String())
	}
	// Adjacent without stopword should NOT match <2>.
	ToTSVectorInto(&ptDoc, ConfigPortuguese, "Ação resolução contrato urbano")
	if Match(&ptDoc, &q) {
		t.Fatalf("expected <2> phrase NOT to match adjacent tokens: doc=%s q=%s", ptDoc.String(), q.String())
	}
}

func TestRankExactPGAndNormalization(t *testing.T) {
	var v TSVector
	var q TSQuery

	// Classic PG sanity value: ts_rank(to_tsvector('simple', 'a'), to_tsquery('simple', 'a')) == 0.06079271
	ToTSVectorInto(&v, ConfigSimple, "a")
	if err := ToTSQueryInto(&q, ConfigSimple, "a"); err != nil {
		t.Fatal(err)
	}
	r := Rank(&v, &q, DefaultWeights, RankNormNone)
	const wantSingle = 0.06079271
	if math.Abs(float64(r)-wantSingle) > 1e-6 {
		t.Fatalf("Rank('a', 'a') = %.8f, want ~%.8f", r, wantSingle)
	}
	// Zero weights array falls back to DefaultWeights.
	if rZero := Rank(&v, &q, [4]float32{}, RankNormNone); rZero != r {
		t.Fatalf("zero weights = %v, want %v", rZero, r)
	}

	// Weight hierarchy: A > B > C > D.
	var vA, vB, vC, vD TSVector
	ToTSVectorInto(&vD, ConfigSimple, "contrato")
	SetWeightInto(&vC, &vD, WeightC)
	SetWeightInto(&vB, &vD, WeightB)
	SetWeightInto(&vA, &vD, WeightA)
	if err := ToTSQueryInto(&q, ConfigSimple, "contrato"); err != nil {
		t.Fatal(err)
	}
	rA := Rank(&vA, &q, DefaultWeights, 0)
	rB := Rank(&vB, &q, DefaultWeights, 0)
	rC := Rank(&vC, &q, DefaultWeights, 0)
	rD := Rank(&vD, &q, DefaultWeights, 0)
	if !(rA > rB && rB > rC && rC > rD && rD > 0) {
		t.Fatalf("weight monotonicity failed: A=%v B=%v C=%v D=%v", rA, rB, rC, rD)
	}

	// Proximity monotonicity in AND queries: closer terms rank higher.
	var nearDoc, farDoc TSVector
	ToTSVectorInto(&nearDoc, ConfigSimple, "contrato arrendamento x y z w q r s t")
	ToTSVectorInto(&farDoc, ConfigSimple, "contrato x y z w q r s t arrendamento")
	PlainToTSQueryInto(&q, ConfigSimple, "contrato arrendamento")
	rNear := Rank(&nearDoc, &q, DefaultWeights, 0)
	rFar := Rank(&farDoc, &q, DefaultWeights, 0)
	if !(rNear > rFar && rFar > 0) {
		t.Fatalf("proximity monotonicity failed: near=%v far=%v", rNear, rFar)
	}

	// Normalization flags: 1, 2, 8, 16, 32.
	var longDoc TSVector
	ToTSVectorInto(&longDoc, ConfigSimple, "cat cat dog fox wolf bear lion tiger eagle shark")
	if err := ToTSQueryInto(&q, ConfigSimple, "cat"); err != nil {
		t.Fatal(err)
	}
	r0 := Rank(&longDoc, &q, DefaultWeights, RankNormNone)
	r1 := Rank(&longDoc, &q, DefaultWeights, RankNormLogLen)
	r2 := Rank(&longDoc, &q, DefaultWeights, RankNormLen)
	r8 := Rank(&longDoc, &q, DefaultWeights, RankNormUniq)
	r16 := Rank(&longDoc, &q, DefaultWeights, RankNormLogUniq)
	r32 := Rank(&longDoc, &q, DefaultWeights, RankNormRankPlus1)

	if !(r0 > r1 && r1 > r2 && r2 > 0) {
		t.Fatalf("length norm ordering failed: r0=%v r1=%v r2=%v", r0, r1, r2)
	}
	if !(r0 > r16 && r16 > r8 && r8 > 0) {
		t.Fatalf("unique norm ordering failed: r0=%v r16=%v r8=%v", r0, r16, r8)
	}
	want32 := r0 / (r0 + 1)
	if math.Abs(float64(r32-want32)) > 1e-6 {
		t.Fatalf("norm 32 = %v, want %v", r32, want32)
	}
}

func TestRankCDCoverDensityAndHarmonicNorm(t *testing.T) {
	var v TSVector
	var q TSQuery

	// Single term at weight D -> 0.1; at weight A -> 1.0.
	ToTSVectorInto(&v, ConfigSimple, "cat")
	if err := ToTSQueryInto(&q, ConfigSimple, "cat"); err != nil {
		t.Fatal(err)
	}
	if got := RankCD(&v, &q, DefaultWeights, 0); math.Abs(float64(got)-0.1) > 1e-6 {
		t.Fatalf("RankCD(cat:D) = %v, want 0.1", got)
	}
	SetWeightInto(&v, &v, WeightA)
	if got := RankCD(&v, &q, DefaultWeights, 0); math.Abs(float64(got)-1.0) > 1e-6 {
		t.Fatalf("RankCD(cat:A) = %v, want 1.0", got)
	}

	// Adjacent cover 'cat':1 'fat':2 -> (0.1 + 0.1) / 2 = 0.1.
	ToTSVectorInto(&v, ConfigSimple, "cat fat")
	if err := ToTSQueryInto(&q, ConfigSimple, "cat & fat"); err != nil {
		t.Fatal(err)
	}
	if got := RankCD(&v, &q, DefaultWeights, 0); math.Abs(float64(got)-0.1) > 1e-6 {
		t.Fatalf("RankCD('cat fat', 'cat & fat') = %v, want 0.1", got)
	}

	// Gapped cover 'cat':1 'dog':2 'fat':3 -> (0.1 + 0.1) / 3 = 0.0666667.
	ToTSVectorInto(&v, ConfigSimple, "cat dog fat")
	if got := RankCD(&v, &q, DefaultWeights, 0); math.Abs(float64(got)-0.2/3.0) > 1e-5 {
		t.Fatalf("RankCD('cat dog fat', 'cat & fat') = %v, want %v", got, 0.2/3.0)
	}

	// Weighted cover: 'cat':1A 'fat':2B -> (1.0 + 0.4) / 2 = 0.7.
	if err := ParseTSVectorInto(&v, "'cat':1A 'fat':2B"); err != nil {
		t.Fatal(err)
	}
	if got := RankCD(&v, &q, DefaultWeights, 0); math.Abs(float64(got)-0.7) > 1e-6 {
		t.Fatalf("RankCD(1A,2B) = %v, want 0.7", got)
	}

	// Phrase cover: only exact adjacent 'cat <-> fat' counts, not 'cat dog fat'.
	ToTSVectorInto(&v, ConfigSimple, "cat dog fat x y cat fat")
	if err := ToTSQueryInto(&q, ConfigSimple, "cat <-> fat"); err != nil {
		t.Fatal(err)
	}
	if got := RankCD(&v, &q, DefaultWeights, 0); math.Abs(float64(got)-0.1) > 1e-6 {
		t.Fatalf("RankCD phrase = %v, want 0.1", got)
	}

	// Non-matching doc or stripped vector returns 0.
	ToTSVectorInto(&v, ConfigSimple, "cat dog")
	if err := ToTSQueryInto(&q, ConfigSimple, "cat & fat"); err != nil {
		t.Fatal(err)
	}
	if got := RankCD(&v, &q, DefaultWeights, 0); got != 0 {
		t.Fatalf("RankCD non-match = %v, want 0", got)
	}
	ToTSVectorInto(&v, ConfigSimple, "cat fat")
	StripInto(&v, &v)
	if got := RankCD(&v, &q, DefaultWeights, 0); got != 0 {
		t.Fatalf("RankCD stripped = %v, want 0", got)
	}

	// Norm flag 4 (mean harmonic distance between covers):
	// Two close covers rank higher under norm 4 than two distant covers.
	var closeCovers, farCovers TSVector
	ToTSVectorInto(&closeCovers, ConfigSimple, "cat fat cat fat a b c d e f g h i j")
	ToTSVectorInto(&farCovers, ConfigSimple, "cat fat a b c d e f g h i j cat fat")
	if err := ToTSQueryInto(&q, ConfigSimple, "cat <-> fat"); err != nil {
		t.Fatal(err)
	}
	rClose := RankCD(&closeCovers, &q, DefaultWeights, RankNormHarmonic)
	rFar := RankCD(&farCovers, &q, DefaultWeights, RankNormHarmonic)
	if !(rClose > rFar && rFar > 0) {
		t.Fatalf("RankCD norm 4 failed: close=%v far=%v", rClose, rFar)
	}

	// Combined norm flags (2 | 4 | 32) produce value in (0, 1).
	rComb := RankCD(&closeCovers, &q, DefaultWeights, RankNormLen|RankNormHarmonic|RankNormRankPlus1)
	if !(rComb > 0 && rComb < 1) {
		t.Fatalf("RankCD combined norm = %v, want in (0, 1)", rComb)
	}
}

func TestHeadlineAppendAndOptions(t *testing.T) {
	doc := "Acórdão do Supremo Tribunal de Justiça: O presente processo trata da resolução de contratos de arrendamento urbano e das indemnizações por responsabilidade civil extracontratual previstas no artigo 483.º do Código Civil português, com condenação no pagamento de juros moratórios."

	var q TSQuery
	WebsearchToTSQueryInto(&q, ConfigPortuguese, "indemnização responsabilidade")

	opts, err := ParseHeadlineOptions("StartSel=<mark>, StopSel=</mark>, MaxWords=12, MinWords=6, MaxFragments=0")
	if err != nil {
		t.Fatalf("ParseHeadlineOptions: %v", err)
	}
	hl := string(HeadlineAppend(nil, ConfigPortuguese, doc, &q, opts))
	if !strings.Contains(hl, "<mark>indemnizações</mark>") || !strings.Contains(hl, "<mark>responsabilidade</mark>") {
		t.Fatalf("HeadlineAppend missed Portuguese highlights: %q", hl)
	}
	// Ensure highlighted output is bounded and valid UTF-8.
	if len(strings.Fields(hl)) > 15 {
		t.Fatalf("HeadlineAppend exceeded MaxWords: %q", hl)
	}

	// Multi-fragment mode with custom delimiter.
	longDoc := "Primeiro parágrafo sobre o contrato de arrendamento urbano celebrado entre as partes em Lisboa. " +
		"Texto intermédio irrelevante sem termos pesquisados para criar distância entre os fragmentos relevantes da decisão judicial proferida pelo tribunal. " +
		"Segundo parágrafo decisivo sobre a indemnização devida pelo incumprimento contratual definitivo."
	WebsearchToTSQueryInto(&q, ConfigPortuguese, "arrendamento OR indemnização")
	fragOpts, err := ParseHeadlineOptions(`StartSel=<b>, StopSel=</b>, MaxWords=8, MinWords=4, MaxFragments=2, FragmentDelimiter=" ... "`)
	if err != nil {
		t.Fatalf("ParseHeadlineOptions frag: %v", err)
	}
	hlFrag := string(HeadlineAppend(nil, ConfigPortuguese, longDoc, &q, fragOpts))
	if !strings.Contains(hlFrag, " ... ") {
		t.Fatalf("expected FragmentDelimiter in multi-fragment headline: %q", hlFrag)
	}
	if !strings.Contains(hlFrag, "<b>arrendamento</b>") || !strings.Contains(hlFrag, "<b>indemnização</b>") {
		t.Fatalf("multi-fragment headline missing terms: %q", hlFrag)
	}

	// HighlightAll highlights entire document.
	allOpts := DefaultHeadlineOptions()
	allOpts.HighlightAll = true
	hlAll := string(HeadlineAppend(nil, ConfigPortuguese, "Contrato de arrendamento e indemnização.", &q, allOpts))
	if hlAll != "Contrato de <b>arrendamento</b> e <b>indemnização</b>." {
		t.Fatalf("HighlightAll = %q", hlAll)
	}

	// No match returns leading MinWords words without tags.
	WebsearchToTSQueryInto(&q, ConfigPortuguese, "hipoteca")
	hlNone := string(HeadlineAppend(nil, ConfigPortuguese, doc, &q, HeadlineOptions{MinWords: 5, MaxWords: 10}))
	if strings.Contains(hlNone, "<b>") || len(strings.Fields(hlNone)) != 5 {
		t.Fatalf("no-match headline = %q", hlNone)
	}

	// Invalid headline option returns error.
	if _, err := ParseHeadlineOptions("MaxWords=-5"); err == nil {
		t.Fatal("expected error for negative MaxWords")
	}
	if _, err := ParseHeadlineOptions("UnknownOpt=1"); err == nil {
		t.Fatal("expected error for unknown option")
	}
}

func TestConcurrentReadOnlyEvalAndRank(t *testing.T) {
	var v TSVector
	ToTSVectorInto(&v, ConfigPortuguese, "Resolução de contratos de arrendamento urbano e indemnizações por responsabilidade civil no artigo 483 do Código Civil")
	var q TSQuery
	WebsearchToTSQueryInto(&q, ConfigPortuguese, `"arrendamento urbano" responsabilidade indemnização -penal`)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var buf [256]byte
			for i := 0; i < 200; i++ {
				if !Match(&v, &q) {
					t.Error("concurrent Match failed")
					return
				}
				if Rank(&v, &q, DefaultWeights, RankNormLogLen|RankNormRankPlus1) <= 0 {
					t.Error("concurrent Rank <= 0")
					return
				}
				if RankCD(&v, &q, DefaultWeights, RankNormHarmonic|RankNormRankPlus1) <= 0 {
					t.Error("concurrent RankCD <= 0")
					return
				}
				out, exact := CompileToTINQLInto(buf[:0], &q)
				if !exact || len(out) == 0 {
					t.Errorf("concurrent CompileToTINQLInto = (%q, %v)", string(out), exact)
					return
				}
			}
		}()
	}
	wg.Wait()
}
