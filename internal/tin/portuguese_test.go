package tin

import (
	"bytes"
	"testing"
)

func TestPortugueseStopwordsTableSorted(t *testing.T) {
	for i := 1; i < len(portugueseStopwords); i++ {
		if bytes.Compare(portugueseStopwords[i-1], portugueseStopwords[i]) >= 0 {
			t.Fatalf("portugueseStopwords not strictly sorted at %d: %q >= %q",
				i, portugueseStopwords[i-1], portugueseStopwords[i])
		}
	}
	for _, sw := range []string{"de", "da", "do", "dos", "das", "que", "para", "com", "nao", "uma", "pelo", "pela"} {
		if !IsPortugueseStopword([]byte(sw)) {
			t.Errorf("expected %q to be a Portuguese stopword", sw)
		}
	}
	for _, word := range []string{"contrato", "indemnizacao", "arrendamento", "tribunal", "prescricao", "483"} {
		if IsPortugueseStopword([]byte(word)) {
			t.Errorf("expected %q NOT to be a Portuguese stopword", word)
		}
	}
}

func TestPortugueseUnaccent(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"ÁÀÂÃÉÊÍÓÔÕÚÜÇ", "aaaaeeiooouuc"},
		{"áàâãéêíóôõúüç", "aaaaeeiooouuc"},
		{"Indemnização por resolução de contrato", "indemnizacao por resolucao de contrato"},
		// NFD decomposed form: c + U+0327 (combining cedilla), a + U+0303 (combining tilde).
		{"indemnizac\u0327a\u0303o", "indemnizacao"},
		{"Ação de prescrição — Código Civil", "acao de prescricao — codigo civil"},
	}
	var buf []byte
	for _, tc := range cases {
		buf = UnaccentInto(buf[:0], tc.in)
		if string(buf) != tc.want {
			t.Errorf("UnaccentInto(%q) = %q, want %q", tc.in, string(buf), tc.want)
		}
	}
}

func TestPortugueseLegalStemEquivalence(t *testing.T) {
	// Every group must stem to the exact same non-empty canonical root.
	groups := [][]string{
		{"contrato", "contratos", "Contratos", "contratar", "contratado"},
		{"indemnização", "indemnizações", "INDEMNIZAÇÃO", "indemnizar", "indemnizado", "indemnizac\u0327a\u0303o"},
		{"indenização", "indenizações", "indenizar"},
		{"arrendamento", "arrendamentos", "arrendar", "arrendado"},
		{"resolução", "resoluções"},
		{"prescrição", "prescrições"},
		{"obrigação", "obrigações"},
		{"execução", "execuções"},
		{"condenação", "condenações", "condenar", "condenado"},
		{"anulação", "anulações", "anular"},
		{"tribunal", "tribunais"},
		{"contratual", "contratuais"},
		{"processual", "processuais"},
		{"imóvel", "imóveis"},
		{"juiz", "juízes"},
		{"credor", "credores"},
		{"devedor", "devedores"},
		{"bem", "bens"},
		{"responsabilidade", "responsabilidades", "responsável", "responsáveis"},
		{"nulidade", "nulidades"},
		{"jurídico", "jurídica", "jurídicos", "jurídicas"},
		{"processo", "processos"},
		{"sentença", "sentenças"},
		{"julgamento", "julgamentos", "julgar", "julgado"},
		{"direito", "direitos"},
		{"artigo", "artigos"},
		{"código", "códigos"},
		{"ação", "ações"},
		{"hipoteca", "hipotecas"},
		{"recurso", "recursos"},
	}

	var buf []byte
	for _, g := range groups {
		buf = StemInto(buf[:0], g[0])
		base := string(buf)
		if len(base) < 3 {
			t.Fatalf("stem(%q) = %q too short", g[0], base)
		}
		for _, w := range g[1:] {
			buf = StemInto(buf[:0], w)
			got := string(buf)
			if got != base {
				t.Errorf("stem(%q) = %q, want same root as stem(%q) = %q", w, got, g[0], base)
			}
		}
	}

	// Distinct legal concepts must NOT collide.
	distinct := [][2]string{
		{"contrato", "condenação"},
		{"arrendamento", "arrendatário"},
		{"resolução", "prescrição"},
		{"imóvel", "credor"},
		{"nulidade", "validade"},
		{"artigo", "acórdão"},
	}
	for _, pair := range distinct {
		a := string(StemInto(nil, pair[0]))
		b := string(StemInto(nil, pair[1]))
		if a == b {
			t.Errorf("unexpected stem collision: %q and %q both -> %q", pair[0], pair[1], a)
		}
	}
}

func TestPortugueseIndexOptInAndDefaultIsolation(t *testing.T) {
	// Default index must NOT stem (exact TIN parity preserved).
	defIdx := NewIndex()
	if defIdx.Analyzer() != AnalyzerDefault {
		t.Fatalf("default analyzer = %v, want AnalyzerDefault", defIdx.Analyzer())
	}
	defIdx.Add(1, "Resolução de contratos de arrendamento e indemnizações")
	qDef, err := defIdx.ParseTINQL("contrato")
	if err != nil {
		t.Fatal(err)
	}
	if hits := defIdx.Match(qDef, nil); len(hits) != 0 {
		t.Fatalf("AnalyzerDefault unexpectedly stemmed 'contratos' to match 'contrato': %v", hits)
	}

	// Portuguese analyzer matches singular/plural/accented legal inflections!
	ptIdx := NewIndexWithAnalyzer(AnalyzerPortuguese)
	ptIdx.Add(1, "Resolução de contratos de arrendamento urbano e indemnizações por incumprimento, artigo 483.º")
	ptIdx.AddBytes(2, []byte("Prescrições das obrigações civis perante os tribunais superiores"))
	ptIdx.Add(3, "Execução de hipotecas sobre bens imóveis")
	ptIdx.Seal()

	// Clone preserves AnalyzerPortuguese.
	cloned := ptIdx.Clone()
	if cloned.Analyzer() != AnalyzerPortuguese {
		t.Fatalf("cloned analyzer = %v, want AnalyzerPortuguese", cloned.Analyzer())
	}

	queries := []struct {
		tinql   string
		wantDoc DocID
	}{
		{"contrato arrendamento indemnização", 1},
		{"resoluções indemnizar", 1},
		{"483", 1},
		{"prescrição obrigação tribunal", 2},
		{"execuções hipoteca imóvel bem", 3},
	}
	for _, tc := range queries {
		q, err := cloned.ParseTINQL(tc.tinql)
		if err != nil {
			t.Fatalf("ParseTINQL(%q): %v", tc.tinql, err)
		}
		scored := cloned.Score(q, 10, nil)
		if len(scored) == 0 || scored[0].Doc != tc.wantDoc {
			t.Fatalf("query %q top hit = %v, want doc %d", tc.tinql, scored, tc.wantDoc)
		}
	}

	// AnalyzerPortugueseStop removes stopwords and matches via ParseNaturalQuery.
	stopIdx := NewIndexWithAnalyzer(AnalyzerPortugueseStop)
	stopIdx.Add(10, "A indemnização pela resolução do contrato de arrendamento")
	qNat := stopIdx.ParseNaturalQuery("das indemnizações dos contratos de arrendamentos")
	scored := stopIdx.Score(qNat, 5, nil)
	if len(scored) != 1 || scored[0].Doc != 10 {
		t.Fatalf("ParseNaturalQuery under AnalyzerPortugueseStop = %v, want doc 10", scored)
	}
}

func TestPortugueseAnalyzerZeroAlloc(t *testing.T) {
	text := "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento, indemnizações por responsabilidade civil e prescrições das obrigações, nos termos do artigo 483.º do Código Civil."
	textBytes := []byte(text)

	analyzer := PortugueseAnalyzer{RemoveStopwords: true}
	toks := make([]PortToken, 0, 64)
	arena := make([]byte, 0, 512)
	buf := make([]byte, 0, 512)

	// Warm up.
	toks, arena = analyzer.TokenizeInto(text, toks, arena)
	if len(toks) == 0 {
		t.Fatal("expected tokens")
	}

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(200, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
		}
	}

	check("TokenizeInto", func() {
		toks, arena = analyzer.TokenizeInto(text, toks, arena)
	})
	check("TokenizeBytesInto", func() {
		toks, arena = analyzer.TokenizeBytesInto(textBytes, toks, arena)
	})
	check("UnaccentInto", func() {
		buf = UnaccentInto(buf[:0], text)
	})
	check("StemInto", func() {
		buf = StemInto(buf[:0], "indemnizações")
	})
	word := []byte("indemnizacao")
	var sink bool
	check("IsPortugueseStopword", func() {
		sink = IsPortugueseStopword(word)
	})
	_ = sink
}

func BenchmarkPortugueseTokenizeInto(b *testing.B) {
	text := "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento, indemnizações por responsabilidade civil e prescrições das obrigações, nos termos do artigo 483.º do Código Civil."
	analyzer := PortugueseAnalyzer{RemoveStopwords: true}
	toks := make([]PortToken, 0, 64)
	arena := make([]byte, 0, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		toks, arena = analyzer.TokenizeInto(text, toks, arena)
	}
}
