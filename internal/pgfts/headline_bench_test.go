package pgfts

import "testing"

func BenchmarkHeadlineAppendSinglePT(b *testing.B) {
	const doc = "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações, nos termos do artigo 483.º do Código Civil."
	var q TSQuery
	PlainToTSQueryInto(&q, ConfigPortuguese, "resolução contratos indemnização")
	opts := DefaultHeadlineOptions()
	dst := make([]byte, 0, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst = HeadlineAppend(dst[:0], ConfigPortuguese, doc, &q, opts)
	}
	benchBufSink = dst
}

func BenchmarkHeadlineAppendPhrasePT(b *testing.B) {
	const doc = "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações."
	var q TSQuery
	PhraseToTSQueryInto(&q, ConfigPortuguese, "arrendamento urbano")
	opts := DefaultHeadlineOptions()
	dst := make([]byte, 0, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst = HeadlineAppend(dst[:0], ConfigPortuguese, doc, &q, opts)
	}
	benchBufSink = dst
}

func BenchmarkHeadlineAppendFragmentsEN(b *testing.B) {
	const doc = "The quick brown fox jumps over the lazy dog in the sunny green meadow while the bright blue birds sing sweet songs above the tall oak trees."
	var q TSQuery
	PlainToTSQueryInto(&q, ConfigEnglish, "fox meadow trees")
	opts := DefaultHeadlineOptions()
	opts.MaxFragments = 2
	opts.MaxWords = 6
	opts.MinWords = 3
	dst := make([]byte, 0, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst = HeadlineAppend(dst[:0], ConfigEnglish, doc, &q, opts)
	}
	benchBufSink = dst
}

func TestHeadlineAppendZeroAllocs(t *testing.T) {
	const ptDoc = "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações."
	const enDoc = "The quick brown fox jumps over the lazy dog in the sunny green meadow while the bright blue birds sing sweet songs above the tall oak trees."
	var qPT, qPhrase, qEN TSQuery
	PlainToTSQueryInto(&qPT, ConfigPortuguese, "resolução contratos indemnização")
	PhraseToTSQueryInto(&qPhrase, ConfigPortuguese, "arrendamento urbano")
	PlainToTSQueryInto(&qEN, ConfigEnglish, "fox meadow trees")
	optsSingle := DefaultHeadlineOptions()
	optsFrag := DefaultHeadlineOptions()
	optsFrag.MaxFragments = 2
	optsFrag.MaxWords = 6
	optsFrag.MinWords = 3
	dst := make([]byte, 0, 512)

	for _, tc := range []struct {
		name string
		cfg  Config
		doc  string
		q    *TSQuery
		opts HeadlineOptions
	}{
		{"single_pt", ConfigPortuguese, ptDoc, &qPT, optsSingle},
		{"phrase_pt", ConfigPortuguese, ptDoc, &qPhrase, optsSingle},
		{"fragments_en", ConfigEnglish, enDoc, &qEN, optsFrag},
		{"highlight_all_en", ConfigEnglish, enDoc, &qEN, HeadlineOptions{HighlightAll: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst = HeadlineAppend(dst[:0], tc.cfg, tc.doc, tc.q, tc.opts)
			allocs := testing.AllocsPerRun(100, func() {
				dst = HeadlineAppend(dst[:0], tc.cfg, tc.doc, tc.q, tc.opts)
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}
