package pgfts

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
)

func TestZeroAllocsHotPaths(t *testing.T) {
	ptText := "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações, nos termos do artigo 483.º do Código Civil."
	ptBytes := []byte(ptText)
	enText := "The quick brown fox jumps over the lazy brown dogs running quickly across the green fields."

	var vPT, vEN, vWeighted, vConcat, vStrip, vParsed TSVector
	var qExpr, qRaw, qPlain, qPhrase, qWeb, qBool, qProx TSQuery
	var fmtBuf = make([]byte, 0, 2048)
	var tinBuf = make([]byte, 0, 512)

	// Warm up all caller-owned scratch structures once.
	ToTSVectorInto(&vPT, ConfigPortuguese, ptText)
	ToTSVectorBytesInto(&vPT, ConfigPortuguese, ptBytes)
	ToTSVectorInto(&vEN, ConfigEnglish, enText)
	SetWeightInto(&vWeighted, &vPT, WeightA)
	ConcatInto(&vConcat, &vWeighted, &vEN)
	StripInto(&vStrip, &vPT)
	pgVecLiteral := string(FormatTSVectorAppend(fmtBuf[:0], &vConcat))
	if err := ParseTSVectorInto(&vParsed, pgVecLiteral); err != nil {
		t.Fatalf("warmup ParseTSVectorInto: %v", err)
	}
	if err := ToTSQueryInto(&qExpr, ConfigPortuguese, "indemniz:* & (contrato | responsabilidade:A) & !penal"); err != nil {
		t.Fatalf("warmup ToTSQueryInto: %v", err)
	}
	if err := ParseTSQueryInto(&qRaw, "'indemniz':* & ('contrat' | 'respons':A) & !'penal'"); err != nil {
		t.Fatalf("warmup ParseTSQueryInto: %v", err)
	}
	PlainToTSQueryInto(&qPlain, ConfigPortuguese, "resolução de contratos de arrendamento")
	PhraseToTSQueryInto(&qPhrase, ConfigPortuguese, "resolução de contratos de arrendamento")
	WebsearchToTSQueryInto(&qWeb, ConfigPortuguese, `"arrendamento urbano" responsabilidade indemnização -penal`)
	if err := ToTSQueryInto(&qBool, ConfigPortuguese, "contrato & indemnização & !penal"); err != nil {
		t.Fatalf("warmup qBool: %v", err)
	}
	if err := ToTSQueryInto(&qProx, ConfigPortuguese, "arrendamento <-> urbano & responsabilidade <-> civil"); err != nil {
		t.Fatalf("warmup qProx: %v", err)
	}
	fmtBuf = FormatTSVectorAppend(fmtBuf[:0], &vConcat)
	fmtBuf = FormatTSQueryAppend(fmtBuf[:0], &qWeb)
	tinBuf, _ = CompileToTINQLInto(tinBuf[:0], &qWeb)

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(200, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %.2f allocs/op, want 0", name, allocs)
		}
	}

	var boolSink bool
	var f32Sink float32
	var errSink error

	check("ToTSVectorInto(portuguese)", func() {
		ToTSVectorInto(&vPT, ConfigPortuguese, ptText)
	})
	check("ToTSVectorBytesInto(portuguese)", func() {
		ToTSVectorBytesInto(&vPT, ConfigPortuguese, ptBytes)
	})
	check("ToTSVectorInto(english)", func() {
		ToTSVectorInto(&vEN, ConfigEnglish, enText)
	})
	check("ToTSVectorInto(simple)", func() {
		ToTSVectorInto(&vEN, ConfigSimple, enText)
	})
	check("ParseTSVectorInto", func() {
		errSink = ParseTSVectorInto(&vParsed, pgVecLiteral)
	})
	check("FormatTSVectorAppend", func() {
		fmtBuf = FormatTSVectorAppend(fmtBuf[:0], &vConcat)
	})
	check("SetWeightInto", func() {
		SetWeightInto(&vWeighted, &vPT, WeightA)
	})
	check("ConcatInto", func() {
		ConcatInto(&vConcat, &vWeighted, &vEN)
	})
	check("StripInto", func() {
		StripInto(&vStrip, &vPT)
	})
	check("ToTSQueryInto", func() {
		errSink = ToTSQueryInto(&qExpr, ConfigPortuguese, "indemniz:* & (contrato | responsabilidade:A) & !penal")
	})
	check("ParseTSQueryInto", func() {
		errSink = ParseTSQueryInto(&qRaw, "'indemniz':* & ('contrat' | 'respons':A) & !'penal'")
	})
	check("PlainToTSQueryInto", func() {
		PlainToTSQueryInto(&qPlain, ConfigPortuguese, "resolução de contratos de arrendamento")
	})
	check("PhraseToTSQueryInto", func() {
		PhraseToTSQueryInto(&qPhrase, ConfigPortuguese, "resolução de contratos de arrendamento")
	})
	check("WebsearchToTSQueryInto", func() {
		WebsearchToTSQueryInto(&qWeb, ConfigPortuguese, `"arrendamento urbano" responsabilidade indemnização -penal`)
	})
	check("FormatTSQueryAppend", func() {
		fmtBuf = FormatTSQueryAppend(fmtBuf[:0], &qWeb)
	})
	check("Match(boolean)", func() {
		boolSink = Match(&vPT, &qBool)
	})
	check("Match(phrase)", func() {
		boolSink = Match(&vPT, &qProx)
	})
	check("Match(websearch)", func() {
		boolSink = Match(&vPT, &qWeb)
	})
	check("Match(prefix+weight)", func() {
		boolSink = Match(&vWeighted, &qExpr)
	})
	check("Rank", func() {
		f32Sink = Rank(&vPT, &qBool, DefaultWeights, RankNormLogLen|RankNormRankPlus1)
	})
	check("RankCD(boolean)", func() {
		f32Sink = RankCD(&vPT, &qBool, DefaultWeights, RankNormHarmonic|RankNormRankPlus1)
	})
	check("RankCD(phrase)", func() {
		f32Sink = RankCD(&vPT, &qProx, DefaultWeights, RankNormHarmonic|RankNormRankPlus1)
	})
	check("CompileToTINQLInto", func() {
		tinBuf, boolSink = CompileToTINQLInto(tinBuf[:0], &qWeb)
	})

	if errSink != nil {
		t.Fatalf("unexpected err: %v", errSink)
	}
	_, _ = boolSink, f32Sink
}

// --- Microbenchmarks ---------------------------------------------------------

var (
	benchBoolSink bool
	benchF32Sink  float32
	benchIntSink  int
	benchBufSink  []byte
)

func BenchmarkToTSVectorIntoPortuguese(b *testing.B) {
	text := "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações, nos termos do artigo 483.º do Código Civil."
	var v TSVector
	ToTSVectorInto(&v, ConfigPortuguese, text)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ToTSVectorInto(&v, ConfigPortuguese, text)
	}
	benchIntSink = v.Len()
}

func BenchmarkToTSVectorIntoEnglish(b *testing.B) {
	text := "The quick brown fox jumps over the lazy brown dogs running quickly across the green fields in relational database search engines."
	var v TSVector
	ToTSVectorInto(&v, ConfigEnglish, text)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ToTSVectorInto(&v, ConfigEnglish, text)
	}
	benchIntSink = v.Len()
}

func BenchmarkSetWeightAndConcatInto(b *testing.B) {
	var a, c, out TSVector
	ToTSVectorInto(&a, ConfigPortuguese, "Responsabilidade civil e indemnizações")
	ToTSVectorInto(&c, ConfigPortuguese, "Resolução de contratos de arrendamento urbano artigo 483 Código Civil")
	SetWeightInto(&a, &a, WeightA)
	ConcatInto(&out, &a, &c)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		SetWeightInto(&a, &a, WeightA)
		ConcatInto(&out, &a, &c)
	}
	benchIntSink = out.Len()
}

func BenchmarkFormatTSVectorAppend(b *testing.B) {
	var v TSVector
	ToTSVectorInto(&v, ConfigPortuguese, "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano e indemnizações.")
	SetWeightInto(&v, &v, WeightA)
	buf := make([]byte, 0, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = FormatTSVectorAppend(buf[:0], &v)
	}
	benchBufSink = buf
}

func BenchmarkWebsearchToTSQueryInto(b *testing.B) {
	const expr = `"arrendamento urbano" responsabilidade indemnização -penal`
	var q TSQuery
	WebsearchToTSQueryInto(&q, ConfigPortuguese, expr)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		WebsearchToTSQueryInto(&q, ConfigPortuguese, expr)
	}
	benchIntSink = len(q.Nodes)
}

func BenchmarkParseTSQueryInto(b *testing.B) {
	const expr = `'indemniz':* & ('contrat' <-> 'arrend' | 'respons':A) & !'penal'`
	var q TSQuery
	_ = ParseTSQueryInto(&q, expr)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ParseTSQueryInto(&q, expr)
	}
	benchIntSink = len(q.Nodes)
}

func BenchmarkMatchBoolean(b *testing.B) {
	var v TSVector
	var q TSQuery
	ToTSVectorInto(&v, ConfigPortuguese, "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações.")
	PlainToTSQueryInto(&q, ConfigPortuguese, "resolução contratos indemnização")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchBoolSink = Match(&v, &q)
	}
}

func BenchmarkMatchPhrase(b *testing.B) {
	var v TSVector
	var q TSQuery
	ToTSVectorInto(&v, ConfigPortuguese, "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações.")
	WebsearchToTSQueryInto(&q, ConfigPortuguese, `"arrendamento urbano" responsabilidade -penal`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchBoolSink = Match(&v, &q)
	}
}

func BenchmarkRank(b *testing.B) {
	var v TSVector
	var q TSQuery
	ToTSVectorInto(&v, ConfigPortuguese, "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações.")
	PlainToTSQueryInto(&q, ConfigPortuguese, "resolução contratos indemnização")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchF32Sink = Rank(&v, &q, DefaultWeights, RankNormLogLen|RankNormRankPlus1)
	}
}

func BenchmarkRankCD(b *testing.B) {
	var v TSVector
	var q TSQuery
	ToTSVectorInto(&v, ConfigPortuguese, "Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano, indemnizações por responsabilidade civil e prescrições das obrigações.")
	PlainToTSQueryInto(&q, ConfigPortuguese, "resolução contratos indemnização")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchF32Sink = RankCD(&v, &q, DefaultWeights, RankNormHarmonic|RankNormRankPlus1)
	}
}

func BenchmarkCompileToTINQLInto(b *testing.B) {
	var q TSQuery
	WebsearchToTSQueryInto(&q, ConfigPortuguese, `"arrendamento urbano" responsabilidade indemnização -penal`)
	buf := make([]byte, 0, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf, benchBoolSink = CompileToTINQLInto(buf[:0], &q)
	}
	benchBufSink = buf
}

// --- End-to-End Speedup Benchmark: TIN Index Bridge vs Linear TSVector Scan ---

func BenchmarkLexSimplexCorpus2000(b *testing.B) {
	const numDocs = 2000
	docs := lexSimplexCorpus(numDocs)

	idx := tin.NewIndexWithAnalyzer(tin.AnalyzerPortuguese)
	vecs := make([]TSVector, numDocs)
	for i, doc := range docs {
		idx.Add(tin.DocID(i+1), doc)
		ToTSVectorInto(&vecs[i], ConfigPortuguese, doc)
	}
	idx.Seal()

	var q TSQuery
	WebsearchToTSQueryInto(&q, ConfigPortuguese, `"arrendamento urbano" indemnização -penal`)

	var tinBuf [256]byte
	tinqlBytes, exact := CompileToTINQLInto(tinBuf[:0], &q)
	if !exact {
		b.Fatalf("expected exact compilation, got %q", string(tinqlBytes))
	}
	tinQuery, err := idx.ParseTINQL(string(tinqlBytes))
	if err != nil {
		b.Fatalf("ParseTINQL: %v", err)
	}

	b.Run("LinearTSVectorScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			hits := 0
			for j := range vecs {
				if Match(&vecs[j], &q) {
					hits++
				}
			}
			benchIntSink = hits
		}
	})

	b.Run("TINBridgeMatch", func(b *testing.B) {
		out := make([]tin.DocID, 0, 256)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out = idx.Match(tinQuery, out[:0])
			benchIntSink = len(out)
		}
	})

	b.Run("TINBridgeTop10BM25", func(b *testing.B) {
		out := make([]tin.Scored, 0, 16)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out = idx.Score(tinQuery, 10, out[:0])
			benchIntSink = len(out)
		}
	})
}
