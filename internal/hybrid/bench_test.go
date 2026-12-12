package hybrid

import (
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

func BenchmarkFusion_3x100(b *testing.B) {
	list1 := make([]Hit, 100)
	list2 := make([]Hit, 100)
	list3 := make([]Hit, 100)
	for i := 0; i < 100; i++ {
		list1[i] = Hit{DocID: uint64(i + 1), Score: float32(100 - i)}
		list2[i] = Hit{DocID: uint64((i*7)%150 + 1), Score: float32(100-i) * 0.5}
		list3[i] = Hit{DocID: uint64((i*13)%150 + 1), Score: float32(100-i) * 0.25}
	}
	lists := [][]Hit{list1, list2, list3}
	weights := []float32{0.5, 0.3, 0.2}

	b.Run("FuseRRFInto", func(b *testing.B) {
		b.ReportAllocs()
		sc := NewFuseScratch()
		_ = FuseRRFInto(lists, 60, 50, sc)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = FuseRRFInto(lists, 60, 50, sc)
		}
	})
	b.Run("FuseWeightedInto_MinMax", func(b *testing.B) {
		b.ReportAllocs()
		sc := NewFuseScratch()
		_ = FuseWeightedInto(lists, weights, NormMinMax, 50, sc)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = FuseWeightedInto(lists, weights, NormMinMax, 50, sc)
		}
	})
}

// BenchmarkBGEM3_EndToEndHybrid benchmarks the complete 3-signal BGE-M3
// retrieval pipeline (1024-dim SQ8 Dense HNSW + 250,002-dim Sparse WAND +
// ColBERT MaxSim Rerank) and 4-signal (+ Portuguese BM25 TIN) at 0 B/op, 0 allocs/op.
func BenchmarkBGEM3_EndToEndHybrid(b *testing.B) {
	const (
		numDocs    = 2000
		denseDim   = 1024
		colbertDim = 128
		nDocTok    = 64
		nQueryTok  = 32
	)
	rng := rand.New(rand.NewSource(7777))

	denseIdx, err := hnsw.New(hnsw.Config{
		Dim:             denseDim,
		Metric:          hnsw.MetricCosine,
		Quantization:    hnsw.QuantSQ8,
		KeepFloat32:     false,
		M:               16,
		EfConstruction:  64,
		EfSearch:        48,
		InitialCapacity: numDocs,
	})
	if err != nil {
		b.Fatal(err)
	}
	sparseIdx, err := sparsevec.NewIndex(sparsevec.Config{
		Dim:             sparsevec.DefaultBGEM3Dim,
		Quantization:    sparsevec.QuantU16,
		InitialCapacity: numDocs,
	})
	if err != nil {
		b.Fatal(err)
	}
	textIdx := tin.NewIndexWithAnalyzer(tin.AnalyzerPortuguese)

	colSQ8, err := colbert.New(colbert.Config{
		Dim:           colbertDim,
		Quantization:  colbert.QuantSQ8,
		InitialDocs:   numDocs,
		InitialTokens: numDocs * nDocTok,
	})
	if err != nil {
		b.Fatal(err)
	}
	col2Bit, err := colbert.New(colbert.Config{
		Dim:           colbertDim,
		Quantization:  colbert.Quant2Bit,
		InitialDocs:   numDocs,
		InitialTokens: numDocs * nDocTok,
	})
	if err != nil {
		b.Fatal(err)
	}

	legalSnippets := []string{
		"Resolução de contratos de arrendamento urbano e indemnizações por incumprimento",
		"Prescrições das obrigações civis e responsabilidade extracontratual nos tribunais",
		"Execução de hipotecas sobre bens imóveis e direitos dos credores",
		"Anulação de deliberações sociais e nulidades processuais no código civil",
	}

	for i := 0; i < numDocs; i++ {
		id := uint64(i + 1)
		if err := denseIdx.Insert(id, makeUnitVec(rng, denseDim)); err != nil {
			b.Fatal(err)
		}
		if err := sparseIdx.Insert(id, makeSparseVec(rng, sparsevec.DefaultBGEM3Dim, 48)); err != nil {
			b.Fatal(err)
		}
		textIdx.Add(tin.DocID(id), legalSnippets[i%len(legalSnippets)])
		toks := makeUnitTokens(rng, nDocTok, colbertDim)
		if err := colSQ8.Insert(id, toks); err != nil {
			b.Fatal(err)
		}
		if err := col2Bit.Insert(id, toks); err != nil {
			b.Fatal(err)
		}
	}
	sparseIdx.Seal()
	textIdx.Seal()

	bm25Q, err := textIdx.ParseTINQL("contrato arrendamento indemnização")
	if err != nil {
		b.Fatal(err)
	}

	qDense := makeUnitVec(rng, denseDim)
	qSparse := makeSparseVec(rng, sparsevec.DefaultBGEM3Dim, 28)
	qColBERT := makeUnitTokens(rng, nQueryTok, colbertDim)

	b.Run("3Signal_Dense1024SQ8_Sparse250k_ColBERT128SQ8_Rerank50", func(b *testing.B) {
		eng := &Engine{Dense: denseIdx, Sparse: sparseIdx, ColBERT: colSQ8}
		q := &Query{
			Dense:         qDense,
			DenseEf:       48,
			Sparse:        qSparse,
			ColBERTTokens: qColBERT,
			DenseK:        50,
			SparseK:       50,
			RerankK:       50,
			TopK:          10,
		}
		sc := NewSearchScratch()
		_, _ = eng.SearchInto(q, sc)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = eng.SearchInto(q, sc)
		}
	})

	b.Run("3Signal_Dense1024SQ8_Sparse250k_ColBERT128_2Bit_Rerank50", func(b *testing.B) {
		eng := &Engine{Dense: denseIdx, Sparse: sparseIdx, ColBERT: col2Bit}
		q := &Query{
			Dense:         qDense,
			DenseEf:       48,
			Sparse:        qSparse,
			ColBERTTokens: qColBERT,
			DenseK:        50,
			SparseK:       50,
			RerankK:       50,
			TopK:          10,
		}
		sc := NewSearchScratch()
		_, _ = eng.SearchInto(q, sc)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = eng.SearchInto(q, sc)
		}
	})

	b.Run("4Signal_Dense_Sparse_PortugueseBM25_ColBERTSQ8_Rerank50", func(b *testing.B) {
		eng := &Engine{Dense: denseIdx, Sparse: sparseIdx, Text: textIdx, ColBERT: colSQ8}
		q := &Query{
			Dense:         qDense,
			DenseEf:       48,
			Sparse:        qSparse,
			BM25Query:     &bm25Q,
			ColBERTTokens: qColBERT,
			DenseK:        50,
			SparseK:       50,
			BM25K:         50,
			RerankK:       50,
			TopK:          10,
		}
		sc := NewSearchScratch()
		_, _ = eng.SearchInto(q, sc)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = eng.SearchInto(q, sc)
		}
	})
}
