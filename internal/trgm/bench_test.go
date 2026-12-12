package trgm

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if lexFixture25K.dir != "" {
		_ = os.RemoveAll(lexFixture25K.dir)
	}
	os.Exit(code)
}

// --- Microbenchmarks: SIMD Kernels, BP128, Extraction, Similarity ------------

func BenchmarkSIMDIntersect(b *testing.B) {
	rng := rand.New(rand.NewSource(4242))
	balA := makeSortedUniqueUint32(rng, 256, 2000)
	balB := makeSortedUniqueUint32(rng, 256, 2000)
	skewSmall := makeSortedUniqueUint32(rng, 16, 25000)
	skewLarge := makeSortedUniqueUint32(rng, 4096, 25000)
	out := make([]uint32, 0, 256)

	b.Run("Count_Balanced_256x256_SIMD", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += IntersectSortedUint32Count(balA, balB)
		}
		_ = sink
	})
	b.Run("Count_Balanced_256x256_Scalar", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += intersectSortedUint32CountMergeScalar(balA, balB)
		}
		_ = sink
	})
	b.Run("Into_Balanced_256x256_SIMD", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = IntersectSortedUint32Into(out, balA, balB)
		}
	})
	b.Run("Into_Balanced_256x256_Scalar", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = intersectSortedUint32AppendMergeScalar(out[:0], balA, balB)
		}
	})
	b.Run("Count_Skewed_16x4096_SIMD", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += IntersectSortedUint32Count(skewSmall, skewLarge)
		}
		_ = sink
	})
	b.Run("Count_Skewed_16x4096_ScalarMerge", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += intersectSortedUint32CountMergeScalar(skewSmall, skewLarge)
		}
		_ = sink
	})
	b.Run("Into_Skewed_16x4096_SIMD", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = IntersectSortedUint32Into(out, skewSmall, skewLarge)
		}
	})
}

func BenchmarkBP128Decode(b *testing.B) {
	rng := rand.New(rand.NewSource(888))
	for _, bwTarget := range []int{0, 5, 8, 12} {
		var slots [BP128BlockSize]uint32
		prev := uint32(1000)
		slots[0] = prev
		for i := 1; i < BP128BlockSize; i++ {
			var d uint32
			if bwTarget > 0 {
				if i == 10 {
					d = uint32(1) << (bwTarget - 1)
				} else {
					d = uint32(rng.Intn(1 << bwTarget))
				}
			}
			prev += d + 1
			slots[i] = prev
		}
		var encBuf [512]byte
		bw, encoded := EncodeBP128Block(encBuf[:0], &slots)
		var out [BP128BlockSize]uint32

		b.Run(fmt.Sprintf("bw%d_SIMD", bw), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = DecodeBP128Block(&out, encoded, slots[0], bw)
			}
		})
		b.Run(fmt.Sprintf("bw%d_Scalar", bw), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				decodeBP128BlockScalar(&out, encoded, slots[0], bw)
			}
		})
	}
}

func BenchmarkExtractAndSimilarity(b *testing.B) {
	docA := "Acórdão do Supremo Tribunal de Justiça n.º 142/2025 — Inconstitucionalidade Orgânica e Fiscalização Abstrata"
	docB := "Acórdão do Tribunal Constitucional n.º 88/2025 — Fiscalização Abstrata da Constitucionalidade Orgânica"
	pat := "%supremo%tribunal_justiça%"

	dstA := make([]uint32, 0, 256)
	dstB := make([]uint32, 0, 256)
	dstA = ExtractInto(dstA, docA)
	dstB = ExtractInto(dstB, docB)
	var ws WordScratch

	b.Run("ExtractInto", func(b *testing.B) {
		b.ReportAllocs()
		buf := make([]uint32, 0, 256)
		for i := 0; i < b.N; i++ {
			buf = ExtractInto(buf, docA)
		}
	})
	b.Run("ExtractPatternTrigramsInto", func(b *testing.B) {
		b.ReportAllocs()
		buf := make([]uint32, 0, 128)
		for i := 0; i < b.N; i++ {
			buf = ExtractPatternTrigramsInto(buf, pat)
		}
	})
	b.Run("Similarity", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += Similarity(dstA, dstB)
		}
		_ = sink
	})
	b.Run("WordSimilarity", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += WordSimilarityWithOptions("tribunal constitucional", docB, ExtractOptions{}, &ws)
		}
		_ = sink
	})
	b.Run("StrictWordSimilarity", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += StrictWordSimilarityWithOptions("tribunal constitucional", docB, ExtractOptions{}, &ws)
		}
		_ = sink
	})
}

// --- LexSimplex-Scale 25,000 Portuguese Legal Titles Fixture & Benchmarks ----

const benchLexDocs = 25000

type benchFixtureLex25K struct {
	once      sync.Once
	titles    []string
	docTrgms  [][]uint32
	idx       *TrigramIndex
	dir       string
	vtrgmPath string
	vtrgmSize int64
	rawBytes  int64
	stats     Stats
	err       error
}

var lexFixture25K benchFixtureLex25K

// makeLexSimplex25KCorpus generates 25,000 realistic synthetic Portuguese legal diploma
// and judicial decision titles with Zipf-like selectivity (rare specialized doctrines
// alongside common institutional terms).
func makeLexSimplex25KCorpus(n int, seed int64) []string {
	rng := rand.New(rand.NewSource(seed))

	docTypes := []string{
		"Decreto-Lei", "Lei", "Acórdão", "Portaria", "Despacho",
		"Resolução do Conselho de Ministros", "Decreto Regulamentar",
		"Aviso", "Regulamento", "Deliberação", "Sentença", "Parecer",
	}
	bodies := []string{
		"Supremo Tribunal de Justiça", "Tribunal Constitucional",
		"Supremo Tribunal Administrativo", "Tribunal da Relação de Lisboa",
		"Tribunal da Relação do Porto", "Tribunal da Relação de Coimbra",
		"Tribunal da Relação de Évora", "Tribunal da Relação de Guimarães",
		"Assembleia da República", "Presidência do Conselho de Ministros",
		"Ministério das Finanças", "Ministério da Justiça",
		"Ministério da Economia", "Ministério da Saúde", "Ministério do Ambiente",
		"Tribunal de Contas", "Comissão Nacional de Proteção de Dados",
		"Banco de Portugal", "Autoridade da Concorrência", "Procuradoria-Geral da República",
	}
	commonSubjects := []string{
		"Regime Jurídico da Contratação Pública e Procedimentos Concursais",
		"Alteração ao Código Civil em Matéria de Arrendamento Urbano",
		"Código de Processo Penal e Medidas de Coação",
		"Proteção de Dados Pessoais e Transparência Administrativa",
		"Responsabilidade Civil Extracontratual do Estado",
		"Regime Geral das Contraordenações e Coimas Tributárias",
		"Direito do Trabalho, Despedimento Coletivo e Indemnização",
		"Código dos Contratos Públicos e Revisão de Preços",
		"Licenciamento Urbanístico e Ordenamento do Território",
		"Execução Fiscal, Penhora de Bens e Reclamação de Créditos",
		"Insolvência, Recuperação de Empresas e Revitalização",
		"Propriedade Intelectual e Direitos de Autor",
		"Autarquias Locais e Transferência de Competências",
		"Transição Energética e Licenciamento Ambiental",
		"Serviço Nacional de Saúde e Carreiras Médicas",
		"Segurança Social e Pensões de Velhice",
		"Imposto sobre o Rendimento das Pessoas Singulares",
		"Registo Predial e Cadastro Simplificado",
		"Arbitragem Voluntária e Mediação Civil",
		"Regulação dos Mercados Financeiros e Valores Mobiliários",
		"Código da Estrada e Segurança Rodoviária",
		"Estatuto da Ordem dos Advogados e Patrocínio Judiciário",
		"Regime da Função Pública e Avaliação de Desempenho",
		"Comércio Eletrónico e Defesa do Consumidor",
	}
	// Rare specialized legal doctrines (~0.2%–1% frequency each) for selective ILIKE / KNN benchmarks.
	rareDoctrines := []string{
		"inconstitucionalidade orgânica superveniente",
		"usucapião extraordinária de servidão predial",
		"hipoteca naval e arresto de embarcações",
		"cláusula compromissória arbitral internacional",
		"fideicomisso sucessório e substituição pupilar",
		"habeas corpus por prisão ilegal preventiva",
		"enfiteuse histórica e remição de foro",
		"desconsideração da personalidade jurídica societária",
		"responsabilidade pré-contratual por culpa in contrahendo",
		"concessão de exploração hidroelétrica transfronteiriça",
	}
	cities := []string{
		"Lisboa", "Porto", "Coimbra", "Braga", "Faro", "Aveiro", "Setúbal",
		"Leiria", "Viseu", "Funchal", "Ponta Delgada", "Santarém", "Beja", "Viana do Castelo",
	}

	out := make([]string, n)
	for i := 0; i < n; i++ {
		dt := docTypes[rng.Intn(len(docTypes))]
		body := bodies[rng.Intn(len(bodies))]
		subj := commonSubjects[rng.Intn(len(commonSubjects))]
		city := cities[rng.Intn(len(cities))]
		num := 1 + rng.Intn(999)
		year := 1990 + rng.Intn(37)
		if rng.Intn(50) == 0 {
			// 2% of docs contain a rare specialized doctrine (~50 docs per doctrine across 25,000!).
			rare := rareDoctrines[rng.Intn(len(rareDoctrines))]
			out[i] = fmt.Sprintf("%s n.º %d/%d (%s) — %s: %s", dt, num, year, body, subj, rare)
		} else {
			out[i] = fmt.Sprintf("%s n.º %d/%d de %s (%s) — %s", dt, num, year, body, city, subj)
		}
	}
	return out
}

func getLexFixture25K(b *testing.B) *benchFixtureLex25K {
	b.Helper()
	lexFixture25K.once.Do(func() {
		f := &lexFixture25K
		f.titles = makeLexSimplex25KCorpus(benchLexDocs, 20260401)
		f.docTrgms = make([][]uint32, benchLexDocs)
		f.idx = New(Config{})
		for i, title := range f.titles {
			f.rawBytes += int64(len(title))
			f.docTrgms[i] = Extract(title)
			f.idx.Insert(uint64(i+1), title)
		}
		f.idx.Compact()
		f.stats = f.idx.Stats()

		dir, err := os.MkdirTemp("", "vibedb-trgm-bench25k-*")
		if err != nil {
			f.err = err
			return
		}
		f.dir = dir
		f.vtrgmPath = filepath.Join(dir, "lexsimplex25k.vtrgm")
		if err := f.idx.Save(f.vtrgmPath); err != nil {
			f.err = err
			return
		}
		info, err := os.Stat(f.vtrgmPath)
		if err != nil {
			f.err = err
			return
		}
		f.vtrgmSize = info.Size()
	})
	if lexFixture25K.err != nil {
		b.Fatalf("fixture25K init: %v", lexFixture25K.err)
	}
	return &lexFixture25K
}

func reportQueryMetrics(b *testing.B, f *benchFixtureLex25K) {
	elapsedSec := b.Elapsed().Seconds()
	if elapsedSec > 0 && b.N > 0 {
		usPerOp := (elapsedSec * 1e6) / float64(b.N)
		qps := float64(b.N) / elapsedSec
		b.ReportMetric(usPerOp, "µs/op")
		b.ReportMetric(qps, "QPS")
	}
	if f != nil && f.vtrgmSize > 0 {
		b.ReportMetric(float64(f.vtrgmSize)/float64(benchLexDocs), "vtrgm_B/doc")
	}
}

func BenchmarkLexSimplex25K_Substring(b *testing.B) {
	f := getLexFixture25K(b)

	// Selective rare legal doctrine (~50 hits in 25,000 docs).
	rarePattern := "%inconstitucionalidade orgânica%"
	// Medium-selectivity legal phrase (~1,000 hits in 25,000 docs).
	mediumPattern := "%contratação pública%"
	// Multi-token wildcard ILIKE (~50 hits in 25,000 docs).
	wildcardPattern := "%acórdão%tribunal constitucional%fideicomisso%"

	b.Run("BruteForce_ILIKE_Rare", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cnt := 0
			for _, t := range f.titles {
				if MatchLikePattern(t, rarePattern, true, false) {
					cnt++
				}
			}
			sink += cnt
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})

	b.Run("Index_SearchSubstringInto_Rare", func(b *testing.B) {
		scratch := NewSearchScratch()
		_ = f.idx.SearchSubstringInto(rarePattern, true, nil, scratch)
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res := f.idx.SearchSubstringInto(rarePattern, true, nil, scratch)
			sink += len(res)
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})

	b.Run("Index_SearchSubstringInto_Rare_WithRecheck", func(b *testing.B) {
		scratch := NewSearchScratch()
		_ = f.idx.SearchSubstringInto(rarePattern, true, nil, scratch)
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cands := f.idx.SearchSubstringInto(rarePattern, true, nil, scratch)
			cnt := 0
			for _, id := range cands {
				if MatchLikePattern(f.titles[id-1], rarePattern, true, false) {
					cnt++
				}
			}
			sink += cnt
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})

	b.Run("Index_SearchSubstringInto_Medium", func(b *testing.B) {
		scratch := NewSearchScratch()
		_ = f.idx.SearchSubstringInto(mediumPattern, true, nil, scratch)
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res := f.idx.SearchSubstringInto(mediumPattern, true, nil, scratch)
			sink += len(res)
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})

	b.Run("Index_SearchSubstringInto_MultiWildcard", func(b *testing.B) {
		scratch := NewSearchScratch()
		_ = f.idx.SearchSubstringInto(wildcardPattern, true, nil, scratch)
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res := f.idx.SearchSubstringInto(wildcardPattern, true, nil, scratch)
			sink += len(res)
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})
}

func BenchmarkLexSimplex25K_Similar(b *testing.B) {
	f := getLexFixture25K(b)
	query := "Acórdão do Tribunal Constitucional — inconstitucionalidade orgânica superveniente"
	qTrgms := Extract(query)

	b.Run("BruteForce_Similar_th030", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cnt := 0
			for _, dt := range f.docTrgms {
				if Similarity(qTrgms, dt) >= 0.30 {
					cnt++
				}
			}
			sink += cnt
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})

	b.Run("Index_SearchSimilarInto_th030", func(b *testing.B) {
		scratch := NewSearchScratch()
		_ = f.idx.SearchSimilarInto(query, 0.30, nil, scratch)
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res := f.idx.SearchSimilarInto(query, 0.30, nil, scratch)
			sink += len(res)
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})

	b.Run("Index_SearchSimilarInto_th050", func(b *testing.B) {
		scratch := NewSearchScratch()
		_ = f.idx.SearchSimilarInto(query, 0.50, nil, scratch)
		b.ReportAllocs()
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res := f.idx.SearchSimilarInto(query, 0.50, nil, scratch)
			sink += len(res)
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})
}

func BenchmarkLexSimplex25K_TopK(b *testing.B) {
	f := getLexFixture25K(b)
	query := "Acórdão do Supremo Tribunal de Justiça — usucapião extraordinária de servidão predial"
	qTrgms := Extract(query)
	const k = 10

	b.Run("BruteForce_Top10", func(b *testing.B) {
		heap := make([]heapEntry, 0, k)
		b.ReportAllocs()
		var sink uint64
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			heap = heap[:0]
			for idx, dt := range f.docTrgms {
				sim := Similarity(qTrgms, dt)
				id := uint64(idx + 1)
				if len(heap) < k {
					heap = append(heap, heapEntry{docID: id, similarity: sim})
					heapSiftUp(heap, len(heap)-1)
				} else if sim > heap[0].similarity || (sim == heap[0].similarity && id < heap[0].docID) {
					heap[0] = heapEntry{docID: id, similarity: sim}
					heapSiftDown(heap, 0)
				}
			}
			sink += heap[0].docID
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})

	b.Run("Index_SearchTopKInto_K10", func(b *testing.B) {
		scratch := NewSearchScratch()
		_ = f.idx.SearchTopKInto(query, k, nil, scratch)
		b.ReportAllocs()
		var sink uint64
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res := f.idx.SearchTopKInto(query, k, nil, scratch)
			if len(res) > 0 {
				sink += res[0].DocID
			}
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
		_ = sink
	})
}

func BenchmarkLexSimplex25K_PersistOpen(b *testing.B) {
	f := getLexFixture25K(b)
	b.Logf("LexSimplex 25K footprint: rawText=%.2f MiB (%.1f B/doc), vtrgm=%.2f MiB (%.1f B/doc), uniqueTrgms=%d, totalPostings=%d (%.2f B/posting), bp128Blocks=%d",
		float64(f.rawBytes)/(1<<20), float64(f.rawBytes)/float64(benchLexDocs),
		float64(f.vtrgmSize)/(1<<20), float64(f.vtrgmSize)/float64(benchLexDocs),
		f.stats.UniqueTrigrams, f.stats.TotalPostings,
		float64(f.vtrgmSize)/float64(f.stats.TotalPostings),
		f.stats.BP128Blocks)

	b.Run("Open_VTRGM_25K", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			loaded, err := Open(f.vtrgmPath)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			if loaded.Len() != benchLexDocs {
				b.Fatalf("Len=%d", loaded.Len())
			}
		}
		b.StopTimer()
		reportQueryMetrics(b, f)
	})
}
