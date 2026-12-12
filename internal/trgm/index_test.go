package trgm

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// syntheticPortugueseLegalCorpus generates realistic Portuguese legal diploma and court
// decision titles (LexSimplex domain) deterministically from seed.
func syntheticPortugueseLegalCorpus(n int, seed int64) []string {
	rng := rand.New(rand.NewSource(seed))

	docTypes := []string{
		"Decreto-Lei",
		"Lei",
		"Acórdão",
		"Portaria",
		"Despacho",
		"Resolução do Conselho de Ministros",
		"Decreto Regulamentar",
		"Aviso",
		"Regulamento",
		"Deliberação",
	}
	courtsOrBodies := []string{
		"Supremo Tribunal de Justiça",
		"Tribunal Constitucional",
		"Supremo Tribunal Administrativo",
		"Tribunal da Relação de Lisboa",
		"Tribunal da Relação do Porto",
		"Tribunal da Relação de Coimbra",
		"Assembleia da República",
		"Presidência do Conselho de Ministros",
		"Ministério das Finanças",
		"Ministério da Justiça",
		"Tribunal de Contas",
		"Comissão Nacional de Proteção de Dados",
	}
	subjects := []string{
		"Regime Jurídico da Contratação Pública e Procedimentos Concursais",
		"Alteração ao Código Civil em Matéria de Arrendamento Urbano",
		"Inconstitucionalidade Orgânica e Fiscalização Abstrata Sucessiva",
		"Código de Processo Penal e Medidas de Coação",
		"Proteção de Dados Pessoais e Transparência Administrativa",
		"Responsabilidade Civil Extracontratual do Estado e Entidades Públicas",
		"Regime Geral das Contraordenações e Coimas Tributárias",
		"Direito do Trabalho, Despedimento Coletivo e Indemnização",
		"Fiscalização Preventiva da Constitucionalidade do Orçamento do Estado",
		"Código dos Contratos Públicos — Revisão Extraordinária de Preços",
		"Direito Administrativo, Licenciamento Urbanístico e Ordenamento do Território",
		"Execução Fiscal, Penhora de Bens e Reclamação de Créditos",
		"Insolvência, Recuperação de Empresas e Plano Especial de Revitalização",
		"Propriedade Intelectual, Direitos de Autor e Concorrência Desleal",
		"Regime Jurídico das Autarquias Locais e Transferência de Competências",
		"Ambiente, Transição Energética e Licenciamento de Instalações Solares",
		"Saúde Pública, Serviço Nacional de Saúde e Carreiras Médicas",
		"Segurança Social, Pensões de Velhice e Prestações Familiares",
	}
	modifiers := []string{
		"1.ª alteração",
		"2.ª alteração",
		"3.ª revisão",
		"versão consolidada",
		"retificação de erro material",
		"recurso de revista excecional",
		"providência cautelar urgente",
		"reclamação para a conferência",
		"uniformização de jurisprudência",
		"transposição da Diretiva (UE)",
	}

	out := make([]string, n)
	for i := 0; i < n; i++ {
		dt := docTypes[rng.Intn(len(docTypes))]
		body := courtsOrBodies[rng.Intn(len(courtsOrBodies))]
		subj := subjects[rng.Intn(len(subjects))]
		mod := modifiers[rng.Intn(len(modifiers))]
		num := 1 + rng.Intn(450)
		year := 1995 + rng.Intn(32)
		switch i % 4 {
		case 0:
			out[i] = fmt.Sprintf("%s n.º %d/%d — %s (%s)", dt, num, year, subj, mod)
		case 1:
			out[i] = fmt.Sprintf("%s do %s, Processo n.º %d/%d: %s", dt, body, num*7, year, subj)
		case 2:
			out[i] = fmt.Sprintf("%s n.º %d/%d de %s — %s", dt, num, year, body, subj)
		default:
			out[i] = fmt.Sprintf("%s (%s) — %s, %s [%d/%d]", dt, mod, subj, body, num, year)
		}
	}
	return out
}

// bruteOracle maintains ground-truth live documents for differential testing.
type bruteOracle struct {
	cfg       Config
	docs      map[uint64]string
	docTrgms  map[uint64][]uint32
	docLowers map[uint64][]uint32
}

func newBruteOracle(cfg Config) *bruteOracle {
	return &bruteOracle{
		cfg:       cfg,
		docs:      make(map[uint64]string),
		docTrgms:  make(map[uint64][]uint32),
		docLowers: make(map[uint64][]uint32),
	}
}

func (b *bruteOracle) insert(docID uint64, text string) {
	b.docs[docID] = text
	b.docTrgms[docID] = ExtractWithOptionsInto(nil, text, b.cfg.extractOptions())
	if b.cfg.CaseSensitive {
		b.docLowers[docID] = ExtractWithOptionsInto(nil, text, ExtractOptions{CaseSensitive: false, Unaccent: b.cfg.Unaccent})
	}
}

func (b *bruteOracle) delete(docID uint64) {
	delete(b.docs, docID)
	delete(b.docTrgms, docID)
	delete(b.docLowers, docID)
}

func (b *bruteOracle) searchSubstringTrigrams(pattern string, caseInsensitive bool, filter func(uint64) bool) []uint64 {
	opts := b.cfg.extractOptions()
	var patTrgms []uint32
	if b.cfg.CaseSensitive && caseInsensitive {
		lowerOpts := ExtractOptions{CaseSensitive: false, Unaccent: b.cfg.Unaccent}
		patTrgms = ExtractPatternTrigramsWithOptionsInto(nil, pattern, lowerOpts)
		nonLatin := false
		for _, t := range patTrgms {
			if t >= 0x01000000 {
				nonLatin = true
				break
			}
		}
		var out []uint64
		for id := range b.docs {
			if filter != nil && !filter(id) {
				continue
			}
			if len(patTrgms) == 0 || nonLatin {
				out = append(out, id)
				continue
			}
			if IntersectSortedUint32Count(b.docLowers[id], patTrgms) == len(patTrgms) {
				out = append(out, id)
			}
		}
		sortUint64s(out)
		return out
	}

	patTrgms = ExtractPatternTrigramsWithOptionsInto(nil, pattern, opts)
	var out []uint64
	for id := range b.docs {
		if filter != nil && !filter(id) {
			continue
		}
		if len(patTrgms) == 0 {
			out = append(out, id)
			continue
		}
		if IntersectSortedUint32Count(b.docTrgms[id], patTrgms) == len(patTrgms) {
			out = append(out, id)
		}
	}
	sortUint64s(out)
	return out
}

func (b *bruteOracle) searchSimilar(query string, threshold float32, filter func(uint64) bool) []Hit {
	if threshold > 1 {
		return nil
	}
	opts := b.cfg.extractOptions()
	qTrgms := ExtractWithOptionsInto(nil, query, opts)
	var out []Hit
	for id := range b.docs {
		if filter != nil && !filter(id) {
			continue
		}
		sim := Similarity(qTrgms, b.docTrgms[id])
		if sim >= threshold {
			out = append(out, Hit{DocID: id, Similarity: sim, Distance: 1 - sim})
		}
	}
	sortHits(out)
	return out
}

func (b *bruteOracle) searchTopK(query string, k int, filter func(uint64) bool) []Hit {
	if k <= 0 {
		return nil
	}
	opts := b.cfg.extractOptions()
	qTrgms := ExtractWithOptionsInto(nil, query, opts)
	var out []Hit
	for id := range b.docs {
		if filter != nil && !filter(id) {
			continue
		}
		sim := Similarity(qTrgms, b.docTrgms[id])
		out = append(out, Hit{DocID: id, Similarity: sim, Distance: 1 - sim})
	}
	sortHits(out)
	if len(out) > k {
		out = out[:k]
	}
	return out
}

func verifyIndexParityWithOracle(t *testing.T, phase string, idx *TrigramIndex, oracle *bruteOracle, scratch *SearchScratch) {
	t.Helper()

	if idx.Len() != len(oracle.docs) {
		t.Fatalf("[%s] idx.Len() = %d, want %d", phase, idx.Len(), len(oracle.docs))
	}

	filters := []struct {
		name string
		fn   func(uint64) bool
	}{
		{"nil", nil},
		{"mod3", func(id uint64) bool { return id%3 == 0 }},
		{"sparse", func(id uint64) bool { return id%17 == 5 }},
		{"none", func(uint64) bool { return false }},
	}

	patterns := []string{
		"%",
		"%ab%",
		"%tribunal%",
		"%Tribunal%",
		"%inconstitucionalidade%",
		"%acórdão%",
		"%acordao%",
		"decreto-lei%",
		"%contratação pública%",
		"% de %",
		"%processo_penal%",
		"%nãoexiste12345%",
		"%42/202%",
		"%a%",
		"lei%",
	}

	queries := []string{
		"",
		"a",
		"tribunal constitucional",
		"Acórdão do Supremo Tribunal de Justiça",
		"Decreto-Lei Contratação Pública",
		"inconstitucionalidade orgânica fiscalização",
		"Código Civil Arrendamento Urbano",
		"zzzzzzzz_sem_correspondencia",
		"Direito do Trabalho Despedimento",
	}

	thresholds := []float32{0.0, 0.05, 0.15, 0.30, 0.50, 0.75, 1.0, 1.05}
	ks := []int{0, 1, 3, 5, 10, 25, 100}

	for _, flt := range filters {
		for _, pat := range patterns {
			for _, ci := range []bool{true, false} {
				got := idx.SearchSubstringInto(pat, ci, flt.fn, scratch)
				want := oracle.searchSubstringTrigrams(pat, ci, flt.fn)
				if !slices.Equal(got, want) {
					t.Fatalf("[%s] SearchSubstringInto(%q, ci=%v, filter=%s) mismatch:\ngot  (%d): %v\nwant (%d): %v",
						phase, pat, ci, flt.name, len(got), got[:min(10, len(got))], len(want), want[:min(10, len(want))])
				}
				// Also verify 100% recall / 0 false negatives against actual SQL LIKE/ILIKE!
				gotSet := make(map[uint64]struct{}, len(got))
				for _, id := range got {
					gotSet[id] = struct{}{}
				}
				for id, txt := range oracle.docs {
					if flt.fn != nil && !flt.fn(id) {
						continue
					}
					if MatchLikePattern(txt, pat, ci, oracle.cfg.Unaccent) {
						if _, ok := gotSet[id]; !ok {
							t.Fatalf("[%s] FALSE NEGATIVE in SearchSubstringInto(%q, ci=%v): missed matching docID=%d text=%q",
								phase, pat, ci, id, txt)
						}
					}
				}
			}
		}

		for _, q := range queries {
			for _, th := range thresholds {
				got := idx.SearchSimilarInto(q, th, flt.fn, scratch)
				want := oracle.searchSimilar(q, th, flt.fn)
				if !slices.Equal(got, want) {
					t.Fatalf("[%s] SearchSimilarInto(%q, th=%v, filter=%s) mismatch:\ngot  (%d): %v\nwant (%d): %v",
						phase, q, th, flt.name, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
				}
			}
			for _, k := range ks {
				got := idx.SearchTopKInto(q, k, flt.fn, scratch)
				want := oracle.searchTopK(q, k, flt.fn)
				if !slices.Equal(got, want) {
					t.Fatalf("[%s] SearchTopKInto(%q, k=%d, filter=%s) mismatch:\ngot  (%d): %v\nwant (%d): %v",
						phase, q, k, flt.name, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
				}
			}
		}
	}
}

func TestIndexDifferentialOracleLifecycle(t *testing.T) {
	// Include enough docs (> 400) so common trigrams span multiple BP128 blocks + tail.
	corpus := syntheticPortugueseLegalCorpus(450, 2026)
	// Add tricky edge-case documents.
	corpus = append(corpus,
		"",
		"---",
		"a",
		"ab",
		"TRIBUNAIS CONSTITUCIONAIS",
		"foo_bar%baz\\qux",
		"Закон и право 2026 — 法律条文",
	)

	configs := []struct {
		name string
		cfg  Config
	}{
		{"DefaultPG", Config{}},
		{"Unaccent", Config{Unaccent: true}},
		{"CaseSensitive", Config{CaseSensitive: true}},
	}

	dir := t.TempDir()
	for _, tc := range configs {
		t.Run(tc.name, func(t *testing.T) {
			idx := New(tc.cfg)
			oracle := newBruteOracle(tc.cfg)
			scratch := NewSearchScratch()
			rng := rand.New(rand.NewSource(98765))

			// Phase 1: Insert with mixed/non-monotonic uint64 DocIDs.
			ids := make([]uint64, len(corpus))
			for i := range corpus {
				if i%5 == 0 {
					ids[i] = uint64(1_000_000 + (len(corpus)-i)*13)
				} else {
					ids[i] = uint64(i + 1)
				}
				idx.Insert(ids[i], corpus[i])
				oracle.insert(ids[i], corpus[i])
			}
			verifyIndexParityWithOracle(t, "after_insert", idx, oracle, scratch)

			// Phase 2: Interleaved updates & deletes (including deleting missing DocID).
			if idx.Delete(999999999) {
				t.Fatal("Delete of non-existent docID returned true")
			}
			for i := 0; i < len(ids); i += 4 {
				if !idx.Delete(ids[i]) {
					t.Fatalf("Delete(%d) returned false", ids[i])
				}
				oracle.delete(ids[i])
			}
			for i := 1; i < len(ids); i += 7 {
				newText := corpus[rng.Intn(len(corpus))]
				idx.Update(ids[i], newText)
				oracle.insert(ids[i], newText)
			}
			// Re-insert some previously deleted docIDs.
			for i := 0; i < len(ids); i += 12 {
				newText := "Decreto-Lei n.º 999/2026 — Reintegração de Diploma Revogado"
				idx.Insert(ids[i], newText)
				oracle.insert(ids[i], newText)
			}
			verifyIndexParityWithOracle(t, "after_mutations", idx, oracle, scratch)

			// Phase 3: Save & Open BEFORE Compact (preserves tombstones + unsorted docIDs).
			pathUncompacted := filepath.Join(dir, tc.name+"_uncompacted.vtrgm")
			if err := idx.Save(pathUncompacted); err != nil {
				t.Fatalf("Save uncompacted: %v", err)
			}
			if err := Verify(pathUncompacted); err != nil {
				t.Fatalf("Verify uncompacted: %v", err)
			}
			reopened1, err := Open(pathUncompacted)
			if err != nil {
				t.Fatalf("Open uncompacted: %v", err)
			}
			verifyIndexParityWithOracle(t, "after_open_uncompacted", reopened1, oracle, scratch)

			// Phase 4: Compact and verify.
			idx.Compact()
			if st := idx.Stats(); st.DeletedSlots != 0 {
				t.Fatalf("after Compact DeletedSlots = %d, want 0", st.DeletedSlots)
			}
			verifyIndexParityWithOracle(t, "after_compact", idx, oracle, scratch)

			// Phase 5: Save & Open AFTER Compact.
			pathCompacted := filepath.Join(dir, tc.name+"_compacted.vtrgm")
			if err := idx.Save(pathCompacted); err != nil {
				t.Fatalf("Save compacted: %v", err)
			}
			if err := Verify(pathCompacted); err != nil {
				t.Fatalf("Verify compacted: %v", err)
			}
			reopened2, err := Open(pathCompacted)
			if err != nil {
				t.Fatalf("Open compacted: %v", err)
			}
			verifyIndexParityWithOracle(t, "after_open_compacted", reopened2, oracle, scratch)

			// Phase 6: Mutate the reopened arena-backed index (promotes compressed tails & packed blocks!).
			for k := 0; k < 140; k++ {
				id := uint64(5_000_000 + k)
				txt := corpus[k%len(corpus)]
				reopened2.Insert(id, txt)
				oracle.insert(id, txt)
			}
			reopened2.Delete(ids[2])
			oracle.delete(ids[2])
			verifyIndexParityWithOracle(t, "after_post_open_mutations", reopened2, oracle, scratch)
		})
	}
}

func TestIndexConcurrentReadWriteRace(t *testing.T) {
	corpus := syntheticPortugueseLegalCorpus(300, 111)
	idx := New(Config{})
	for i, txt := range corpus {
		idx.Insert(uint64(i+1), txt)
	}

	var wg sync.WaitGroup
	// 4 concurrent readers with independent SearchScratch instances.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			scratch := NewSearchScratch()
			for iter := 0; iter < 50; iter++ {
				_ = idx.SearchSubstringInto("%tribunal%", true, nil, scratch)
				_ = idx.SearchSimilarInto("Acórdão Supremo Tribunal", 0.25, nil, scratch)
				_ = idx.SearchTopKInto("Decreto-Lei Contratação", 10, nil, scratch)
			}
		}(r)
	}
	// 1 concurrent writer doing updates, deletes, and a Compact.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			id := uint64(301 + i)
			idx.Insert(id, corpus[i%len(corpus)])
			if i%5 == 0 {
				idx.Delete(uint64(1 + i))
			}
			if i == 30 {
				idx.Compact()
			}
		}
	}()
	wg.Wait()
}
