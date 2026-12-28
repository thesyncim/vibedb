package pgfts

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
)

func TestCompileToTINQLIntoShapesAndExactness(t *testing.T) {
	cases := []struct {
		name      string
		build     func(*TSQuery)
		wantTINQL string
		wantExact bool
	}{
		{
			name:      "empty",
			build:     func(q *TSQuery) { PlainToTSQueryInto(q, ConfigPortuguese, "de da do") },
			wantTINQL: "",
			wantExact: true,
		},
		{
			name: "plain_portuguese_non_idempotent_stems",
			build: func(q *TSQuery) {
				PlainToTSQueryInto(q, ConfigPortuguese, "responsabilidade recurso acórdão decisão")
			},
			wantTINQL: "responsabilidade AND recurso AND acordao AND decisao",
			wantExact: true,
		},
		{
			name: "websearch_phrase_and_not",
			build: func(q *TSQuery) {
				WebsearchToTSQueryInto(q, ConfigPortuguese, `"arrendamento urbano" indemnização -penal`)
			},
			wantTINQL: `("arrendamento urbano" AND indemnizacao) AND NOT penal`,
			wantExact: true,
		},
		{
			name:      "websearch_or_groups",
			build:     func(q *TSQuery) { WebsearchToTSQueryInto(q, ConfigPortuguese, `"direito civil" OR "código civil"`) },
			wantTINQL: `"direito civil" OR "codigo civil"`,
			wantExact: true,
		},
		{
			name:      "prefix_query",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "indemniz:* & (contrato | hipoteca)") },
			wantTINQL: "indemniz* AND (contrato OR hipoteca)",
			wantExact: true,
		},
		{
			name:      "pure_negation",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "!penal") },
			wantTINQL: "* AND NOT penal",
			wantExact: true,
		},
		{
			name:      "double_negation_and",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigSimple, "!penal & !fiscal") },
			wantTINQL: "* AND NOT penal AND NOT fiscal",
			wantExact: true,
		},
		{
			name: "phrase_with_gap_gt1_inexact_tight_superset",
			build: func(q *TSQuery) {
				WebsearchToTSQueryInto(q, ConfigPortuguese, `"resolução de contrato" indemnização`)
			},
			wantTINQL: "resolucao THEN/1 contrato AND indemnizacao",
			wantExact: false,
		},
		{
			name:      "weight_filter_inexact_superset",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "contrato:A & indemnização") },
			wantTINQL: "contrato AND indemnizacao",
			wantExact: false,
		},
		{
			name:      "negation_over_weight_filter_stays_sound_no_false_negatives",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "contrato & !arrendamento:A") },
			wantTINQL: "contrato",
			wantExact: false,
		},
		{
			name:      "standalone_negation_over_inexact_collapses_to_star",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "!(contrato <3> arrendamento)") },
			wantTINQL: "*",
			wantExact: false,
		},
		{
			name:      "weighted_adjacent_phrase",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigSimple, "red <-> fox:A <-> cub") },
			wantTINQL: `"red fox cub"`,
			wantExact: false,
		},
		{
			name:      "negated_weighted_adjacent_phrase",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigSimple, "!(red <-> fox:A <-> cub)") },
			wantTINQL: "*",
			wantExact: false,
		},
		{
			name:      "negated_phrase_with_document_and",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigSimple, "!((red & grey) <-> fox)") },
			wantTINQL: "*",
			wantExact: false,
		},
		{
			name:      "phrase_with_disjunction",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigSimple, "(red | grey) <-> fox") },
			wantTINQL: "(red OR grey) THEN/0 fox",
			wantExact: true,
		},
		{
			name:      "prefix_in_adjacent_phrase_exact",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "arrend:* <-> urbano") },
			wantTINQL: "arrend* THEN/0 urbano",
			wantExact: true,
		},
		{
			name:      "distance_zero_inexact_and_superset",
			build:     func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigSimple, "cat <0> dog") },
			wantTINQL: "cat AND dog",
			wantExact: false,
		},
	}

	var q TSQuery
	var buf [512]byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.build(&q)
			got, exact := CompileToTINQLInto(buf[:0], &q)
			if string(got) != tc.wantTINQL || exact != tc.wantExact {
				t.Fatalf("CompileToTINQLInto() = (%q, %v), want (%q, %v)", string(got), exact, tc.wantTINQL, tc.wantExact)
			}
		})
	}
}

// lexSimplexCorpus returns a realistic corpus of Portuguese legal excerpts
// modeled on LexSimplex (Supremo Tribunal de Justiça, Código Civil, Código de
// Processo Civil, arrendamento urbano, responsabilidade civil, contencioso).
func lexSimplexCorpus(n int) []string {
	templates := []string{
		"Acórdão do Supremo Tribunal de Justiça: resolução de contratos de arrendamento urbano por falta de pagamento de rendas e indemnizações devidas ao senhorio nos termos do artigo 1083.º do Código Civil.",
		"Responsabilidade civil extracontratual por factos ilícitos: obrigação de indemnizar os danos patrimoniais e morais causados ao lesado, artigo 483.º do Código Civil.",
		"Prescrição ordinária das obrigações civis e interrupção do prazo prescricional mediante citação judicial perante os tribunais superiores, Código Civil artigo 309.º.",
		"Execução de hipotecas sobre bens imóveis dados em garantia real de mútuo bancário com penhora registada na conservatória do registo predial.",
		"Recurso de revista excecional em processo civil sobre nulidade de sentença por omissão de pronúncia e violação do caso julgado, artigo 615.º do Código de Processo Civil.",
		"Acórdão em matéria de direito penal e processo penal: condenação por crime de burla qualificada e fixação de pena suspensa mediante pagamento de indemnização civil.",
		"Despedimento ilícito em contrato de trabalho por tempo indeterminado: reintegração do trabalhador ou indemnização de antiguidade segundo o Código do Trabalho.",
		"Contencioso administrativo e fiscal: impugnação judicial de liquidação adicional de imposto sobre o rendimento e anulação de ato administrativo inválido.",
		"Decisão judicial sobre responsabilidade contratual por incumprimento definitivo de contrato promessa de compra e venda de imóvel com restituição do sinal em dobro.",
		"Arrendamento comercial e denúncia unilateral pelo arrendatário com pré-aviso legal, benfeitorias úteis e restituição do imóvel livre de pessoas e bens.",
		"Ação declarativa de condenação fundada em enriquecimento sem causa, restituição de prestações indevidas e juros de mora comerciais desde a interpelação.",
		"Recurso de apelação sobre contrato de empreitada, defeitos da obra, eliminação dos vícios e redução proporcional do preço acordado entre dono da obra e empreiteiro.",
		"Direito das sucessões e partilha de herança indivisa: nulidade de testamento por incapacidade acidental e colação de doações feitas aos descendentes.",
		"Responsável solidário em acidente de viação: seguro obrigatório automóvel, liquidação de danos futuros e cálculo da incapacidade permanente parcial.",
		"Execução fiscal e oposição à execução por prescrição da dívida tributária, suspensão da instância e garantia idónea prestada perante a autoridade tributária.",
	}
	docs := make([]string, n)
	for i := 0; i < n; i++ {
		base := templates[i%len(templates)]
		if i >= len(templates) {
			docs[i] = fmt.Sprintf("Processo n.º %d/2025: %s Referência jurisprudencial %d.", 1000+i, base, i%17)
		} else {
			docs[i] = base
		}
	}
	return docs
}

func TestLexSimplexPortugueseEndToEndTINParity(t *testing.T) {
	docs := lexSimplexCorpus(90)

	// Build both a sealed tin.Index (AnalyzerPortuguese) and TSVectors.
	idx := tin.NewIndexWithAnalyzer(tin.AnalyzerPortuguese)
	vecs := make([]TSVector, len(docs))
	for i, doc := range docs {
		id := tin.DocID(i + 1)
		idx.Add(id, doc)
		ToTSVectorInto(&vecs[i], ConfigPortuguese, doc)
		// Apply mixed weights on a few docs for weighted query soundness test.
		if i%3 == 0 {
			SetWeightInto(&vecs[i], &vecs[i], WeightA)
		}
	}

	// Verify parity on BOTH open and sealed tin.Index!
	for _, sealed := range []bool{false, true} {
		if sealed {
			idx.Seal()
		}

		queries := []struct {
			name        string
			build       func(*TSQuery)
			expectExact bool
		}{
			{"plain_resolucao_arrendamento", func(q *TSQuery) { PlainToTSQueryInto(q, ConfigPortuguese, "resolução de contratos de arrendamento") }, true},
			{"plain_responsabilidade_indemnizacao", func(q *TSQuery) { PlainToTSQueryInto(q, ConfigPortuguese, "responsabilidade civil indemnizações") }, true},
			{"plain_non_idempotent_stems", func(q *TSQuery) { PlainToTSQueryInto(q, ConfigPortuguese, "acórdão recurso decisão") }, true},
			{"plain_responsavel", func(q *TSQuery) { PlainToTSQueryInto(q, ConfigPortuguese, "responsável solidário") }, true},
			{"plain_contencioso", func(q *TSQuery) { PlainToTSQueryInto(q, ConfigPortuguese, "contencioso administrativo") }, true},
			{"web_exact_phrase_excl", func(q *TSQuery) {
				WebsearchToTSQueryInto(q, ConfigPortuguese, `"arrendamento urbano" indemnização -penal`)
			}, true},
			{"web_or_phrases", func(q *TSQuery) {
				WebsearchToTSQueryInto(q, ConfigPortuguese, `"código civil" OR "processo civil" -trabalho`)
			}, true},
			{"web_phrase_across_stopword", func(q *TSQuery) {
				WebsearchToTSQueryInto(q, ConfigPortuguese, `"resolução de contrato" arrendamento`)
			}, false},
			{"web_multi_clause", func(q *TSQuery) {
				WebsearchToTSQueryInto(q, ConfigPortuguese, `hipoteca imóveis OR prescrição obrigações -fiscal`)
			}, true},
			{"web_negated_phrase", func(q *TSQuery) { WebsearchToTSQueryInto(q, ConfigPortuguese, `indemnização -"direito penal"`) }, true},
			{"web_unmatched_quote", func(q *TSQuery) { WebsearchToTSQueryInto(q, ConfigPortuguese, `"responsabilidade civil 483`) }, true},
			{"phrase_exact_adjacent", func(q *TSQuery) { PhraseToTSQueryInto(q, ConfigPortuguese, "supremo tribunal") }, true},
			{"phrase_with_stopword", func(q *TSQuery) { PhraseToTSQueryInto(q, ConfigPortuguese, "tribunal de justiça") }, false},
			{"tsq_prefix_and_or", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "indemniz:* & (contrato | acórdão)") }, true},
			{"tsq_prefix_respons", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "responsabilidade:* & !penal") }, true},
			{"tsq_pure_not", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "!penal & !fiscal") }, true},
			{"tsq_weighted_A", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "contrato:A & indemnização") }, false},
			{"tsq_negated_weighted", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "indemnização & !penal:A") }, false},
			{"tsq_prefix_stopword_collision", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "de:* & contrato") }, false},
			{"tsq_negated_prefix_stopword_collision", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "contrato & !d:*") }, false},
			{"tsq_dist3", func(q *TSQuery) { _ = ToTSQueryInto(q, ConfigPortuguese, "contrato <3> arrendamento") }, false},
			{"tsq_empty_stopwords", func(q *TSQuery) { PlainToTSQueryInto(q, ConfigPortuguese, "de da do para com") }, true},
		}

		var q TSQuery
		var tinBuf [512]byte
		var tinDocs []tin.DocID

		for _, tc := range queries {
			tc.build(&q)
			tinql, exact := CompileToTINQLInto(tinBuf[:0], &q)
			if exact != tc.expectExact {
				t.Errorf("[sealed=%v] %s: exact=%v, want %v (tinql=%q)", sealed, tc.name, exact, tc.expectExact, string(tinql))
			}

			parsed, err := idx.ParseTINQL(string(tinql))
			if err != nil {
				t.Fatalf("[sealed=%v] %s: ParseTINQL(%q) failed: %v", sealed, tc.name, string(tinql), err)
			}
			tinDocs = idx.Match(parsed, tinDocs[:0])

			// Ground-truth linear TSVector evaluation.
			var wantDocs []tin.DocID
			for i := range vecs {
				if Match(&vecs[i], &q) {
					wantDocs = append(wantDocs, tin.DocID(i+1))
				}
			}

			if exact {
				// Exact bridge MUST have 100% direct parity without any post-recheck!
				if !slices.Equal(tinDocs, wantDocs) {
					t.Errorf("[sealed=%v] %s (exact=true): TIN hits=%v != TSVector hits=%v (tinql=%q, q=%s)",
						sealed, tc.name, tinDocs, wantDocs, string(tinql), q.String())
				}
			} else {
				// Inexact bridge MUST be a sound superset (0 false negatives),
				// and rechecking candidates with Match yields 100% parity!
				var rechecked []tin.DocID
				for _, docID := range tinDocs {
					if Match(&vecs[docID-1], &q) {
						rechecked = append(rechecked, docID)
					}
				}
				if !slices.Equal(rechecked, wantDocs) {
					t.Errorf("[sealed=%v] %s (exact=false): rechecked=%v != want=%v (tinCands=%v, tinql=%q, q=%s)",
						sealed, tc.name, rechecked, wantDocs, tinDocs, string(tinql), q.String())
				}
			}
		}
	}
}
