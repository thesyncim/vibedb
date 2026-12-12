package trgm

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

func packASCII3(s string) uint32 {
	rs := []rune(s)
	if len(rs) != 3 {
		panic("packASCII3 requires exactly 3 runes")
	}
	return PackTrigram(rs[0], rs[1], rs[2])
}

func sortedPacked(trgms ...string) []uint32 {
	out := make([]uint32, len(trgms))
	for i, s := range trgms {
		out[i] = packASCII3(s)
	}
	sortUint32s(out)
	return dedupSortedUint32s(out)
}

func TestExtractPGCompatibility(t *testing.T) {
	cases := []struct {
		name string
		text string
		opts ExtractOptions
		want []uint32
	}{
		{
			name: "empty",
			text: "",
			want: nil,
		},
		{
			name: "punctuation_only",
			text: "  --- /// ... !!!  ",
			want: nil,
		},
		{
			name: "single_char",
			text: "a",
			want: sortedPacked("  a", " a "),
		},
		{
			name: "two_chars",
			text: "ab",
			want: sortedPacked("  a", " ab", "ab "),
		},
		{
			name: "cat",
			text: "cat",
			want: sortedPacked("  c", " ca", "cat", "at "),
		},
		{
			name: "case_insensitive_default",
			text: "CaT",
			want: sortedPacked("  c", " ca", "cat", "at "),
		},
		{
			name: "case_sensitive",
			text: "CaT",
			opts: ExtractOptions{CaseSensitive: true},
			want: sortedPacked("  C", " Ca", "CaT", "aT "),
		},
		{
			name: "multi_word_with_dedup",
			text: "cat! CAT, cat.",
			want: sortedPacked("  c", " ca", "cat", "at "),
		},
		{
			name: "portuguese_accents_preserved",
			text: "Acórdão",
			want: sortedPacked("  a", " ac", "acó", "cór", "órd", "rdã", "dão", "ão "),
		},
		{
			name: "portuguese_unaccent",
			text: "Acórdão n.º 1.ª Constituição",
			opts: ExtractOptions{Unaccent: true},
			want: sortedPacked(
				"  a", " ac", "aco", "cor", "ord", "rda", "dao", "ao ",
				"  n", " n ",
				"  o", " o ",
				"  1", " 1 ",
				"  a", " a ",
				"  c", " co", "con", "ons", "nst", "sti", "tit", "itu", "tui", "uic", "ica", "cao", "ao ",
			),
		},
	}

	var buf []uint32
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ExtractWithOptionsInto(buf, tc.text, tc.opts)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("Extract(%q, %+v) = %v, want %v", tc.text, tc.opts, got, tc.want)
			}
			buf = got
		})
	}
}

func TestPackTrigramNamespacesDisjoint(t *testing.T) {
	// Latin-1 (< 0x100) uses top byte 0x00.
	tLatin1 := PackTrigram('ç', 'ã', 'o')
	if tLatin1&0xFF000000 != 0 {
		t.Fatalf("Latin-1 trigram has unexpected high bits: %#x", tLatin1)
	}
	// Latin Extended / Greek (< 0x400, >= 0x100) uses top bits 01.
	tGreek := PackTrigram('α', 'β', 'γ')
	if tGreek&0xC0000000 != 0x40000000 {
		t.Fatalf("Greek trigram has unexpected high bits: %#x", tGreek)
	}
	// CJK / Cyrillic (>= 0x400) uses top bit 1.
	tCJK := PackTrigram('法', '律', '条')
	if tCJK&0x80000000 != 0x80000000 {
		t.Fatalf("CJK trigram has unexpected high bit: %#x", tCJK)
	}
	if tLatin1 == tGreek || tLatin1 == tCJK || tGreek == tCJK {
		t.Fatalf("namespace collision: %#x %#x %#x", tLatin1, tGreek, tCJK)
	}
}

func TestExtractPatternTrigramsCases(t *testing.T) {
	cases := []struct {
		pattern string
		want    []uint32
	}{
		{"%", nil},
		{"_", nil},
		{"%ab%", nil},
		{"%a", nil},
		{"%a-", nil},
		{"%ba-", sortedPacked("ba ")},
		{"a%", sortedPacked("  a")},
		{"%ab", sortedPacked("ab ")},
		{"-a-", sortedPacked("  a", " a ")},
		{"%tribunal%", sortedPacked("tri", "rib", "ibu", "bun", "una", "nal")},
		{"decreto-lei%", sortedPacked("  d", " de", "dec", "ecr", "cre", "ret", "eto", "to ", "  l", " le", "lei")},
		{"% de %", sortedPacked("  d", " de", "de ")},
		{`foo\_bar\%baz`, sortedPacked("  f", " fo", "foo", "oo ", "  b", " ba", "bar", "ar ", "baz", "az ")},
	}

	var buf []uint32
	for _, tc := range cases {
		got := ExtractPatternTrigramsInto(buf, tc.pattern)
		if !slices.Equal(got, tc.want) {
			t.Errorf("ExtractPatternTrigramsInto(%q) = %v, want %v", tc.pattern, got, tc.want)
		}
		buf = got
	}
}

func TestExtractPatternZeroFalseNegativesFuzz(t *testing.T) {
	docs := []string{
		"",
		"a",
		"ab",
		"abc",
		"Decreto-Lei n.º 42/2024 de 15 de Março — Regime Jurídico da Contratação Pública",
		"Acórdão do Supremo Tribunal de Justiça sobre inconstitucionalidade orgânica",
		"Resolução do Conselho de Ministros n.º 108/2023: Código Civil e Processo Penal",
		"foo_bar%baz\\qux",
		"  multi   spaces -- and -- symbols!! 100% válido ",
		"Κείμενο & Закон & 法律条文 2026",
	}

	patterns := []string{
		"%",
		"_",
		"%%%",
		"a",
		"a%",
		"%a",
		"%a%",
		"%ab%",
		"%bc",
		"ab%",
		"%tribunal%",
		"%TRIB%",
		"%acórdão%",
		"%acordao%",
		"decreto-lei%",
		"% de %",
		"%jurídic_%",
		"%inconstitucionalidade%",
		`%foo\_bar\%baz\\qux%`,
		"%100\\% válid_%",
		"%conselho%ministros%",
		"%Supremo%Justiça%",
		"%法律%",
		"%Закон%",
		"%Κείμενο%",
	}

	// Add 200 randomly sliced wildcard patterns derived from docs.
	rng := rand.New(rand.NewSource(42))
	for _, doc := range docs {
		rs := []rune(doc)
		if len(rs) < 2 {
			continue
		}
		for k := 0; k < 25; k++ {
			a := rng.Intn(len(rs))
			b := a + 1 + rng.Intn(len(rs)-a)
			var pat []rune
			if a > 0 {
				if rng.Intn(2) == 0 {
					pat = append(pat, '%')
				} else {
					for p := 0; p < a; p++ {
						pat = append(pat, '_')
					}
				}
			}
			for _, r := range rs[a:b] {
				if r == '%' || r == '_' || r == '\\' {
					pat = append(pat, '\\', r)
				} else {
					pat = append(pat, r)
				}
			}
			if b < len(rs) {
				pat = append(pat, '%')
			}
			patterns = append(patterns, string(pat))
		}
	}

	for _, unaccent := range []bool{false, true} {
		for _, caseSens := range []bool{false, true} {
			opts := ExtractOptions{CaseSensitive: caseSens, Unaccent: unaccent}
			var docTrgms, patTrgms []uint32
			for _, doc := range docs {
				docTrgms = ExtractWithOptionsInto(docTrgms, doc, opts)
				for _, pat := range patterns {
					matched := MatchLikePattern(doc, pat, !caseSens, unaccent)
					if !matched {
						continue
					}
					patTrgms = ExtractPatternTrigramsWithOptionsInto(patTrgms, pat, opts)
					if IntersectSortedUint32Count(docTrgms, patTrgms) != len(patTrgms) {
						t.Fatalf("FALSE NEGATIVE! opts=%+v doc=%q pattern=%q docTrgms=%v patTrgms=%v",
							opts, doc, pat, docTrgms, patTrgms)
					}
				}
			}
		}
	}
}

// bruteWordSimilarity is a simple O(N^2) reference oracle for PG word_similarity and
// strict_word_similarity used to verify our pruned zero-alloc implementation.
func bruteWordSimilarity(query, text string, opts ExtractOptions, strict bool) float32 {
	qTrgms := ExtractWithOptionsInto(nil, query, opts)
	if len(qTrgms) == 0 {
		return 0
	}
	qSet := make(map[uint32]struct{}, len(qTrgms))
	for _, t := range qTrgms {
		qSet[t] = struct{}{}
	}
	var ws WordScratch
	extractOrderedWordTrigrams(text, opts, &ws)
	n2 := len(ws.wordTrgms)
	if n2 == 0 {
		return 0
	}

	var best float32
	evalSpan := func(lo, hi int) {
		seen := make(map[uint32]struct{}, hi-lo+1)
		matched := 0
		for p := lo; p <= hi; p++ {
			t := ws.wordTrgms[p]
			if _, dup := seen[t]; dup {
				continue
			}
			seen[t] = struct{}{}
			if _, ok := qSet[t]; ok {
				matched++
			}
		}
		if matched == 0 {
			return
		}
		union := len(qSet) + len(seen) - matched
		sim := float32(matched) / float32(union)
		if sim > best {
			best = sim
		}
	}

	if !strict {
		for i := 0; i < n2; i++ {
			for j := i; j < n2; j++ {
				evalSpan(i, j)
			}
		}
	} else {
		for a := 0; a < len(ws.wordStarts); a++ {
			for b := a; b < len(ws.wordEnds); b++ {
				evalSpan(ws.wordStarts[a], ws.wordEnds[b])
			}
		}
	}
	return best
}

func TestWordAndStrictWordSimilarityPGParity(t *testing.T) {
	// PostgreSQL official pg_trgm documentation examples:
	// SELECT word_similarity('word', 'two words');        -> 0.8
	// SELECT strict_word_similarity('word', 'two words'); -> 0.5714286 (4/7)
	gotWord := WordSimilarity("word", "two words")
	if math.Abs(float64(gotWord-0.8)) > 1e-6 {
		t.Fatalf("WordSimilarity('word', 'two words') = %v, want 0.8", gotWord)
	}
	gotStrict := StrictWordSimilarity("word", "two words")
	wantStrict := float32(4) / float32(7)
	if math.Abs(float64(gotStrict-wantStrict)) > 1e-6 {
		t.Fatalf("StrictWordSimilarity('word', 'two words') = %v, want %v", gotStrict, wantStrict)
	}

	pairs := [][2]string{
		{"", "anything"},
		{"anything", ""},
		{"abc", "xyz"},
		{"tribunal", "Acórdão do Supremo Tribunal de Justiça"},
		{"tribunais", "Acórdão do Supremo Tribunal Constitucional de Portugal"},
		{"decreto lei", "Alteração ao Decreto-Lei n.º 18/2008 do Código dos Contratos"},
		{"word word", "two words and another word here"},
		{"acordao", "Acórdão do Tribunal da Relação de Lisboa"},
		{"a", "a b c d"},
	}

	var ws WordScratch
	for _, opts := range []ExtractOptions{{}, {Unaccent: true}, {CaseSensitive: true}} {
		for _, p := range pairs {
			q, txt := p[0], p[1]
			gotW := WordSimilarityWithOptions(q, txt, opts, &ws)
			wantW := bruteWordSimilarity(q, txt, opts, false)
			if gotW != wantW {
				t.Errorf("WordSimilarity(%q, %q, %+v) = %v, want %v", q, txt, opts, gotW, wantW)
			}
			gotS := StrictWordSimilarityWithOptions(q, txt, opts, &ws)
			wantS := bruteWordSimilarity(q, txt, opts, true)
			if gotS != wantS {
				t.Errorf("StrictWordSimilarity(%q, %q, %+v) = %v, want %v", q, txt, opts, gotS, wantS)
			}
		}
	}
}
