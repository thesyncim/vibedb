package pgfts

import (
	"bytes"
	"cmp"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// referenceFinalizeTSVector is the specification of finalizeTSVector: sort
// every staged (lexeme, position) pair by lexeme bytes and then by packed
// position, then emit each distinct lexeme once with its positions ascending
// and deduplicated, keeping the higher weight of two entries at one position.
// It allocates freely; finalizeTSVector must produce exactly its output.
func referenceFinalizeTSVector(dst *TSVector) {
	toks := append([]rawLexPos(nil), dst.rawToks...)
	arena := dst.rawArena
	sortRawLexPosReference(toks, arena)
	for i := 0; i < len(toks); {
		first := toks[i]
		lex := arena[first.off : first.off+first.length]
		arenaOff := uint32(len(dst.Arena))
		dst.Arena = append(dst.Arena, lex...)
		posOff := uint32(len(dst.Positions))
		j := i
		for j < len(toks) {
			cur := toks[j]
			if j > i && !bytes.Equal(lex, arena[cur.off:cur.off+cur.length]) {
				break
			}
			if cur.pos != 0 {
				n := len(dst.Positions)
				if n > int(posOff) && dst.Positions[n-1].Pos() == cur.pos.Pos() {
					if cur.pos > dst.Positions[n-1] {
						dst.Positions[n-1] = cur.pos
					}
				} else {
					dst.Positions = append(dst.Positions, cur.pos)
				}
			}
			j++
		}
		dst.Entries = append(dst.Entries, LexemeEntry{
			ArenaOff: arenaOff,
			ArenaLen: first.length,
			PosOff:   posOff,
			PosLen:   uint32(len(dst.Positions)) - posOff,
		})
		i = j
	}
}

func sortRawLexPosReference(toks []rawLexPos, arena []byte) {
	slices.SortFunc(toks, func(a, b rawLexPos) int {
		if c := bytes.Compare(arena[a.off:a.off+a.length], arena[b.off:b.off+b.length]); c != 0 {
			return c
		}
		return cmp.Compare(a.pos, b.pos)
	})
}

func equalTSVectorOutput(a, b *TSVector) bool {
	if len(a.Entries) != len(b.Entries) || len(a.Positions) != len(b.Positions) || !bytes.Equal(a.Arena, b.Arena) {
		return false
	}
	for i := range a.Entries {
		if a.Entries[i] != b.Entries[i] {
			return false
		}
	}
	for i := range a.Positions {
		if a.Positions[i] != b.Positions[i] {
			return false
		}
	}
	return true
}

// stageRandomTokens fills v's staging scratch with n tokens drawn from a
// vocabulary built to stress the grouping and ordering rules: lexemes that are
// prefixes of one another, that share their first eight bytes, that contain
// zero and high bytes, plus empty lexemes, positionless tokens, positions out
// of order, repeated positions with different weights, and repeats of one
// lexeme staged at different arena offsets.
func stageRandomTokens(v *TSVector, rng *rand.Rand, n int) {
	vocab := [][]byte{
		[]byte(""), []byte("a"), []byte("ab"), []byte("abc"), []byte("b"),
		[]byte("prefixo1"), []byte("prefixo12"), []byte("prefixo1a"), []byte("prefixo1\x00"),
		[]byte("prefixo1\x00z"), []byte("prefixo2"), []byte("prefix"),
		[]byte("ab\x00"), []byte("ab\x00c"), []byte("\x00"), []byte("\xff\xfe"), []byte("\xff"),
		[]byte("constitucional"), []byte("constituicao"), []byte("constituinte"),
		[]byte("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"),
	}
	for i := 0; i < 24; i++ {
		w := make([]byte, 1+rng.Intn(14))
		for j := range w {
			w[j] = byte('a' + rng.Intn(6))
		}
		vocab = append(vocab, w)
	}
	v.Reset()
	v.rawToks = v.rawToks[:0]
	v.rawArena = v.rawArena[:0]
	ascending := rng.Intn(3) == 0
	for i := 0; i < n; i++ {
		w := vocab[rng.Intn(len(vocab))]
		off := uint32(len(v.rawArena))
		v.rawArena = append(v.rawArena, w...)
		var pos PosEntry
		switch {
		case ascending:
			pos = MakePosEntry(uint16(i+1), WeightD)
		case rng.Intn(8) == 0:
			pos = 0
		default:
			pos = MakePosEntry(uint16(1+rng.Intn(40)), Weight(rng.Intn(4)))
		}
		v.rawToks = append(v.rawToks, rawLexPos{off: off, length: uint32(len(w)), pos: pos})
	}
}

func TestFinalizeTSVectorMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(20260214))
	var got, want TSVector
	for round := 0; round < 4000; round++ {
		n := rng.Intn(260)
		if round%400 == 0 {
			n = 3000 + rng.Intn(3000)
		}
		stageRandomTokens(&got, rng, n)
		want.Reset()
		want.rawToks = append(want.rawToks[:0], got.rawToks...)
		want.rawArena = append(want.rawArena[:0], got.rawArena...)
		referenceFinalizeTSVector(&want)
		finalizeTSVector(&got)
		if !equalTSVectorOutput(&got, &want) {
			t.Fatalf("round %d (%d tokens): finalizeTSVector differs from the reference\n got  %s\n want %s",
				round, n, FormatTSVectorAppend(nil, &got), FormatTSVectorAppend(nil, &want))
		}
	}
}

func TestFinalizeTSVectorReusesScratchAcrossSizes(t *testing.T) {
	// A large vector followed by small ones must not see stale table or chain
	// state left by the large one.
	rng := rand.New(rand.NewSource(7))
	var got, want TSVector
	for _, n := range []int{5000, 3, 0, 1, 700, 2, 5000, 17} {
		stageRandomTokens(&got, rng, n)
		want.Reset()
		want.rawToks = append(want.rawToks[:0], got.rawToks...)
		want.rawArena = append(want.rawArena[:0], got.rawArena...)
		referenceFinalizeTSVector(&want)
		finalizeTSVector(&got)
		if !equalTSVectorOutput(&got, &want) {
			t.Fatalf("%d tokens after reuse: finalizeTSVector differs from the reference", n)
		}
	}
}

// longPortugueseDocument returns a deterministic document of about size bytes
// whose word frequencies are skewed the way running text is: a few words
// account for most occurrences and the rest form a long tail.
func longPortugueseDocument(size int) string {
	roots := strings.Fields(`acórdão tribunal justiça resolução contrato arrendamento urbano indemnização
responsabilidade civil prescrição obrigação termos artigo código recurso apelação recorrente recorrido
sentença decisão fundamento matéria facto direito prova testemunha documento prazo despacho processo
autor réu pedido causa ação execução embargos penhora crédito dívida juros mora incumprimento cláusula
nulidade anulabilidade caducidade competência jurisdição instância relação supremo constitucional
norma princípio interpretação aplicação lei decreto regulamento portaria estatuto publicação vigência
revogação sociedade comercial sócio gerente assembleia deliberação capital quota trabalhador empregador
despedimento salário férias subsídio contraordenação coima arguido crime pena prisão multa suspensão
propriedade posse usucapião servidão hipoteca registo predial herança sucessão testamento legítima`)
	suffixes := []string{"", "s", "mente", "ção", "ções", "dor", "dora", "vel", "ado", "ada", "ar", "ou", "ava", "ante"}
	rng := rand.New(rand.NewSource(483))
	var sb strings.Builder
	for sb.Len() < size {
		var w string
		if rng.Intn(10) < 7 {
			// Skewed head: the square of a uniform draw favours low indexes.
			f := rng.Float64()
			w = roots[int(f*f*float64(len(roots)))]
		} else {
			w = roots[rng.Intn(len(roots))] + suffixes[rng.Intn(len(suffixes))]
		}
		sb.WriteString(w)
		switch rng.Intn(12) {
		case 0:
			sb.WriteString(", ")
		case 1:
			sb.WriteString(". ")
		case 2:
			sb.WriteString(" de ")
		case 3:
			sb.WriteString(" n.º ")
			sb.WriteString(strings.Repeat("7", 1+rng.Intn(3)))
			sb.WriteString(" ")
		default:
			sb.WriteString(" ")
		}
	}
	return sb.String()
}

// TestToTSVectorLongDocumentMatchesReference checks whole documents, where a
// frequent lexeme has over a thousand occurrences and positions run past
// MaxPosition and are clamped, against the reference on the tokens the call
// itself staged.
func TestToTSVectorLongDocumentMatchesReference(t *testing.T) {
	for _, size := range []int{4 << 10, 32 << 10, 256 << 10} {
		text := longPortugueseDocument(size)
		data := []byte(text)
		for _, cfg := range []Config{ConfigPortuguese, ConfigSimple, ConfigEnglish} {
			var got, want, fromString TSVector
			ToTSVectorBytesInto(&got, cfg, data)
			want.rawToks = append(want.rawToks[:0], got.rawToks...)
			want.rawArena = append(want.rawArena[:0], got.rawArena...)
			referenceFinalizeTSVector(&want)
			if !equalTSVectorOutput(&got, &want) {
				t.Fatalf("%d-byte document, config %v: to_tsvector differs from the reference (%d lexemes and %d positions, want %d and %d)",
					size, cfg, len(got.Entries), len(got.Positions), len(want.Entries), len(want.Positions))
			}
			ToTSVectorInto(&fromString, cfg, text)
			if !equalTSVectorOutput(&fromString, &got) {
				t.Fatalf("%d-byte document, config %v: string and []byte entry points differ", size, cfg)
			}
			if size == 256<<10 {
				most, clamped := 0, 0
				for _, e := range got.Entries {
					most = max(most, int(e.PosLen))
				}
				for _, p := range got.Positions {
					if p.Pos() == MaxPosition {
						clamped++
					}
				}
				if most < 1000 || clamped == 0 {
					t.Fatalf("config %v: 256 KiB document has at most %d positions per lexeme and %d clamped positions; the test no longer reaches long-document scale",
						cfg, most, clamped)
				}
			}
		}
	}
}

func TestToTSVectorIntoLongDocumentZeroAllocs(t *testing.T) {
	text := longPortugueseDocument(32 << 10)
	data := []byte(text)
	var v TSVector
	ToTSVectorBytesInto(&v, ConfigPortuguese, data)
	if v.Len() < 100 {
		t.Fatalf("long document produced %d lexemes, want a realistic vocabulary", v.Len())
	}
	if allocs := testing.AllocsPerRun(20, func() { ToTSVectorBytesInto(&v, ConfigPortuguese, data) }); allocs != 0 {
		t.Errorf("warm ToTSVectorBytesInto on a 32 KiB document allocated %.2f allocs/op, want 0", allocs)
	}
	var simple TSVector
	ToTSVectorBytesInto(&simple, ConfigSimple, data)
	if allocs := testing.AllocsPerRun(20, func() { ToTSVectorBytesInto(&simple, ConfigSimple, data) }); allocs != 0 {
		t.Errorf("warm simple ToTSVectorBytesInto on a 32 KiB document allocated %.2f allocs/op, want 0", allocs)
	}
}

func benchmarkToTSVectorLongDocument(b *testing.B, cfg Config, size int) {
	data := []byte(longPortugueseDocument(size))
	var v TSVector
	ToTSVectorBytesInto(&v, cfg, data)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ToTSVectorBytesInto(&v, cfg, data)
	}
	benchIntSink = v.Len()
}

func BenchmarkToTSVectorLongDocumentPortuguese4K(b *testing.B) {
	benchmarkToTSVectorLongDocument(b, ConfigPortuguese, 4<<10)
}

func BenchmarkToTSVectorLongDocumentPortuguese32K(b *testing.B) {
	benchmarkToTSVectorLongDocument(b, ConfigPortuguese, 32<<10)
}

func BenchmarkToTSVectorLongDocumentPortuguese256K(b *testing.B) {
	benchmarkToTSVectorLongDocument(b, ConfigPortuguese, 256<<10)
}

func BenchmarkToTSVectorLongDocumentSimple32K(b *testing.B) {
	benchmarkToTSVectorLongDocument(b, ConfigSimple, 32<<10)
}

// BenchmarkFinalizeTSVector32K isolates the grouping and ordering step from
// tokenizing and stemming.
func BenchmarkFinalizeTSVector32K(b *testing.B) {
	data := []byte(longPortugueseDocument(32 << 10))
	var staged TSVector
	ToTSVectorBytesInto(&staged, ConfigPortuguese, data)
	toks := append([]rawLexPos(nil), staged.rawToks...)
	var v TSVector
	v.rawArena = append(v.rawArena, staged.rawArena...)
	v.rawToks = append(v.rawToks[:0], toks...)
	finalizeTSVector(&v)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v.Reset()
		v.rawToks = append(v.rawToks[:0], toks...)
		finalizeTSVector(&v)
	}
	benchIntSink = v.Len()
}
