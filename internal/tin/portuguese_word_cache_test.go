package tin

import (
	"math/rand"
	"strings"
	"testing"
)

func equalPortTokens(t *testing.T, label string, got, want []PortToken, gotArena, wantArena []byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d tokens with the cache, %d without", label, len(got), len(want))
	}
	for i := range got {
		g, w := got[i], want[i]
		gs := string(gotArena[g.ArenaOff : g.ArenaOff+g.ArenaLen])
		ws := string(wantArena[w.ArenaOff : w.ArenaOff+w.ArenaLen])
		if g.Hash != w.Hash || g.Pos != w.Pos || gs != ws || g.ArenaOff != w.ArenaOff {
			t.Fatalf("%s: token %d = {hash %#x pos %d off %d %q} with the cache, {hash %#x pos %d off %d %q} without",
				label, i, g.Hash, g.Pos, g.ArenaOff, gs, w.Hash, w.Pos, w.ArenaOff, ws)
		}
	}
	if string(gotArena) != string(wantArena) {
		t.Fatalf("%s: arenas differ with and without the cache", label)
	}
}

// portCacheTestDocument mixes inflected Portuguese words, stopwords, accents,
// digits, punctuation, words longer than the cache remembers, and (when fresh
// is set) words that never repeat, so a cache fills and is emptied.
func portCacheTestDocument(rng *rand.Rand, words int, fresh bool) string {
	roots := strings.Fields(`acórdão tribunal justiça resolução contrato arrendamento urbano indemnização
responsabilidade civil prescrição obrigação artigo código recurso apelação sentença decisão fundamento
matéria direito prova testemunha documento prazo despacho processo pedido execução penhora crédito
dívida incumprimento cláusula nulidade competência jurisdição constitucional norma princípio aplicação`)
	stops := strings.Fields("de da do que e o a os as em um uma para com não por mais")
	suffixes := []string{"", "s", "mente", "ção", "ções", "dor", "dora", "vel", "ado", "ada", "ar", "ou", "ava", "ÁVEL", "ÇÕES"}
	var sb strings.Builder
	for i := 0; i < words; i++ {
		switch r := rng.Intn(20); {
		case r < 6:
			sb.WriteString(stops[rng.Intn(len(stops))])
		case r < 15:
			sb.WriteString(roots[rng.Intn(len(roots))] + suffixes[rng.Intn(len(suffixes))])
		case r < 16:
			sb.WriteString(strings.ToUpper(roots[rng.Intn(len(roots))]))
		case r < 17:
			sb.WriteString(strings.Repeat("anticonstitucional", 1+rng.Intn(6)) + "mente")
		case r < 18:
			sb.WriteString("483")
		default:
			n := 3 + rng.Intn(9)
			if !fresh {
				n = 3
			}
			for j := 0; j < n; j++ {
				sb.WriteByte(byte('a' + rng.Intn(26)))
			}
		}
		sb.WriteString([]string{" ", " ", " ", ", ", ". ", " — ", "\n", "/", "-"}[rng.Intn(9)])
	}
	return sb.String()
}

func TestPortWordCacheTokensMatchUncached(t *testing.T) {
	rng := rand.New(rand.NewSource(483))
	// One cache serves both analyzer settings across every document, as one
	// scratch object may over its life.
	var cache PortWordCache
	var got, want []PortToken
	var gotArena, wantArena []byte
	for doc := 0; doc < 300; doc++ {
		text := portCacheTestDocument(rng, 1+rng.Intn(400), doc%7 == 0)
		for _, removeStop := range []bool{true, false} {
			a := PortugueseAnalyzer{RemoveStopwords: removeStop}
			want, wantArena = a.TokenizeInto(text, want, wantArena)
			got, gotArena = a.TokenizeCachedInto(text, got, gotArena, &cache)
			equalPortTokens(t, "string", got, want, gotArena, wantArena)
			got, gotArena = a.TokenizeBytesCachedInto([]byte(text), got, gotArena, &cache)
			equalPortTokens(t, "bytes", got, want, gotArena, wantArena)
		}
	}
}

func TestPortWordCacheStaysBoundedAndCorrectWhenEmptied(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	var cache PortWordCache
	var got, want []PortToken
	var gotArena, wantArena []byte
	a := PortugueseAnalyzer{RemoveStopwords: true}
	emptied := false
	peak := 0
	for doc := 0; doc < 40; doc++ {
		// Mostly words that never repeat: more distinct words than the cache holds.
		text := portCacheTestDocument(rng, 6000, true)
		before := len(cache.words)
		want, wantArena = a.TokenizeInto(text, want, wantArena)
		got, gotArena = a.TokenizeCachedInto(text, got, gotArena, &cache)
		equalPortTokens(t, "after fill", got, want, gotArena, wantArena)
		if len(cache.words) < before {
			emptied = true
		}
		peak = max(peak, len(cache.words))
		if len(cache.words) > portWordCacheMaxWords || len(cache.raw)+len(cache.stems) > portWordCacheMaxBytes+2*portWordCacheMaxWord {
			t.Fatalf("cache holds %d words and %d bytes, over its bounds", len(cache.words), len(cache.raw)+len(cache.stems))
		}
		if len(cache.slots) > 2*portWordCacheMaxWords {
			t.Fatalf("cache slot table grew to %d, over twice its word bound", len(cache.slots))
		}
	}
	if !emptied {
		t.Fatalf("cache was never emptied (peak %d words); the test no longer exercises the bound", peak)
	}
}

func TestPortWordCacheZeroAllocsWarm(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	text := portCacheTestDocument(rng, 3000, false)
	data := []byte(text)
	var cache PortWordCache
	var toks []PortToken
	var arena []byte
	a := PortugueseAnalyzer{RemoveStopwords: true}
	toks, arena = a.TokenizeBytesCachedInto(data, toks, arena, &cache)
	if allocs := testing.AllocsPerRun(50, func() {
		toks, arena = a.TokenizeBytesCachedInto(data, toks, arena, &cache)
	}); allocs != 0 {
		t.Errorf("warm TokenizeBytesCachedInto allocated %.2f allocs/op, want 0", allocs)
	}
	toks, arena = a.TokenizeCachedInto(text, toks, arena, &cache)
	if allocs := testing.AllocsPerRun(50, func() {
		toks, arena = a.TokenizeCachedInto(text, toks, arena, &cache)
	}); allocs != 0 {
		t.Errorf("warm TokenizeCachedInto allocated %.2f allocs/op, want 0", allocs)
	}
}

func benchmarkPortugueseTokenize(b *testing.B, cache *PortWordCache) {
	rng := rand.New(rand.NewSource(11))
	data := []byte(portCacheTestDocument(rng, 5000, false))
	var toks []PortToken
	var arena []byte
	a := PortugueseAnalyzer{RemoveStopwords: true}
	toks, arena = a.TokenizeBytesCachedInto(data, toks, arena, cache)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		toks, arena = a.TokenizeBytesCachedInto(data, toks, arena, cache)
	}
	_ = toks
	_ = arena
}

func BenchmarkPortugueseTokenizeUncached(b *testing.B) { benchmarkPortugueseTokenize(b, nil) }

func BenchmarkPortugueseTokenizeCached(b *testing.B) {
	benchmarkPortugueseTokenize(b, &PortWordCache{})
}
