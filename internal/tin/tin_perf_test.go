package tin

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func TestTINSOTAZeroAllocs(t *testing.T) {
	// 1. BM25 scoring into reusable buffer.
	tf := make([]float64, 257)
	dl := make([]float64, 257)
	out := make([]float64, 0, 257)
	for i := range tf {
		tf[i] = float64(1 + i%17)
		dl[i] = float64(50 + i*3)
	}
	out = bm25Scores(1.75, 120.5, 1.25, tf, dl, out[:0])
	if allocs := testing.AllocsPerRun(200, func() {
		out = bm25Scores(1.75, 120.5, 1.25, tf, dl, out[:0])
	}); allocs != 0 {
		t.Fatalf("bm25Scores warm allocs = %v, want 0", allocs)
	}

	// 2. Postings decode + u32ToF64Plus1.
	src := make([]uint32, 128)
	for i := range src {
		src[i] = uint32(i)
	}
	f64 := make([]float64, 128)
	u32ToF64Plus1(src, f64)
	if allocs := testing.AllocsPerRun(200, func() {
		u32ToF64Plus1(src, f64)
	}); allocs != 0 {
		t.Fatalf("u32ToF64Plus1 warm allocs = %v, want 0", allocs)
	}

	// 3. Index dictLookup, Match, and Score.
	ix := NewIndex()
	for i := 0; i < 200; i++ {
		ix.Add(DocID(i+1), fmt.Sprintf("alpha beta gamma harbor doc%d", i))
	}
	ix.Seal()
	h, _ := FoldTerm("harbor")
	q := Query{Op: OpTerm, Term: h}
	if sp, ok := ix.dictLookup(h); !ok || sp != "harbor" {
		t.Fatalf("dictLookup(harbor) = (%q, %v)", sp, ok)
	}
	ids := make([]DocID, 0, 256)
	ids = ix.Match(q, ids[:0])
	if allocs := testing.AllocsPerRun(200, func() {
		ids = ix.Match(q, ids[:0])
	}); allocs != 0 {
		t.Fatalf("Index.Match warm allocs = %v, want 0", allocs)
	}
	hits := make([]Scored, 0, 10)
	hits = ix.Score(q, 10, hits[:0])
	if allocs := testing.AllocsPerRun(200, func() {
		hits = ix.Score(q, 10, hits[:0])
	}); allocs != 0 {
		t.Fatalf("Index.Score warm allocs = %v, want 0", allocs)
	}

	// 4. Wait-free dfMemoSnap lookup.
	var m u64Map[dfEntry]
	m.Set(h, dfEntry{dead: 7})
	m.Set(42, dfEntry{dead: 19})
	m.Set(99, dfEntry{dead: 3, stale: true})
	snap := buildDFMemoSnap(&m)
	if d, ok := snap.lookup(h); !ok || d != 7 {
		t.Fatalf("snap.lookup(h) = (%d, %v), want (7, true)", d, ok)
	}
	if _, ok := snap.lookup(99); ok {
		t.Fatal("stale entry leaked into dfMemoSnap")
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if d, ok := snap.lookup(42); !ok || d != 19 {
			t.Fatal(d, ok)
		}
	}); allocs != 0 {
		t.Fatalf("dfMemoSnap.lookup warm allocs = %v, want 0", allocs)
	}

	// 5. PortWordCache warm lookup.
	var wc PortWordCache
	var wb [64]byte
	n := copy(wb[:], "coracao")
	_, _, _ = wc.analyze(wb[:n], true)
	if allocs := testing.AllocsPerRun(200, func() {
		n := copy(wb[:], "coracao")
		_, _, _ = wc.analyze(wb[:n], true)
	}); allocs != 0 {
		t.Fatalf("PortWordCache.analyze warm allocs = %v, want 0", allocs)
	}

	// 6. Small overlay mergeTermSets allocates zero maps.
	a := []uint64{1, 2, 3, 4}
	b := []uint64{3, 4, 5, 6}
	got := mergeTermSets(a, b)
	if !slices.Equal(got, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("mergeTermSets = %v, want [1 2 3 4 5 6]", got)
	}
}

func TestExpandFuzzyBinarySearchParity(t *testing.T) {
	ix := NewIndex()
	words := []string{
		"a", "aa", "ab", "alpha", "alpine", "alter", "b", "ba", "banana", "band", "bank",
		"c", "ca", "cab", "cafe", "cafeteria", "car", "card", "care", "cargo", "cart",
		"dog", "dot", "harbor", "harbour", "hard", "hare", "harm", "zebra", "zero",
	}
	for i, w := range words {
		ix.Add(DocID(i+1), w)
	}
	ix.Seal()
	ix.rlockVocab()
	defer ix.mu.RUnlock()

	linear := func(spell string, prefix, dist int) []uint64 {
		if prefix > len(spell) {
			prefix = len(spell)
		}
		need := len(spell) + 1
		prev, cur := make([]int, need), make([]int, need)
		spfx := spell[:prefix]
		var out []uint64
		for _, e := range ix.spellIdx {
			sp := ix.spellArena[e.off : e.off+e.length]
			if len(sp) < prefix || string(sp[:prefix]) != spfx {
				continue
			}
			if d := len(sp) - len(spell); d < -dist || d > dist {
				continue
			}
			if levenshteinBoundedBytes(spell, sp, dist, prev, cur) <= dist && ix.posted(e.hash) {
				out = append(out, e.hash)
			}
		}
		return out
	}

	queries := []string{"a", "aa", "alp", "alpha", "b", "ba", "ban", "ca", "car", "harb", "zzz", "aaaz", "b0", "caf"}
	for _, q := range queries {
		for _, prefix := range []int{0, 1, 2, 3, len(q)} {
			for _, dist := range []int{0, 1, 2} {
				got := ix.expandFuzzy(q, prefix, dist)
				want := linear(q, prefix, dist)
				if !slices.Equal(got, want) {
					t.Fatalf("expandFuzzy(%q, pfx=%d, dist=%d): got=%v want=%v", q, prefix, dist, got, want)
				}
			}
		}
	}
}

func FuzzTINSIMD(f *testing.F) {
	f.Add(uint64(1), 17, 1.5, 100.0, 1.25, "The Quick Brown Fox Jumps Over The Lazy Dog 12345!")
	f.Add(uint64(2), 257, 2.75, 42.5, 0.75, "ALPHA beta GAMMA delta EPSILON zeta ETA theta!")
	f.Add(uint64(3), 1, 0.0, 1.0, 1.0, "café")

	f.Fuzz(func(t *testing.T, seed uint64, rawN int, idf, avg, boost float64, text string) {
		n := (rawN&0x7fff)%513 + 1
		if math.IsNaN(idf) || math.IsInf(idf, 0) || math.IsNaN(avg) || math.IsInf(avg, 0) || avg == 0 || math.IsNaN(boost) || math.IsInf(boost, 0) {
			return
		}
		rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
		tf := make([]float64, n)
		dl := make([]float64, n)
		for i := range tf {
			tf[i] = float64(rng.IntN(200))
			dl[i] = float64(1 + rng.IntN(5000))
		}
		got := bm25Scores(idf, avg, boost, tf, dl, nil)
		want := bm25Scalar(idf, avg, boost, tf, dl, nil)
		for i := range got {
			if math.Float64bits(got[i]) != math.Float64bits(want[i]) &&
				!(math.IsNaN(got[i]) && math.IsNaN(want[i])) {
				t.Fatalf("bm25 bit mismatch at %d (n=%d): got=%x want=%x", i, n, math.Float64bits(got[i]), math.Float64bits(want[i]))
			}
		}

		// Fold ASCII differential check.
		var asc strings.Builder
		for i := 0; i < len(text); i++ {
			if text[i] < 128 {
				asc.WriteByte(text[i])
			}
		}
		s := asc.String()
		bufW := make([]byte, len(s))
		bufS := make([]byte, len(s))
		foldASCII(bufW, s)
		foldASCIIScalar(bufS, s)
		if !bytes.Equal(bufW, bufS) {
			t.Fatalf("foldASCII mismatch for %q: got=%q want=%q", s, bufW, bufS)
		}
	})
}

func BenchmarkBM25Wide(b *testing.B) {
	const n = 2048
	tf := make([]float64, n)
	dl := make([]float64, n)
	out := make([]float64, 0, n)
	for i := range tf {
		tf[i] = float64(1 + i%19)
		dl[i] = float64(50 + i*7)
	}
	b.ReportAllocs()
	for b.Loop() {
		out = bm25Scores(1.85, 256.5, 1.3, tf, dl, out[:0])
	}
}

func BenchmarkExpandFuzzyLargeVocab(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 10000; i++ {
		c := byte('a' + (i % 26))
		ix.Add(DocID(i+1), fmt.Sprintf("%c%cword%04d", c, byte('a'+((i/26)%26)), i))
	}
	ix.Seal()
	ix.rlockVocab()
	defer ix.mu.RUnlock()
	b.ReportAllocs()
	for b.Loop() {
		_ = ix.expandFuzzy("mmword0500", 2, 1)
	}
}

func BenchmarkDFMemoLookupWarm(b *testing.B) {
	var m u64Map[dfEntry]
	m.Reserve(64)
	for i := uint64(1); i <= 64; i++ {
		m.Set(i*13, dfEntry{dead: uint32(i)})
	}
	snap := buildDFMemoSnap(&m)
	b.Run("WaitFreeSnap", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint32
		for i := 0; i < b.N; i++ {
			if d, ok := snap.lookup(uint64(1+(i&63)) * 13); ok {
				sum += d
			}
		}
		_ = sum
	})
	memo := dfMemo{m: m}
	b.Run("RWMutexMap", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint32
		for i := 0; i < b.N; i++ {
			memo.mu.RLock()
			if e, ok := memo.m.Get(uint64(1+(i&63)) * 13); ok {
				sum += e.dead
			}
			memo.mu.RUnlock()
		}
		_ = sum
	})
}

func BenchmarkMergeTermSetsSmall(b *testing.B) {
	a := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	c := []uint64{5, 6, 7, 8, 9, 10, 11, 12}
	b.ReportAllocs()
	for b.Loop() {
		_ = mergeTermSets(a, c)
	}
}
