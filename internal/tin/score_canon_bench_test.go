package tin

import (
	"strings"
	"testing"
)

// canonBenchIndex: 20k documents drawing 6-14 words from a 12-word
// vocabulary with skewed frequencies, so every query term is common and
// overlapping — the generic streaming pipeline's shape (WAND's pre-gate
// declines such unions).
func canonBenchIndex(seal bool) *Index {
	vocab := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot",
		"golf", "hotel", "india", "juliet", "kilo", "lima"}
	ix := NewIndex()
	rng := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return rng
	}
	var sb strings.Builder
	for i := 0; i < 20000; i++ {
		sb.Reset()
		n := 6 + int(next()%9)
		for w := 0; w < n; w++ {
			// Squaring skews toward low indices: alpha is near
			// universal, lima rare-ish.
			r := next() % uint64(len(vocab))
			r = r * r / uint64(len(vocab))
			if w > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(vocab[r])
		}
		ix.Add(DocID(i+1), sb.String())
	}
	if seal {
		ix.Seal()
	}
	return ix
}

func benchmarkScoreGeneric(b *testing.B, seal bool, tinql string, topK int) {
	ix := canonBenchIndex(seal)
	q, err := ix.ParseTINQL(tinql)
	if err != nil {
		b.Fatal(err)
	}
	out := ix.Score(q, topK, nil)
	if len(out) == 0 {
		b.Fatal("empty result")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out = ix.Score(q, topK, out[:0])
	}
	_ = out
}

func BenchmarkScoreGenericOr4Open(b *testing.B) {
	benchmarkScoreGeneric(b, false, "alpha OR bravo OR charlie OR delta", 10)
}
func BenchmarkScoreGenericOr4Sealed(b *testing.B) {
	benchmarkScoreGeneric(b, true, "alpha OR bravo OR charlie OR delta", 10)
}
func BenchmarkScoreGenericNestedOpen(b *testing.B) {
	benchmarkScoreGeneric(b, false, "(alpha AND bravo) OR charlie OR (delta AND NOT echo)", 10)
}
func BenchmarkScoreGenericNestedSealed(b *testing.B) {
	benchmarkScoreGeneric(b, true, "(alpha AND bravo) OR charlie OR (delta AND NOT echo)", 10)
}
