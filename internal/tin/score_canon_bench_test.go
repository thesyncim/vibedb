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

// Streaming-source A/B: the same nested boolean and AND NOT over the
// on-disk reader (block-at-a-time ReadAt through the shared evaluator) and
// over the hydrated index, with warm caller-owned scratch on both.
const (
	benchSourceNested = "(alpha AND bravo) OR charlie OR (delta AND NOT echo)"
	benchSourceAndNot = "golf AND NOT (hotel OR india)"
)

func benchmarkSource(b *testing.B, sealed, score bool, tinql string) {
	ix := canonBenchIndex(true)
	sr := sealedReaderOf(b, ix)
	q, err := ix.ParseTINQL(tinql)
	if err != nil {
		b.Fatal(err)
	}
	var scratch SealedReadScratch
	ids := ix.Match(q, nil)
	hits := ix.Score(q, 10, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		switch {
		case sealed && score:
			hits, _, err = sr.Score(q, 10, &scratch, hits[:0])
		case sealed:
			ids, err = sr.Match(q, &scratch, ids[:0])
		case score:
			hits = ix.Score(q, 10, hits[:0])
		default:
			ids = ix.Match(q, ids[:0])
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSourceMatchNestedSealedReader(b *testing.B) {
	benchmarkSource(b, true, false, benchSourceNested)
}
func BenchmarkSourceMatchNestedHydrated(b *testing.B) {
	benchmarkSource(b, false, false, benchSourceNested)
}
func BenchmarkSourceMatchAndNotSealedReader(b *testing.B) {
	benchmarkSource(b, true, false, benchSourceAndNot)
}
func BenchmarkSourceMatchAndNotHydrated(b *testing.B) {
	benchmarkSource(b, false, false, benchSourceAndNot)
}
func BenchmarkSourceScoreNestedSealedReader(b *testing.B) {
	benchmarkSource(b, true, true, benchSourceNested)
}
func BenchmarkSourceScoreNestedHydrated(b *testing.B) {
	benchmarkSource(b, false, true, benchSourceNested)
}
func BenchmarkSourceScoreAndNotSealedReader(b *testing.B) {
	benchmarkSource(b, true, true, benchSourceAndNot)
}
func BenchmarkSourceScoreAndNotHydrated(b *testing.B) {
	benchmarkSource(b, false, true, benchSourceAndNot)
}
