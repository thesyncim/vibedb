package lexstats

import (
	"testing"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

func BenchmarkBM25Batch4096(b *testing.B) {
	const n = 4096
	tfs := make([]uint32, n)
	dls := make([]uint32, n)
	dst := make([]float64, n)
	for i := 0; i < n; i++ {
		tfs[i] = uint32(1 + (i*17)%12)
		dls[i] = uint32(20 + (i*31)%480)
	}
	idf := IDF(123, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = BM25Batch(tfs, dls, idf, 180.5, DefaultBM25K1, DefaultBM25B, dst)
	}
}

func BenchmarkBM25PlusBatch4096(b *testing.B) {
	const n = 4096
	tfs := make([]uint32, n)
	dls := make([]uint32, n)
	dst := make([]float64, n)
	for i := 0; i < n; i++ {
		tfs[i] = uint32(1 + (i*17)%12)
		dls[i] = uint32(20 + (i*31)%480)
	}
	idf := IDF(123, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = BM25PlusBatch(tfs, dls, idf, 180.5, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta, dst)
	}
}

func BenchmarkBM25Batch4096WithZeros(b *testing.B) {
	const n = 4096
	tfs := make([]uint32, n)
	dls := make([]uint32, n)
	dst := make([]float64, n)
	for i := 0; i < n; i++ {
		if i%13 == 0 {
			tfs[i] = 0
		} else {
			tfs[i] = uint32(1 + (i*17)%12)
		}
		dls[i] = uint32(20 + (i*31)%480)
	}
	idf := IDF(123, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = BM25Batch(tfs, dls, idf, 180.5, DefaultBM25K1, DefaultBM25B, dst)
	}
}

func BenchmarkIsAllZero64K(b *testing.B) {
	buf := make([]byte, 65536)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		ok = corpusio.IsAllZero(buf)
	}
	if !ok {
		b.Fatal("expected all zero")
	}
}

func BenchmarkCompareBytesString(b *testing.B) {
	key := []byte("internationalization_benchmark_term")
	target := "internationalization_benchmark_terz"
	b.ReportAllocs()
	b.ResetTimer()
	var c int
	for i := 0; i < b.N; i++ {
		c = corpusio.CompareBytesString(key, target)
	}
	if c >= 0 {
		b.Fatal("unexpected compare")
	}
}
