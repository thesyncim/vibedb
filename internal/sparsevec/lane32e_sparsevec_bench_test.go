package sparsevec

import (
	"math/rand"
	"testing"
)

func makeOverlappingSparseVec(rng *rand.Rand, dim uint32, nnz int) SparseVec {
	idx := make([]uint32, nnz)
	vals := make([]float32, nnz)
	pos := uint32(rng.Intn(4))
	for i := 0; i < nnz; i++ {
		if pos >= dim {
			idx = idx[:i]
			vals = vals[:i]
			break
		}
		idx[i] = pos
		vals[i] = rng.Float32()*2 - 1
		pos += uint32(1 + rng.Intn(3))
	}
	return SparseVec{Dim: dim, Indices: idx, Values: vals}
}

func makeSparseWindowScores(rng *rand.Rand, n int, density float64) []float32 {
	scores := make([]float32, n)
	for i := 0; i < n; i++ {
		if rng.Float64() < density {
			scores[i] = rng.Float32() * 10
		}
	}
	return scores
}

func BenchmarkLane32E_SparseKernels(b *testing.B) {
	rng := rand.New(rand.NewSource(3205))
	aBGEM3 := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)
	cBGEM3 := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)
	aDense := makeOverlappingSparseVec(rng, 1024, 128)
	cDense := makeOverlappingSparseVec(rng, 1024, 128)
	aShort := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 8)
	cLong := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 256)
	var sink float32

	b.Run("Dot_BGEM3_64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += dotImpl(aBGEM3.Indices, aBGEM3.Values, cBGEM3.Indices, cBGEM3.Values)
		}
	})
	b.Run("Dot_Scalar_BGEM3_64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += dotScalar(aBGEM3.Indices, aBGEM3.Values, cBGEM3.Indices, cBGEM3.Values)
		}
	})
	b.Run("Dot_Dense_128", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += dotImpl(aDense.Indices, aDense.Values, cDense.Indices, cDense.Values)
		}
	})
	b.Run("Dot_Scalar_Dense_128", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += dotScalar(aDense.Indices, aDense.Values, cDense.Indices, cDense.Values)
		}
	})
	b.Run("Dot_Skewed_8x256", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += dotImpl(aShort.Indices, aShort.Values, cLong.Indices, cLong.Values)
		}
	})
	b.Run("L2Sq_BGEM3_64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += l2SqImpl(aBGEM3.Indices, aBGEM3.Values, cBGEM3.Indices, cBGEM3.Values)
		}
	})
	b.Run("L2Sq_Scalar_BGEM3_64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += l2SqScalar(aBGEM3.Indices, aBGEM3.Values, cBGEM3.Indices, cBGEM3.Values)
		}
	})
	b.Run("L2Sq_Dense_128", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += l2SqImpl(aDense.Indices, aDense.Values, cDense.Indices, cDense.Values)
		}
	})
	b.Run("NormSq_128", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sink += normSqImpl(aDense.Values)
		}
	})
	b.Run("ChunkMaxes16_4096", func(b *testing.B) {
		scores := makeSparseWindowScores(rng, int(searchWinSize), 0.15)
		dst := make([]float32, searchWinSize>>4)
		b.ReportAllocs()
		for b.Loop() {
			chunkMaxes16Impl(scores, dst)
			sink += dst[0]
		}
	})
	b.Run("CollectWindowCands_4096_Sparse", func(b *testing.B) {
		src := makeSparseWindowScores(rng, int(searchWinSize), 0.08)
		scores := make([]float32, int(searchWinSize))
		cands := make([]windowCand, 0, searchWinSize)
		b.ReportAllocs()
		for b.Loop() {
			copy(scores, src)
			cands = collectCandsImpl(scores, 7.5, cands[:0])
			sink += float32(len(cands))
		}
	})
	_ = sink
}
