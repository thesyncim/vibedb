package tin

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

func BenchmarkLane31DIntersect(b *testing.B) {
	rng := rand.New(rand.NewPCG(42, 99))
	makeSorted := func(n int, step int) []DocID {
		out := make([]DocID, n)
		cur := DocID(1)
		for i := range n {
			cur += DocID(1 + rng.IntN(step))
			out[i] = cur
		}
		return out
	}
	small := makeSorted(64, 500)
	large := makeSorted(16384, 3)
	a := makeSorted(2048, 3)
	c := makeSorted(2048, 3)
	disjointA := makeSorted(2048, 2)
	disjointB := make([]DocID, 2048)
	for i := range disjointB {
		disjointB[i] = disjointA[len(disjointA)-1] + DocID(100+i)
	}
	out := make([]DocID, 0, 2048)

	b.Run("Gallop_64x16k", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = intersectInto(small, large, out[:0])
		}
	})
	b.Run("Scalar_2kx2k", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = intersectInto(a, c, out[:0])
		}
	})
	b.Run("Disjoint_2kx2k", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = intersectInto(disjointA, disjointB, out[:0])
		}
	})
}

func BenchmarkLane31DHighlight(b *testing.B) {
	doc := strings.Repeat("The quick brown fox jumps over the lazy dog near the misty harbor village. ", 12)
	ix := NewIndex()
	ix.Add(1, doc)
	q, err := ix.ParseTINQL("fox OR harbor OR village")
	if err != nil {
		b.Fatal(err)
	}
	opts := HighlightOptions{MaxBytes: 120, ContextBytes: 24, MaxSnippets: 3}
	b.Run("Highlight", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = Highlight(doc, q, opts)
		}
	})
	b.Run("ExtractSnippets", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = ExtractSnippets(doc, q, opts)
		}
	})
}

func BenchmarkLane31DFoldPattern(b *testing.B) {
	b.Run("LowerASCII", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = foldPattern("prefix*wildcard?pattern")
		}
	})
	b.Run("MixedASCII", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = foldPattern("Prefix*WildCard?Pattern")
		}
	})
}

func BenchmarkLane31DMergeTermSets(b *testing.B) {
	a32 := make([]uint64, 24)
	b32 := make([]uint64, 24)
	for i := range a32 {
		a32[i] = uint64(i + 1)
		b32[i] = uint64(i + 13)
	}
	a128 := make([]uint64, 80)
	b128 := make([]uint64, 80)
	for i := range a128 {
		a128[i] = uint64(i + 1)
		b128[i] = uint64(i + 41)
	}
	b.Run("n=48", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = mergeTermSets(a32, b32)
		}
	})
	b.Run("n=160", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = mergeTermSets(a128, b128)
		}
	})
}

func BenchmarkLane31DWandMultiTerm(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 20000; i++ {
		var sb strings.Builder
		sb.WriteString("background filler tokens")
		if i%3 == 0 {
			sb.WriteString(" alpha")
		}
		if i%7 == 0 {
			sb.WriteString(" beta")
		}
		if i%19 == 0 {
			sb.WriteString(" gamma")
		}
		if i%97 == 0 {
			sb.WriteString(" delta")
		}
		if i == 19100 || i == 11111 || i == 4001 {
			sb.WriteString(" delta delta delta delta")
		}
		ix.Add(DocID(i+1), sb.String())
	}
	q, err := ix.ParseTINQL("alpha OR beta OR gamma OR delta")
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Open", func(b *testing.B) {
		out := make([]Scored, 0, 16)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = ix.Score(q, 10, out[:0])
		}
	})
	ix.Seal()
	b.Run("Sealed", func(b *testing.B) {
		out := make([]Scored, 0, 16)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = ix.Score(q, 10, out[:0])
		}
	})
}

func BenchmarkLane31DScoreAndMulti(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 20000; i++ {
		var sb strings.Builder
		sb.WriteString("common shared text")
		if i%2 == 0 {
			sb.WriteString(" broad")
		}
		if i%5 == 0 {
			sb.WriteString(" mid")
		}
		if i%250 == 0 {
			sb.WriteString(" rare")
		}
		ix.Add(DocID(i+1), sb.String())
	}
	q, err := ix.ParseTINQL("broad AND mid AND rare")
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Open", func(b *testing.B) {
		out := make([]Scored, 0, 16)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = ix.Score(q, 10, out[:0])
		}
	})
	ix.Seal()
	b.Run("Sealed", func(b *testing.B) {
		out := make([]Scored, 0, 16)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out = ix.Score(q, 10, out[:0])
		}
	})
}

func BenchmarkLane31DUnpackWidths(b *testing.B) {
	rng := rand.New(rand.NewPCG(7, 13))
	var dst [sealedBlockRows]uint32
	for _, w := range []uint8{0, 2, 4, 8, 16, 20, 24} {
		var mask uint32
		if w > 0 {
			mask = (uint32(1) << w) - 1
		}
		vals := make([]uint32, sealedBlockRows)
		for i := range vals {
			vals[i] = rng.Uint32() & mask
		}
		words := packAppend(vals, w, nil)
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				unpackBlock(words, 0, w, sealedBlockRows, dst[:])
			}
		})
	}
}
