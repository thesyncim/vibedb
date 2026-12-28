package bitmap

import "testing"

func BenchmarkDense(b *testing.B) {
	src := make([]uint64, ChunkWords)
	var dst [ChunkWords]uint64
	for i := range src {
		src[i] = 0x5555555555555555 ^ uint64(i)
		dst[i] = ^uint64(i)
	}
	bm := Bitmap{Chunks: []ChunkMeta{{Kind: ChunkBitmap}}, Bitmaps: src}
	a := Arena{Chunks: bm.Chunks, Bitmaps: src}
	b.Run("AndAny", func(b *testing.B) {
		for b.Loop() {
			bm.AndChunkInto(&dst, 0, nil)
		}
	})
	b.Run("AndNot", func(b *testing.B) {
		for b.Loop() {
			bm.AndNotChunkInto(&dst, 0)
		}
	})
	b.Run("Or", func(b *testing.B) {
		for b.Loop() {
			a.OrSpanBitmap(Span{Len: 1}, dst[:])
		}
	})
}

func TestDenseParity(t *testing.T) {
	var src, seed [ChunkWords + 4]uint64
	for i := range src {
		src[i] = uint64(i+1) * 0x9e3779b97f4a7c15
		seed[i] = ^src[i] >> 1
	}
	for off := range 4 {
		s := (*[ChunkWords]uint64)(src[3-off:])
		got, want := seed, seed
		g, w := (*[ChunkWords]uint64)(got[off:]), (*[ChunkWords]uint64)(want[off:])
		if andAny(g, s) != andAnyScalar(w, s) || got != want {
			t.Fatalf("and offset %d", off)
		}
		got, want = seed, seed
		andNot(g, s)
		andNotScalar(w, s)
		if got != want {
			t.Fatalf("andNot offset %d", off)
		}
		for n := 0; n <= ChunkWords; n++ {
			got, want = seed, seed
			orWords(g[:n:n], s[:n:n])
			orWordsScalar(w[:n:n], s[:n:n])
			if got != want {
				t.Fatalf("or offset %d length %d", off, n)
			}
		}
	}
}

func TestDenseSingleSurvivor(t *testing.T) {
	var dst, src [ChunkWords]uint64
	for i := range dst {
		dst[i] = 1 << uint(i%64)
		if andAny(&dst, &src) || dst[i] != 0 {
			t.Fatal(i)
		}
		dst[i] = 1 << uint(i%64)
		src[i] = dst[i]
		if !andAny(&dst, &src) || dst != src {
			t.Fatal(i)
		}
		dst[i], src[i] = 0, 0
	}
}
