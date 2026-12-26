package filterset

import (
	"encoding/binary"
	"math/rand"
	"slices"
	"testing"
)

func TestFilterSetSIMDEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 63, 64, 127, 1024, 4097}
	for _, n := range lengths {
		a := make([]uint64, n)
		b := make([]uint64, n)
		for i := range n {
			a[i] = rng.Uint64()
			b[i] = rng.Uint64()
		}
		dstRef := make([]uint64, n)
		dstGot := make([]uint64, n)

		// AND
		popRef := andWordsScalar(dstRef, a, b)
		popGot := andWordsImpl(dstGot, a, b)
		if popGot != popRef || !slices.Equal(dstGot, dstRef) {
			t.Fatalf("len=%d and mismatch: pop %d vs %d", n, popGot, popRef)
		}
		// AND aliasing dst == a
		copy(dstGot, a)
		if p := andWordsImpl(dstGot, dstGot, b); p != popRef || !slices.Equal(dstGot, dstRef) {
			t.Fatalf("len=%d and alias mismatch: pop %d vs %d", n, p, popRef)
		}

		// OR
		popRef = orWordsCommonScalar(dstRef, a, b)
		popGot = orWordsCommonImpl(dstGot, a, b)
		if popGot != popRef || !slices.Equal(dstGot, dstRef) {
			t.Fatalf("len=%d or mismatch: pop %d vs %d", n, popGot, popRef)
		}

		// ANDNOT
		popRef = andNotCommonScalar(dstRef, a, b)
		popGot = andNotCommonImpl(dstGot, a, b)
		if popGot != popRef || !slices.Equal(dstGot, dstRef) {
			t.Fatalf("len=%d andNot mismatch: pop %d vs %d", n, popGot, popRef)
		}

		// Popcount
		if got, want := popcountWordsImpl(a), popcountWordsScalar(a); got != want {
			t.Fatalf("len=%d popcount %d vs %d", n, got, want)
		}

		// AnyNonZero
		zeros := make([]uint64, n)
		if anyNonZeroImpl(zeros) != anyNonZeroScalar(zeros) {
			t.Fatalf("len=%d anyNonZero zeros mismatch", n)
		}
		if n > 0 {
			zeros[n-1] = 1 << 63
			if !anyNonZeroImpl(zeros) {
				t.Fatalf("len=%d anyNonZero tail set returned false", n)
			}
			zeros[n-1] = 0
			zeros[0] = 1
			if !anyNonZeroImpl(zeros) {
				t.Fatalf("len=%d anyNonZero head set returned false", n)
			}
		}

		// Equal
		if !equalWordsImpl(a, a) {
			t.Fatalf("len=%d equal self returned false", n)
		}
		if n > 0 {
			cp := slices.Clone(a)
			cp[n-1] ^= 1
			if equalWordsImpl(a, cp) != equalWordsScalar(a, cp) {
				t.Fatalf("len=%d equal tail diff mismatch", n)
			}
		}
	}
}

func TestFilterSetSIMDZeroAllocs(t *testing.T) {
	const maxOrd = 1024 * 64 // 65,536 docs (1024 words)
	a := New(maxOrd)
	b := New(maxOrd)
	dst := New(maxOrd)
	for i := uint32(0); i < maxOrd; i += 3 {
		a.Set(i)
	}
	for i := uint32(0); i < maxOrd; i += 5 {
		b.Set(i)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		AndInto(dst, a, b)
		OrInto(dst, a, b)
		AndNotInto(dst, a, b)
		AndNotWordsInto(dst, a, b.Words())
		_ = dst.Recount()
		_ = dst.AnyInWordRange(0, dst.WordCount())
		_ = a.Equal(b)
	}); allocs != 0 {
		t.Fatalf("FilterSet SIMD ops allocated %.2f", allocs)
	}
}

func FuzzFilterSetSIMD(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8}, []byte{8, 7, 6, 5, 4, 3, 2, 1})
	f.Add([]byte{}, []byte{})
	f.Add(make([]byte, 128), make([]byte, 128))
	f.Fuzz(func(t *testing.T, ab, bb []byte) {
		n := len(ab)
		if len(bb) < n {
			n = len(bb)
		}
		n /= 8
		a := make([]uint64, n)
		b := make([]uint64, n)
		for i := range n {
			a[i] = binary.LittleEndian.Uint64(ab[i*8:])
			b[i] = binary.LittleEndian.Uint64(bb[i*8:])
		}
		dstRef := make([]uint64, n)
		dstGot := make([]uint64, n)
		if andWordsImpl(dstGot, a, b) != andWordsScalar(dstRef, a, b) || !slices.Equal(dstGot, dstRef) {
			t.Fatal("and mismatch")
		}
		if orWordsCommonImpl(dstGot, a, b) != orWordsCommonScalar(dstRef, a, b) || !slices.Equal(dstGot, dstRef) {
			t.Fatal("or mismatch")
		}
		if andNotCommonImpl(dstGot, a, b) != andNotCommonScalar(dstRef, a, b) || !slices.Equal(dstGot, dstRef) {
			t.Fatal("andNot mismatch")
		}
		if popcountWordsImpl(a) != popcountWordsScalar(a) {
			t.Fatal("popcount mismatch")
		}
		if anyNonZeroImpl(a) != anyNonZeroScalar(a) {
			t.Fatal("anyNonZero mismatch")
		}
		if equalWordsImpl(a, b) != equalWordsScalar(a, b) {
			t.Fatal("equal mismatch")
		}
	})
}

func BenchmarkFilterSetSIMD(b *testing.B) {
	const words = 16384 // 1M docs = 128 KiB per bitset
	rng := rand.New(rand.NewSource(99))
	a := make([]uint64, words)
	c := make([]uint64, words)
	dst := make([]uint64, words)
	zeros := make([]uint64, words)
	for i := range words {
		a[i] = rng.Uint64()
		c[i] = rng.Uint64()
	}
	bytes := int64(words * 8)

	b.Run("and_1M_scalar", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			_ = andWordsScalar(dst, a, c)
		}
	})
	b.Run("and_1M_impl", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			_ = andWordsImpl(dst, a, c)
		}
	})
	b.Run("or_1M_scalar", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			_ = orWordsCommonScalar(dst, a, c)
		}
	})
	b.Run("or_1M_impl", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			_ = orWordsCommonImpl(dst, a, c)
		}
	})
	b.Run("andnot_1M_scalar", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			_ = andNotCommonScalar(dst, a, c)
		}
	})
	b.Run("andnot_1M_impl", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			_ = andNotCommonImpl(dst, a, c)
		}
	})
	b.Run("anynonzero_1M_empty_scalar", func(b *testing.B) {
		b.SetBytes(bytes)
		b.ReportAllocs()
		for range b.N {
			if anyNonZeroScalar(zeros) {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("anynonzero_1M_empty_impl", func(b *testing.B) {
		b.SetBytes(bytes)
		b.ReportAllocs()
		for range b.N {
			if anyNonZeroImpl(zeros) {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("equal_1M_scalar", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			if !equalWordsScalar(a, a) {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("equal_1M_impl", func(b *testing.B) {
		b.SetBytes(bytes * 2)
		b.ReportAllocs()
		for range b.N {
			if !equalWordsImpl(a, a) {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("popcount_1M_scalar", func(b *testing.B) {
		b.SetBytes(bytes)
		b.ReportAllocs()
		for range b.N {
			_ = popcountWordsScalar(a)
		}
	})
	b.Run("popcount_1M_impl", func(b *testing.B) {
		b.SetBytes(bytes)
		b.ReportAllocs()
		for range b.N {
			_ = popcountWordsImpl(a)
		}
	})
}
