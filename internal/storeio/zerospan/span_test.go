package zerospan

import "testing"

func TestPaddingParity(t *testing.T) {
	var buf [4097 + 128]byte
	for off := 1; off <= 64; off++ {
		for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 95, 96, 127, 128, 129, 255, 256, 257, 511, 512, 513, 4095, 4096, 4097} {
			b := buf[off : off+n : off+n]
			buf[off-1], buf[off+n] = 255, 255
			check := func(want int) {
				if got := All(b); got != allScalar(b) || got != (want == n) {
					t.Fatalf("offset %d len %d suffix %d All=%v", off, n, want, got)
				}
				if got := Trailing(b); got != trailingScalar(b) || got != want {
					t.Fatalf("offset %d len %d suffix %d Trailing=%d", off, n, want, got)
				}
			}
			check(n)
			for i := range b {
				if n > 513 && i >= 128 && i < n-128 && i%64 > 1 {
					continue
				}
				b[i] = 1 << uint((off+i)%8)
				check(n - i - 1)
				b[i] = 0
			}
			buf[off-1], buf[off+n] = 0, 0
		}
	}
}

func BenchmarkPadding(b *testing.B) {
	var buf [4097]byte
	data := buf[1:]
	b.Run("AllScalar", func(b *testing.B) {
		for b.Loop() {
			if !allScalar(data) {
				b.Fatal()
			}
		}
	})
	b.Run("All", func(b *testing.B) {
		for b.Loop() {
			if !All(data) {
				b.Fatal()
			}
		}
	})
	data[0] = 1
	b.Run("TrailingScalar", func(b *testing.B) {
		for b.Loop() {
			if trailingScalar(data) != 4095 {
				b.Fatal()
			}
		}
	})
	b.Run("Trailing", func(b *testing.B) {
		for b.Loop() {
			if Trailing(data) != 4095 {
				b.Fatal()
			}
		}
	})
}
