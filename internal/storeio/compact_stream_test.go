package storeio

import (
	"math/rand"
	"testing"
)

func naiveCountPacked(data []byte, count, width int, fn func(uint64) bool) int {
	n := 0
	for i := range count {
		if fn(compactReadBits(data, i*width, width)) {
			n++
		}
	}
	return n
}

func TestCompactStreamSWARParityAndEdgeCases(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	counts := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 129}
	widths := []struct {
		w     int
		eqFn  func([]byte, int, uint64) int
		ltFn  func([]byte, int, uint64) int
		btwFn func([]byte, int, uint64, uint64) int
		edges []uint64
	}{
		{7, countCompactPacked7EqualScalar, countCompactPacked7LessScalar, countCompactPacked7BetweenScalar, []uint64{0, 1, 0x3f, 0x40, 0x7e, 0x7f, 0x80, 0xffff}},
		{8, countCompactPacked8EqualScalar, countCompactPacked8LessScalar, countCompactPacked8BetweenScalar, []uint64{0, 1, 0x7f, 0x80, 0xfe, 0xff, 0x100, 0xffff}},
		{10, countCompactPacked10EqualScalar, countCompactPacked10LessScalar, countCompactPacked10BetweenScalar, []uint64{0, 1, 0x1ff, 0x200, 0x3fe, 0x3ff, 0x400, 0xffff}},
		{16, countCompactPacked16EqualScalar, countCompactPacked16LessScalar, countCompactPacked16BetweenScalar, []uint64{0, 1, 0x7fff, 0x8000, 0xfffe, 0xffff, 0x10000, 1 << 32}},
	}
	for _, spec := range widths {
		mask := uint64(1)<<spec.w - 1
		for _, count := range counts {
			buf := make([]byte, (count*spec.w+7)/8)
			for i := range count {
				var v uint64
				switch i % 7 {
				case 0:
					v = 0
				case 1:
					v = mask
				case 2:
					v = 1 << (spec.w - 1)
				case 3:
					v = (1 << (spec.w - 1)) - 1
				default:
					v = uint64(rng.Int63()) & mask
				}
				compactPutBits(buf, i*spec.w, spec.w, v)
			}
			for _, x := range spec.edges {
				wantEq := naiveCountPacked(buf, count, spec.w, func(v uint64) bool { return v == x })
				if got := spec.eqFn(buf, count, x); got != wantEq {
					t.Fatalf("w=%d count=%d eq(%d): got=%d want=%d", spec.w, count, x, got, wantEq)
				}
				wantLt := naiveCountPacked(buf, count, spec.w, func(v uint64) bool { return v < x })
				if got := spec.ltFn(buf, count, x); got != wantLt {
					t.Fatalf("w=%d count=%d lt(%d): got=%d want=%d", spec.w, count, x, got, wantLt)
				}
				for _, y := range spec.edges {
					wantBtw := naiveCountPacked(buf, count, spec.w, func(v uint64) bool { return v >= x && v < y })
					if got := spec.btwFn(buf, count, x, y); got != wantBtw {
						t.Fatalf("w=%d count=%d btw(%d,%d): got=%d want=%d", spec.w, count, x, y, got, wantBtw)
					}
				}
			}
		}
	}
}

func TestCompactReadPutBitsEdgeWidths(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for _, bufLen := range []int{8, 9, 16, 32} {
		for width := 0; width <= 64; width++ {
			mask := ^uint64(0)
			if width < 64 {
				mask = (uint64(1) << width) - 1
			}
			for bit := 0; bit+width <= bufLen*8; bit += 3 {
				buf := make([]byte, bufLen)
				want := rng.Uint64() & mask
				compactPutBits(buf, bit, width, want)
				if got := compactReadBits(buf, bit, width); got != want {
					t.Fatalf("bufLen=%d width=%d bit=%d: got=%#x want=%#x", bufLen, width, bit, got, want)
				}
			}
		}
	}
}

func TestCompactPacked4MaxBelowAndUnpackParity(t *testing.T) {
	var data [32]byte
	for count := 0; count <= 64; count++ {
		for i := range len(data) {
			data[i] = byte((i*3)%16 | ((i*5)%16)<<4)
		}
		for limit := 0; limit <= 17; limit++ {
			want := true
			for i := range count {
				if int(compactReadBits(data[:], i*4, 4)) >= limit {
					want = false
					break
				}
			}
			if got := compactPacked4MaxBelowScalar(data[:], count, limit); got != want {
				t.Fatalf("packed4MaxBelow count=%d limit=%d: got=%v want=%v", count, limit, got, want)
			}
		}
	}
	var src16 [16]uint8
	for i := range src16 {
		src16[i] = byte(i*17 + 3)
	}
	var u7 [16]uint16
	compactUnpackPacked7x16Scalar(&u7, &src16)
	for i := range 16 {
		if want := uint16(compactReadBits(src16[:], i*7, 7)); u7[i] != want {
			t.Fatalf("unpack7[%d]: got=%d want=%d", i, u7[i], want)
		}
	}
	var src40 [40]uint8
	for i := range src40 {
		src40[i] = byte(i*29 + 7)
	}
	var u10 [32]uint16
	compactUnpackPacked10x32Scalar(&u10, &src40)
	for i := range 32 {
		if want := uint16(compactReadBits(src40[:], i*10, 10)); u10[i] != want {
			t.Fatalf("unpack10[%d]: got=%d want=%d", i, u10[i], want)
		}
	}
}

func TestCompactStreamHotPathsZeroAllocs(t *testing.T) {
	buf := make([]byte, 8192)
	var ubuf [16]byte
	var u7 [16]uint16
	var u10 [32]uint16
	var src16 [16]uint8
	var src40 [40]uint8
	if a := testing.AllocsPerRun(100, func() {
		_ = countCompactPacked7EqualScalar(buf, 4096, 42)
		_ = countCompactPacked7LessScalar(buf, 4096, 42)
		_ = countCompactPacked7BetweenScalar(buf, 4096, 10, 42)
		_ = countCompactPacked8EqualScalar(buf, 4096, 42)
		_ = countCompactPacked10EqualScalar(buf, 4096, 42)
		_ = countCompactPacked10BetweenScalar(buf, 4096, 10, 42)
		_ = countCompactPacked16EqualScalar(buf, 4096, 42)
		_ = countCompactPacked16BetweenScalar(buf, 4096, 10, 42)
		_ = compactPacked4MaxBelowScalar(buf, 4096, 15)
		compactPutBits(buf, 13, 19, 0x12345)
		_ = compactReadBits(buf, 13, 19)
		compactUnpackPacked7x16Scalar(&u7, &src16)
		compactUnpackPacked10x32Scalar(&u10, &src40)
		enc := appendCompactUvarint(ubuf[:0], 42)
		_, _, _ = readCompactUvarint(enc)
	}); a != 0 {
		t.Fatalf("compact stream hot paths allocated %v times warm, want 0", a)
	}
}

func BenchmarkCompactPacked7BetweenScalar4096(b *testing.B) {
	const count = 4096
	buf := make([]byte, (count*7+7)/8)
	for i := range count {
		compactPutBits(buf, i*7, 7, uint64(i%128))
	}
	b.ResetTimer()
	var sink int
	for range b.N {
		sink += countCompactPacked7BetweenScalar(buf, count, 20, 80)
	}
	if sink == 0 {
		b.Fatal("empty sink")
	}
}

func BenchmarkCompactPacked8EqualScalar4096(b *testing.B) {
	const count = 4096
	buf := make([]byte, count)
	for i := range count {
		buf[i] = byte(i)
	}
	b.ResetTimer()
	var sink int
	for range b.N {
		sink += countCompactPacked8EqualScalar(buf, count, 42)
	}
	if sink == 0 {
		b.Fatal("empty sink")
	}
}

func BenchmarkCompactPacked16EqualScalar4096(b *testing.B) {
	const count = 4096
	buf := make([]byte, count*2)
	for i := range count {
		compactPutBits(buf, i*16, 16, uint64(i))
	}
	b.ResetTimer()
	var sink int
	for range b.N {
		sink += countCompactPacked16EqualScalar(buf, count, 42)
	}
	if sink == 0 {
		b.Fatal("empty sink")
	}
}

func BenchmarkCompactPacked4MaxBelow4096(b *testing.B) {
	const count = 4096
	buf := make([]byte, count/2)
	for i := range buf {
		buf[i] = byte((i % 10) | ((i+3)%10)<<4)
	}
	b.ResetTimer()
	for range b.N {
		if !compactPacked4MaxBelowScalar(buf, count, 15) {
			b.Fatal("expected true")
		}
	}
}

func BenchmarkCompactReadPutBits19(b *testing.B) {
	buf := make([]byte, 1024)
	b.ResetTimer()
	var sink uint64
	for i := range b.N {
		bit := (i & 255) * 19
		compactPutBits(buf, bit, 19, uint64(i+1))
		sink += compactReadBits(buf, bit, 19)
	}
	if sink == 0 {
		b.Fatal("empty sink")
	}
}
