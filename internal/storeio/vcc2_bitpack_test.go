package storeio

import (
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
)

func unpackU16LEOracle(dst []uint16, src []byte, bw uint8) {
	if bw == 0 {
		clear(dst)
		return
	}
	mask := (uint64(1) << uint(bw)) - 1
	var bitPos uint
	for i := range dst {
		var v uint64
		for b := uint(0); b < uint(bw); b++ {
			pos := bitPos + b
			if (src[pos>>3]>>(pos&7))&1 != 0 {
				v |= 1 << b
			}
		}
		dst[i] = uint16(v & mask)
		bitPos += uint(bw)
	}
}

func TestVCC2UnpackU16LEParity(t *testing.T) {
	rng := rand.New(rand.NewSource(3507))
	lengths := []int{0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 129, 513}
	for bw := uint8(0); bw <= 16; bw++ {
		limit := 1 << bw
		for _, n := range lengths {
			vals := make([]uint16, n)
			for i := range vals {
				vals[i] = uint16(rng.Intn(limit))
			}
			packed := make([]byte, (n*int(bw)+7)/8)
			packU16LE(packed, vals, bw)
			got := make([]uint16, n)
			for i := range got {
				got[i] = 0xdead
			}
			want := make([]uint16, n)
			unpackU16LE(got, packed, bw)
			unpackU16LEOracle(want, packed, bw)
			for i := range n {
				if got[i] != want[i] || (bw > 0 && got[i] != vals[i]) {
					t.Fatalf("bw=%d n=%d i=%d: got=%d want=%d orig=%d", bw, n, i, got[i], want[i], vals[i])
				}
			}
		}
	}
}

func TestVCC2CheckBelowBoundaries(t *testing.T) {
	byteLimits := []int{0, 1, 2, 63, 64, 127, 128, 129, 200, 254, 255, 256, 300}
	lengths := []int{0, 1, 7, 8, 9, 15, 16, 31, 33}
	for _, limit := range byteLimits {
		for _, n := range lengths {
			buf := make([]byte, n)
			if limit > 0 {
				fill := byte(min(limit-1, 255))
				for i := range buf {
					buf[i] = fill
				}
			}
			if got := vcc2CheckBytesBelow(buf, limit); !got && (limit > 0 || n == 0) {
				t.Fatalf("bytes all-valid failed: limit=%d n=%d", limit, n)
			}
			if limit >= 0 && limit < 256 && n > 0 {
				for _, pos := range []int{0, n / 2, n - 1} {
					saved := buf[pos]
					buf[pos] = byte(limit)
					if vcc2CheckBytesBelow(buf, limit) {
						t.Fatalf("bytes invalid accepted: limit=%d n=%d pos=%d", limit, n, pos)
					}
					buf[pos] = 255
					if vcc2CheckBytesBelow(buf, limit) {
						t.Fatalf("bytes 255 accepted: limit=%d n=%d pos=%d", limit, n, pos)
					}
					buf[pos] = saved
				}
			}
		}
	}

	u16Limits := []int{0, 1, 2, 255, 256, 32767, 32768, 32769, 65534, 65535, 65536, 70000}
	for _, limit := range u16Limits {
		for _, n := range lengths {
			buf := make([]uint16, n)
			if limit > 0 {
				fill := uint16(min(limit-1, 65535))
				for i := range buf {
					buf[i] = fill
				}
			}
			if got := vcc2CheckU16Below(buf, limit); !got && (limit > 0 || n == 0) {
				t.Fatalf("u16 all-valid failed: limit=%d n=%d", limit, n)
			}
			if limit >= 0 && limit < 65536 && n > 0 {
				for _, pos := range []int{0, n / 2, n - 1} {
					saved := buf[pos]
					buf[pos] = uint16(limit)
					if vcc2CheckU16Below(buf, limit) {
						t.Fatalf("u16 invalid accepted: limit=%d n=%d pos=%d", limit, n, pos)
					}
					buf[pos] = 65535
					if vcc2CheckU16Below(buf, limit) {
						t.Fatalf("u16 65535 accepted: limit=%d n=%d pos=%d", limit, n, pos)
					}
					buf[pos] = saved
				}
			}
		}
	}
}

func TestVCC2ApplyAffineDivLoopParity(t *testing.T) {
	divs := []uint32{2, 3, 4, 5, 7, 8, 10, 16, 25, 100, 1000, 99999, (1 << 31) - 1, 1 << 31, math.MaxUint32}
	muls := []int64{-1000000, -100, -7, -1, 0, 1, 7, 100, 1000000, (1 << 20), -(1 << 20), (1 << 20) + 1}
	xs := []int64{
		-(1 << 42) - 5, -(1 << 42), -123456789, -1000, -100, -1, 0, 1, 99, 100, 101, 123456789, 1 << 42, (1 << 42) + 5,
		math.MinInt64 / 2, math.MaxInt64 / 2,
	}
	res := make([]int64, len(xs))
	dst := make([]int64, len(xs))
	for i := range res {
		res[i] = int64(i*3 - 11)
	}
	for _, div := range divs {
		for _, mul := range muls {
			for _, roundHalf := range []bool{false, true} {
				copy(dst, res)
				base := int64(-42)
				vcc2ApplyAffineDivLoop(dst, xs, mul, div, base, roundHalf)
				for i, x := range xs {
					want := vcc2AffinePredictMode(x, mul, div, int64(uint64(base)+uint64(res[i])), roundHalf)
					if dst[i] != want {
						t.Fatalf("div=%d mul=%d round=%v x=%d: got=%d want=%d", div, mul, roundHalf, x, dst[i], want)
					}
				}
			}
		}
	}
}

func BenchmarkVCC2UnpackU16LE(b *testing.B) {
	const n = 4096
	vals := make([]uint16, n)
	for i := range vals {
		vals[i] = uint16(i)
	}
	for _, tc := range []struct {
		name string
		bw   uint8
	}{
		{"bw4", 4},
		{"bw8", 8},
		{"bw10", 10},
		{"bw16", 16},
	} {
		src := make([]byte, (n*int(tc.bw)+7)/8)
		mask := uint16((1 << tc.bw) - 1)
		if tc.bw == 16 {
			mask = 0xffff
		}
		for i := range vals {
			vals[i] = uint16(i) & mask
		}
		packU16LE(src, vals, tc.bw)
		dst := make([]uint16, n)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(n * 2)
			for range b.N {
				unpackU16LE(dst, src, tc.bw)
			}
		})
	}
}

func BenchmarkVCC2CheckBytesBelow(b *testing.B) {
	buf := make([]byte, 4096)
	for i := range buf {
		buf[i] = byte(i % 120)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(buf)))
	for range b.N {
		if !vcc2CheckBytesBelow(buf, 128) {
			b.Fatal("unexpected false")
		}
	}
}

func BenchmarkVCC2CopyU16LE(b *testing.B) {
	const n = 4096
	src := make([]byte, n*2)
	for i := range n {
		binary.LittleEndian.PutUint16(src[i*2:], uint16(i))
	}
	dst := make([]uint16, n)
	b.ReportAllocs()
	b.SetBytes(int64(len(src)))
	for range b.N {
		unpackU16LE(dst, src, 16)
	}
}
