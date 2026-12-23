//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package query

import (
	"math/bits"
	"simd/archsimd"
	"testing"
)

func swissMatchH2NEONToBitsRef(ctrl *[16]byte, h2 byte) uint16 {
	const maskMul = uint64(0x0102040810204080)
	eq := archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(h2))
	w := eq.ToInt8x16().ToBits().ReshapeToUint64s()
	lo := ((w.GetElem(0) & 0x0101010101010101) * maskMul) >> 56
	hi := ((w.GetElem(1) & 0x0101010101010101) * maskMul) >> 56
	return uint16(lo | (hi << 8))
}

func swissMatchEmptyNEONToBitsRef(ctrl *[16]byte) uint16 {
	const maskMul = uint64(0x0102040810204080)
	eq := archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(swissCtrlEmpty))
	w := eq.ToInt8x16().ToBits().ReshapeToUint64s()
	lo := ((w.GetElem(0) & 0x0101010101010101) * maskMul) >> 56
	hi := ((w.GetElem(1) & 0x0101010101010101) * maskMul) >> 56
	return uint16(lo | (hi << 8))
}

func TestSwissMatchARM64VariantsParity(t *testing.T) {
	var ctrl [16]byte
	for mask := range 256 {
		for i := range 16 {
			if (mask & (1 << (i & 7))) != 0 {
				ctrl[i] = 0x2a
			} else {
				ctrl[i] = swissCtrlEmpty
			}
		}
		ctrl[mask&15] = 0x7f
		wantH2 := swissMatchH2SWAR(&ctrl, 0x2a)
		if got := swissMatchH2(&ctrl, 0x2a); got != wantH2 {
			t.Fatalf("mask=%d h2=%#x want=%#x", mask, got, wantH2)
		}
		if got := swissMatchH2NEONToBitsRef(&ctrl, 0x2a); got != wantH2 {
			t.Fatalf("mask=%d ref h2=%#x want=%#x", mask, got, wantH2)
		}
		wantE := swissMatchEmptySWAR(&ctrl)
		if got := swissMatchEmpty(&ctrl); got != wantE {
			t.Fatalf("mask=%d empty=%#x want=%#x", mask, got, wantE)
		}
		if got := swissMatchEmptyNEONToBitsRef(&ctrl); got != wantE {
			t.Fatalf("mask=%d ref empty=%#x want=%#x", mask, got, wantE)
		}
	}
}

func BenchmarkSwissMatchARM64(b *testing.B) {
	var ctrls [64][16]byte
	for i := range ctrls {
		for j := range 16 {
			ctrls[i][j] = byte((i*31 + j*17) & 0x7f)
		}
		if i&1 == 0 {
			ctrls[i][15] = swissCtrlEmpty
		}
		ctrls[i][i&15] = 0x2a
	}
	for _, v := range []struct {
		name string
		fn   func(*[16]byte, byte) uint16
	}{
		{"h2_SWAR", swissMatchH2SWAR},
		{"h2_NEON_ToBits", swissMatchH2NEONToBitsRef},
		{"h2_NEON_WeightsMul", swissMatchH2},
	} {
		b.Run(v.name, func(b *testing.B) {
			var sink uint64
			for i := range b.N {
				sink += uint64(bits.TrailingZeros16(v.fn(&ctrls[i&63], 0x2a)))
			}
			hashSink = sink
		})
	}
	for _, v := range []struct {
		name string
		fn   func(*[16]byte) uint16
	}{
		{"empty_SWAR", swissMatchEmptySWAR},
		{"empty_NEON_ToBits", swissMatchEmptyNEONToBitsRef},
		{"empty_NEON_WeightsMul", swissMatchEmpty},
	} {
		b.Run(v.name, func(b *testing.B) {
			var sink uint64
			for i := range b.N {
				sink += uint64(bits.TrailingZeros16(v.fn(&ctrls[i&63])))
			}
			hashSink = sink
		})
	}
}
