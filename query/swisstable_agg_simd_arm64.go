//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package query

import (
	"math/bits"
	"simd/archsimd"
)

const swissUseSparseSWAR = false

// swissBitWeights maps byte lane i to bit (1 << (i & 7)) so multiplying each
// 64-bit half by 0x0101010101010101 (single-instruction ARM64 immediate) packs
// the 8 lane bits directly into the top byte without an extra AND or 4-op
// MOV/MOVK multiplier constant.
var swissBitWeights = [16]uint8{
	1, 2, 4, 8, 16, 32, 64, 128,
	1, 2, 4, 8, 16, 32, 64, 128,
}

const swissPackByteSumMul = uint64(0x0101010101010101)

func swissMatchH2(ctrl *[16]byte, h2 byte) uint16 {
	w := archsimd.LoadUint8x16Array(&swissBitWeights)
	m := w.Masked(archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(h2)))
	s := m.ReshapeToUint64s()
	lo := (s.GetElem(0) * swissPackByteSumMul) >> 56
	hi := (s.GetElem(1) * swissPackByteSumMul) >> 56
	return uint16(lo | (hi << 8))
}

func swissMatchEmpty(ctrl *[16]byte) uint16 {
	w := archsimd.LoadUint8x16Array(&swissBitWeights)
	m := w.Masked(archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(swissCtrlEmpty)))
	s := m.ReshapeToUint64s()
	lo := (s.GetElem(0) * swissPackByteSumMul) >> 56
	hi := (s.GetElem(1) * swissPackByteSumMul) >> 56
	return uint16(lo | (hi << 8))
}

func swissHasEmpty(ctrl *[16]byte) bool {
	return archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).ReduceMax() >= swissCtrlEmpty
}

func swissFirstEmpty(ctrl *[16]byte) (int, bool) {
	if m := swissMatchEmpty(ctrl); m != 0 {
		return bits.TrailingZeros16(m), true
	}
	return 0, false
}
