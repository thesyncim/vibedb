//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package query

import (
	"math/bits"
	"simd/archsimd"
)

const swissUseSparseSWAR = false

func swissMatchH2(ctrl *[16]byte, h2 byte) uint16 {
	return archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(h2)).ToBits()
}

func swissMatchEmpty(ctrl *[16]byte) uint16 {
	return archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(swissCtrlEmpty)).ToBits()
}

func swissHasEmpty(ctrl *[16]byte) bool {
	return swissMatchEmpty(ctrl) != 0
}

func swissFirstEmpty(ctrl *[16]byte) (int, bool) {
	if m := swissMatchEmpty(ctrl); m != 0 {
		return bits.TrailingZeros16(m), true
	}
	return 0, false
}
