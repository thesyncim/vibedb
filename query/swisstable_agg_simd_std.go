//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package query

import (
	"encoding/binary"
	"math/bits"
)

const swissUseSparseSWAR = true

func swissMatchH2(ctrl *[16]byte, h2 byte) uint16 {
	return swissMatchH2SWAR(ctrl, h2)
}

func swissMatchEmpty(ctrl *[16]byte) uint16 {
	return swissMatchEmptySWAR(ctrl)
}

func swissHasEmpty(ctrl *[16]byte) bool {
	u0 := binary.LittleEndian.Uint64(ctrl[0:8])
	u1 := binary.LittleEndian.Uint64(ctrl[8:16])
	return ((u0 | u1) & swissSWARHighs) != 0
}

func swissFirstEmpty(ctrl *[16]byte) (int, bool) {
	if m0 := binary.LittleEndian.Uint64(ctrl[0:8]) & swissSWARHighs; m0 != 0 {
		return bits.TrailingZeros64(m0) >> 3, true
	}
	if m1 := binary.LittleEndian.Uint64(ctrl[8:16]) & swissSWARHighs; m1 != 0 {
		return 8 + bits.TrailingZeros64(m1)>>3, true
	}
	return 0, false
}
