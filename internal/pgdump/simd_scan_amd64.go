//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package pgdump

import (
	"math/bits"
	"simd/archsimd"
)

func findSQLNormalSpecial(b []byte) int {
	n := len(b)
	if n < 32 || !archsimd.X86.AVX2() {
		return findSQLNormalSpecialScalar(b)
	}
	vSpace := archsimd.BroadcastUint8x32(0x21)
	vSemi := archsimd.BroadcastUint8x32(';')
	vDash := archsimd.BroadcastUint8x32('-')
	vSlash := archsimd.BroadcastUint8x32('/')
	vSQuote := archsimd.BroadcastUint8x32('\'')
	vDQuote := archsimd.BroadcastUint8x32('"')
	vDollar := archsimd.BroadcastUint8x32('$')
	vCase := archsimd.BroadcastUint8x32(0x20)
	vE := archsimd.BroadcastUint8x32('e')
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		m := v.Less(vSpace).
			Or(v.Equal(vSemi)).
			Or(v.Equal(vDash)).
			Or(v.Equal(vSlash)).
			Or(v.Equal(vSQuote)).
			Or(v.Equal(vDQuote)).
			Or(v.Equal(vDollar)).
			Or(v.Or(vCase).Equal(vE)).
			ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findSQLNormalSpecialScalar(b[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}
