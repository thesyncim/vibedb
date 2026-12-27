//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package textscan

import (
	"math/bits"
	"simd/archsimd"
)

func FindJSONEscape(b []byte) int {
	n := len(b)
	if n < 32 || !archsimd.X86.AVX2() {
		return findJSONEscapeScalar(b)
	}
	vCtrl := archsimd.BroadcastUint8x32(0x20)
	vQuote := archsimd.BroadcastUint8x32('"')
	vBack := archsimd.BroadcastUint8x32('\\')
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		if m := v.Less(vCtrl).Or(v.Equal(vQuote)).Or(v.Equal(vBack)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findJSONEscapeScalar(b[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func FindEither(b []byte, first, second byte) int {
	n := len(b)
	if n < 32 || !archsimd.X86.AVX2() {
		return FindEitherScalar(b, first, second)
	}
	vFirst := archsimd.BroadcastUint8x32(first)
	vSecond := archsimd.BroadcastUint8x32(second)
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		if m := v.Equal(vFirst).Or(v.Equal(vSecond)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := FindEitherScalar(b[i:], first, second); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func FindNonASCII(b []byte) int {
	n := len(b)
	if n < 32 || !archsimd.X86.AVX2() {
		return findNonASCIIScalar(b)
	}
	vHigh := archsimd.BroadcastUint8x32(0x80)
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		if m := v.GreaterEqual(vHigh).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findNonASCIIScalar(b[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}
