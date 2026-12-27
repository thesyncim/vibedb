//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package pginput

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/textscan"
)

var (
	allBits01Impl               = allBits01Scalar
	allHexASCIIImpl             = allHexASCIIScalar
	findJSONBOutsideSpecialImpl = findJSONBOutsideSpecialScalar
)

func allBits01(s string) bool              { return allBits01Impl(s) }
func allHexASCII(s string) bool            { return allHexASCIIImpl(s) }
func findJSONBOutsideSpecial(s string) int { return findJSONBOutsideSpecialImpl(s) }

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	allBits01Impl = allBits01AVX2
	allHexASCIIImpl = allHexASCIIAVX2
	findJSONBOutsideSpecialImpl = findJSONBOutsideSpecialAVX2
}

func strPtr32(s string, i int) *[32]uint8 {
	return (*[32]uint8)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s)), i))
}

func allBits01AVX2(s string) bool {
	n := len(s)
	if n < 32 {
		return allBits01Scalar(s)
	}
	vMask := archsimd.BroadcastUint8x32(0xfe)
	vZero := archsimd.BroadcastUint8x32('0')
	i := 0
	for n-i >= 32 {
		if archsimd.LoadUint8x32Array(strPtr32(s, i)).And(vMask).Equal(vZero).ToBits() != 0xffffffff {
			archsimd.ClearAVXUpperBits()
			return false
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return allBits01Scalar(s[i:])
}

func allHexASCIIAVX2(s string) bool {
	n := len(s)
	if n < 32 {
		return allHexASCIIScalar(s)
	}
	vZero := archsimd.BroadcastUint8x32('0')
	vTen := archsimd.BroadcastUint8x32(10)
	vCase := archsimd.BroadcastUint8x32(0x20)
	vA := archsimd.BroadcastUint8x32('a')
	vSix := archsimd.BroadcastUint8x32(6)
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array(strPtr32(s, i))
		if v.Sub(vZero).Less(vTen).Or(v.Or(vCase).Sub(vA).Less(vSix)).ToBits() != 0xffffffff {
			archsimd.ClearAVXUpperBits()
			return false
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return allHexASCIIScalar(s[i:])
}

// Keep the vector loads on the string. Converting to []byte for a SIMD
// array load copies the whole input, even when the slice does not escape.
func findQuoteOrSlash(s string) int {
	n := len(s)
	if n < 32 || !archsimd.X86.AVX2() {
		return textscan.FindEitherScalar([]byte(s), '"', '\\')
	}
	vQuote := archsimd.BroadcastUint8x32('"')
	vSlash := archsimd.BroadcastUint8x32('\\')
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array(strPtr32(s, i))
		if m := v.Equal(vQuote).Or(v.Equal(vSlash)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := textscan.FindEitherScalar([]byte(s[i:]), '"', '\\'); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func findJSONBOutsideSpecialAVX2(s string) int {
	n := len(s)
	if n < 32 {
		return findJSONBOutsideSpecialScalar(s)
	}
	vQuote := archsimd.BroadcastUint8x32('"')
	vDash := archsimd.BroadcastUint8x32('-')
	vZero := archsimd.BroadcastUint8x32('0')
	vTen := archsimd.BroadcastUint8x32(10)
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array(strPtr32(s, i))
		if m := v.Equal(vQuote).Or(v.Equal(vDash)).Or(v.Sub(vZero).Less(vTen)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findJSONBOutsideSpecialScalar(s[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}
