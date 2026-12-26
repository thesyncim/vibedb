//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package sql

import (
	"math/bits"
	"simd/archsimd"
)

const simdLexEnabled = true

var (
	skipSpaceImpl  = skipSpaceScalar
	scanIdentImpl  = scanIdentScalar
	scanDigitsImpl = scanDigitsScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	skipSpaceImpl = skipSpaceAVX2
	scanIdentImpl = scanIdentAVX2
	scanDigitsImpl = scanDigitsAVX2
}

func skipSpaceSIMD(src string, i int) int  { return skipSpaceImpl(src, i) }
func scanIdentSIMD(src string, i int) int  { return scanIdentImpl(src, i) }
func scanDigitsSIMD(src string, i int) int { return scanDigitsImpl(src, i) }

func skipSpaceAVX2(src string, i int) int {
	n := len(src)
	if n-i < 32 {
		return skipSpaceScalar(src, i)
	}
	vSpace := archsimd.BroadcastUint8x32(' ')
	vNine := archsimd.BroadcastUint8x32(0x09)
	vRange := archsimd.BroadcastUint8x32(0x05)
	var blk [32]uint8
	for n-i >= 32 {
		copy(blk[:], src[i:])
		v := archsimd.LoadUint8x32Array(&blk)
		m := ^v.Equal(vSpace).Or(v.Sub(vNine).Less(vRange)).ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return skipSpaceScalar(src, i)
}

func scanIdentAVX2(src string, i int) int {
	n := len(src)
	if n-i < 32 {
		return scanIdentScalar(src, i)
	}
	vFold := archsimd.BroadcastUint8x32(0x20)
	vA := archsimd.BroadcastUint8x32('a')
	vAlphaRange := archsimd.BroadcastUint8x32(26)
	vZero := archsimd.BroadcastUint8x32('0')
	vDigitRange := archsimd.BroadcastUint8x32(10)
	vUnder := archsimd.BroadcastUint8x32('_')
	vHigh := archsimd.BroadcastUint8x32(0x7f)
	var blk [32]uint8
	for n-i >= 32 {
		copy(blk[:], src[i:])
		v := archsimd.LoadUint8x32Array(&blk)
		isAlpha := v.Or(vFold).Sub(vA).Less(vAlphaRange)
		isDig := v.Sub(vZero).Less(vDigitRange)
		isOther := v.Equal(vUnder).Or(v.Greater(vHigh))
		m := ^isAlpha.Or(isDig).Or(isOther).ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return scanIdentScalar(src, i)
}

func scanDigitsAVX2(src string, i int) int {
	n := len(src)
	if n-i < 32 {
		return scanDigitsScalar(src, i)
	}
	vZero := archsimd.BroadcastUint8x32('0')
	vRange := archsimd.BroadcastUint8x32(10)
	var blk [32]uint8
	for n-i >= 32 {
		copy(blk[:], src[i:])
		v := archsimd.LoadUint8x32Array(&blk)
		m := ^v.Sub(vZero).Less(vRange).ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return scanDigitsScalar(src, i)
}
