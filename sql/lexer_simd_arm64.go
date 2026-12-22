//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package sql

import (
	"math/bits"
	"simd/archsimd"
)

const simdLexEnabled = true

func skipSpaceSIMD(src string, i int) int {
	n := len(src)
	if n-i < 16 {
		return skipSpaceScalar(src, i)
	}
	vSpace := archsimd.BroadcastUint8x16(' ')
	vNine := archsimd.BroadcastUint8x16(0x09)
	vRange := archsimd.BroadcastUint8x16(0x05) // 0x09..0x0d inclusive: (v - 0x09) < 5
	var blk [16]uint8
	for n-i >= 16 {
		copy(blk[:], src[i:])
		v := archsimd.LoadUint8x16Array(&blk)
		isWS := v.Equal(vSpace).Or(v.Sub(vNine).Less(vRange))
		w := isWS.ToInt8x16().ToBits().ReshapeToUint64s()
		if lo := ^w.GetElem(0); lo != 0 {
			return i + bits.TrailingZeros64(lo)/8
		}
		if hi := ^w.GetElem(1); hi != 0 {
			return i + 8 + bits.TrailingZeros64(hi)/8
		}
		i += 16
	}
	return skipSpaceScalar(src, i)
}

func scanIdentSIMD(src string, i int) int {
	n := len(src)
	if n-i < 16 {
		return scanIdentScalar(src, i)
	}
	vFold := archsimd.BroadcastUint8x16(0x20)
	vA := archsimd.BroadcastUint8x16('a')
	vAlphaRange := archsimd.BroadcastUint8x16(26)
	vZero := archsimd.BroadcastUint8x16('0')
	vDigitRange := archsimd.BroadcastUint8x16(10)
	vUnder := archsimd.BroadcastUint8x16('_')
	vHigh := archsimd.BroadcastUint8x16(0x7f) // v > 0x7f iff v >= 0x80
	var blk [16]uint8
	for n-i >= 16 {
		copy(blk[:], src[i:])
		v := archsimd.LoadUint8x16Array(&blk)
		isAlpha := v.Or(vFold).Sub(vA).Less(vAlphaRange)
		isDig := v.Sub(vZero).Less(vDigitRange)
		isOther := v.Equal(vUnder).Or(v.Greater(vHigh))
		isID := isAlpha.Or(isDig).Or(isOther)
		w := isID.ToInt8x16().ToBits().ReshapeToUint64s()
		if lo := ^w.GetElem(0); lo != 0 {
			return i + bits.TrailingZeros64(lo)/8
		}
		if hi := ^w.GetElem(1); hi != 0 {
			return i + 8 + bits.TrailingZeros64(hi)/8
		}
		i += 16
	}
	return scanIdentScalar(src, i)
}

func scanDigitsSIMD(src string, i int) int {
	n := len(src)
	if n-i < 16 {
		return scanDigitsScalar(src, i)
	}
	vZero := archsimd.BroadcastUint8x16('0')
	vRange := archsimd.BroadcastUint8x16(10)
	var blk [16]uint8
	for n-i >= 16 {
		copy(blk[:], src[i:])
		v := archsimd.LoadUint8x16Array(&blk)
		isDig := v.Sub(vZero).Less(vRange)
		w := isDig.ToInt8x16().ToBits().ReshapeToUint64s()
		if lo := ^w.GetElem(0); lo != 0 {
			return i + bits.TrailingZeros64(lo)/8
		}
		if hi := ^w.GetElem(1); hi != 0 {
			return i + 8 + bits.TrailingZeros64(hi)/8
		}
		i += 16
	}
	return scanDigitsScalar(src, i)
}
