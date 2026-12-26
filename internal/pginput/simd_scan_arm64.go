//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package pginput

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

func allBits01(s string) bool              { return allBits01NEON(s) }
func allHexASCII(s string) bool            { return allHexASCIINEON(s) }
func findQuoteOrSlash(s string) int        { return findQuoteOrSlashNEON(s) }
func findJSONBOutsideSpecial(s string) int { return findJSONBOutsideSpecialNEON(s) }

func strPtr16(s string, i int) *[16]uint8 {
	return (*[16]uint8)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s)), i))
}

func maskFirstByte(m archsimd.Mask8x16) int {
	w := m.ToInt8x16().ToBits().ReshapeToUint64s()
	if lo := w.GetElem(0); lo != 0 {
		return bits.TrailingZeros64(lo) >> 3
	}
	if hi := w.GetElem(1); hi != 0 {
		return 8 + (bits.TrailingZeros64(hi) >> 3)
	}
	return -1
}

func allBits01NEON(s string) bool {
	n := len(s)
	if n < 16 {
		return allBits01Scalar(s)
	}
	vMask := archsimd.BroadcastUint8x16(0xfe)
	vZero := archsimd.BroadcastUint8x16('0')
	i := 0
	for n-i >= 64 {
		d0 := archsimd.LoadUint8x16Array(strPtr16(s, i)).And(vMask).Xor(vZero)
		d1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16)).And(vMask).Xor(vZero)
		d2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32)).And(vMask).Xor(vZero)
		d3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48)).And(vMask).Xor(vZero)
		w := d0.Or(d1).Or(d2).Or(d3).ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			return false
		}
		i += 64
	}
	for n-i >= 16 {
		d := archsimd.LoadUint8x16Array(strPtr16(s, i)).And(vMask).Xor(vZero).ReshapeToUint64s()
		if d.GetElem(0)|d.GetElem(1) != 0 {
			return false
		}
		i += 16
	}
	return allBits01Scalar(s[i:])
}

func allHexASCIINEON(s string) bool {
	n := len(s)
	if n < 16 {
		return allHexASCIIScalar(s)
	}
	vZero := archsimd.BroadcastUint8x16('0')
	vTen := archsimd.BroadcastUint8x16(10)
	vCase := archsimd.BroadcastUint8x16(0x20)
	vA := archsimd.BroadcastUint8x16('a')
	vSix := archsimd.BroadcastUint8x16(6)
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array(strPtr16(s, i))
		v1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16))
		v2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32))
		v3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48))
		m0 := v0.Sub(vZero).Less(vTen).Or(v0.Or(vCase).Sub(vA).Less(vSix))
		m1 := v1.Sub(vZero).Less(vTen).Or(v1.Or(vCase).Sub(vA).Less(vSix))
		m2 := v2.Sub(vZero).Less(vTen).Or(v2.Or(vCase).Sub(vA).Less(vSix))
		m3 := v3.Sub(vZero).Less(vTen).Or(v3.Or(vCase).Sub(vA).Less(vSix))
		if m0.And(m1).And(m2).And(m3).ToInt8x16().ToBits().ReduceMin() != 0xff {
			return false
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		m := v.Sub(vZero).Less(vTen).Or(v.Or(vCase).Sub(vA).Less(vSix))
		if m.ToInt8x16().ToBits().ReduceMin() != 0xff {
			return false
		}
		i += 16
	}
	return allHexASCIIScalar(s[i:])
}

func findQuoteOrSlashNEON(s string) int {
	n := len(s)
	if n < 16 {
		return findQuoteOrSlashScalar(s)
	}
	vQuote := archsimd.BroadcastUint8x16('"')
	vSlash := archsimd.BroadcastUint8x16('\\')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array(strPtr16(s, i))
		v1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16))
		v2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32))
		v3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48))
		m0 := v0.Equal(vQuote).Or(v0.Equal(vSlash))
		m1 := v1.Equal(vQuote).Or(v1.Equal(vSlash))
		m2 := v2.Equal(vQuote).Or(v2.Equal(vSlash))
		m3 := v3.Equal(vQuote).Or(v3.Equal(vSlash))
		w := m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			if p := maskFirstByte(m0); p >= 0 {
				return i + p
			}
			if p := maskFirstByte(m1); p >= 0 {
				return i + 16 + p
			}
			if p := maskFirstByte(m2); p >= 0 {
				return i + 32 + p
			}
			return i + 48 + maskFirstByte(m3)
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		m := v.Equal(vQuote).Or(v.Equal(vSlash))
		if p := maskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findQuoteOrSlashScalar(s[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}

func findJSONBOutsideSpecialNEON(s string) int {
	n := len(s)
	if n < 16 {
		return findJSONBOutsideSpecialScalar(s)
	}
	vQuote := archsimd.BroadcastUint8x16('"')
	vDash := archsimd.BroadcastUint8x16('-')
	vZero := archsimd.BroadcastUint8x16('0')
	vTen := archsimd.BroadcastUint8x16(10)
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array(strPtr16(s, i))
		v1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16))
		v2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32))
		v3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48))
		m0 := v0.Equal(vQuote).Or(v0.Equal(vDash)).Or(v0.Sub(vZero).Less(vTen))
		m1 := v1.Equal(vQuote).Or(v1.Equal(vDash)).Or(v1.Sub(vZero).Less(vTen))
		m2 := v2.Equal(vQuote).Or(v2.Equal(vDash)).Or(v2.Sub(vZero).Less(vTen))
		m3 := v3.Equal(vQuote).Or(v3.Equal(vDash)).Or(v3.Sub(vZero).Less(vTen))
		w := m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			if p := maskFirstByte(m0); p >= 0 {
				return i + p
			}
			if p := maskFirstByte(m1); p >= 0 {
				return i + 16 + p
			}
			if p := maskFirstByte(m2); p >= 0 {
				return i + 32 + p
			}
			return i + 48 + maskFirstByte(m3)
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		m := v.Equal(vQuote).Or(v.Equal(vDash)).Or(v.Sub(vZero).Less(vTen))
		if p := maskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findJSONBOutsideSpecialScalar(s[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}
