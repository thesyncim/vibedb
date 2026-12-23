//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package sqlfunc

import (
	"math/bits"
	"simd/archsimd"
)

var (
	findJSONEscapeImpl   = findJSONEscapeNEON
	findQuoteOrSlashImpl = findQuoteOrSlashNEON
	findNonASCIIImpl     = findNonASCIINEON
)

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

func findJSONEscapeNEON(b []byte) int {
	n := len(b)
	if n < 16 {
		return findJSONEscapeScalar(b)
	}
	vCtrl := archsimd.BroadcastUint8x16(0x20)
	vQuote := archsimd.BroadcastUint8x16('"')
	vBack := archsimd.BroadcastUint8x16('\\')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))
		m0 := v0.Less(vCtrl).Or(v0.Equal(vQuote)).Or(v0.Equal(vBack))
		m1 := v1.Less(vCtrl).Or(v1.Equal(vQuote)).Or(v1.Equal(vBack))
		m2 := v2.Less(vCtrl).Or(v2.Equal(vQuote)).Or(v2.Equal(vBack))
		m3 := v3.Less(vCtrl).Or(v3.Equal(vQuote)).Or(v3.Equal(vBack))
		if m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReduceMax() != 0 {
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
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		m := v.Less(vCtrl).Or(v.Equal(vQuote)).Or(v.Equal(vBack))
		if p := maskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findJSONEscapeScalar(b[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}

func findQuoteOrSlashNEON(b []byte) int {
	n := len(b)
	if n < 16 {
		return findQuoteOrSlashScalar(b)
	}
	vQuote := archsimd.BroadcastUint8x16('"')
	vBack := archsimd.BroadcastUint8x16('\\')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))
		m0 := v0.Equal(vQuote).Or(v0.Equal(vBack))
		m1 := v1.Equal(vQuote).Or(v1.Equal(vBack))
		m2 := v2.Equal(vQuote).Or(v2.Equal(vBack))
		m3 := v3.Equal(vQuote).Or(v3.Equal(vBack))
		if m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReduceMax() != 0 {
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
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		m := v.Equal(vQuote).Or(v.Equal(vBack))
		if p := maskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findQuoteOrSlashScalar(b[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}

func findNonASCIINEON(b []byte) int {
	n := len(b)
	if n < 16 {
		return findNonASCIIScalar(b)
	}
	vHigh := archsimd.BroadcastUint8x16(0x80)
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))
		if v0.Or(v1).Or(v2).Or(v3).GreaterEqual(vHigh).ToInt8x16().ToBits().ReduceMax() != 0 {
			if p := maskFirstByte(v0.GreaterEqual(vHigh)); p >= 0 {
				return i + p
			}
			if p := maskFirstByte(v1.GreaterEqual(vHigh)); p >= 0 {
				return i + 16 + p
			}
			if p := maskFirstByte(v2.GreaterEqual(vHigh)); p >= 0 {
				return i + 32 + p
			}
			return i + 48 + maskFirstByte(v3.GreaterEqual(vHigh))
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		if p := maskFirstByte(v.GreaterEqual(vHigh)); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findNonASCIIScalar(b[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}
