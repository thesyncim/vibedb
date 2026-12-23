//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package pgdump

import (
	"math/bits"
	"simd/archsimd"
)

var (
	findTabOrSlashImpl       = findTabOrSlashNEON
	findJSONEscapeImpl       = findJSONEscapeNEON
	findQuoteOrSlashImpl     = findQuoteOrSlashNEON
	findCommentSpecialImpl   = findCommentSpecialNEON
	findSQLNormalSpecialImpl = findSQLNormalSpecialNEON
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

func findTabOrSlashNEON(b []byte) (int, bool) {
	n := len(b)
	if n < 16 {
		return findTabOrSlashScalar(b)
	}
	vTab := archsimd.BroadcastUint8x16('\t')
	vSlash := archsimd.BroadcastUint8x16('\\')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))
		m0 := v0.Equal(vTab).Or(v0.Equal(vSlash))
		m1 := v1.Equal(vTab).Or(v1.Equal(vSlash))
		m2 := v2.Equal(vTab).Or(v2.Equal(vSlash))
		m3 := v3.Equal(vTab).Or(v3.Equal(vSlash))
		if m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReduceMax() != 0 {
			var pos int
			if p := maskFirstByte(m0); p >= 0 {
				pos = i + p
			} else if p := maskFirstByte(m1); p >= 0 {
				pos = i + 16 + p
			} else if p := maskFirstByte(m2); p >= 0 {
				pos = i + 32 + p
			} else {
				pos = i + 48 + maskFirstByte(m3)
			}
			return pos, b[pos] == '\\'
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		m := v.Equal(vTab).Or(v.Equal(vSlash))
		if p := maskFirstByte(m); p >= 0 {
			pos := i + p
			return pos, b[pos] == '\\'
		}
		i += 16
	}
	if tail, isSlash := findTabOrSlashScalar(b[i:]); tail >= 0 {
		return i + tail, isSlash
	}
	return -1, false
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
	vQuote := archsimd.BroadcastUint8x16('\'')
	vSlash := archsimd.BroadcastUint8x16('\\')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))
		m0 := v0.Equal(vQuote).Or(v0.Equal(vSlash))
		m1 := v1.Equal(vQuote).Or(v1.Equal(vSlash))
		m2 := v2.Equal(vQuote).Or(v2.Equal(vSlash))
		m3 := v3.Equal(vQuote).Or(v3.Equal(vSlash))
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
		m := v.Equal(vQuote).Or(v.Equal(vSlash))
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

func findCommentSpecialNEON(b []byte) int {
	n := len(b)
	if n < 16 {
		return findCommentSpecialScalar(b)
	}
	vSlash := archsimd.BroadcastUint8x16('/')
	vStar := archsimd.BroadcastUint8x16('*')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))
		m0 := v0.Equal(vSlash).Or(v0.Equal(vStar))
		m1 := v1.Equal(vSlash).Or(v1.Equal(vStar))
		m2 := v2.Equal(vSlash).Or(v2.Equal(vStar))
		m3 := v3.Equal(vSlash).Or(v3.Equal(vStar))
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
		m := v.Equal(vSlash).Or(v.Equal(vStar))
		if p := maskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findCommentSpecialScalar(b[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}

func findSQLNormalSpecialNEON(b []byte) int {
	n := len(b)
	if n < 16 {
		return findSQLNormalSpecialScalar(b)
	}
	vSpace := archsimd.BroadcastUint8x16(0x21)
	vSemi := archsimd.BroadcastUint8x16(';')
	vDash := archsimd.BroadcastUint8x16('-')
	vSlash := archsimd.BroadcastUint8x16('/')
	vSQuote := archsimd.BroadcastUint8x16('\'')
	vDQuote := archsimd.BroadcastUint8x16('"')
	vDollar := archsimd.BroadcastUint8x16('$')
	vCase := archsimd.BroadcastUint8x16(0x20)
	vE := archsimd.BroadcastUint8x16('e')
	i := 0
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		m := v.Less(vSpace).
			Or(v.Equal(vSemi)).
			Or(v.Equal(vDash)).
			Or(v.Equal(vSlash)).
			Or(v.Equal(vSQuote)).
			Or(v.Equal(vDQuote)).
			Or(v.Equal(vDollar)).
			Or(v.Or(vCase).Equal(vE))
		if p := maskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findSQLNormalSpecialScalar(b[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}
