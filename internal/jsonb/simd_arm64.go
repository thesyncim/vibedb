//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package jsonb

import (
	"math/bits"
	"simd/archsimd"
	"unicode/utf8"
)

func scanStringPlainLong(s []byte, i int) int {
	n := len(s)
	q := archsimd.BroadcastUint8x16('"')
	bs := archsimd.BroadcastUint8x16('\\')
	sp := archsimd.BroadcastUint8x16(0x20)
	hi := archsimd.BroadcastUint8x16(0x7f)
	for i+16 <= n {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i:]))
		m := v.Equal(q).Or(v.Equal(bs)).Or(v.Less(sp)).Or(v.Greater(hi))
		w := m.ToInt8x16().ToBits().ReshapeToUint64s()
		if lo := w.GetElem(0); lo != 0 {
			return i + bits.TrailingZeros64(lo)/8
		}
		if h := w.GetElem(1); h != 0 {
			return i + 8 + bits.TrailingZeros64(h)/8
		}
		i += 16
	}
	return scanStringPlainScalar(s, i)
}

func scanEscapeLong(s []byte, i int) int {
	n := len(s)
	q := archsimd.BroadcastUint8x16('"')
	bs := archsimd.BroadcastUint8x16('\\')
	sp := archsimd.BroadcastUint8x16(0x20)
	for i+16 <= n {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i:]))
		m := v.Equal(q).Or(v.Equal(bs)).Or(v.Less(sp))
		w := m.ToInt8x16().ToBits().ReshapeToUint64s()
		if lo := w.GetElem(0); lo != 0 {
			return i + bits.TrailingZeros64(lo)/8
		}
		if h := w.GetElem(1); h != 0 {
			return i + 8 + bits.TrailingZeros64(h)/8
		}
		i += 16
	}
	return scanEscapeScalar(s, i)
}

func validStringLong(s []byte) bool {
	n := len(s)
	zero := archsimd.BroadcastUint8x16(0)
	hi := archsimd.BroadcastUint8x16(0x7f)
	i := 0
	for i+16 <= n {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i:]))
		m := v.Equal(zero).Or(v.Greater(hi))
		w := m.ToInt8x16().ToBits().ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			for j := i; j < n; j++ {
				if s[j] == 0 {
					return false
				}
			}
			return utf8.Valid(s[i:])
		}
		i += 16
	}
	return validStringScalar(s[i:])
}

func skipSpaceLong(s []byte, i int) int {
	n := len(s)
	sp := archsimd.BroadcastUint8x16(' ')
	tab := archsimd.BroadcastUint8x16('\t')
	nl := archsimd.BroadcastUint8x16('\n')
	cr := archsimd.BroadcastUint8x16('\r')
	for i+16 <= n {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i:]))
		nonWS := v.Equal(sp).Or(v.Equal(tab)).Or(v.Equal(nl)).Or(v.Equal(cr)).Not()
		w := nonWS.ToInt8x16().ToBits().ReshapeToUint64s()
		if lo := w.GetElem(0); lo != 0 {
			return i + bits.TrailingZeros64(lo)/8
		}
		if h := w.GetElem(1); h != 0 {
			return i + 8 + bits.TrailingZeros64(h)/8
		}
		i += 16
	}
	return skipSpaceScalar(s, i)
}
