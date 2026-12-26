//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package jsonb

import (
	"math/bits"
	"simd/archsimd"
	"unicode/utf8"
)

var hasAVX2 bool

func init() {
	hasAVX2 = archsimd.X86.AVX2()
}

func scanStringPlainLong(s []byte, i int) int {
	n := len(s)
	if !hasAVX2 || n-i < 32 {
		return scanStringPlainScalar(s, i)
	}
	q := archsimd.BroadcastUint8x32('"')
	bs := archsimd.BroadcastUint8x32('\\')
	sp := archsimd.BroadcastUint8x32(0x20)
	hi := archsimd.BroadcastUint8x32(0x7f)
	for i+32 <= n {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(s[i:]))
		m := v.Equal(q).Or(v.Equal(bs)).Or(v.Less(sp)).Or(v.Greater(hi)).ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return scanStringPlainScalar(s, i)
}

func scanEscapeLong(s []byte, i int) int {
	n := len(s)
	if !hasAVX2 || n-i < 32 {
		return scanEscapeScalar(s, i)
	}
	q := archsimd.BroadcastUint8x32('"')
	bs := archsimd.BroadcastUint8x32('\\')
	sp := archsimd.BroadcastUint8x32(0x20)
	for i+32 <= n {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(s[i:]))
		m := v.Equal(q).Or(v.Equal(bs)).Or(v.Less(sp)).ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return scanEscapeScalar(s, i)
}

func validStringLong(s []byte) bool {
	n := len(s)
	if !hasAVX2 || n < 32 {
		return validStringScalar(s)
	}
	zero := archsimd.BroadcastUint8x32(0)
	hi := archsimd.BroadcastUint8x32(0x7f)
	i := 0
	for i+32 <= n {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(s[i:]))
		m := v.Equal(zero).Or(v.Greater(hi)).ToBits()
		if m != 0 {
			for j := i; j < n; j++ {
				if s[j] == 0 {
					archsimd.ClearAVXUpperBits()
					return false
				}
			}
			archsimd.ClearAVXUpperBits()
			return utf8.Valid(s[i:])
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return validStringScalar(s[i:])
}

func skipSpaceLong(s []byte, i int) int {
	n := len(s)
	if !hasAVX2 || n-i < 32 {
		return skipSpaceScalar(s, i)
	}
	sp := archsimd.BroadcastUint8x32(' ')
	tab := archsimd.BroadcastUint8x32('\t')
	nl := archsimd.BroadcastUint8x32('\n')
	cr := archsimd.BroadcastUint8x32('\r')
	for i+32 <= n {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(s[i:]))
		nonWS := v.Equal(sp).Or(v.Equal(tab)).Or(v.Equal(nl)).Or(v.Equal(cr)).ToBits()
		if nonWS != 0xffffffff {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(^nonWS)
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return skipSpaceScalar(s, i)
}
