//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package pgdump

import (
	"math/bits"
	"simd/archsimd"
)

var (
	findTabOrSlashImpl       = findTabOrSlashScalar
	findJSONEscapeImpl       = findJSONEscapeScalar
	findQuoteOrSlashImpl     = findQuoteOrSlashScalar
	findCommentSpecialImpl   = findCommentSpecialScalar
	findSQLNormalSpecialImpl = findSQLNormalSpecialScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	findTabOrSlashImpl = findTabOrSlashAVX2
	findJSONEscapeImpl = findJSONEscapeAVX2
	findQuoteOrSlashImpl = findQuoteOrSlashAVX2
	findCommentSpecialImpl = findCommentSpecialAVX2
	findSQLNormalSpecialImpl = findSQLNormalSpecialAVX2
}

func findTabOrSlashAVX2(b []byte) (int, bool) {
	n := len(b)
	if n < 32 {
		return findTabOrSlashScalar(b)
	}
	vTab := archsimd.BroadcastUint8x32('\t')
	vSlash := archsimd.BroadcastUint8x32('\\')
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		if m := v.Equal(vTab).Or(v.Equal(vSlash)).ToBits(); m != 0 {
			pos := i + bits.TrailingZeros32(m)
			archsimd.ClearAVXUpperBits()
			return pos, b[pos] == '\\'
		}
		i += 32
	}
	if tail, isSlash := findTabOrSlashScalar(b[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail, isSlash
	}
	archsimd.ClearAVXUpperBits()
	return -1, false
}

func findJSONEscapeAVX2(b []byte) int {
	n := len(b)
	if n < 32 {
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

func findQuoteOrSlashAVX2(b []byte) int {
	n := len(b)
	if n < 32 {
		return findQuoteOrSlashScalar(b)
	}
	vQuote := archsimd.BroadcastUint8x32('\'')
	vSlash := archsimd.BroadcastUint8x32('\\')
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		if m := v.Equal(vQuote).Or(v.Equal(vSlash)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findQuoteOrSlashScalar(b[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func findCommentSpecialAVX2(b []byte) int {
	n := len(b)
	if n < 32 {
		return findCommentSpecialScalar(b)
	}
	vSlash := archsimd.BroadcastUint8x32('/')
	vStar := archsimd.BroadcastUint8x32('*')
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		if m := v.Equal(vSlash).Or(v.Equal(vStar)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findCommentSpecialScalar(b[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func findSQLNormalSpecialAVX2(b []byte) int {
	n := len(b)
	if n < 32 {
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
