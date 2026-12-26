//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package replication

import (
	"math/bits"
	"simd/archsimd"
)

var scanJSONStringEndImpl = scanJSONStringEndScalar

func init() {
	if archsimd.X86.AVX2() {
		scanJSONStringEndImpl = scanJSONStringEndAVX2
	}
}

func scanJSONStringEnd(src []byte, start int) int {
	return scanJSONStringEndImpl(src, start)
}

// scanJSONStringEndAVX2 returns the index immediately after the closing '"' of
// a JSON string starting at src[start] == '"', or -1 if malformed/unterminated.
// Matches scanJSONStringEndScalar byte-for-byte.
func scanJSONStringEndAVX2(src []byte, start int) int {
	n := len(src)
	if start >= n || src[start] != '"' {
		return -1
	}
	vQuote := archsimd.BroadcastUint8x32('"')
	vBack := archsimd.BroadcastUint8x32('\\')
	i := start + 1
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(src[i:]))
		m := v.Equal(vQuote).Or(v.Equal(vBack)).ToBits()
		if m == 0 {
			i += 32
			continue
		}
		pos := i + bits.TrailingZeros32(m)
		if src[pos] == '"' {
			archsimd.ClearAVXUpperBits()
			return pos + 1
		}
		i = pos + 2
		if i > n {
			archsimd.ClearAVXUpperBits()
			return -1
		}
	}
	archsimd.ClearAVXUpperBits()
	return scanJSONStringTailScalar(src, i)
}
