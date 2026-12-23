//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package replication

import (
	"math/bits"
	"simd/archsimd"
)

// scanJSONStringEnd returns the index immediately after the closing '"' of a
// JSON string starting at src[start] == '"', or -1 if malformed/unterminated.
// Matches scanJSONStringEndScalar byte-for-byte.
func scanJSONStringEnd(src []byte, start int) int {
	n := len(src)
	if start >= n || src[start] != '"' {
		return -1
	}
	vQuote := archsimd.BroadcastUint8x16('"')
	vBack := archsimd.BroadcastUint8x16('\\')
	i := start + 1
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(src[i:]))
		m := v.Equal(vQuote).Or(v.Equal(vBack))
		w := m.ToInt8x16().ToBits().ReshapeToUint64s()
		var off int
		if lo := w.GetElem(0); lo != 0 {
			off = bits.TrailingZeros64(lo) / 8
		} else if hi := w.GetElem(1); hi != 0 {
			off = 8 + bits.TrailingZeros64(hi)/8
		} else {
			i += 16
			continue
		}
		pos := i + off
		if src[pos] == '"' {
			return pos + 1
		}
		// Backslash escape: skip the escaped byte.
		i = pos + 2
		if i > n {
			return -1
		}
	}
	return scanJSONStringTailScalar(src, i)
}
