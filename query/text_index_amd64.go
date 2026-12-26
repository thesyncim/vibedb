//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package query

import (
	"bytes"
	"math/bits"
	"simd/archsimd"
)

// textIndex is bytes.Index for long texts. It looks for the needle's first and
// last bytes at their distance, 32 places at a time.
func textIndex(text, needle []byte) int {
	gap := len(needle) - 1
	if !archsimd.X86.AVX2() || gap < 1 || len(text) < 64+gap {
		return bytes.Index(text, needle)
	}
	first, last := archsimd.BroadcastUint8x32(needle[0]), archsimd.BroadcastUint8x32(needle[gap])
	at := 0
	for ; at+32+gap <= len(text); at += 32 {
		found := archsimd.LoadUint8x32(text[at : at+32]).Equal(first).And(
			archsimd.LoadUint8x32(text[at+gap : at+gap+32]).Equal(last)).ToBits()
		for ; found != 0; found &= found - 1 {
			begin := at + bits.TrailingZeros32(found)
			if bytes.Equal(text[begin+1:begin+gap], needle[1:gap]) {
				archsimd.ClearAVXUpperBits()
				return begin
			}
		}
	}
	archsimd.ClearAVXUpperBits()
	if rest := bytes.Index(text[at:], needle); rest >= 0 {
		return at + rest
	}
	return -1
}
