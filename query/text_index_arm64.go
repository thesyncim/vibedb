//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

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
	if gap < 1 || len(text) < 64+gap {
		return bytes.Index(text, needle)
	}
	first, last := archsimd.BroadcastUint8x16(needle[0]), archsimd.BroadcastUint8x16(needle[gap])
	at := 0
	for ; at+32+gap <= len(text); at += 32 {
		low := archsimd.LoadUint8x16(text[at : at+16]).Equal(first).ToInt8x16().And(
			archsimd.LoadUint8x16(text[at+gap : at+gap+16]).Equal(last).ToInt8x16())
		high := archsimd.LoadUint8x16(text[at+16 : at+32]).Equal(first).ToInt8x16().And(
			archsimd.LoadUint8x16(text[at+gap+16 : at+gap+32]).Equal(last).ToInt8x16())
		either := low.Or(high).ToBits().ReshapeToUint64s()
		if either.GetElem(0)|either.GetElem(1) == 0 {
			continue
		}
		for half, mask := range [2]archsimd.Int8x16{low, high} {
			words := mask.ToBits().ReshapeToUint64s()
			for part, found := range [2]uint64{words.GetElem(0), words.GetElem(1)} {
				for found &= 0x8080808080808080; found != 0; found &= found - 1 {
					begin := at + 16*half + 8*part + bits.TrailingZeros64(found)/8
					if string(text[begin:begin+gap+1]) == string(needle) {
						return begin
					}
				}
			}
		}
	}
	if rest := bytes.Index(text[at:], needle); rest >= 0 {
		return at + rest
	}
	return -1
}
