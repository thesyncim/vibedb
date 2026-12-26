//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package query

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

const (
	swarOnes uint64 = 0x0101010101010101
	swarHigh uint64 = 0x8080808080808080
)

// textIndex is bytes.Index with a pure-Go SWAR first+last byte filter for long texts.
func textIndex(text, needle []byte) int {
	gap := len(needle) - 1
	if gap < 1 || len(text) < 64+gap {
		return bytes.Index(text, needle)
	}
	b0 := uint64(needle[0]) * swarOnes
	b1 := uint64(needle[gap]) * swarOnes
	at := 0
	for ; at+16+gap <= len(text); at += 16 {
		a0 := binary.LittleEndian.Uint64(text[at:]) ^ b0
		a1 := binary.LittleEndian.Uint64(text[at+gap:]) ^ b1
		c0 := binary.LittleEndian.Uint64(text[at+8:]) ^ b0
		c1 := binary.LittleEndian.Uint64(text[at+8+gap:]) ^ b1
		ma := ((a0 - swarOnes) & ^a0) & ((a1 - swarOnes) & ^a1) & swarHigh
		mc := ((c0 - swarOnes) & ^c0) & ((c1 - swarOnes) & ^c1) & swarHigh
		if ma|mc == 0 {
			continue
		}
		for ; ma != 0; ma &= ma - 1 {
			begin := at + bits.TrailingZeros64(ma)/8
			if bytes.Equal(text[begin+1:begin+gap], needle[1:gap]) {
				return begin
			}
		}
		for ; mc != 0; mc &= mc - 1 {
			begin := at + 8 + bits.TrailingZeros64(mc)/8
			if bytes.Equal(text[begin+1:begin+gap], needle[1:gap]) {
				return begin
			}
		}
	}
	for ; at+8+gap <= len(text); at += 8 {
		w0 := binary.LittleEndian.Uint64(text[at:]) ^ b0
		w1 := binary.LittleEndian.Uint64(text[at+gap:]) ^ b1
		found := ((w0 - swarOnes) & ^w0) & ((w1 - swarOnes) & ^w1) & swarHigh
		for ; found != 0; found &= found - 1 {
			begin := at + bits.TrailingZeros64(found)/8
			if bytes.Equal(text[begin+1:begin+gap], needle[1:gap]) {
				return begin
			}
		}
	}
	if rest := bytes.Index(text[at:], needle); rest >= 0 {
		return at + rest
	}
	return -1
}
