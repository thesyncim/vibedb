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
	n := len(text)
	at := 0
	for ; at+32+gap <= n; at += 32 {
		t0 := text[at:]
		t1 := text[at+gap:]
		a0 := binary.LittleEndian.Uint64(t0[0:]) ^ b0
		a1 := binary.LittleEndian.Uint64(t1[0:]) ^ b1
		c0 := binary.LittleEndian.Uint64(t0[8:]) ^ b0
		c1 := binary.LittleEndian.Uint64(t1[8:]) ^ b1
		e0 := binary.LittleEndian.Uint64(t0[16:]) ^ b0
		e1 := binary.LittleEndian.Uint64(t1[16:]) ^ b1
		g0 := binary.LittleEndian.Uint64(t0[24:]) ^ b0
		g1 := binary.LittleEndian.Uint64(t1[24:]) ^ b1
		ma := ((a0 - swarOnes) & ^a0) & ((a1 - swarOnes) & ^a1) & swarHigh
		mc := ((c0 - swarOnes) & ^c0) & ((c1 - swarOnes) & ^c1) & swarHigh
		me := ((e0 - swarOnes) & ^e0) & ((e1 - swarOnes) & ^e1) & swarHigh
		mg := ((g0 - swarOnes) & ^g0) & ((g1 - swarOnes) & ^g1) & swarHigh
		if ma|mc|me|mg == 0 {
			continue
		}
		for off, m := range [4]uint64{ma, mc, me, mg} {
			for ; m != 0; m &= m - 1 {
				begin := at + off*8 + bits.TrailingZeros64(m)/8
				if gap == 1 || bytes.Equal(text[begin+1:begin+gap], needle[1:gap]) {
					return begin
				}
			}
		}
	}
	for ; at+8+gap <= n; at += 8 {
		w0 := binary.LittleEndian.Uint64(text[at:]) ^ b0
		w1 := binary.LittleEndian.Uint64(text[at+gap:]) ^ b1
		found := ((w0 - swarOnes) & ^w0) & ((w1 - swarOnes) & ^w1) & swarHigh
		for ; found != 0; found &= found - 1 {
			begin := at + bits.TrailingZeros64(found)/8
			if gap == 1 || bytes.Equal(text[begin+1:begin+gap], needle[1:gap]) {
				return begin
			}
		}
	}
	if rest := bytes.Index(text[at:], needle); rest >= 0 {
		return at + rest
	}
	return -1
}
