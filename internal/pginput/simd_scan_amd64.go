//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package pginput

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/textscan"
	"github.com/thesyncim/vibejson/x/byteview"
	"math/bits"
	"simd/archsimd"
)

var (
	allBits01Impl               = allBits01Scalar
	allHexASCIIImpl             = allHexASCIIScalar
	findJSONBOutsideSpecialImpl = findJSONBOutsideSpecialScalar
)

func allBits01(s string) bool              { return allBits01Impl(s) }
func allHexASCII(s string) bool            { return allHexASCIIImpl(s) }
func findJSONBOutsideSpecial(s string) int { return findJSONBOutsideSpecialImpl(s) }

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	allBits01Impl = allBits01AVX2
	allHexASCIIImpl = allHexASCIIAVX2
	findJSONBOutsideSpecialImpl = findJSONBOutsideSpecialAVX2
}

func loadU8x32(b []byte, i int) archsimd.Uint8x32 {
	return archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
}

func allBits01AVX2(s string) bool {
	b := byteview.Bytes(s)
	n := len(s)
	if n < 32 {
		return allBits01Scalar(s)
	}
	vMask := archsimd.BroadcastUint8x32(0xfe)
	vZero := archsimd.BroadcastUint8x32('0')
	i := 0
	for n-i >= 32 {
		if loadU8x32(b, i).And(vMask).Equal(vZero).ToBits() != 0xffffffff {
			archsimd.ClearAVXUpperBits()
			return false
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return allBits01Scalar(s[i:])
}

func allHexASCIIAVX2(s string) bool {
	b := byteview.Bytes(s)
	n := len(s)
	if n < 32 {
		return allHexASCIIScalar(s)
	}
	vZero := archsimd.BroadcastUint8x32('0')
	vTen := archsimd.BroadcastUint8x32(10)
	vCase := archsimd.BroadcastUint8x32(0x20)
	vA := archsimd.BroadcastUint8x32('a')
	vSix := archsimd.BroadcastUint8x32(6)
	i := 0
	for n-i >= 32 {
		v := loadU8x32(b, i)
		if v.Sub(vZero).Less(vTen).Or(v.Or(vCase).Sub(vA).Less(vSix)).ToBits() != 0xffffffff {
			archsimd.ClearAVXUpperBits()
			return false
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return allHexASCIIScalar(s[i:])
}

// Keep the vector loads on the string. Converting to []byte for a SIMD
// array load copies the whole input, even when the slice does not escape.
func findQuoteOrSlash(s string) int {
	b := byteview.Bytes(s)
	n := len(s)
	if n < 32 || !archsimd.X86.AVX2() {
		return textscan.FindEitherScalar([]byte(s), '"', '\\')
	}
	vQuote := archsimd.BroadcastUint8x32('"')
	vSlash := archsimd.BroadcastUint8x32('\\')
	i := 0
	for n-i >= 32 {
		v := loadU8x32(b, i)
		if m := v.Equal(vQuote).Or(v.Equal(vSlash)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := textscan.FindEitherScalar([]byte(s[i:]), '"', '\\'); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func findJSONBOutsideSpecialAVX2(s string) int {
	b := byteview.Bytes(s)
	n := len(s)
	if n < 32 {
		return findJSONBOutsideSpecialScalar(s)
	}
	vQuote := archsimd.BroadcastUint8x32('"')
	vDash := archsimd.BroadcastUint8x32('-')
	vZero := archsimd.BroadcastUint8x32('0')
	vTen := archsimd.BroadcastUint8x32(10)
	i := 0
	for n-i >= 32 {
		v := loadU8x32(b, i)
		if m := v.Equal(vQuote).Or(v.Equal(vDash)).Or(v.Sub(vZero).Less(vTen)).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findJSONBOutsideSpecialScalar(s[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func foldHex(out []byte, s string) bool {
	b := byteview.Bytes(s)
	if !archsimd.X86.AVX2() {
		return foldHexScalar(out, s)
	}
	zero, ten := archsimd.BroadcastUint8x32('0'), archsimd.BroadcastUint8x32(10)
	a, six := archsimd.BroadcastUint8x32('a'), archsimd.BroadcastUint8x32(6)
	bit := archsimd.BroadcastUint8x32(0x20)
	i := 0
	for len(s)-i >= 32 {
		v := loadU8x32(b, i)
		folded := v.Or(bit)
		if v.Sub(zero).Less(ten).Or(folded.Sub(a).Less(six)).ToBits() != 0xffffffff {
			archsimd.ClearAVXUpperBits()
			return false
		}
		folded.Store(out[i:])
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return foldHexScalar(out[i:], s[i:])
}

func expandHex(out []byte, s string) (int, int) {
	b := byteview.Bytes(s)
	if !archsimd.X86.AVX2() {
		return 0, 0
	}
	table := archsimd.LoadUint8x32Array((*[32]uint8)(byteview.Bytes(lowerHex + lowerHex)))
	mask := archsimd.BroadcastUint8x32(15)
	slash := archsimd.BroadcastUint8x16('\\')
	i, j := 0, 0
	for len(s)-i >= 16 && len(out)-j >= 32 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		// Widen each byte into a pair of lookup indices, high nibble first.
		w := v.ExtendToUint16()
		indices := w.ShiftAllRight(4).Or(w.ShiftAllLeft(8)).ReshapeToUint8s().And(mask)
		table.PermuteOrZeroGrouped(indices.AsInt8x32()).Store(out[j:])
		if m := v.Equal(slash).ToBits(); m != 0 {
			p := bits.TrailingZeros16(uint16(m))
			i += p
			j += 2 * p
			v, n := byteaEscape(s[i:])
			if n == 0 {
				break
			}
			binary.LittleEndian.PutUint16(out[j:], hexPairU16[v])
			i += n
			j += 2
			continue
		}
		j += 32
		i += 16
	}
	archsimd.ClearAVXUpperBits()
	return i, j
}
