//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package pginput

import (
	"encoding/binary"
	"simd/archsimd"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/textscan"
)

func allBits01(s string) bool              { return allBits01NEON(s) }
func allHexASCII(s string) bool            { return allHexASCIINEON(s) }
func findJSONBOutsideSpecial(s string) int { return findJSONBOutsideSpecialNEON(s) }

func strPtr16(s string, i int) *[16]uint8 {
	return (*[16]uint8)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s)), i))
}

func allBits01NEON(s string) bool {
	n := len(s)
	if n < 16 {
		return allBits01Scalar(s)
	}
	vMask := archsimd.BroadcastUint8x16(0xfe)
	vZero := archsimd.BroadcastUint8x16('0')
	i := 0
	for n-i >= 64 {
		d0 := archsimd.LoadUint8x16Array(strPtr16(s, i)).And(vMask).Xor(vZero)
		d1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16)).And(vMask).Xor(vZero)
		d2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32)).And(vMask).Xor(vZero)
		d3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48)).And(vMask).Xor(vZero)
		w := d0.Or(d1).Or(d2).Or(d3).ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			return false
		}
		i += 64
	}
	for n-i >= 16 {
		d := archsimd.LoadUint8x16Array(strPtr16(s, i)).And(vMask).Xor(vZero).ReshapeToUint64s()
		if d.GetElem(0)|d.GetElem(1) != 0 {
			return false
		}
		i += 16
	}
	return allBits01Scalar(s[i:])
}

func allHexASCIINEON(s string) bool {
	n := len(s)
	if n < 16 {
		return allHexASCIIScalar(s)
	}
	vZero := archsimd.BroadcastUint8x16('0')
	vTen := archsimd.BroadcastUint8x16(10)
	vCase := archsimd.BroadcastUint8x16(0x20)
	vA := archsimd.BroadcastUint8x16('a')
	vSix := archsimd.BroadcastUint8x16(6)
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array(strPtr16(s, i))
		v1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16))
		v2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32))
		v3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48))
		m0 := v0.Sub(vZero).Less(vTen).Or(v0.Or(vCase).Sub(vA).Less(vSix))
		m1 := v1.Sub(vZero).Less(vTen).Or(v1.Or(vCase).Sub(vA).Less(vSix))
		m2 := v2.Sub(vZero).Less(vTen).Or(v2.Or(vCase).Sub(vA).Less(vSix))
		m3 := v3.Sub(vZero).Less(vTen).Or(v3.Or(vCase).Sub(vA).Less(vSix))
		if m0.And(m1).And(m2).And(m3).ToInt8x16().ToBits().ReduceMin() != 0xff {
			return false
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		m := v.Sub(vZero).Less(vTen).Or(v.Or(vCase).Sub(vA).Less(vSix))
		if m.ToInt8x16().ToBits().ReduceMin() != 0xff {
			return false
		}
		i += 16
	}
	return allHexASCIIScalar(s[i:])
}

// Keep the vector loads on the string. Converting to []byte for a SIMD
// array load copies the whole input, even when the slice does not escape.
func findQuoteOrSlash(s string) int {
	n := len(s)
	if n < 16 {
		return textscan.FindEitherScalar([]byte(s), '"', '\\')
	}
	vQuote := archsimd.BroadcastUint8x16('"')
	vSlash := archsimd.BroadcastUint8x16('\\')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array(strPtr16(s, i))
		v1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16))
		v2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32))
		v3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48))
		m0 := v0.Equal(vQuote).Or(v0.Equal(vSlash))
		m1 := v1.Equal(vQuote).Or(v1.Equal(vSlash))
		m2 := v2.Equal(vQuote).Or(v2.Equal(vSlash))
		m3 := v3.Equal(vQuote).Or(v3.Equal(vSlash))
		w := m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			if p := textscan.MaskFirstByte(m0); p >= 0 {
				return i + p
			}
			if p := textscan.MaskFirstByte(m1); p >= 0 {
				return i + 16 + p
			}
			if p := textscan.MaskFirstByte(m2); p >= 0 {
				return i + 32 + p
			}
			return i + 48 + textscan.MaskFirstByte(m3)
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		m := v.Equal(vQuote).Or(v.Equal(vSlash))
		if p := textscan.MaskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := textscan.FindEitherScalar([]byte(s[i:]), '"', '\\'); tail >= 0 {
		return i + tail
	}
	return -1
}

func findJSONBOutsideSpecialNEON(s string) int {
	n := len(s)
	if n < 16 {
		return findJSONBOutsideSpecialScalar(s)
	}
	vQuote := archsimd.BroadcastUint8x16('"')
	vDash := archsimd.BroadcastUint8x16('-')
	vZero := archsimd.BroadcastUint8x16('0')
	vTen := archsimd.BroadcastUint8x16(10)
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array(strPtr16(s, i))
		v1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16))
		v2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32))
		v3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48))
		m0 := v0.Equal(vQuote).Or(v0.Equal(vDash)).Or(v0.Sub(vZero).Less(vTen))
		m1 := v1.Equal(vQuote).Or(v1.Equal(vDash)).Or(v1.Sub(vZero).Less(vTen))
		m2 := v2.Equal(vQuote).Or(v2.Equal(vDash)).Or(v2.Sub(vZero).Less(vTen))
		m3 := v3.Equal(vQuote).Or(v3.Equal(vDash)).Or(v3.Sub(vZero).Less(vTen))
		w := m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			if p := textscan.MaskFirstByte(m0); p >= 0 {
				return i + p
			}
			if p := textscan.MaskFirstByte(m1); p >= 0 {
				return i + 16 + p
			}
			if p := textscan.MaskFirstByte(m2); p >= 0 {
				return i + 32 + p
			}
			return i + 48 + textscan.MaskFirstByte(m3)
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		m := v.Equal(vQuote).Or(v.Equal(vDash)).Or(v.Sub(vZero).Less(vTen))
		if p := textscan.MaskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findJSONBOutsideSpecialScalar(s[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}

func foldHex(out []byte, s string) bool {
	zero, ten := archsimd.BroadcastUint8x16('0'), archsimd.BroadcastUint8x16(10)
	a, six := archsimd.BroadcastUint8x16('a'), archsimd.BroadcastUint8x16(6)
	bit := archsimd.BroadcastUint8x16(0x20)
	i := 0
	// Combine four validity masks before crossing back to scalar code.
	for len(s)-i >= 64 {
		block := out[i : i+64 : i+64]
		v0 := archsimd.LoadUint8x16Array(strPtr16(s, i+0))
		f0 := v0.Or(bit)
		m0 := v0.Sub(zero).Less(ten).Or(f0.Sub(a).Less(six))
		v1 := archsimd.LoadUint8x16Array(strPtr16(s, i+16))
		f1 := v1.Or(bit)
		m1 := v1.Sub(zero).Less(ten).Or(f1.Sub(a).Less(six))
		v2 := archsimd.LoadUint8x16Array(strPtr16(s, i+32))
		f2 := v2.Or(bit)
		m2 := v2.Sub(zero).Less(ten).Or(f2.Sub(a).Less(six))
		v3 := archsimd.LoadUint8x16Array(strPtr16(s, i+48))
		f3 := v3.Or(bit)
		m3 := v3.Sub(zero).Less(ten).Or(f3.Sub(a).Less(six))
		if m0.And(m1).And(m2.And(m3)).ToInt8x16().ToBits().ReduceMin() != 255 {
			return false
		}
		f0.Store(block)
		f1.Store(block[16:])
		f2.Store(block[32:])
		f3.Store(block[48:])
		i += 64
	}
	for len(s)-i >= 16 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		folded := v.Or(bit)
		if v.Sub(zero).Less(ten).Or(folded.Sub(a).Less(six)).ToInt8x16().ToBits().ReduceMin() != 255 {
			return false
		}
		folded.Store(out[i:])
		i += 16
	}
	return foldHexScalar(out[i:], s[i:])
}

// Only the prefix before a backslash is committed. The escape decoder
// overwrites speculative digits in the remaining output space.
func expandHex(out []byte, s string) (int, int) {
	table := archsimd.LoadUint8x16Array(strPtr16(lowerHex, 0))
	mask := archsimd.BroadcastUint8x16(15)
	slash := archsimd.BroadcastUint8x16('\\')
	i, j := 0, 0
	for len(s)-i >= 16 && len(out)-j >= 32 {
		v := archsimd.LoadUint8x16Array(strPtr16(s, i))
		hi := table.LookupOrZero(v.ShiftAllRight(4))
		lo := table.LookupOrZero(v.And(mask))
		hi.InterleaveLo(lo).Store(out[j:])
		hi.InterleaveHi(lo).Store(out[j+16:])
		if p := textscan.MaskFirstByte(v.Equal(slash)); p >= 0 {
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
	return i, j
}
