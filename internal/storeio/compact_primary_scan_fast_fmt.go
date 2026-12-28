package storeio

import (
	"encoding/binary"
	"strconv"
)

// canonicalDigits1000 packs 1..3 ASCII digits for v in [0, 1000):
// low 24 bits hold the digits in little-endian byte order, top 8 bits hold the
// length (1, 2, or 3). One load and one PutUint32 replace division/branch chains.
var canonicalDigits1000 = func() (out [1000]uint32) {
	for v := range 1000 {
		switch {
		case v < 10:
			out[v] = uint32('0'+v) | 1<<24
		case v < 100:
			out[v] = uint32('0'+v/10) | uint32('0'+v%10)<<8 | 2<<24
		default:
			out[v] = uint32('0'+v/100) | uint32('0'+(v/10)%10)<<8 | uint32('0'+v%10)<<16 | 3<<24
		}
	}
	return
}()

// canonicalDigits1000Pad3 packs exactly 3 zero-padded ASCII digits in little-endian
// byte order so 4..6 digit numbers need only one division by 1000 and two stores.
var canonicalDigits1000Pad3 = func() (out [1000]uint32) {
	for v := range 1000 {
		out[v] = uint32('0'+v/100) | uint32('0'+(v/10)%10)<<8 | uint32('0'+v%10)<<16
	}
	return
}()

// compactDateTail6 packs "-MM-DD\"" (7 bytes) for each day offset in the
// 4-year March-based cycle alongside its year offset in bits 56..63.
var compactDateTail6 = func() (out [1461]uint64) {
	for i, packed := range compactDateFourYear {
		yr := uint64(packed >> 9)
		m := int(packed>>5) & 15
		d := int(packed) & 31
		out[i] = uint64('-') |
			uint64('0'+m/10)<<8 | uint64('0'+m%10)<<16 |
			uint64('-')<<24 |
			uint64('0'+d/10)<<32 | uint64('0'+d%10)<<40 |
			uint64('"')<<48 |
			yr<<56
	}
	return
}()

func contiguousAlphabetBase(alpha []byte) uint16 {
	if len(alpha) == 0 || int(alpha[len(alpha)-1])-int(alpha[0]) != len(alpha)-1 {
		return 0
	}
	base := alpha[0]
	for k := 1; k < len(alpha)-1; k++ {
		if alpha[k] != base+byte(k) {
			return 0
		}
	}
	return uint16(base) + 1
}

// compactDateYearPrefix packs "\"YYYY" in bytes 0..4 (bytes 5..7 zero) for
// years 1900..2103 so writeCompactDate12Fast writes all 12 bytes in two stores
// and fits cleanly inside Go's inlining budget.
var compactDateYearPrefix = func() (out [204]uint64) {
	for i := range len(out) {
		y := 1900 + i
		out[i] = uint64('"') |
			uint64('0'+y/1000)<<8 |
			uint64('0'+(y/100)%10)<<16 |
			uint64('0'+(y/10)%10)<<24 |
			uint64('0'+y%10)<<32
	}
	return
}()

// writeCompactDate12Fast writes exact 12 bytes "\"YYYY-MM-DD\"" into dst[:12].
func writeCompactDate12Fast(dst []byte, ordinal int32) {
	_ = dst[11]
	if uint32(ordinal-694020) < 767009-694020 {
		// 1900-03-01..2099-12-31 has an exact 1461-day 4-year cycle (2000 is leap).
		// 2939745 == floor(2^32 / 1461) + 1 is exact across this range.
		d := uint64(ordinal - 694020)
		cycle := (d * 2939745) >> 32
		packed := compactDateTail6[d-cycle*1461]
		yr := compactDateYearPrefix[cycle*4+(packed>>56)]
		binary.LittleEndian.PutUint64(dst, yr|packed<<40)
		binary.LittleEndian.PutUint32(dst[8:], uint32(packed>>24))
		return
	}
	writeCompactDate12Slow(dst, ordinal)
}

func writeCompactDate12Slow(dst []byte, ordinal int32) {
	_ = dst[11]
	z := int(ordinal) - 60
	var era int
	var day uint
	if z >= 0 {
		era = int(uint(z) / 146097)
		day = uint(z) - uint(era)*146097
	} else {
		era = -1
		day = uint(z + 146097)
	}
	day += min(day/36524, 3)
	cycle := day / 1461
	packed := compactDateTail6[day-cycle*1461]
	year := uint(era*400 + int(cycle)*4 + int(packed>>56))
	cent := year / 100
	dst[0] = '"'
	binary.LittleEndian.PutUint16(dst[1:], canonicalDecimalPairU16[cent])
	binary.LittleEndian.PutUint16(dst[3:], canonicalDecimalPairU16[year-cent*100])
	binary.LittleEndian.PutUint32(dst[5:], uint32(packed))
	binary.LittleEndian.PutUint16(dst[9:], uint16(packed>>32))
	dst[11] = '"'
}

func writeCanonicalUint6Fast(dst []byte, v uint64) int {
	if v < 1000 {
		p := canonicalDigits1000[v]
		binary.LittleEndian.PutUint32(dst, p)
		return int(p >> 24)
	}
	// Exact magic reciprocal for v < 1_000_000: 2^38/1000 = 274877906.944.
	// Single 64-bit multiply + shift replaces 128-bit UMULH on hot scan paths.
	q := (v * 274877907) >> 38
	p := canonicalDigits1000[q]
	n := int(p >> 24)
	binary.LittleEndian.PutUint32(dst, p)
	binary.LittleEndian.PutUint32(dst[n:], canonicalDigits1000Pad3[v-q*1000])
	return n + 3
}

func writeCanonicalUint9Fast(dst []byte, v uint64) int {
	if v < 1_000_000 {
		return writeCanonicalUint6Fast(dst, v)
	}
	hi := v / 1_000_000
	rem := v - hi*1_000_000
	mid := rem / 1000
	p := canonicalDigits1000[hi]
	n := int(p >> 24)
	binary.LittleEndian.PutUint32(dst, p)
	binary.LittleEndian.PutUint32(dst[n:], canonicalDigits1000Pad3[mid])
	binary.LittleEndian.PutUint32(dst[n+3:], canonicalDigits1000Pad3[rem-mid*1000])
	return n + 6
}

func writeCanonicalIntFast(dst []byte, v int64) int {
	if uint64(v) < 1_000_000 {
		return writeCanonicalUint6Fast(dst, uint64(v))
	}
	return writeCanonicalIntSlow(dst, v)
}

func writeCanonicalIntSlow(dst []byte, v int64) int {
	if v < 0 && v > -1_000_000 {
		dst[0] = '-'
		return 1 + writeCanonicalUint6Fast(dst[1:], uint64(-v))
	}
	if v >= 0 {
		if v < 1_000_000_000 {
			return writeCanonicalUint9Fast(dst, uint64(v))
		}
		return len(strconv.AppendUint(dst[:0], uint64(v), 10))
	}
	if v > -1_000_000_000 {
		dst[0] = '-'
		return 1 + writeCanonicalUint9Fast(dst[1:], uint64(-v))
	}
	return len(strconv.AppendInt(dst[:0], v, 10))
}

func writeFixedUint8Fast(dst []byte, v uint32) {
	_ = dst[7]
	hi := v / 10_000
	lo := v - hi*10_000
	a := hi / 100
	c := lo / 100
	binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[a])
	binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[hi-a*100])
	binary.LittleEndian.PutUint16(dst[4:], canonicalDecimalPairU16[c])
	binary.LittleEndian.PutUint16(dst[6:], canonicalDecimalPairU16[lo-c*100])
}

func writeFixedUint9Fast(dst []byte, v uint32) {
	_ = dst[8]
	if v < 100_000_000 {
		dst[0] = '0'
		writeFixedUint8Fast(dst[1:], v)
		return
	}
	top := v / 100_000_000
	dst[0] = byte('0' + top)
	writeFixedUint8Fast(dst[1:], v-top*100_000_000)
}

func compactBitMask(width uint8) uint64 {
	if width == 0 {
		return 0
	}
	if width >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << uint(width)) - 1
}

// scanCopyTiny is kept small so the Go compiler inlines short static JSON
// fragments and key prefixes without calling scanCopyFast or runtime.memmove.
func scanCopyTiny(dst, src []byte) int {
	n := len(src)
	if n <= 16 && cap(src) >= 16 {
		*(*[16]byte)(dst) = *(*[16]byte)(src[:16])
		return n
	}
	return scanCopyTinySlow(dst, src)
}

func scanCopyTinySlow(dst, src []byte) int {
	n := len(src)
	if n <= 32 && cap(src) >= 32 {
		*(*[32]byte)(dst) = *(*[32]byte)(src[:32])
		return n
	}
	if n > 16 {
		return scanCopyFast(dst, src)
	}
	if n >= 8 {
		binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src))
		binary.LittleEndian.PutUint64(dst[n-8:], binary.LittleEndian.Uint64(src[n-8:]))
		return n
	}
	return scanCopyUnder8(dst, src)
}

func scanCopyUnder8(dst, src []byte) int {
	n := len(src)
	if n >= 4 {
		binary.LittleEndian.PutUint32(dst, binary.LittleEndian.Uint32(src))
		binary.LittleEndian.PutUint32(dst[n-4:], binary.LittleEndian.Uint32(src[n-4:]))
		return n
	}
	if n == 0 {
		return 0
	}
	dst[0] = src[0]
	if n > 1 {
		dst[n-1] = src[n-1]
		if n == 3 {
			dst[1] = src[1]
		}
	}
	return n
}

var scanPow10 = [7]int64{1, 10, 100, 1_000, 10_000, 100_000, 1_000_000}

// affineNoPad returns true when a padded affine hole never needs leading zeros
// across [startVal, endVal], allowing the unpadded canonical uint6 emitter.
func affineNoPad(pad, width uint8, startVal, endVal int64) bool {
	if pad == 0 {
		return startVal >= 0 && startVal < 1_000_000 && endVal >= 0 && endVal < 1_000_000
	}
	if width == 0 || width > 6 {
		return false
	}
	lo := scanPow10[width-1]
	hi := scanPow10[width]
	return startVal >= lo && startVal < hi && endVal >= lo && endVal < hi
}

func safeBitOrdinalLimit(dataLen, width int) int32 {
	if width == 0 {
		return 1<<31 - 1
	}
	if dataLen < 8 {
		return 0
	}
	return int32(((dataLen-8)*8)/width + 1)
}

func scanBinarySearchExc16(exc []byte, stride, count, ordinal int) (int, bool) {
	lo, hi := 0, count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if int(binary.LittleEndian.Uint16(exc[mid*stride:])) < ordinal {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < count && int(binary.LittleEndian.Uint16(exc[lo*stride:])) == ordinal {
		return lo * stride, true
	}
	return 0, false
}

func scanAppendPaddedUint(out []byte, pos int, value int64, pad, width uint8) (int, bool) {
	digits := pos
	if pad != 0 && width == 8 && value < 100_000_000 {
		writeFixedUint8Fast(out[pos:], uint32(value))
		return pos + 8, true
	}
	if value < 1_000_000 {
		pos += writeCanonicalUint6Fast(out[pos:], uint64(value))
	} else {
		pos += writeCanonicalIntSlow(out[pos:], value)
	}
	if pad != 0 && width != 8 {
		w := int(width)
		n := pos - digits
		if n > w {
			return pos, false
		}
		if n < w {
			gap := w - n
			copy(out[digits+gap:pos+gap], out[digits:pos])
			for at := digits; at < digits+gap; at++ {
				out[at] = '0'
			}
			pos += gap
		}
	}
	return pos, true
}

func scanReadBitsWord(data []byte, ordinal, width int, mask uint64) (uint64, bool) {
	if width == 0 {
		return 0, true
	}
	bitPos := ordinal * width
	byteAt := bitPos >> 3
	if byteAt+8 <= len(data) {
		return (binary.LittleEndian.Uint64(data[byteAt:]) >> uint(bitPos&7)) & mask, true
	}
	return scanReadBitsAt(data, bitPos, width)
}

func (st *scanExtStreamState) decodeDeltaRestartStep(
	data []byte,
	tableOff, ordinal int,
	packed bool,
) bool {
	if ordinal != st.next {
		return false
	}
	if ordinal%compactStreamRestart == 0 {
		block := ordinal / compactStreamRestart
		at := tableOff + block*4
		if len(data)-at < 4 {
			return false
		}
		st.cursor = int(binary.LittleEndian.Uint32(data[at:]))
		hdr := 8
		if packed {
			hdr = 9
		}
		if len(data)-st.cursor < hdr {
			return false
		}
		st.value = int64(binary.LittleEndian.Uint64(data[st.cursor:]))
		if packed {
			st.width = int(data[st.cursor+8])
			if st.width > 64 {
				return false
			}
			st.mask = compactBitMask(uint8(st.width))
		}
		st.cursor += hdr
	} else if packed {
		u, ok := scanReadBitsWord(data[st.cursor:], ordinal%compactStreamRestart-1, st.width, st.mask)
		if !ok {
			return false
		}
		st.value += int64(u>>1) ^ -int64(u&1)
	} else {
		u, n, ok := readCompactUvarint(data[st.cursor:])
		if !ok {
			return false
		}
		st.cursor += n
		st.value += int64(u>>1) ^ -int64(u&1)
	}
	st.next = ordinal + 1
	return true
}

func packCrossFDTable(
	skelBuf []byte,
	skelUsed, pos int,
	static, dictDir, dictData []byte,
	dictCount, maxStaticEntry int,
) (pad uint8, off uint16, nextSkel int) {
	if dictCount > 64 || skelUsed < pos {
		return 0, 0, skelUsed
	}
	var stride int
	switch {
	case maxStaticEntry <= 15:
		pad, stride = 1, 16
	case maxStaticEntry <= 31:
		pad, stride = 2, 32
	case maxStaticEntry <= 63:
		pad, stride = 3, 64
	default:
		return 0, 0, skelUsed
	}
	if skelUsed+dictCount*stride+1 > len(skelBuf) {
		return 0, 0, skelUsed
	}
	base := skelUsed
	prevD := 0
	for id := range dictCount {
		curEnd := int(binary.LittleEndian.Uint16(dictDir[id*2:]))
		p := base + id*stride
		el := copy(skelBuf[p+1:p+stride], static)
		el += copy(skelBuf[p+1+el:p+stride], dictData[prevD:curEnd])
		skelBuf[p] = byte(el)
		prevD = curEnd
	}
	return pad, uint16(base), base + dictCount*stride
}
