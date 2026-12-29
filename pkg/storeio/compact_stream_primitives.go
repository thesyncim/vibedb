package storeio

import (
	"encoding/binary"
	"math/bits"
)

func compactUvarintLen(value uint64) int {
	return (bits.Len64(value|1) + 6) / 7
}

func putCompactUvarint(dst []byte, value uint64) int {
	if value < 0x80 {
		dst[0] = byte(value)
		return 1
	}
	if value < 0x4000 {
		dst[0] = byte(value) | 0x80
		dst[1] = byte(value >> 7)
		return 2
	}
	i := 0
	for value >= 0x80 {
		dst[i] = byte(value) | 0x80
		value >>= 7
		i++
	}
	dst[i] = byte(value)
	return i + 1
}

func compactCommonPrefix(a, b []byte) int {
	if len(a) == 0 || len(b) == 0 || a[0] != b[0] {
		return 0
	}
	return compactCommonPrefixEqualHead(a, b)
}

// Keep the immediate mismatch case in the small, inlinable caller.
func compactCommonPrefixEqualHeadScalar(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	// Canonical scalar strings often share long payloads. Compare whole words
	// without reading beyond either slice; little-endian bit order identifies
	// the first different byte on every architecture, including unaligned data.
	for n-i >= 32 {
		x0 := binary.LittleEndian.Uint64(a[i:]) ^ binary.LittleEndian.Uint64(b[i:])
		x1 := binary.LittleEndian.Uint64(a[i+8:]) ^ binary.LittleEndian.Uint64(b[i+8:])
		x2 := binary.LittleEndian.Uint64(a[i+16:]) ^ binary.LittleEndian.Uint64(b[i+16:])
		x3 := binary.LittleEndian.Uint64(a[i+24:]) ^ binary.LittleEndian.Uint64(b[i+24:])
		if x0|x1|x2|x3 != 0 {
			switch {
			case x0 != 0:
				return i + bits.TrailingZeros64(x0)/8
			case x1 != 0:
				return i + 8 + bits.TrailingZeros64(x1)/8
			case x2 != 0:
				return i + 16 + bits.TrailingZeros64(x2)/8
			default:
				return i + 24 + bits.TrailingZeros64(x3)/8
			}
		}
		i += 32
	}
	for n-i >= 8 {
		different := binary.LittleEndian.Uint64(a[i:]) ^ binary.LittleEndian.Uint64(b[i:])
		if different != 0 {
			return i + bits.TrailingZeros64(different)/8
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func appendCompactUvarint(dst []byte, value uint64) []byte {
	if value < 0x80 {
		return append(dst, byte(value))
	}
	for value >= 0x80 {
		dst = append(dst, byte(value)|0x80)
		value >>= 7
	}
	return append(dst, byte(value))
}

func readCompactUvarint(src []byte) (uint64, int, bool) {
	if len(src) == 0 {
		return 0, 0, false
	}
	b0 := src[0]
	if b0 < 0x80 {
		return uint64(b0), 1, true
	}
	if len(src) < 2 {
		return 0, 0, false
	}
	b1 := src[1]
	value := uint64(b0&0x7f) | uint64(b1&0x7f)<<7
	if b1 < 0x80 {
		return value, 2, true
	}
	limit := min(len(src), 10)
	for i := 2; i < limit; i++ {
		b := src[i]
		if i == 9 && b > 1 {
			return 0, 0, false
		}
		value |= uint64(b&0x7f) << uint(7*i)
		if b < 0x80 {
			return value, i + 1, true
		}
	}
	return 0, 0, false
}

func compactPutBits(dst []byte, bit, width int, value uint64) {
	if width <= 0 {
		return
	}
	byteIndex := bit >> 3
	shift := bit & 7
	if byteIndex+8 <= len(dst) && shift+width <= 64 {
		if width < 64 {
			value &= (uint64(1) << width) - 1
		}
		word := binary.LittleEndian.Uint64(dst[byteIndex:]) | (value << shift)
		binary.LittleEndian.PutUint64(dst[byteIndex:], word)
		return
	}
	for width > 0 {
		byteIndex := bit >> 3
		shift := bit & 7
		take := min(width, 8-shift)
		mask := uint64(1<<take) - 1
		dst[byteIndex] |= byte(value&mask) << shift
		value >>= take
		bit += take
		width -= take
	}
}

func compactReadBits(src []byte, bit, width int) uint64 {
	if width <= 0 {
		return 0
	}
	byteIndex := bit >> 3
	shift := bit & 7
	n := len(src)
	if byteIndex+8 <= n && shift+width <= 64 {
		v := binary.LittleEndian.Uint64(src[byteIndex:]) >> uint(shift)
		if width == 64 {
			return v
		}
		return v & ((uint64(1) << uint(width)) - 1)
	}
	if byteIndex+4 <= n && shift+width <= 32 {
		v := uint64(binary.LittleEndian.Uint32(src[byteIndex:]) >> uint(shift))
		if width == 32 {
			return v
		}
		return v & ((uint64(1) << uint(width)) - 1)
	}
	if byteIndex+2 <= n && shift+width <= 16 {
		v := uint64(binary.LittleEndian.Uint16(src[byteIndex:]) >> uint(shift))
		return v & ((uint64(1) << uint(width)) - 1)
	}
	if byteIndex < n && shift+width <= 8 {
		return uint64((src[byteIndex] >> uint(shift)) & ((1 << uint(width)) - 1))
	}
	var value uint64
	written := 0
	for width > 0 {
		byteIndex = bit >> 3
		shift = bit & 7
		take := min(width, 8-shift)
		mask := byte(1<<uint(take)) - 1
		value |= uint64((src[byteIndex]>>uint(shift))&mask) << uint(written)
		written += take
		bit += take
		width -= take
	}
	return value
}

// decodePackedDeltaSteps applies steps zigzag-encoded packed deltas of bit
// width w starting from value using a 64-bit bit-buffer refill loop with 4x
// unrolling to eliminate per-element compactReadBits calls and multiplies.
func decodePackedDeltaSteps(value int64, packed []byte, width, steps int) int64 {
	if steps <= 0 || width <= 0 {
		return value
	}
	if width <= 32 && len(packed) >= 8 {
		w := uint(width)
		w4 := width * 4
		mask := (uint64(1) << w) - 1
		var buf uint64
		have := 0
		bitOff := 0
		n := len(packed)
		for steps >= 4 {
			if have < w4 {
				pos := bitOff >> 3
				if pos+8 > n {
					break
				}
				sh := uint(bitOff & 7)
				buf = binary.LittleEndian.Uint64(packed[pos:]) >> sh
				have = 64 - int(sh)
				if have < w4 {
					break
				}
			}
			u := buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			u = buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			u = buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			u = buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			have -= w4
			bitOff += w4
			steps -= 4
		}
		for steps > 0 {
			if have < width {
				pos := bitOff >> 3
				if pos+8 > n {
					break
				}
				sh := uint(bitOff & 7)
				buf = binary.LittleEndian.Uint64(packed[pos:]) >> sh
				have = 64 - int(sh)
			}
			u := buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			have -= width
			bitOff += width
			steps--
		}
		for steps > 0 {
			u := compactReadBits(packed, bitOff, width)
			value += int64(u>>1) ^ -int64(u&1)
			bitOff += width
			steps--
		}
		return value
	}
	bitOff := 0
	for range steps {
		u := compactReadBits(packed, bitOff, width)
		value += int64(u>>1) ^ -int64(u&1)
		bitOff += width
	}
	return value
}

func compactDateOrdinal(value []byte) (int32, bool) {
	if len(value) != 12 || value[0] != '"' || value[11] != '"' ||
		value[5] != '-' || value[8] != '-' {
		return 0, false
	}
	digit := func(at int) (int, bool) {
		if value[at] < '0' || value[at] > '9' {
			return 0, false
		}
		return int(value[at] - '0'), true
	}
	read2 := func(at int) (int, bool) {
		a, ok := digit(at)
		if !ok {
			return 0, false
		}
		b, ok := digit(at + 1)
		return a*10 + b, ok
	}
	y0, ok0 := read2(1)
	y1, ok1 := read2(3)
	month, ok2 := read2(6)
	day, ok3 := read2(9)
	if !ok0 || !ok1 || !ok2 || !ok3 {
		return 0, false
	}
	year := y0*100 + y1
	if month < 1 || month > 12 {
		return 0, false
	}
	monthDays := [...]int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	leap := year%4 == 0 && (year%100 != 0 || year%400 == 0)
	limit := monthDays[month-1]
	if month == 2 && leap {
		limit++
	}
	if day < 1 || day > limit {
		return 0, false
	}
	days := compactDaysBeforeYear(year)
	for m := 1; m < month; m++ {
		days += monthDays[m-1]
		if m == 2 && leap {
			days++
		}
	}
	return int32(days + day - 1), true
}

func compactDaysBeforeYear(year int) int {
	return year*365 + (year+3)/4 - (year+99)/100 + (year+399)/400
}

func appendCompactDateArithmetic(dst []byte, ordinal int32) []byte {
	// Shift the ordinal's 0000-01-01 origin to a March-based 400-year era.
	// March makes leap day the final day of a year, allowing direct division
	// instead of a year search and month loop. The negative-era branch covers
	// only 0000-01-01 through 0000-02-29 under Go's truncating division.
	z := int64(ordinal) - 60
	era := z / 146097
	if z < 0 {
		era = (z - 146096) / 146097
	}
	dayOfEra := z - era*146097
	yearOfEra := (dayOfEra - dayOfEra/1460 + dayOfEra/36524 - dayOfEra/146096) / 365
	year := yearOfEra + era*400
	dayOfYear := dayOfEra - (365*yearOfEra + yearOfEra/4 - yearOfEra/100)
	monthPrime := (5*dayOfYear + 2) / 153
	day := dayOfYear - (153*monthPrime+2)/5 + 1
	month := monthPrime + 3
	if monthPrime >= 10 {
		month -= 12
	}
	if month <= 2 {
		year++
	}
	return append(dst,
		'"', byte('0'+year/1000), byte('0'+year/100%10),
		byte('0'+year/10%10), byte('0'+year%10), '-',
		byte('0'+month/10), byte('0'+month%10), '-',
		byte('0'+day/10), byte('0'+day%10), '"',
	)
}
