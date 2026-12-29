package storeio

import (
	"encoding/binary"
	"math"
)

// TimestampNanos delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) TimestampNanos(row int) (int64, error) {
	n, err := c.inner.TimestampNanos(row)
	return n, mapStructuralErr(err)
}

// CountTimestampEqual delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) CountTimestampEqual(target int64) (int, error) {
	n, err := c.inner.CountTimestampEqual(target)
	return n, mapStructuralErr(err)
}

// CountTimestampRange delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) CountTimestampRange(lo, hi int64, loIncl, hiIncl bool) (int, error) {
	n, err := c.inner.CountTimestampRange(lo, hi, loIncl, hiIncl)
	return n, mapStructuralErr(err)
}

func (c *StructuralColumn) clampTimestampUnitBounds(lo, hi int64, loIncl, hiIncl bool) (uint64, uint64, bool) {
	scale := uint64(c.tsScale)
	if !loIncl {
		if lo == math.MaxInt64 {
			return 0, 0, false
		}
		lo++
	}
	if !hiIncl {
		if hi == math.MinInt64 {
			return 0, 0, false
		}
		hi--
	}
	if lo > hi || hi < c.tsBase {
		return 0, 0, false
	}
	var loU uint64
	if lo > c.tsBase {
		diff := uint64(lo) - uint64(c.tsBase)
		loU = (diff-1)/scale + 1
		if loU > c.tsMaxDelta {
			return 0, 0, false
		}
	}
	hiU := (uint64(hi) - uint64(c.tsBase)) / scale
	if hiU < loU {
		return 0, 0, false
	}
	if hiU > c.tsMaxDelta {
		hiU = c.tsMaxDelta
	}
	return loU, hiU, true
}

func (c *StructuralColumn) parseTimestampMeta(body []byte) error {
	if len(body) < 4 {
		return ErrStructuralCorrupt
	}
	sep, frac, sufLen, width := body[0], body[1], int(body[2]), body[3]
	body = body[4:]
	if len(body) < sufLen+16 {
		return ErrStructuralCorrupt
	}
	suffix := body[:sufLen]
	body = body[sufLen:]
	base := int64(binary.LittleEndian.Uint64(body[0:8]))
	maxDelta := binary.LittleEndian.Uint64(body[8:16])
	data := body[16:]
	c.tsBase = base
	c.tsScale = timestampUnitScale(frac)
	c.tsWidth = width
	c.tsSep = sep
	c.tsFrac = frac
	c.tsSuffix = suffix
	c.tsData = data
	c.tsMinDelta = 0
	c.tsMaxDelta = maxDelta
	return nil
}

func timestampUnitScale(frac uint8) int64 {
	switch {
	case frac == 0:
		return 1_000_000_000
	case frac <= 3:
		return 1_000_000
	case frac <= 6:
		return 1_000
	default:
		return 1
	}
}

func parseTimestampStrict(b []byte) (nanos int64, sep byte, frac uint8, suffix []byte, ok bool) {
	if len(b) < 20 {
		return 0, 0, 0, nil, false
	}
	if b[4] != '-' || b[7] != '-' || b[13] != ':' || b[16] != ':' {
		return 0, 0, 0, nil, false
	}
	sep = b[10]
	if sep != 'T' && sep != ' ' {
		return 0, 0, 0, nil, false
	}
	year, ok := parse4Digits(b[0], b[1], b[2], b[3])
	if !ok || year < 1970 || year > 2261 {
		return 0, 0, 0, nil, false
	}
	month, ok := parse2Digits(b[5], b[6])
	if !ok || month < 1 || month > 12 {
		return 0, 0, 0, nil, false
	}
	day, ok := parse2Digits(b[8], b[9])
	if !ok || day < 1 || day > daysInMonth(year, month) {
		return 0, 0, 0, nil, false
	}
	hour, ok := parse2Digits(b[11], b[12])
	if !ok || hour > 23 {
		return 0, 0, 0, nil, false
	}
	minute, ok := parse2Digits(b[14], b[15])
	if !ok || minute > 59 {
		return 0, 0, 0, nil, false
	}
	second, ok := parse2Digits(b[17], b[18])
	if !ok || second > 59 {
		return 0, 0, 0, nil, false
	}
	pos := 19
	var fracNanos int64
	if b[pos] == '.' {
		pos++
		fStart := pos
		mul := int64(100_000_000)
		for pos < len(b) && b[pos] >= '0' && b[pos] <= '9' {
			if pos-fStart >= 9 {
				return 0, 0, 0, nil, false
			}
			fracNanos += int64(b[pos]-'0') * mul
			mul /= 10
			pos++
		}
		nFrac := pos - fStart
		if nFrac == 0 {
			return 0, 0, 0, nil, false
		}
		frac = uint8(nFrac)
	}
	suffix = b[pos:]
	var offsetSec int64
	if len(suffix) == 1 && suffix[0] == 'Z' {
		offsetSec = 0
	} else if len(suffix) == 6 && (suffix[0] == '+' || suffix[0] == '-') && suffix[3] == ':' {
		oh, ok1 := parse2Digits(suffix[1], suffix[2])
		om, ok2 := parse2Digits(suffix[4], suffix[5])
		if !ok1 || !ok2 || oh > 23 || om > 59 {
			return 0, 0, 0, nil, false
		}
		offsetSec = int64(oh*3600 + om*60)
		if suffix[0] == '+' {
			offsetSec = -offsetSec
		}
	} else {
		return 0, 0, 0, nil, false
	}
	days := daysFromCivil(year, month, day)
	sec := days*86400 + int64(hour)*3600 + int64(minute)*60 + int64(second) + offsetSec
	if sec < 0 || sec > 9_223_372_036 {
		return 0, 0, 0, nil, false
	}
	return sec*1_000_000_000 + fracNanos, sep, frac, suffix, true
}

func parse2Digits(a, b byte) (int, bool) {
	if a < '0' || a > '9' || b < '0' || b > '9' {
		return 0, false
	}
	return int(a-'0')*10 + int(b-'0'), true
}

func parse4Digits(a, b, c, d byte) (int, bool) {
	hi, ok1 := parse2Digits(a, b)
	lo, ok2 := parse2Digits(c, d)
	return hi*100 + lo, ok1 && ok2
}

func isLeapYear(y int) bool {
	return (y%4 == 0 && y%100 != 0) || y%400 == 0
}

func daysInMonth(y, m int) int {
	switch m {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if isLeapYear(y) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

func daysFromCivil(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := m
	if m > 2 {
		mp -= 3
	} else {
		mp += 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}

func unpackBitsAt(data []byte, row int, width uint8) uint64 {
	if width == 0 {
		return 0
	}
	if width == 8 {
		return uint64(data[row])
	}
	if width == 16 {
		return uint64(binary.LittleEndian.Uint16(data[row*2:]))
	}
	if width == 32 {
		return uint64(binary.LittleEndian.Uint32(data[row*4:]))
	}
	if width == 64 {
		return binary.LittleEndian.Uint64(data[row*8:])
	}
	bitPos := uint64(row) * uint64(width)
	byteIdx := int(bitPos >> 3)
	shift := uint(bitPos & 7)
	mask := (uint64(1) << width) - 1
	if byteIdx+8 <= len(data) {
		return (binary.LittleEndian.Uint64(data[byteIdx:]) >> shift) & mask
	}
	var lo uint64
	for i := 0; byteIdx+i < len(data); i++ {
		lo |= uint64(data[byteIdx+i]) << (uint(i) * 8)
	}
	val := lo >> shift
	if int(shift)+int(width) > 64 {
		val |= uint64(data[byteIdx+8]) << (64 - shift)
	}
	return val & mask
}

func countStructuralRangeU32Scalar(data []byte, rows int, lo, hi uint32) int {
	hits := 0
	for i := range rows {
		v := binary.LittleEndian.Uint32(data[i*4:])
		if v >= lo && v <= hi {
			hits++
		}
	}
	return hits
}
