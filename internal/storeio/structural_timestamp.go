package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
)

// TimestampNanos returns row's Unix timestamp in nanoseconds.
func (c *StructuralColumn) TimestampNanos(row int) (int64, error) {
	if c.kind != StructuralTimestamp {
		return 0, ErrStructuralWrongKind
	}
	if row < 0 || row >= c.rows {
		return 0, ErrStructuralRowOutOfRange
	}
	delta := unpackBitsAt(c.tsData, row, c.tsWidth)
	return c.tsBase + int64(delta)*c.tsScale, nil
}

// CountTimestampEqual counts rows whose Unix nanosecond value equals target
// without parsing any timestamp strings.
func (c *StructuralColumn) CountTimestampEqual(target int64) (int, error) {
	return c.CountTimestampRange(target, target, true, true)
}

// CountTimestampRange counts rows in the specified nanosecond interval without
// parsing any timestamp strings. Uses SIMD kernels for matching bit widths.
func (c *StructuralColumn) CountTimestampRange(lo, hi int64, loIncl, hiIncl bool) (int, error) {
	if c.kind != StructuralTimestamp {
		return 0, ErrStructuralWrongKind
	}
	if c.rows == 0 {
		return 0, nil
	}
	// Convert nanosecond bounds into unit deltas relative to c.tsBase.
	loUnit, hiUnit, ok := c.clampTimestampUnitBounds(lo, hi, loIncl, hiIncl)
	if !ok {
		return 0, nil
	}
	if c.tsWidth == 0 {
		// Every row equals delta 0.
		if loUnit == 0 {
			return c.rows, nil
		}
		return 0, nil
	}
	if loUnit == 0 && hiUnit >= c.tsMaxDelta {
		return c.rows, nil
	}
	switch c.tsWidth {
	case 7:
		if loUnit == hiUnit {
			return countCompactPacked7EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked7BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 8:
		if loUnit == hiUnit {
			return countCompactPacked8EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked8BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 10:
		if loUnit == hiUnit {
			return countCompactPacked10EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked10BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 16:
		if loUnit == hiUnit {
			return countCompactPacked16EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked16BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 32:
		return countStructuralRangeU32Impl(c.tsData, c.rows, uint32(loUnit), uint32(hiUnit)), nil
	}
	return countPackedRangeScalar(c.tsData, c.rows, c.tsWidth, loUnit, hiUnit), nil
}

// clampTimestampUnitBounds converts signed nanosecond bounds into unsigned
// delta bounds relative to c.tsBase without int64 overflow even for
// math.MinInt64 / math.MaxInt64 or negative/pre-1970 query endpoints.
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

// --- Timestamp encoder/decoder (FOR-delta bit-packed) ---

func tryEncodeTimestamps(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	nanos, sep, frac, suffix, ok := parseTimestampStrict(rows[0])
	if !ok {
		return nil, false
	}
	scale := timestampUnitScale(frac)
	if cap(scratch.tsValues) < len(rows) {
		scratch.tsValues = make([]int64, len(rows))
	}
	values := scratch.tsValues[:len(rows)]
	values[0] = nanos
	minV, maxV := nanos, nanos
	for i := 1; i < len(rows); i++ {
		n, s2, f2, suf2, ok := parseTimestampStrict(rows[i])
		if !ok || s2 != sep || f2 != frac || !bytes.Equal(suf2, suffix) {
			return nil, false
		}
		values[i] = n
		if n < minV {
			minV = n
		}
		if n > maxV {
			maxV = n
		}
	}
	spanUnits := uint64(maxV-minV) / uint64(scale)
	width := uint8(bits.Len64(spanUnits))
	// Prefer byte-aligned/SIMD widths when close? No: exact minimum bit width
	// minimizes disk space while width 7, 8, 10, 16, 32 still hit SIMD kernels.
	dst = appendStructuralHeader(dst, StructuralTimestamp, len(rows))
	dst = append(dst, sep, frac, uint8(len(suffix)), width)
	dst = append(dst, suffix...)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
	dst = binary.LittleEndian.AppendUint64(dst, spanUnits)
	if width > 0 {
		dst = packTimestampDeltas(dst, values, minV, uint64(scale), width)
	}
	return dst, true
}

func (c *StructuralColumn) parseTimestamp(body []byte) error {
	if len(body) < 4 {
		return ErrStructuralCorrupt
	}
	sep, frac, sufLen, width := body[0], body[1], int(body[2]), body[3]
	if (sep != 'T' && sep != ' ') || frac > 9 || width > 64 {
		return ErrStructuralCorrupt
	}
	body = body[4:]
	if len(body) < sufLen+16 {
		return ErrStructuralCorrupt
	}
	suffix := body[:sufLen]
	if !validTimestampSuffix(suffix) {
		return ErrStructuralCorrupt
	}
	body = body[sufLen:]
	base := int64(binary.LittleEndian.Uint64(body[0:8]))
	maxDelta := binary.LittleEndian.Uint64(body[8:16])
	data := body[16:]
	needBytes := packedByteLen(c.rows, width)
	if len(data) != needBytes {
		return ErrStructuralCorrupt
	}
	if width == 0 && maxDelta != 0 {
		return ErrStructuralCorrupt
	}
	if width > 0 && bits.Len64(maxDelta) > int(width) {
		return ErrStructuralCorrupt
	}
	scale := timestampUnitScale(frac)
	if base < 0 || maxDelta > 0 && uint64(1<<63-1-base)/uint64(scale) < maxDelta {
		return ErrStructuralCorrupt
	}
	c.tsBase = base
	c.tsScale = scale
	c.tsWidth = width
	c.tsSep = sep
	c.tsFrac = frac
	c.tsSuffix = suffix
	c.tsData = data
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

func validTimestampSuffix(s []byte) bool {
	if len(s) == 1 && (s[0] == 'Z' || s[0] == 'z') {
		return true
	}
	if len(s) == 6 && (s[0] == '+' || s[0] == '-') && s[3] == ':' {
		hh, ok1 := parse2Digits(s[1], s[2])
		mm, ok2 := parse2Digits(s[4], s[5])
		return ok1 && ok2 && hh <= 23 && mm <= 59
	}
	return false
}

// parseTimestampStrict parses canonical RFC3339/ISO-8601 timestamps in years
// 1970..2261 without heap allocation or time.Parse overhead.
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
	at := 19
	var fracNanos int64
	if b[at] == '.' {
		at++
		start := at
		mult := int64(100_000_000)
		for at < len(b) && b[at] >= '0' && b[at] <= '9' {
			if at-start >= 9 {
				return 0, 0, 0, nil, false
			}
			fracNanos += int64(b[at]-'0') * mult
			mult /= 10
			at++
		}
		if at == start {
			return 0, 0, 0, nil, false
		}
		frac = uint8(at - start)
	}
	suffix = b[at:]
	if !validTimestampSuffix(suffix) {
		return 0, 0, 0, nil, false
	}
	// Apply exact timezone offset to compute true UTC Unix nanoseconds.
	var offsetSec int64
	if len(suffix) == 6 {
		hh, _ := parse2Digits(suffix[1], suffix[2])
		mm, _ := parse2Digits(suffix[4], suffix[5])
		offsetSec = int64(hh*3600 + mm*60)
		if suffix[0] == '-' {
			offsetSec = -offsetSec
		}
	}
	days := daysFromCivil(year, month, day)
	secs := days*86400 + int64(hour*3600+minute*60+second) - offsetSec
	nanos = secs*1_000_000_000 + fracNanos
	// Keep round-trip strictly within year 1970..2261 even after offset shift.
	localDays := (secs + offsetSec) / 86400
	if localDays < 0 || secs < 0 {
		return 0, 0, 0, nil, false
	}
	return nanos, sep, frac, suffix, true
}

func formatTimestamp(dst []byte, nanos int64, sep byte, frac uint8, suffix []byte) []byte {
	var offsetSec int64
	if len(suffix) == 6 {
		hh, _ := parse2Digits(suffix[1], suffix[2])
		mm, _ := parse2Digits(suffix[4], suffix[5])
		offsetSec = int64(hh*3600 + mm*60)
		if suffix[0] == '-' {
			offsetSec = -offsetSec
		}
	}
	secs := nanos / 1_000_000_000
	fracNanos := nanos % 1_000_000_000
	if fracNanos < 0 {
		secs--
		fracNanos += 1_000_000_000
	}
	local := secs + offsetSec
	days := local / 86400
	tod := local % 86400
	if tod < 0 {
		days--
		tod += 86400
	}
	year, month, day := civilFromDays(days)
	hour := tod / 3600
	minute := (tod % 3600) / 60
	second := tod % 60

	var buf [36]byte
	put4Digits(buf[0:4], year)
	buf[4] = '-'
	put2Digits(buf[5:7], month)
	buf[7] = '-'
	put2Digits(buf[8:10], day)
	buf[10] = sep
	put2Digits(buf[11:13], int(hour))
	buf[13] = ':'
	put2Digits(buf[14:16], int(minute))
	buf[16] = ':'
	put2Digits(buf[17:19], int(second))
	n := 19
	if frac > 0 {
		buf[n] = '.'
		n++
		var fbuf [9]byte
		v := fracNanos
		for i := 8; i >= 0; i-- {
			fbuf[i] = byte('0' + v%10)
			v /= 10
		}
		n += copy(buf[n:], fbuf[:frac])
	}
	dst = append(dst, buf[:n]...)
	return append(dst, suffix...)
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

func put2Digits(dst []byte, v int) {
	dst[0] = byte('0' + v/10)
	dst[1] = byte('0' + v%10)
}

func put4Digits(dst []byte, v int) {
	put2Digits(dst[0:2], v/100)
	put2Digits(dst[2:4], v%100)
}

func isLeapYear(y int) bool {
	return (y%4 == 0 && y%100 != 0) || y%400 == 0
}

func daysInMonth(y, m int) int {
	switch m {
	case 2:
		if isLeapYear(y) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	default:
		return 31
	}
}

// Howard Hinnant's civil-from-days / days-from-civil (exact Gregorian).
func daysFromCivil(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	yoe := y - era*400
	mp := m
	if m > 2 {
		mp -= 3
	} else {
		mp += 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era*146097 + doe - 719468)
}

func civilFromDays(z int64) (y, m, d int) {
	z += 719468
	era := z / 146097
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = int(yoe + era*400)
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

// --- Bit-packing helpers (little-endian bitstream, exact minimum width) ---

func packedByteLen(rows int, width uint8) int {
	if width == 0 || rows == 0 {
		return 0
	}
	return int((uint64(rows)*uint64(width) + 7) >> 3)
}

func packTimestampDeltas(dst []byte, values []int64, base int64, scale uint64, width uint8) []byte {
	need := packedByteLen(len(values), width)
	start := len(dst)
	if cap(dst)-start < need {
		nd := make([]byte, start+need)
		copy(nd, dst)
		dst = nd
	} else {
		dst = dst[:start+need]
		clear(dst[start:])
	}
	out := dst[start : start+need]
	if width == 8 {
		for i, v := range values {
			out[i] = byte(uint64(v-base) / scale)
		}
		return dst
	}
	if width == 16 {
		for i, v := range values {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(uint64(v-base)/scale))
		}
		return dst
	}
	if width == 32 {
		for i, v := range values {
			binary.LittleEndian.PutUint32(out[i*4:], uint32(uint64(v-base)/scale))
		}
		return dst
	}
	if width == 64 {
		for i, v := range values {
			binary.LittleEndian.PutUint64(out[i*8:], uint64(v-base)/scale)
		}
		return dst
	}
	var bitPos uint64
	for _, v := range values {
		d := uint64(v-base) / scale
		byteIdx := bitPos >> 3
		shift := uint(bitPos & 7)
		val := d << shift
		for b := 0; b < 8 && int(byteIdx)+b < len(out); b++ {
			out[int(byteIdx)+b] |= byte(val >> (b * 8))
		}
		if shift > 0 && int(byteIdx)+8 < len(out) {
			out[int(byteIdx)+8] |= byte(d >> (64 - shift))
		}
		bitPos += uint64(width)
	}
	return dst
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
	var v uint64
	avail := min(8, len(data)-byteIdx)
	for b := range avail {
		v |= uint64(data[byteIdx+b]) << (b * 8)
	}
	v >>= shift
	if shift+uint(width) > 64 && byteIdx+8 < len(data) {
		v |= uint64(data[byteIdx+8]) << (64 - shift)
	}
	if width < 64 {
		v &= 1<<uint(width) - 1
	}
	return v
}

func countPackedRangeScalar(data []byte, rows int, width uint8, lo, hi uint64) int {
	span := hi - lo
	matched := 0
	for i := range rows {
		if unpackBitsAt(data, i, width)-lo <= span {
			matched++
		}
	}
	return matched
}

func countStructuralRangeU32Scalar(data []byte, rows int, lo, hi uint32) int {
	span := hi - lo
	matched := 0
	for i := range rows {
		v := binary.LittleEndian.Uint32(data[i*4:])
		if v-lo <= span {
			matched++
		}
	}
	return matched
}
