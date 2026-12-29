package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"math"

	"github.com/thesyncim/vibedb/query"
)

// spelledInt reads a computed integer that carries its digits only. It refuses
// one outside int4, or int2 if short.
func spelledInt(cell *query.Cell, short bool) (int64, bool) {
	if _, native := query.CellInt64(cell); native || query.CellKind(cell) != query.TypeNumber {
		return 0, false
	}
	v, err := parseASCIIInt64(query.CellPayload(cell))
	return v, err == nil && v == int64(int32(v)) && (!short || v == int64(int16(v)))
}

func hasExponent(number []byte) bool {
	for _, c := range number {
		if c|0x20 == 'e' {
			return true
		}
	}
	return false
}

// isZero reports whether no digit before number's exponent is other than zero.
func isZero(number []byte) bool {
	for _, c := range number {
		if c|0x20 == 'e' {
			break
		}
		if c >= '1' && c <= '9' {
			return false
		}
	}
	return true
}

// numericSpelling returns a numeric value's digits. An exact number may be
// stored as a string.
func numericSpelling(cell *query.Cell, scratch []byte) []byte {
	if text, ok := query.CellText(cell); ok {
		return text
	}
	if payload := query.CellPayload(cell); len(payload) != 0 {
		return payload
	}
	return cell.AppendJSON(scratch)
}

// appendJSONField appends a value that has to be spelled: a number, whose
// internal exponent clients never see, or a computed value without source
// bytes.
func appendJSONField(dst []byte, cell *query.Cell, op wireOp, end int) ([]byte, error) {
	value := query.CellPayload(cell)
	var scratch [64]byte
	if op == opNumeric {
		value = numericSpelling(cell, scratch[:0])
		if len(value) > 1 && value[0] == '-' && value[1] == '0' && isZero(value) {
			value = value[1:] // numeric has no negative zero
		}
	} else if value == nil {
		if op == opJSON {
			switch query.CellKind(cell) {
			case query.TypeNumber:
				if v, ok := query.CellInt64(cell); ok {
					return appendIntField(dst, v), nil
				}
			case query.TypeBool:
				if v, ok := query.CellBool(cell); ok {
					if v {
						return append(dst, 0, 0, 0, 4, 't', 'r', 'u', 'e'), nil
					}
					return append(dst, 0, 0, 0, 5, 'f', 'a', 'l', 's', 'e'), nil
				}
			}
		}
		value = cell.AppendJSON(scratch[:0])
	}
	if len(value) == 0 && op != opNumeric {
		return dst, cellTypeMismatch()
	}
	size, positional := len(value), false
	if (op == opNumeric || query.CellKind(cell) == query.TypeNumber) && hasExponent(value) {
		size, positional = query.PositionalNumberLen(value), true
	}
	if op == opJSONBBinary {
		size++
	}
	if size > end-len(dst)-4 {
		return dst, rowTooLarge()
	}
	dst = appendUint32(dst, uint32(size))
	if op == opJSONBBinary {
		dst = append(dst, 1) // jsonb's binary version
	}
	if positional {
		return query.AppendPositionalNumber(dst, value), nil
	}
	return append(dst, value...), nil
}

// appendParsedField appends a value the engine stores as a string and the
// column's type spells differently.
func appendParsedField(dst, text []byte, op wireOp, end int) ([]byte, error) {
	switch op {
	case opTimestamp, opTimestampTZ:
		at := len(dst)
		dst, ok := appendTimestampText(append(dst, 0, 0, 0, 0), text, op == opTimestampTZ)
		if !ok {
			if len(dst)+len(text) > end {
				return dst, rowTooLarge()
			}
			dst = append(dst, text...)
		}
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil

	case opTimestampBinary, opTimestampTZBinary:
		if at, fraction, ok := isoTimestamp(text); ok {
			return appendFixed8(dst, uint64(at.micros(fraction))), nil
		}
		us, ok := parsePGTimestampMicros(text, op == opTimestampTZBinary)
		if isPGInfinity(text) {
			us, ok = math.MaxInt64, true
			if text[0] == '-' {
				us = math.MinInt64
			}
		}
		if !ok {
			return dst, cellNotBinary()
		}
		return appendFixed8(dst, uint64(us)), nil

	case opDateBinary:
		days, ok := parsePGDateDays(text)
		if isPGInfinity(text) {
			days, ok = math.MaxInt32, true
			if text[0] == '-' {
				days = math.MinInt32
			}
		}
		if !ok {
			return dst, cellNotBinary()
		}
		return appendUint32(append(dst, 0, 0, 0, 4), uint32(days)), nil

	case opTimeBinary:
		us, ok := parsePGTimeText(trimASCIIBytes(text))
		if !ok {
			return dst, cellNotBinary()
		}
		return appendFixed8(dst, uint64(us)), nil

	case opTimeTZBinary:
		value, err := timeTZBinary(text)
		return append(append(dst, 0, 0, 0, 12), value[:]...), err

	case opIntervalBinary:
		value, err := intervalBinary(text)
		return append(append(dst, 0, 0, 0, 16), value[:]...), err

	case opUUIDBinary:
		var value [16]byte
		if !parseCanonicalUUIDBytes(text, value[:]) {
			return dst, cellNotBinary()
		}
		return append(append(dst, 0, 0, 0, 16), value[:]...), nil

	case opBytea, opByteaBinary:
		return appendByteaField(dst, text, op == opByteaBinary, end)
	}
	return dst, newError(sqlstateInternalError, "unhandled result column type")
}

func appendByteaField(dst, text []byte, bin bool, end int) ([]byte, error) {
	encoded := isHexBytea(text)
	size := len(text)
	switch {
	case encoded && bin:
		size = hex.DecodedLen(len(text) - 2)
	case !encoded && !bin:
		size = 2 + hex.EncodedLen(len(text))
	}
	if size > end-len(dst)-4 {
		return dst, rowTooLarge()
	}
	dst = appendUint32(dst, uint32(size))
	if encoded != bin {
		return append(dst, text...), nil
	}
	if bin {
		dst, _ = hex.AppendDecode(dst, text[2:])
		return dst, nil
	}
	return hex.AppendEncode(append(dst, '\\', 'x'), text), nil
}

// appendTimestampText appends timestamp_out's or, at UTC, timestamptz_out's
// spelling. It returns false for a value that is not a finite timestamp, which
// is sent as it is stored.
func appendTimestampText(dst, text []byte, withTZ bool) ([]byte, bool) {
	// The usual stored form differs from the sent one in the separator, the
	// fraction's trailing zeros and the zone only.
	if _, fraction, ok := isoTimestamp(text); ok {
		n := len(fraction)
		for n > 1 && fraction[n-1] == '0' {
			n--
		}
		if n == 1 {
			n = 0 // the point
		}
		at := len(dst)
		dst = append(append(dst, text[:19]...), fraction[:n]...)
		dst[at+10] = ' '
		if withTZ {
			dst = append(dst, "+00"...)
		}
		return dst, true
	}
	y, m, d, h, mi, se, micros, offset, ok := parsePGTimestampText(trimASCIIBytes(text))
	if !ok {
		return dst, false
	}
	if withTZ && offset != 0 {
		sec := daysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se) - int64(offset)
		days := sec / 86400
		if sec %= 86400; sec < 0 {
			sec += 86400
			days--
		}
		if y, m, d = civilFromDays(days); y < 0 || y > 9999 {
			return dst, false
		}
		h, mi, se = int(sec/3600), int(sec%3600/60), int(sec%60)
	}
	dst = append(appendISODate(dst, y, m, d), ' ')
	dst = appendISOTime(dst, h, mi, se, micros)
	if withTZ {
		dst = append(dst, "+00"...)
	}
	return dst, true
}

// An isoTime holds the numbers of YYYY-MM-DD HH:MM:SS.
type isoTime struct{ century, year, month, day, hour, minute, second uint }

// isoTimestamp reads a UTC timestamp in the form the engine stores: a date and
// a time of day with a space or a T between them, then a fraction with its
// point, or none, and a Z or nothing. It refuses the last days of a month,
// which need the calendar, and every other form.
func isoTimestamp(text []byte) (at isoTime, fraction []byte, ok bool) {
	if len(text) < 19 || text[4] != '-' || text[7] != '-' || text[10] != ' ' && text[10] != 'T' ||
		text[13] != ':' || text[16] != ':' {
		return at, nil, false
	}
	at.century, at.year = twoDigits(text[0], text[1]), twoDigits(text[2], text[3])
	at.month, at.day = twoDigits(text[5], text[6]), twoDigits(text[8], text[9])
	at.hour, at.minute, at.second = twoDigits(text[11], text[12]), twoDigits(text[14], text[15]), twoDigits(text[17], text[18])
	if at.century > 99 || at.year > 99 || at.month-1 > 11 || at.day-1 > 27 ||
		at.hour > 23 || at.minute > 59 || at.second > 59 {
		return at, nil, false
	}
	fraction = text[19:]
	if n := len(fraction); n != 0 && fraction[n-1] == 'Z' {
		fraction = fraction[:n-1]
	}
	if len(fraction) == 0 {
		return at, nil, true
	}
	if len(fraction) < 2 || len(fraction) > 7 || fraction[0] != '.' {
		return at, nil, false
	}
	for _, c := range fraction[1:] {
		if c-'0' > 9 {
			return at, nil, false
		}
	}
	return at, fraction, true
}

// micros returns the microseconds from 2000-01-01 to at and its fraction.
func (at isoTime) micros(fraction []byte) int64 {
	us := 0
	if len(fraction) != 0 {
		for _, c := range fraction[1:] {
			us = us*10 + int(c-'0')
		}
		us *= int(pow10[7-len(fraction)])
	}
	days := daysFromCivil(int(at.century*100+at.year), int(at.month), int(at.day)) - pgEpochDays
	return (days*86400+int64(at.hour*3600+at.minute*60+at.second))*1e6 + int64(us)
}

// twoDigits returns the number a and b spell, or more than 99.
func twoDigits(a, b byte) uint {
	x, y := uint(a)-'0', uint(b)-'0'
	if x > 9 || y > 9 {
		return 1 << 20
	}
	return x*10 + y
}

// plainNumber reads a number of at most 16 digits without an exponent, or any
// native integer: digits / 10^scale.
func plainNumber(cell *query.Cell) (neg bool, digits uint64, scale int, ok bool) {
	number, ok := query.CellText(cell)
	if !ok {
		if query.CellKind(cell) != query.TypeNumber {
			return false, 0, 0, false
		}
		number = query.CellPayload(cell)
		if v, native := query.CellInt64(cell); native && len(number) == 0 {
			if v < 0 {
				return true, -uint64(v), 0, true
			}
			return false, uint64(v), 0, true
		}
	}
	if len(number) != 0 && number[0] == '-' {
		neg, number = true, number[1:]
	}
	if len(number) == 0 || len(number) > 17 {
		return false, 0, 0, false
	}
	point := -1
	for i, c := range number {
		if c-'0' <= 9 {
			digits = digits*10 + uint64(c-'0')
		} else if c == '.' && point < 0 {
			point = i
		} else {
			return false, 0, 0, false
		}
	}
	if point >= 0 {
		scale = len(number) - 1 - point
	}
	if count := len(number); count == 17 && point < 0 || count == 1 && point == 0 {
		return false, 0, 0, false
	}
	return neg, digits, scale, true
}

// appendNumericField appends numeric_send's form of digits / 10^scale: base
// 10000 digits aligned to the decimal point, without leading or trailing
// zeros. digits is at most 10^16 unless scale is 0.
func appendNumericField(dst []byte, neg bool, digits uint64, scale int) []byte {
	pad := -scale & 3
	var sign uint16
	if neg && digits != 0 {
		sign = pgNumericNeg
	}
	return appendAlignedBase10000(dst, digits*pow10[pad], (scale+pad)/4, sign, uint16(scale))
}

func appendAlignedBase10000(dst []byte, u uint64, fracGroups int, sign, dscale uint16) []byte {
	var groups [8]uint16
	n := 0
	for u > 0 {
		q := u / 10000
		groups[n] = uint16(u - q*10000)
		u = q
		n++
	}
	// Groups are stored least-significant first in groups[0:n].
	// Weight is the exponent of the most-significant group relative to decimal point.
	weight := n - 1 - fracGroups
	if n == 0 {
		weight = 0
	}
	// Trim trailing zero groups (least significant).
	lo := 0
	for lo < n && groups[lo] == 0 {
		lo++
	}
	ndigits := n - lo
	wireLen := uint32(8 + ndigits*2)
	dst = appendUint32(dst, wireLen)
	dst = binary.BigEndian.AppendUint16(dst, uint16(ndigits))
	dst = binary.BigEndian.AppendUint16(dst, uint16(int16(weight)))
	dst = binary.BigEndian.AppendUint16(dst, sign)
	dst = binary.BigEndian.AppendUint16(dst, dscale)
	for i := n - 1; i >= lo; i-- {
		dst = binary.BigEndian.AppendUint16(dst, groups[i])
	}
	return dst
}
