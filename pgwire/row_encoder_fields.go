package pgwire

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/pgv3enc"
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

func hasExponent(number []byte) bool { return pgv3enc.HasExponent(number) }

// isZero reports whether no digit before number's exponent is other than zero.
func isZero(number []byte) bool { return pgv3enc.IsZeroNumber(number) }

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
			return appendFixed8(dst, uint64(at.Micros(fraction))), nil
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
	out, err := pgv3enc.AppendByteaField(dst, text, bin, end)
	if err != nil {
		return out, rowTooLarge()
	}
	return out, nil
}

// appendTimestampText appends timestamp_out's or, at UTC, timestamptz_out's
// spelling. It returns false for a value that is not a finite timestamp, which
// is sent as it is stored.
func appendTimestampText(dst, text []byte, withTZ bool) ([]byte, bool) {
	return pgv3enc.AppendTimestampText(dst, text, withTZ)
}

// An isoTime holds the numbers of YYYY-MM-DD HH:MM:SS.
type isoTime = pgv3enc.ISOTime

// isoTimestamp reads a UTC timestamp in the form the engine stores.
func isoTimestamp(text []byte) (at isoTime, fraction []byte, ok bool) {
	return pgv3enc.ParseISOTimestamp(text)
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
	return pgv3enc.AppendNumericField(dst, neg, digits, scale)
}

func appendAlignedBase10000(dst []byte, u uint64, fracGroups int, sign, dscale uint16) []byte {
	return pgv3enc.AppendAlignedBase10000(dst, u, fracGroups, sign, dscale)
}
