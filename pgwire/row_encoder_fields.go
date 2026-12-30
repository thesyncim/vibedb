package pgwire

import (
	"encoding/binary"
	"math"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// spelledInt reads a computed integer that carries its digits only. It refuses
// one outside int4, or int2 if short.
func spelledInt(cell *query.Cell, short bool) (int64, bool) {
	if _, native := query.CellInt64(cell); native || query.CellKind(cell) != query.TypeNumber {
		return 0, false
	}
	v, err := pgv3enc.ParseASCIIInt64(query.CellPayload(cell))
	return v, err == nil && v == int64(int32(v)) && (!short || v == int64(int16(v)))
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
		if len(value) > 1 && value[0] == '-' && value[1] == '0' && pgv3enc.IsZeroNumber(value) {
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
	if (op == opNumeric || query.CellKind(cell) == query.TypeNumber) && pgv3enc.HasExponent(value) {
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
		dst, ok := pgv3enc.AppendTimestampText(append(dst, 0, 0, 0, 0), text, op == opTimestampTZ)
		if !ok {
			if len(dst)+len(text) > end {
				return dst, rowTooLarge()
			}
			dst = append(dst, text...)
		}
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil

	case opTimestampBinary, opTimestampTZBinary:
		if at, fraction, ok := pgv3enc.ParseISOTimestamp(text); ok {
			return appendFixed8(dst, uint64(at.Micros(fraction))), nil
		}
		us, ok := pgv3enc.ParsePGTimestampMicros(text, op == opTimestampTZBinary)
		if pgv3enc.IsPGInfinity(text) {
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
		days, ok := pgv3enc.ParsePGDateDays(text)
		if pgv3enc.IsPGInfinity(text) {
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
		us, ok := pgv3enc.ParsePGTimeText(pgv3enc.TrimASCIIBytes(text))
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

// An isoTime holds the numbers of YYYY-MM-DD HH:MM:SS.
type isoTime = pgv3enc.ISOTime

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

// intervalBinary returns interval_send's form of an interval: microseconds
// (int64), days (int32), months (int32).
func intervalBinary(text []byte) (out [16]byte, err error) {
	iv, err := pginput.ParseInterval(byteview.String(pgv3enc.TrimASCIIBytes(text)))
	if err != nil {
		return out, cellNotBinary()
	}
	binary.BigEndian.PutUint64(out[0:8], uint64(iv.Micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(iv.Days))
	binary.BigEndian.PutUint32(out[12:16], uint32(iv.Months))
	return out, nil
}

// timeTZBinary returns timetz_send's form of a time with time zone:
// microseconds since midnight (int64), then the zone in seconds west of UTC
// (int32).
func timeTZBinary(text []byte) (out [12]byte, err error) {
	micros, zone, err := pginput.ParseTime(byteview.String(pgv3enc.TrimASCIIBytes(text)), true, time.Time{})
	if err != nil {
		return out, cellNotBinary()
	}
	binary.BigEndian.PutUint64(out[0:8], uint64(micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(int32(-zone)))
	return out, nil
}
