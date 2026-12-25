package pgwire

import (
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibedb/query"
)

// arrayTypes pairs each element type with its array type's oid.
var arrayTypes = [...]struct{ element, array int32 }{
	{oidBool, 1000}, {oidBytea, 1001}, {oidName, 1003}, {oidInt2, 1005},
	{oidInt4, 1007}, {oidText, 1009}, {oidBPChar, 1014}, {oidVarchar, 1015},
	{oidInt8, 1016}, {oidFloat8, 1022}, {oidJSON, 199}, {oidJSONB, 3807},
	{oidTimestamp, 1115}, {oidDate, 1182}, {oidTime, 1183}, {oidTimestamptz, 1185},
	{oidInterval, 1187}, {oidNumeric, 1231}, {oidTimetz, 1270}, {oidUUID, 2951},
}

// arrayOf returns the type of an array of element's values.
func arrayOf(element columnType) (columnType, bool) {
	for _, pair := range &arrayTypes {
		if pair.element == element.oid {
			return columnType{oid: pair.array, size: -1}, true
		}
	}
	return columnType{}, false
}

// An arrayEncoder writes a value the engine holds as a JSON array the way
// PostgreSQL spells the column's array type.
type arrayEncoder struct {
	element int32
	format  int16
	op      wireOp // for each element
	scratch []byte
	field   []byte
}

func newArrayEncoder(oid int32, format int16) *arrayEncoder {
	for _, pair := range &arrayTypes {
		if pair.array == oid {
			return &arrayEncoder{element: pair.element, format: format, op: wireOpFor(pair.element, format)}
		}
	}
	return nil
}

// nextArrayElement returns the element of a JSON array's text that starts at
// from and where the next one starts, or ok false after the last.
func nextArrayElement(raw []byte, from int) (element []byte, next int, ok bool) {
	depth := 0
	for i := from; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			for i++; i < len(raw) && raw[i] != '"'; i++ {
				if raw[i] == '\\' {
					i++
				}
			}
		case '[', '{':
			depth++
		case '}':
			depth--
		case ']':
			if depth == 0 {
				return raw[from:i], len(raw), from < i
			}
			depth--
		case ',':
			if depth == 0 {
				return raw[from:i], i + 1, true
			}
		}
	}
	return nil, len(raw), false
}

// value encodes one element and returns its bytes, nil for NULL. They are
// valid until the next call.
func (a *arrayEncoder) value(element []byte) ([]byte, error) {
	if string(element) == "null" {
		return nil, nil
	}
	a.scratch = a.scratch[:0]
	cell, err := query.ParseJSONCellInto(element, &a.scratch)
	if err != nil {
		return nil, err
	}
	dst := a.field[:0]
	switch a.op {
	case opInt2, opInt4, opInt8, opInt2Binary, opInt4Binary, opInt8Binary:
		v, ok := query.CellInt64(&cell)
		if !ok {
			return nil, cellTypeMismatch()
		}
		switch a.op {
		case opInt2Binary:
			dst = append(dst, 0, 0, 0, 2, byte(v>>8), byte(v))
		case opInt4Binary:
			dst = appendUint32(append(dst, 0, 0, 0, 4), uint32(v))
		case opInt8Binary:
			dst = appendFixed8(dst, uint64(v))
		default:
			dst = appendIntField(slices.Grow(dst, encodeSlack), v)
		}
	case opJSON, opJSONBBinary, opNumeric:
		dst, err = appendJSONField(dst, &cell, a.op, maxDataRowBytes)
	case opBool, opBoolBinary:
		v, ok := query.CellBool(&cell)
		if !ok {
			return nil, cellTypeMismatch()
		}
		if a.op == opBool {
			dst = pgv3enc.AppendBoolText(dst, v)
		} else {
			dst = pgv3enc.AppendBoolBin(dst, v)
		}
	case opFloat8, opFloat8Binary:
		v, ok := query.CellFloat64(&cell)
		if !ok {
			return nil, cellTypeMismatch()
		}
		if a.op == opFloat8 {
			dst = pgv3enc.AppendFloat64Text(slices.Grow(dst, encodeSlack), v)
		} else {
			dst = pgv3enc.AppendFloat64Bin(dst, v)
		}
	case opNumericBinary:
		var scratch [64]byte
		spec, specErr := parsePGNumericSpec(numericSpelling(&cell, scratch[:0]))
		if specErr != nil {
			return nil, cellNotBinary()
		}
		dst = appendPGNumericBinarySpec(append(dst, 0, 0, 0, 0), spec)
	default:
		text, ok := query.CellText(&cell)
		switch {
		case !ok:
			return nil, cellTypeMismatch()
		case a.op == opString:
			dst = appendField(dst, text)
		case a.op == opUUIDBinary:
			dst = append(dst, make([]byte, 20)...)
			if !parseCanonicalUUIDBytes(text, dst[4:20]) {
				return nil, cellNotBinary()
			}
		default:
			dst, err = appendParsedField(dst, text, a.op, maxDataRowBytes)
		}
	}
	a.field = dst
	if err != nil {
		return nil, err
	}
	return dst[4:], nil
}

func (a *arrayEncoder) appendArray(dst []byte, cell *query.Cell, end int) ([]byte, error) {
	raw := query.CellPayload(cell)
	if raw == nil {
		raw = cell.AppendJSON(nil)
	}
	if len(raw) < 2 || raw[0] != '[' {
		return dst, cellTypeMismatch()
	}
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	var err error
	if a.format == formatBinary {
		dst, err = a.appendBinary(dst, raw, end)
	} else {
		dst, err = a.appendText(dst, raw, end)
	}
	if err != nil {
		return dst[:at], err
	}
	if len(dst) > end {
		return dst[:at], rowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst, nil
}

func (a *arrayEncoder) appendText(dst, raw []byte, end int) ([]byte, error) {
	dst = append(dst, '{')
	element, next, ok := nextArrayElement(raw, 1)
	for first := true; ok; element, next, ok = nextArrayElement(raw, next) {
		if len(dst) > end {
			return dst, rowTooLarge()
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		value, err := a.value(element)
		if err != nil {
			return dst, err
		}
		if value == nil {
			dst = append(dst, "NULL"...)
		} else {
			dst = appendArrayText(dst, value)
		}
	}
	return append(dst, '}'), nil
}

// appendArrayText appends one element, quoted where array_out would quote it.
func appendArrayText(dst, value []byte) []byte {
	quote := len(value) == 0 || len(value) == 4 &&
		value[0]|0x20 == 'n' && value[1]|0x20 == 'u' && value[2]|0x20 == 'l' && value[3]|0x20 == 'l'
	for _, c := range value {
		switch c {
		case '{', '}', ',', '"', '\\', ' ', '\t', '\n', '\r', '\v', '\f':
			quote = true
		}
	}
	if !quote {
		return append(dst, value...)
	}
	dst = append(dst, '"')
	for _, c := range value {
		if c == '"' || c == '\\' {
			dst = append(dst, '\\')
		}
		dst = append(dst, c)
	}
	return append(dst, '"')
}

func (a *arrayEncoder) appendBinary(dst, raw []byte, end int) ([]byte, error) {
	at := len(dst)
	dst = appendUint32(dst, 1) // dimensions
	dst = appendUint32(dst, 0) // set when an element is NULL
	dst = appendUint32(dst, uint32(a.element))
	dst = appendUint32(dst, 0) // elements
	dst = appendUint32(dst, 1) // lower bound
	count, nulls := uint32(0), uint32(0)
	element, next, ok := nextArrayElement(raw, 1)
	for ; ok; element, next, ok = nextArrayElement(raw, next) {
		if len(dst) > end {
			return dst, rowTooLarge()
		}
		count++
		value, err := a.value(element)
		if err != nil {
			return dst, err
		}
		if value == nil {
			nulls = 1
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
		} else {
			dst = append(appendUint32(dst, uint32(len(value))), value...)
		}
	}
	if count == 0 {
		dst = append(dst[:at], 0, 0, 0, 0, 0, 0, 0, 0)
		return appendUint32(dst, uint32(a.element)), nil
	}
	binary.BigEndian.PutUint32(dst[at+4:], nulls)
	binary.BigEndian.PutUint32(dst[at+12:], count)
	return dst, nil
}
