package pgwire

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type copyField struct {
	data   []byte
	isNull bool
}

type copyLineParser struct {
	fields  []copyField
	scratch []byte
}

type copyValueSlot struct {
	i64     int64
	f64     float64
	boolean bool
	str     string
	buf     []byte
}

func copyColumnRetainsBytes(col sqldriver.ColumnInfo) bool {
	switch col.Types &^ sqlast.TypeNull {
	case sqlast.TypeInteger,
		sqlast.TypeNumber,
		sqlast.TypeInteger | sqlast.TypeNumber,
		sqlast.TypeBool:
		return false
	default:
		return true
	}
}

func (p *copyLineParser) parseLine(line []byte, cmd *copyCommand, forceNull, forceNotNull []bool) error {
	p.fields = p.fields[:0]
	p.scratch = p.scratch[:0]
	if cmd.format == copyFormatCSV {
		return p.parseCSVLine(line, cmd, forceNull, forceNotNull)
	}
	return p.parseTextLine(line, cmd)
}

func (p *copyLineParser) parseTextLine(line []byte, cmd *copyCommand) error {
	delim := cmd.delimiter
	nullStr := cmd.nullStr
	// Single-pass SWAR scan handles clean lines (no backslash) with zero pre-pass.
	n := len(line)
	start := 0
	hasBackslash := false
	i := 0
	for i < n {
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(line[i : i+8])
			mask := swarMatchByte(w, delim) | swarMatchByte(w, '\\')
			if mask != 0 {
				i += bits.TrailingZeros64(mask) >> 3
				break
			}
			i += 8
		}
		if i >= n {
			break
		}
		c := line[i]
		if c == '\\' {
			if i+1 >= n {
				return newError(sqlstateCopyDataException, "invalid TEXT line: trailing backslash at end of line")
			}
			hasBackslash = true
			i += 2
			continue
		}
		if c == delim {
			part := line[start:i]
			if len(part) == len(nullStr) && string(part) == nullStr {
				p.fields = append(p.fields, copyField{isNull: true})
			} else if hasBackslash {
				p.fields = append(p.fields, copyField{data: p.unescapeText(part)})
			} else {
				p.fields = append(p.fields, copyField{data: part})
			}
			start = i + 1
			hasBackslash = false
		}
		i++
	}
	part := line[start:]
	if len(part) == len(nullStr) && string(part) == nullStr {
		p.fields = append(p.fields, copyField{isNull: true})
	} else if hasBackslash {
		p.fields = append(p.fields, copyField{data: p.unescapeText(part)})
	} else {
		p.fields = append(p.fields, copyField{data: part})
	}
	return nil
}

func (p *copyLineParser) parseCSVLine(line []byte, cmd *copyCommand, forceNull, forceNotNull []bool) error {
	n := len(line)
	delim := cmd.delimiter
	quote := cmd.quote
	escape := cmd.escape
	nullStr := cmd.nullStr
	if n == 0 {
		// An empty CSV line represents a single empty unquoted field (e.g. NULL in a 1-column table).
		isNull := len(nullStr) == 0
		if forceNotNull != nil && len(forceNotNull) > 0 && forceNotNull[0] {
			isNull = false
		}
		p.fields = append(p.fields, copyField{isNull: isNull})
		return nil
	}
	i := 0
	for {
		colIdx := len(p.fields)
		var data []byte
		quoted := false

		if i < n && line[i] == quote {
			quoted = true
			i++ // skip opening quote
			start := i
			needScratch := false
			closed := false
			for i < n {
				for n-i >= 8 {
					w := binary.LittleEndian.Uint64(line[i : i+8])
					mask := swarMatchByte(w, quote)
					if escape != quote {
						mask |= swarMatchByte(w, escape)
					}
					if mask != 0 {
						i += bits.TrailingZeros64(mask) >> 3
						break
					}
					i += 8
				}
				if i >= n {
					break
				}
				c := line[i]
				if c == escape {
					if escape == quote {
						if i+1 < n && line[i+1] == quote {
							needScratch = true
							break
						}
						// Closing quote
						data = line[start:i]
						i++
						closed = true
						break
					}
					needScratch = true
					break
				}
				if c == quote {
					data = line[start:i]
					i++
					closed = true
					break
				}
				i++
			}
			if needScratch {
				sStart := len(p.scratch)
				p.scratch = append(p.scratch, line[start:i]...)
				for i < n {
					c := line[i]
					if c == escape {
						if escape == quote {
							if i+1 < n && line[i+1] == quote {
								p.scratch = append(p.scratch, quote)
								i += 2
								continue
							}
							i++
							closed = true
							break
						}
						if i+1 >= n {
							return newError(sqlstateCopyDataException, "invalid CSV line: unterminated escape sequence")
						}
						p.scratch = append(p.scratch, line[i+1])
						i += 2
						continue
					}
					if c == quote {
						i++
						closed = true
						break
					}
					p.scratch = append(p.scratch, c)
					i++
				}
				data = p.scratch[sStart:len(p.scratch):len(p.scratch)]
			}
			if !closed {
				return newError(sqlstateCopyDataException, "invalid CSV line: unterminated quoted field")
			}
			if i < n && line[i] != delim {
				return newError(sqlstateCopyDataException, "invalid CSV line: unexpected character after closing quote")
			}
		} else {
			start := i
			for n-i >= 8 {
				w := binary.LittleEndian.Uint64(line[i : i+8])
				mask := swarMatchByte(w, delim) | swarMatchByte(w, quote)
				if mask != 0 {
					i += bits.TrailingZeros64(mask) >> 3
					break
				}
				i += 8
			}
			for i < n && line[i] != delim {
				if line[i] == quote {
					return newError(sqlstateCopyDataException, "invalid CSV line: unescaped quote in unquoted field")
				}
				i++
			}
			data = line[start:i]
		}

		var isNull bool
		if forceNotNull != nil && colIdx < len(forceNotNull) && forceNotNull[colIdx] {
			isNull = false
		} else if forceNull != nil && colIdx < len(forceNull) && forceNull[colIdx] {
			isNull = len(data) == len(nullStr) && string(data) == nullStr
		} else {
			isNull = !quoted && len(data) == len(nullStr) && string(data) == nullStr
		}
		p.fields = append(p.fields, copyField{data: data, isNull: isNull})

		if i >= n {
			return nil
		}
		// line[i] == delim
		i++
		if i == n {
			// Trailing delimiter produces one final empty unquoted field.
			colIdx = len(p.fields)
			var tailNull bool
			if forceNotNull != nil && colIdx < len(forceNotNull) && forceNotNull[colIdx] {
				tailNull = false
			} else {
				tailNull = len(nullStr) == 0
			}
			p.fields = append(p.fields, copyField{isNull: tailNull})
			return nil
		}
	}
}

func (p *copyLineParser) unescapeText(b []byte) []byte {
	start := len(p.scratch)
	_ = appendUnescapedCopyText(&p.scratch, b)
	return p.scratch[start:len(p.scratch):len(p.scratch)]
}

func copyHexDigit(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func parseCopyBool(raw []byte) (bool, bool) {
	switch len(raw) {
	case 1:
		switch raw[0] | 0x20 {
		case 't', 'y':
			return true, true
		case 'f', 'n':
			return false, true
		}
		if raw[0] == '1' {
			return true, true
		}
		if raw[0] == '0' {
			return false, true
		}
	case 2:
		c0, c1 := raw[0]|0x20, raw[1]|0x20
		if c0 == 'o' && c1 == 'n' {
			return true, true
		}
		if c0 == 'n' && c1 == 'o' {
			return false, true
		}
	case 3:
		c0, c1, c2 := raw[0]|0x20, raw[1]|0x20, raw[2]|0x20
		if c0 == 'y' && c1 == 'e' && c2 == 's' {
			return true, true
		}
		if c0 == 'o' && c1 == 'f' && c2 == 'f' {
			return false, true
		}
	case 4:
		if raw[0]|0x20 == 't' && raw[1]|0x20 == 'r' && raw[2]|0x20 == 'u' && raw[3]|0x20 == 'e' {
			return true, true
		}
	case 5:
		if raw[0]|0x20 == 'f' && raw[1]|0x20 == 'a' && raw[2]|0x20 == 'l' && raw[3]|0x20 == 's' && raw[4]|0x20 == 'e' {
			return false, true
		}
	}
	return false, false
}

func convertCopyFieldSlot(raw []byte, col sqldriver.ColumnInfo, slot *copyValueSlot) (any, error) {
	t := col.Types &^ sqlast.TypeNull
	switch t {
	case sqlast.TypeInteger:
		// int2in/int4in/int8in for the declared width; an undeclared
		// width is int8.
		bits, name := 64, "bigint"
		switch sqldriver.ColumnSQLType(col) {
		case sqlast.SQLTypeInt2:
			bits, name = 16, "smallint"
		case sqlast.SQLTypeInt4:
			bits, name = 32, "integer"
		}
		if v, okFast := parseCopyInt64Fast(raw); okFast {
			switch bits {
			case 64:
				slot.i64 = v
				return &slot.i64, nil
			case 32:
				if v >= math.MinInt32 && v <= math.MaxInt32 {
					slot.i64 = v
					return &slot.i64, nil
				}
			case 16:
				if v >= math.MinInt16 && v <= math.MaxInt16 {
					slot.i64 = v
					return &slot.i64, nil
				}
			}
		}
		v, err := pginput.Integer(byteview.String(raw), bits, nil)
		switch err {
		case nil:
		case pginput.ErrIntegerRange:
			return nil, newError(sqlstateNumericValueOutOfRange,
				fmt.Sprintf("value %q is out of range for type %s", raw, name))
		default:
			return nil, newError(sqlstateInvalidTextRepresentation,
				fmt.Sprintf("invalid input syntax for type %s: %q", name, raw))
		}
		slot.i64 = v
		return &slot.i64, nil
	case sqlast.TypeNumber, sqlast.TypeInteger | sqlast.TypeNumber:
		if v, ok := parseInt64SWAR(raw); ok {
			slot.i64 = v
			return &slot.i64, nil
		}
		v, ok := parseFloat64Fast(raw)
		if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("invalid input syntax for type numeric: %q", raw)
		}
		slot.f64 = v
		return &slot.f64, nil
	case sqlast.TypeBool:
		b, ok := parseCopyBool(raw)
		if !ok {
			return nil, fmt.Errorf("invalid input syntax for type boolean: %q", raw)
		}
		slot.boolean = b
		return &slot.boolean, nil
	case sqlast.TypeObject:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) == 0 || trimmed.Src[0] != '{' || vibejson.Validate(trimmed.Src) != nil {
			return nil, fmt.Errorf("invalid input syntax for type json object")
		}
		return trimmed, nil
	case sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) >= 2 && trimmed.Src[0] == '{' && trimmed.Src[len(trimmed.Src)-1] == '}' {
			converted, ok := appendCopyPGArrayToJSON(slot.buf[:0], trimmed.Src)
			if !ok {
				return nil, fmt.Errorf("invalid input syntax for type array")
			}
			slot.buf = converted
			return vibejson.RawValue{Src: slot.buf}, nil
		}
		if len(trimmed.Src) == 0 || trimmed.Src[0] != '[' || vibejson.Validate(trimmed.Src) != nil {
			return nil, fmt.Errorf("invalid input syntax for type json array")
		}
		return trimmed, nil
	case sqlast.TypeObject | sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) == 0 || (trimmed.Src[0] != '{' && trimmed.Src[0] != '[') || vibejson.Validate(trimmed.Src) != nil {
			return nil, fmt.Errorf("invalid input syntax for type json")
		}
		return trimmed, nil
	case sqlast.TypeAny &^ sqlast.TypeNull:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) > 0 && (trimmed.Src[0] == '{' || trimmed.Src[0] == '[') && vibejson.Valid(trimmed.Src) {
			return trimmed, nil
		}
		slot.str = byteview.String(raw)
		return &slot.str, nil
	default:
		slot.str = byteview.String(raw)
		return &slot.str, nil
	}
}

// appendCopyPGArrayToJSON converts a PostgreSQL text array literal (`{}`,
// `{a,b}`, `{"direito civil","art. 1.º, \"caput\""}`, `{NULL,a}`) into a
// canonical JSON array appended into dst with zero allocations once dst is warm.
func appendCopyPGArrayToJSON(dst, src []byte) ([]byte, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return dst, false
	}
	start := len(dst)
	dst = append(dst, '[')
	inner := src[1 : len(src)-1]
	allSpace := true
	for _, b := range inner {
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			allSpace = false
			break
		}
	}
	if allSpace {
		return append(dst, ']'), true
	}
	first := true
	for i := 0; i < len(inner); {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
			i++
		}
		if i >= len(inner) {
			return dst[:start], false
		}
		if inner[i] == '{' {
			depth := 0
			inQuote := false
			subStart := i
			for i < len(inner) {
				c := inner[i]
				if inQuote {
					if c == '\\' && i+1 < len(inner) {
						i += 2
						continue
					}
					if c == '"' {
						inQuote = false
					}
					i++
					continue
				}
				if c == '"' {
					inQuote = true
				} else if c == '{' {
					depth++
				} else if c == '}' {
					depth--
					if depth == 0 {
						i++
						break
					}
				}
				i++
			}
			if depth != 0 {
				return dst[:start], false
			}
			var ok bool
			dst, ok = appendCopyPGArrayToJSON(dst, inner[subStart:i])
			if !ok {
				return dst[:start], false
			}
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		if inner[i] == '"' {
			i++
			dst = append(dst, '"')
			closed := false
			for i < len(inner) {
				c := inner[i]
				if c == '\\' && i+1 < len(inner) {
					i++
					dst = appendCopyJSONEscapedByte(dst, inner[i])
					i++
					continue
				}
				if c == '"' {
					if i+1 < len(inner) && inner[i+1] == '"' {
						dst = appendCopyJSONEscapedByte(dst, '"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				dst = appendCopyJSONEscapedByte(dst, c)
				i++
			}
			if !closed {
				return dst[:start], false
			}
			dst = append(dst, '"')
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		elemStart := i
		for i < len(inner) && inner[i] != ',' {
			if inner[i] == '\\' && i+1 < len(inner) {
				i += 2
				continue
			}
			i++
		}
		rawElem := inner[elemStart:i]
		for len(rawElem) > 0 && (rawElem[0] == ' ' || rawElem[0] == '\t' || rawElem[0] == '\r' || rawElem[0] == '\n') {
			rawElem = rawElem[1:]
		}
		for len(rawElem) > 0 && (rawElem[len(rawElem)-1] == ' ' || rawElem[len(rawElem)-1] == '\t' || rawElem[len(rawElem)-1] == '\r' || rawElem[len(rawElem)-1] == '\n') {
			rawElem = rawElem[:len(rawElem)-1]
		}
		if i < len(inner) && inner[i] == ',' {
			i++
			if i == len(inner) {
				return dst[:start], false
			}
		}
		if len(rawElem) == 0 {
			return dst[:start], false
		}
		if len(rawElem) == 4 &&
			(rawElem[0]|0x20) == 'n' && (rawElem[1]|0x20) == 'u' &&
			(rawElem[2]|0x20) == 'l' && (rawElem[3]|0x20) == 'l' {
			dst = append(dst, "null"...)
			continue
		}
		dst = append(dst, '"')
		for j := 0; j < len(rawElem); j++ {
			if rawElem[j] == '\\' && j+1 < len(rawElem) {
				j++
			}
			dst = appendCopyJSONEscapedByte(dst, rawElem[j])
		}
		dst = append(dst, '"')
	}
	return append(dst, ']'), true
}

func appendCopyJSONEscapedByte(dst []byte, c byte) []byte {
	switch c {
	case '"':
		return append(dst, '\\', '"')
	case '\\':
		return append(dst, '\\', '\\')
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	default:
		if c < 0x20 {
			const hexDigits = "0123456789abcdef"
			return append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
		}
		return append(dst, c)
	}
}
