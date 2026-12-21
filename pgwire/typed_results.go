package pgwire

import (
	"bytes"
	"encoding/hex"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// pgEpochUnix is 2000-01-01 00:00:00 UTC in Unix seconds (PostgreSQL's binary
// date/timestamp epoch), and pgEpochDays is the same date in days since Unix epoch.
const (
	pgEpochUnix int64 = 946684800
	pgEpochDays int64 = 10957
)

func parseBoolGUC(v string) bool {
	switch strings.ToLower(strings.TrimSpace(strings.Trim(v, "'\""))) {
	case "on", "true", "1", "yes":
		return true
	default:
		return false
	}
}

func nativeColumnTypeForColumn(col sqldriver.ColumnInfo) (columnType, bool) {
	switch sqlast.ClassifyTimestampSQLType(col.SQLType) {
	case sqlast.TimestampTypeNoTZ:
		return typeTimestamp, true
	case sqlast.TimestampTypeWithTZ:
		return typeTimestamptz, true
	}
	switch strings.ToUpper(col.SQLType) {
	case "DATE":
		return typeDate, true
	case "TIME":
		return typeTime, true
	case "TIMETZ":
		return typeTimetz, true
	case "INTERVAL":
		return typeInterval, true
	case "UUID":
		return typeUUID, true
	case "BYTEA":
		return typeBytea, true
	case "NUMERIC":
		return typeNumeric, true
	case "SMALLINT":
		return typeInt2, true
	case "INTEGER":
		return typeInt4, true
	case "BIGINT":
		return typeInt8, true
	case "JSONB":
		return typeJSONB, true
	}
	return nativeColumnTypeForJSONType(col.Types)
}

func nativeColumnTypeForJSONType(jt sqlast.JSONType) (columnType, bool) {
	nonNull := jt &^ sqlast.TypeNull
	switch nonNull {
	case sqlast.TypeInteger:
		return typeInt8, true
	case sqlast.TypeNumber:
		return typeFloat8, true
	case sqlast.TypeBool:
		return typeBool, true
	case sqlast.TypeString:
		return typeText, true
	default:
		return typeJSON, false
	}
}

func nativeTypedCellWireSize(cell query.Cell, oid int32, format int16) (int, error) {
	switch oid {
	case oidNumeric:
		return numericCellWireSize(cell, format)
	case oidBytea:
		return byteaCellWireSize(cell, format)
	case oidUUID:
		return uuidCellWireSize(cell, format)
	case oidDate:
		return dateCellWireSize(cell, format)
	case oidTime:
		return timeCellWireSize(cell, format)
	case oidTimestamp:
		return timestampCellWireSize(cell, format, false)
	case oidTimestamptz:
		return timestampCellWireSize(cell, format, true)
	case oidInterval, oidTimetz:
		return textOrFixedCellWireSize(cell, format, oid)
	default:
		return 0, newError(sqlstateInternalError, "unhandled native column type")
	}
}

func appendNativeTypedCell(dst []byte, cell query.Cell, oid int32, format int16, rem int) ([]byte, int, error) {
	switch oid {
	case oidNumeric:
		return appendNumericCell(dst, cell, format, rem)
	case oidBytea:
		return appendByteaCell(dst, cell, format, rem)
	case oidUUID:
		return appendUUIDCell(dst, cell, format, rem)
	case oidDate:
		return appendDateCell(dst, cell, format, rem)
	case oidTime:
		return appendTimeCell(dst, cell, format, rem)
	case oidTimestamp:
		return appendTimestampCell(dst, cell, format, rem, false)
	case oidTimestamptz:
		return appendTimestampCell(dst, cell, format, rem, true)
	case oidInterval, oidTimetz:
		return appendTextOrFixedCell(dst, cell, format, rem, oid)
	default:
		return dst, rem, newError(sqlstateInternalError, "unhandled native column type")
	}
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func isHexBytea(text []byte) bool {
	if len(text) < 2 || text[0] != '\\' || (text[1] != 'x' && text[1] != 'X') || (len(text)-2)%2 != 0 {
		return false
	}
	for _, b := range text[2:] {
		if !isHexDigit(b) {
			return false
		}
	}
	return true
}

func byteaCellWireSize(cell query.Cell, format int16) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared bytea produced a non-string value")
	}
	isHex := isHexBytea(text)
	if format == formatBinary {
		if isHex {
			return hex.DecodedLen(len(text) - 2), nil
		}
		return len(text), nil
	}
	if isHex {
		return len(text), nil
	}
	return 2 + hex.EncodedLen(len(text)), nil
}

func appendByteaCell(dst []byte, cell query.Cell, format int16, rem int) ([]byte, int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return dst, rem, newError(sqlstateInternalError, "a column declared bytea produced a non-string value")
	}
	isHex := isHexBytea(text)
	if format == formatBinary {
		if isHex {
			decodedLen := hex.DecodedLen(len(text) - 2)
			if decodedLen > rem {
				return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
			}
			rem -= decodedLen
			dst = appendUint32(dst, uint32(decodedLen))
			dst = slices.Grow(dst, decodedLen)
			start := len(dst)
			dst = dst[:start+decodedLen]
			_, _ = hex.Decode(dst[start:], text[2:])
			return dst, rem, nil
		}
		if len(text) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(text)
		dst = appendUint32(dst, uint32(len(text)))
		dst = append(dst, text...)
		return dst, rem, nil
	}
	if isHex {
		if len(text) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(text)
		dst = appendUint32(dst, uint32(len(text)))
		dst = append(dst, text...)
		return dst, rem, nil
	}
	encLen := hex.EncodedLen(len(text))
	need := 2 + encLen
	if need > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= need
	dst = appendUint32(dst, uint32(need))
	dst = slices.Grow(dst, need)
	dst = append(dst, '\\', 'x')
	start := len(dst)
	dst = dst[:start+encLen]
	hex.Encode(dst[start:], text)
	return dst, rem, nil
}

func uuidCellWireSize(cell query.Cell, format int16) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared uuid produced a non-string value")
	}
	if format == formatText {
		return len(text), nil
	}
	var raw [16]byte
	if !parseUUIDBytes(text, &raw) {
		return 0, newError(sqlstateInvalidTextRepresentation, "invalid uuid value for binary wire format")
	}
	return 16, nil
}

func appendUUIDCell(dst []byte, cell query.Cell, format int16, rem int) ([]byte, int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return dst, rem, newError(sqlstateInternalError, "a column declared uuid produced a non-string value")
	}
	if format == formatText {
		if len(text) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(text)
		dst = appendUint32(dst, uint32(len(text)))
		dst = append(dst, text...)
		return dst, rem, nil
	}
	var raw [16]byte
	if !parseUUIDBytes(text, &raw) {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid uuid value for binary wire format")
	}
	if 16 > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= 16
	dst = appendUint32(dst, 16)
	dst = append(dst, raw[:]...)
	return dst, rem, nil
}

func parseUUIDBytes(s []byte, out *[16]byte) bool {
	var clean [32]byte
	n := 0
	for _, b := range s {
		if b == '-' {
			continue
		}
		if n >= 32 {
			return false
		}
		clean[n] = b
		n++
	}
	if n != 32 {
		return false
	}
	_, err := hex.Decode(out[:], clean[:])
	return err == nil
}

// daysFromCivil returns days since 1970-01-01 for a valid proleptic Gregorian
// civil date (Howard Hinnant's civil-to-days algorithm), allocation-free and
// exact across all 4-digit years 0000..9999.
func daysFromCivil(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := m - 3
	if m <= 2 {
		mp = m + 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}

func parsePGDateDays(text []byte) (int32, bool) {
	trimmed := trimASCIIBytes(text)
	if y, m, d, ok := parseISODateStrict(trimmed); ok {
		return int32(daysFromCivil(y, m, d) - pgEpochDays), true
	}
	if y, m, d, _, _, _, _, _, ok := parsePGTimestampText(trimmed); ok {
		return int32(daysFromCivil(y, m, d) - pgEpochDays), true
	}
	return 0, false
}

func parsePGTimestampMicros(text []byte, withTZ bool) (int64, bool) {
	y, m, d, h, mi, se, micros, offsetSec, ok := parsePGTimestampText(trimASCIIBytes(text))
	if !ok {
		return 0, false
	}
	days := daysFromCivil(y, m, d) - pgEpochDays
	sec := days*86400 + int64(h)*3600 + int64(mi)*60 + int64(se)
	if withTZ {
		sec -= int64(offsetSec)
	}
	return sec*1_000_000 + int64(micros), true
}

func dateCellWireSize(cell query.Cell, format int16) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared date produced a non-string value")
	}
	if format == formatText {
		return len(text), nil
	}
	if _, ok := parsePGDateDays(text); !ok {
		return 0, newError(sqlstateInvalidTextRepresentation, "invalid date value for binary wire format")
	}
	return 4, nil
}

func appendDateCell(dst []byte, cell query.Cell, format int16, rem int) ([]byte, int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return dst, rem, newError(sqlstateInternalError, "a column declared date produced a non-string value")
	}
	if format == formatText {
		if len(text) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(text)
		dst = appendUint32(dst, uint32(len(text)))
		dst = append(dst, text...)
		return dst, rem, nil
	}
	days, ok := parsePGDateDays(text)
	if !ok {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid date value for binary wire format")
	}
	if 4 > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= 4
	u := uint32(days)
	dst = append(dst, 0, 0, 0, 4, byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
	return dst, rem, nil
}

func timeCellWireSize(cell query.Cell, format int16) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared time produced a non-string value")
	}
	if format == formatText {
		return len(text), nil
	}
	if _, ok := parsePGTimeText(trimASCIIBytes(text)); !ok {
		return 0, newError(sqlstateInvalidTextRepresentation, "invalid time value for binary wire format")
	}
	return 8, nil
}

func appendTimeCell(dst []byte, cell query.Cell, format int16, rem int) ([]byte, int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return dst, rem, newError(sqlstateInternalError, "a column declared time produced a non-string value")
	}
	if format == formatText {
		if len(text) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(text)
		dst = appendUint32(dst, uint32(len(text)))
		dst = append(dst, text...)
		return dst, rem, nil
	}
	us, ok := parsePGTimeText(trimASCIIBytes(text))
	if !ok {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid time value for binary wire format")
	}
	if 8 > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= 8
	u := uint64(us)
	dst = append(dst,
		0, 0, 0, 8,
		byte(u>>56), byte(u>>48), byte(u>>40), byte(u>>32),
		byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
	return dst, rem, nil
}

// civilFromDays is the exact inverse of daysFromCivil (Howard Hinnant's
// days-to-civil algorithm), mapping days since 1970-01-01 to proleptic
// Gregorian (y, m, d) without allocations.
func civilFromDays(z int64) (y, m, d int) {
	z += 719468
	era := z / 146097
	if z < 0 && z%146097 != 0 {
		era--
	}
	doe := uint64(z - era*146097)
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = int(int64(yoe) + era*400)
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

func formatPGTimestampText(scratch []byte, text []byte, withTZ bool) []byte {
	y, m, d, h, mi, se, micros, offsetSec, ok := parsePGTimestampText(trimASCIIBytes(text))
	if !ok {
		return text
	}
	if withTZ && offsetSec != 0 {
		totalSec := daysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se) - int64(offsetSec)
		days := totalSec / 86400
		rem := totalSec % 86400
		if rem < 0 {
			rem += 86400
			days--
		}
		y, m, d = civilFromDays(days)
		if y < 0 || y > 9999 {
			return text
		}
		h = int(rem / 3600)
		mi = int((rem % 3600) / 60)
		se = int(rem % 60)
	}
	out := appendISODate(scratch[:0], y, m, d)
	out = append(out, ' ')
	out = appendISOTime(out, h, mi, se, micros)
	if withTZ {
		out = append(out, '+', '0', '0')
	}
	return out
}

func timestampCellWireSize(cell query.Cell, format int16, withTZ bool) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared timestamp produced a non-string value")
	}
	if format == formatText {
		var scratch [64]byte
		return len(formatPGTimestampText(scratch[:0], text, withTZ)), nil
	}
	if _, ok := parsePGTimestampMicros(text, withTZ); !ok {
		return 0, newError(sqlstateInvalidTextRepresentation, "invalid timestamp value for binary wire format")
	}
	return 8, nil
}

func appendTimestampCell(dst []byte, cell query.Cell, format int16, rem int, withTZ bool) ([]byte, int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return dst, rem, newError(sqlstateInternalError, "a column declared timestamp produced a non-string value")
	}
	if format == formatText {
		var scratch [64]byte
		wire := formatPGTimestampText(scratch[:0], text, withTZ)
		if len(wire) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(wire)
		dst = appendUint32(dst, uint32(len(wire)))
		dst = append(dst, wire...)
		return dst, rem, nil
	}
	us, ok := parsePGTimestampMicros(text, withTZ)
	if !ok {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid timestamp value for binary wire format")
	}
	if 8 > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= 8
	u := uint64(us)
	dst = append(dst,
		0, 0, 0, 8,
		byte(u>>56), byte(u>>48), byte(u>>40), byte(u>>32),
		byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
	return dst, rem, nil
}

func numericCellRawBytes(cell query.Cell, scratch []byte) []byte {
	var raw []byte
	if p := cell.Payload(); len(p) > 0 {
		raw = p
	} else {
		raw = cell.AppendJSON(scratch[:0])
	}
	// If stored as a quoted JSON string (exact numeric string), unquote.
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		if text, ok := cell.TextBytes(); ok {
			raw = text
		}
	}
	return raw
}

func numericCellWireSize(cell query.Cell, format int16) (int, error) {
	var rawBuf [64]byte
	raw := numericCellRawBytes(cell, rawBuf[:0])
	var textBuf [96]byte
	if format == formatText && bytes.IndexAny(raw, "eE") >= 0 {
		// PostgreSQL prints numeric positionally; the engine's canonical
		// exponent encoding is internal.
		raw = query.AppendPositionalNumber(textBuf[:0], raw)
	}
	if format == formatText {
		return len(raw), nil
	}
	spec, err := parsePGNumericSpec(raw)
	if err != nil {
		return 0, newError(sqlstateInvalidTextRepresentation, "invalid numeric value for binary wire format")
	}
	return spec.wireLen, nil
}

func appendNumericCell(dst []byte, cell query.Cell, format int16, rem int) ([]byte, int, error) {
	var rawBuf [64]byte
	raw := numericCellRawBytes(cell, rawBuf[:0])
	var textBuf [96]byte
	if format == formatText && bytes.IndexAny(raw, "eE") >= 0 {
		raw = query.AppendPositionalNumber(textBuf[:0], raw)
	}
	if format == formatText {
		if len(raw) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(raw)
		dst = appendUint32(dst, uint32(len(raw)))
		dst = append(dst, raw...)
		return dst, rem, nil
	}
	spec, err := parsePGNumericSpec(raw)
	if err != nil {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid numeric value for binary wire format")
	}
	if spec.wireLen > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= spec.wireLen
	dst = appendUint32(dst, uint32(spec.wireLen))
	dst = appendPGNumericBinarySpec(dst, spec)
	return dst, rem, nil
}

type pgNumericSpec[S ~[]byte | ~string] struct {
	intPart  S
	fracPart S
	exp      int64
	firstNZ  int
	lastNZ   int
	weight   int16
	ndigits  int
	sign     uint16
	dscale   uint16
	wireLen  int
	isNaN    bool
	isZero   bool
}

var pgNumericPow10 = [4]uint16{1, 10, 100, 1000}

func parseASCIIInt64[S ~[]byte | ~string](s S) (int64, error) {
	if len(s) == 0 {
		return 0, strconv.ErrSyntax
	}
	neg := false
	i := 0
	switch s[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(s) {
		return 0, strconv.ErrSyntax
	}
	var mag uint64
	const maxNeg = uint64(1) << 63
	for ; i < len(s); i++ {
		b := s[i]
		if b < '0' || b > '9' {
			return 0, strconv.ErrSyntax
		}
		d := uint64(b - '0')
		if mag > (maxNeg-d)/10 {
			return 0, strconv.ErrRange
		}
		mag = mag*10 + d
	}
	if neg {
		if mag == maxNeg {
			return math.MinInt64, nil
		}
		return -int64(mag), nil
	}
	if mag > math.MaxInt64 {
		return 0, strconv.ErrRange
	}
	return int64(mag), nil
}

func parsePGNumericSpec[S ~[]byte | ~string](raw S) (pgNumericSpec[S], error) {
	start, end := 0, len(raw)
	for start < end && isPGWhitespace(raw[start]) {
		start++
	}
	for end > start && isPGWhitespace(raw[end-1]) {
		end--
	}
	s := raw[start:end]
	if len(s) == 0 {
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}
	if len(s) == 3 && (s[0]|0x20) == 'n' && (s[1]|0x20) == 'a' && (s[2]|0x20) == 'n' {
		return pgNumericSpec[S]{isNaN: true, wireLen: 8}, nil
	}
	var sign uint16
	switch s[0] {
	case '-':
		sign = pgNumericNeg
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if len(s) == 0 {
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}

	dot := -1
	eIdx := -1
	firstNZ := -1
	lastNZ := -1
	digitIdx := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= '0' && b <= '9' {
			if b != '0' {
				if firstNZ < 0 {
					firstNZ = digitIdx
				}
				lastNZ = digitIdx
			}
			digitIdx++
			continue
		}
		if b == '.' && dot < 0 {
			dot = i
			continue
		}
		if b == 'e' || b == 'E' {
			eIdx = i
			break
		}
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}
	if digitIdx == 0 {
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}

	mantEnd := len(s)
	var exp int64
	if eIdx >= 0 {
		mantEnd = eIdx
		var err error
		exp, err = parseASCIIInt64(s[eIdx+1:])
		if err != nil {
			return pgNumericSpec[S]{}, err
		}
	}

	var intPart, fracPart S
	if dot >= 0 {
		intPart = s[:dot]
		fracPart = s[dot+1 : mantEnd]
	} else {
		intPart = s[:mantEnd]
	}

	nFrac := int64(len(fracPart))
	var dscale64 int64
	if exp < 0 {
		if nFrac > math.MaxInt64+exp {
			return pgNumericSpec[S]{}, strconv.ErrRange
		}
		dscale64 = nFrac - exp
	} else if nFrac > exp {
		dscale64 = nFrac - exp
	}
	if dscale64 > pgNumericMaxDScale {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}

	if firstNZ < 0 {
		return pgNumericSpec[S]{
			isZero:  true,
			dscale:  uint16(dscale64),
			wireLen: 8,
		}, nil
	}

	nInt := int64(len(intPart))
	pHiBase := nInt - 1 - int64(firstNZ)
	pLoBase := nInt - 1 - int64(lastNZ)
	if (exp > 0 && pHiBase > math.MaxInt64-exp) || (exp < 0 && pLoBase < math.MinInt64-exp) {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}
	pHi := pHiBase + exp
	pLo := pLoBase + exp

	gHi := pHi >> 2
	gLo := pLo >> 2
	if gHi < math.MinInt16 || gHi > math.MaxInt16 {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}
	ndigits64 := gHi - gLo + 1
	if ndigits64 < 0 || ndigits64 > math.MaxInt16 {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}
	ndigits := int(ndigits64)
	return pgNumericSpec[S]{
		intPart:  intPart,
		fracPart: fracPart,
		exp:      exp,
		firstNZ:  firstNZ,
		lastNZ:   lastNZ,
		weight:   int16(gHi),
		ndigits:  ndigits,
		sign:     sign,
		dscale:   uint16(dscale64),
		wireLen:  8 + 2*ndigits,
	}, nil
}

func appendPGNumericBinarySpec[S ~[]byte | ~string](dst []byte, spec pgNumericSpec[S]) []byte {
	if spec.isNaN {
		return append(dst, 0, 0, 0, 0, 0xC0, 0x00, 0, 0)
	}
	if spec.isZero {
		return append(dst, 0, 0, 0, 0, 0, 0, byte(spec.dscale>>8), byte(spec.dscale))
	}
	dst = slices.Grow(dst, spec.wireLen)
	start := len(dst)
	dst = dst[:start+spec.wireLen]
	out := dst[start:]

	nd := uint16(spec.ndigits)
	w := uint16(spec.weight)
	out[0] = byte(nd >> 8)
	out[1] = byte(nd)
	out[2] = byte(w >> 8)
	out[3] = byte(w)
	out[4] = byte(spec.sign >> 8)
	out[5] = byte(spec.sign)
	out[6] = byte(spec.dscale >> 8)
	out[7] = byte(spec.dscale)

	pos := 8
	nInt := len(spec.intPart)
	pHi := int64(nInt-1-spec.firstNZ) + spec.exp
	slot := int(pHi & 3)
	var cur uint16

	if spec.firstNZ < nInt {
		endInt := spec.lastNZ
		if endInt >= nInt {
			endInt = nInt - 1
		}
		i := spec.firstNZ
		for i <= endInt && slot != 3 {
			cur = cur*10 + uint16(spec.intPart[i]-'0')
			i++
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
				break
			}
			slot--
		}
		for i+3 <= endInt {
			v := uint16(spec.intPart[i]-'0')*1000 +
				uint16(spec.intPart[i+1]-'0')*100 +
				uint16(spec.intPart[i+2]-'0')*10 +
				uint16(spec.intPart[i+3]-'0')
			out[pos] = byte(v >> 8)
			out[pos+1] = byte(v)
			pos += 2
			i += 4
		}
		for ; i <= endInt; i++ {
			cur = cur*10 + uint16(spec.intPart[i]-'0')
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
			} else {
				slot--
			}
		}
	}

	if spec.lastNZ >= nInt {
		startFrac := 0
		if spec.firstNZ > nInt {
			startFrac = spec.firstNZ - nInt
		}
		endFrac := spec.lastNZ - nInt
		i := startFrac
		for i <= endFrac && slot != 3 {
			cur = cur*10 + uint16(spec.fracPart[i]-'0')
			i++
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
				break
			}
			slot--
		}
		for i+3 <= endFrac {
			v := uint16(spec.fracPart[i]-'0')*1000 +
				uint16(spec.fracPart[i+1]-'0')*100 +
				uint16(spec.fracPart[i+2]-'0')*10 +
				uint16(spec.fracPart[i+3]-'0')
			out[pos] = byte(v >> 8)
			out[pos+1] = byte(v)
			pos += 2
			i += 4
		}
		for ; i <= endFrac; i++ {
			cur = cur*10 + uint16(spec.fracPart[i]-'0')
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
			} else {
				slot--
			}
		}
	}

	if slot != 3 {
		cur *= pgNumericPow10[slot+1]
		out[pos] = byte(cur >> 8)
		out[pos+1] = byte(cur)
	}
	return dst
}

// appendPGNumericBinary encodes a decimal number in PostgreSQL's binary
// numeric wire format (ndigits, weight, sign, dscale, base-10000 digits)
// directly from raw bytes or string with zero allocations up to 128 digits.
func appendPGNumericBinary[S ~[]byte | ~string](dst []byte, raw S) ([]byte, error) {
	spec, err := parsePGNumericSpec(raw)
	if err != nil {
		return nil, err
	}
	return appendPGNumericBinarySpec(dst, spec), nil
}

// inferredColumnParamOID returns the PostgreSQL parameter OID advertised in
// Describe for specialized typed columns and BOOL columns so pgx/v5 and ORMs
// can encode Go structs/maps/[]byte/time.Time/uuid/bool directly. Integer
// columns advertise their declared width. A plain STRING column declared
// without a SQL type returns text; other schemaless columns return 0.
func inferredColumnParamOID(col sqldriver.ColumnInfo, allowJSON bool) int32 {
	switch sqlast.ClassifyTimestampSQLType(col.SQLType) {
	case sqlast.TimestampTypeNoTZ:
		return oidTimestamp
	case sqlast.TimestampTypeWithTZ:
		return oidTimestamptz
	}
	switch strings.ToUpper(col.SQLType) {
	case "JSONB":
		if allowJSON {
			return oidJSONB
		}
		return 0
	case "JSON":
		if allowJSON {
			return oidJSON
		}
		return 0
	case "UUID":
		return oidUUID
	case "BYTEA":
		return oidBytea
	case "DATE":
		return oidDate
	case "TIME":
		return oidTime
	case "NUMERIC":
		return oidNumeric
	case "SMALLINT":
		return oidInt2
	case "INTEGER":
		return oidInt4
	case "BIGINT":
		return oidInt8
	}
	if col.Types&^sqlast.TypeNull == sqlast.TypeBool {
		return oidBool
	}
	if col.SQLType == "" && col.Types&^sqlast.TypeNull == sqlast.TypeString {
		// A parameter compared with or assigned to a column declared as a
		// string takes the column's type, as it does in PostgreSQL. Left
		// unspecified, text-format input that spells a number would bind as
		// that number and never equal the stored string.
		return oidText
	}
	return 0
}

func canonicalVirtualCatalogName(name string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return "", false
	}
	if strings.HasPrefix(lower, "pg_catalog.") || strings.HasPrefix(lower, "information_schema.") {
		if _, ok := virtualCatalogColumnTypes[lower]; ok {
			return lower, true
		}
		return "", false
	}
	if _, ok := virtualCatalogColumnTypes["pg_catalog."+lower]; ok {
		return "pg_catalog." + lower, true
	}
	return "", false
}

func virtualCatalogColumnType(table, col string) (columnType, bool) {
	cols, ok := virtualCatalogColumnTypes[table]
	if !ok {
		return columnType{}, false
	}
	ct, ok := cols[strings.ToLower(col)]
	return ct, ok
}

// virtualCatalogColumnTypes maps every column of every built-in pg_catalog.*
// and information_schema.* virtual table to its native PostgreSQL wire type
// for vibedb.typed_results = on. Array-valued columns (e.g. conkey, confkey)
// are deliberately omitted so they stay typeJSON.
var virtualCatalogColumnTypes = map[string]map[string]columnType{
	"pg_catalog.pg_namespace": {
		"oid":      typeInt8,
		"nspname":  typeText,
		"nspowner": typeInt8,
		"nspacl":   typeText,
	},
	"pg_catalog.pg_type": {
		"oid":          typeInt8,
		"typname":      typeText,
		"typnamespace": typeInt8,
		"typowner":     typeInt8,
		"typlen":       typeInt8,
		"typbyval":     typeBool,
		"typtype":      typeText,
		"typcategory":  typeText,
		"typisdefined": typeBool,
		"typdelim":     typeText,
		"typrelid":     typeInt8,
		"typelem":      typeInt8,
		"typarray":     typeInt8,
		"typbasetype":  typeInt8,
		"typtypmod":    typeInt8,
	},
	"pg_catalog.pg_class": {
		"oid":                 typeInt8,
		"relname":             typeText,
		"relnamespace":        typeInt8,
		"reltype":             typeInt8,
		"relowner":            typeInt8,
		"relam":               typeInt8,
		"relfilenode":         typeInt8,
		"reltablespace":       typeInt8,
		"relpages":            typeInt8,
		"reltuples":           typeFloat8,
		"relallvisible":       typeInt8,
		"reltoastrelid":       typeInt8,
		"relhasindex":         typeBool,
		"relisshared":         typeBool,
		"relpersistence":      typeText,
		"relkind":             typeText,
		"relnatts":            typeInt8,
		"relchecks":           typeInt8,
		"relhasrules":         typeBool,
		"relhastriggers":      typeBool,
		"relhassubclass":      typeBool,
		"relrowsecurity":      typeBool,
		"relforcerowsecurity": typeBool,
		"relispopulated":      typeBool,
		"relreplident":        typeText,
		"relispartition":      typeBool,
	},
	"pg_catalog.pg_attribute": {
		"attrelid":      typeInt8,
		"attname":       typeText,
		"atttypid":      typeInt8,
		"attlen":        typeInt8,
		"attnum":        typeInt8,
		"attndims":      typeInt8,
		"atttypmod":     typeInt8,
		"attbyval":      typeBool,
		"attnotnull":    typeBool,
		"atthasdef":     typeBool,
		"atthasmissing": typeBool,
		"attidentity":   typeText,
		"attgenerated":  typeText,
		"attisdropped":  typeBool,
		"attislocal":    typeBool,
		"attinhcount":   typeInt8,
		"attcollation":  typeInt8,
	},
	"pg_catalog.pg_index": {
		"indexrelid":          typeInt8,
		"indrelid":            typeInt8,
		"indnatts":            typeInt8,
		"indnkeyatts":         typeInt8,
		"indisunique":         typeBool,
		"indnullsnotdistinct": typeBool,
		"indisprimary":        typeBool,
		"indisexclusion":      typeBool,
		"indimmediate":        typeBool,
		"indisclustered":      typeBool,
		"indisvalid":          typeBool,
		"indcheckxmin":        typeBool,
		"indisready":          typeBool,
		"indislive":           typeBool,
		"indisreplident":      typeBool,
		"indkey":              typeText,
	},
	"pg_catalog.pg_constraint": {
		"oid":           typeInt8,
		"conname":       typeText,
		"connamespace":  typeInt8,
		"contype":       typeText,
		"condeferrable": typeBool,
		"condeferred":   typeBool,
		"convalidated":  typeBool,
		"conrelid":      typeInt8,
		"contypid":      typeInt8,
		"conindid":      typeInt8,
		"conparentid":   typeInt8,
		"confrelid":     typeInt8,
		"confupdtype":   typeText,
		"confdeltype":   typeText,
		"confmatchtype": typeText,
		"conislocal":    typeBool,
		"coninhcount":   typeInt8,
		"connoinherit":  typeBool,
	},
	"pg_catalog.pg_attrdef": {
		"oid":     typeInt8,
		"adrelid": typeInt8,
		"adnum":   typeInt8,
		"adbin":   typeText,
	},
	"pg_catalog.pg_sequences": {
		"schemaname":    typeText,
		"sequencename":  typeText,
		"sequenceowner": typeText,
		"data_type":     typeText,
		"start_value":   typeInt8,
		"min_value":     typeInt8,
		"max_value":     typeInt8,
		"increment_by":  typeInt8,
		"cycle":         typeBool,
		"cache_size":    typeInt8,
		"last_value":    typeInt8,
	},
	"pg_catalog.pg_matviews": {
		"schemaname":   typeText,
		"matviewname":  typeText,
		"matviewowner": typeText,
		"tablespace":   typeText,
		"hasindexes":   typeBool,
		"ispopulated":  typeBool,
		"definition":   typeText,
	},
	"pg_catalog.pg_tables": {
		"schemaname":  typeText,
		"tablename":   typeText,
		"tableowner":  typeText,
		"tablespace":  typeText,
		"hasindexes":  typeBool,
		"hasrules":    typeBool,
		"hastriggers": typeBool,
		"rowsecurity": typeBool,
	},
	"pg_catalog.pg_views": {
		"schemaname": typeText,
		"viewname":   typeText,
		"viewowner":  typeText,
		"definition": typeText,
	},
	"pg_catalog.pg_indexes": {
		"schemaname": typeText,
		"tablename":  typeText,
		"indexname":  typeText,
		"tablespace": typeText,
		"indexdef":   typeText,
	},
	"pg_catalog.pg_roles": {
		"oid":            typeInt8,
		"rolname":        typeText,
		"rolsuper":       typeBool,
		"rolinherit":     typeBool,
		"rolcreaterole":  typeBool,
		"rolcreatedb":    typeBool,
		"rolcanlogin":    typeBool,
		"rolreplication": typeBool,
		"rolbypassrls":   typeBool,
		"rolconnlimit":   typeInt8,
		"rolpassword":    typeText,
		"rolvaliduntil":  typeText,
	},
	"pg_catalog.pg_auth_members": {
		"oid":            typeInt8,
		"roleid":         typeInt8,
		"member":         typeInt8,
		"grantor":        typeInt8,
		"admin_option":   typeBool,
		"inherit_option": typeBool,
		"set_option":     typeBool,
	},
	"pg_catalog.pg_description": {
		"objoid":      typeInt8,
		"classoid":    typeInt8,
		"objsubid":    typeInt8,
		"description": typeText,
	},
	"pg_catalog.pg_am": {
		"oid":       typeInt8,
		"amname":    typeText,
		"amhandler": typeText,
		"amtype":    typeText,
	},
	"pg_catalog.pg_enum": {
		"oid":           typeInt8,
		"enumtypid":     typeInt8,
		"enumsortorder": typeFloat8,
		"enumlabel":     typeText,
	},
	"pg_catalog.pg_database": {
		"oid":           typeInt8,
		"datname":       typeText,
		"datdba":        typeInt8,
		"encoding":      typeInt8,
		"datcollate":    typeText,
		"datctype":      typeText,
		"datistemplate": typeBool,
		"datallowconn":  typeBool,
		"datconnlimit":  typeInt8,
		"datlastsysoid": typeInt8,
		"datfrozenxid":  typeInt8,
		"datminmxid":    typeInt8,
		"dattablespace": typeInt8,
		"datacl":        typeText,
	},
	"information_schema.tables": {
		"table_catalog":                typeText,
		"table_schema":                 typeText,
		"table_name":                   typeText,
		"table_type":                   typeText,
		"self_referencing_column_name": typeText,
		"reference_generation":         typeText,
		"user_defined_type_catalog":    typeText,
		"user_defined_type_schema":     typeText,
		"user_defined_type_name":       typeText,
		"is_insertable_into":           typeText,
		"is_typed":                     typeText,
		"commit_action":                typeText,
	},
	"information_schema.columns": {
		"table_catalog":            typeText,
		"table_schema":             typeText,
		"table_name":               typeText,
		"column_name":              typeText,
		"ordinal_position":         typeInt8,
		"column_default":           typeText,
		"is_nullable":              typeText,
		"data_type":                typeText,
		"character_maximum_length": typeInt8,
		"character_octet_length":   typeInt8,
		"numeric_precision":        typeInt8,
		"numeric_precision_radix":  typeInt8,
		"numeric_scale":            typeInt8,
		"datetime_precision":       typeInt8,
		"udt_catalog":              typeText,
		"udt_schema":               typeText,
		"udt_name":                 typeText,
		"is_self_referencing":      typeText,
		"is_identity":              typeText,
		"identity_generation":      typeText,
		"identity_start":           typeText,
		"identity_increment":       typeText,
		"identity_maximum":         typeText,
		"identity_minimum":         typeText,
		"identity_cycle":           typeText,
		"is_generated":             typeText,
		"generation_expression":    typeText,
		"is_updatable":             typeText,
	},
	"information_schema.views": {
		"table_catalog":              typeText,
		"table_schema":               typeText,
		"table_name":                 typeText,
		"view_definition":            typeText,
		"check_option":               typeText,
		"is_updatable":               typeText,
		"is_insertable_into":         typeText,
		"is_trigger_updatable":       typeText,
		"is_trigger_deletable":       typeText,
		"is_trigger_insertable_into": typeText,
	},
	"information_schema.table_constraints": {
		"constraint_catalog": typeText,
		"constraint_schema":  typeText,
		"constraint_name":    typeText,
		"table_catalog":      typeText,
		"table_schema":       typeText,
		"table_name":         typeText,
		"constraint_type":    typeText,
		"is_deferrable":      typeText,
		"initially_deferred": typeText,
		"enforced":           typeText,
	},
	"information_schema.key_column_usage": {
		"constraint_catalog":            typeText,
		"constraint_schema":             typeText,
		"constraint_name":               typeText,
		"table_catalog":                 typeText,
		"table_schema":                  typeText,
		"table_name":                    typeText,
		"column_name":                   typeText,
		"ordinal_position":              typeInt8,
		"position_in_unique_constraint": typeInt8,
	},
	"information_schema.referential_constraints": {
		"constraint_catalog":        typeText,
		"constraint_schema":         typeText,
		"constraint_name":           typeText,
		"unique_constraint_catalog": typeText,
		"unique_constraint_schema":  typeText,
		"unique_constraint_name":    typeText,
		"match_option":              typeText,
		"update_rule":               typeText,
		"delete_rule":               typeText,
	},
	"information_schema.constraint_column_usage": {
		"table_catalog":      typeText,
		"table_schema":       typeText,
		"table_name":         typeText,
		"column_name":        typeText,
		"constraint_catalog": typeText,
		"constraint_schema":  typeText,
		"constraint_name":    typeText,
	},
	"information_schema.sequences": {
		"sequence_catalog":        typeText,
		"sequence_schema":         typeText,
		"sequence_name":           typeText,
		"data_type":               typeText,
		"numeric_precision":       typeInt8,
		"numeric_precision_radix": typeInt8,
		"numeric_scale":           typeInt8,
		"start_value":             typeInt8,
		"minimum_value":           typeInt8,
		"maximum_value":           typeInt8,
		"increment":               typeInt8,
		"cycle_option":            typeText,
	},
	"information_schema.schemata": {
		"catalog_name":                  typeText,
		"schema_name":                   typeText,
		"schema_owner":                  typeText,
		"default_character_set_catalog": typeText,
		"default_character_set_schema":  typeText,
		"default_character_set_name":    typeText,
		"sql_path":                      typeText,
	},
}
