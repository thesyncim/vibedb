package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// pgEpochUnix is 2000-01-01 00:00:00 UTC in Unix seconds (PostgreSQL's binary
// date/timestamp epoch).
const pgEpochUnix int64 = 946684800

func parseBoolGUC(v string) bool {
	switch strings.ToLower(strings.TrimSpace(strings.Trim(v, "'\""))) {
	case "on", "true", "1", "yes":
		return true
	default:
		return false
	}
}

func nativeColumnTypeForColumn(col sqldriver.ColumnInfo) (columnType, bool) {
	switch strings.ToUpper(col.SQLType) {
	case "DATE":
		return typeDate, true
	case "TIME":
		return typeTime, true
	case "TIMESTAMP":
		return typeTimestamp, true
	case "TIMESTAMPTZ":
		return typeTimestamptz, true
	case "UUID":
		return typeUUID, true
	case "BYTEA":
		return typeBytea, true
	case "NUMERIC":
		return typeNumeric, true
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

func dateCellWireSize(cell query.Cell, format int16) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared date produced a non-string value")
	}
	if format == formatText {
		return len(text), nil
	}
	if _, err := parsePGDate(string(text)); err != nil {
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
	t, err := parsePGDate(string(text))
	if err != nil {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid date value for binary wire format")
	}
	if 4 > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= 4
	diffSec := t.UTC().Unix() - pgEpochUnix
	days := diffSec / 86400
	if diffSec < 0 && diffSec%86400 != 0 {
		days--
	}
	dst = appendUint32(dst, 4)
	dst = appendUint32(dst, uint32(int32(days)))
	return dst, rem, nil
}

func parsePGDate(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), nil
	}
	return time.Time{}, strconv.ErrSyntax
}

func timeCellWireSize(cell query.Cell, format int16) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared time produced a non-string value")
	}
	if format == formatText {
		return len(text), nil
	}
	if _, err := parsePGTimeMicros(string(text)); err != nil {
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
	us, err := parsePGTimeMicros(string(text))
	if err != nil {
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

func parsePGTimeMicros(s string) (int64, error) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{"15:04:05.999999999", "15:04:05", "15:04"} {
		if t, err := time.Parse(layout, s); err == nil {
			secs := int64(t.Hour()*3600 + t.Minute()*60 + t.Second())
			return secs*1_000_000 + int64(t.Nanosecond()/1000), nil
		}
	}
	return 0, strconv.ErrSyntax
}

func formatPGTimestampText(scratch []byte, text []byte, withTZ bool) []byte {
	t, err := parsePGTimestamp(byteview.String(text), withTZ)
	if err != nil {
		return text
	}
	if withTZ {
		return t.UTC().AppendFormat(scratch[:0], "2006-01-02 15:04:05.999999+00")
	}
	return t.AppendFormat(scratch[:0], "2006-01-02 15:04:05.999999")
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
	if _, err := parsePGTimestamp(byteview.String(text), withTZ); err != nil {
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
	t, err := parsePGTimestamp(byteview.String(text), withTZ)
	if err != nil {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid timestamp value for binary wire format")
	}
	if 8 > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= 8
	utc := t.UTC()
	us := (utc.Unix()-pgEpochUnix)*1_000_000 + int64(utc.Nanosecond()/1000)
	u := uint64(us)
	dst = append(dst,
		0, 0, 0, 8,
		byte(u>>56), byte(u>>48), byte(u>>40), byte(u>>32),
		byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
	return dst, rem, nil
}

func parsePGTimestamp(s string, withTZ bool) (time.Time, error) {
	s = strings.TrimSpace(s)
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			if withTZ {
				return t.UTC(), nil
			}
			return t, nil
		}
	}
	return time.Time{}, strconv.ErrSyntax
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
	if format == formatText {
		return len(raw), nil
	}
	var binBuf [128]byte
	encoded, err := appendPGNumericBinary(binBuf[:0], string(raw))
	if err != nil {
		return 0, newError(sqlstateInvalidTextRepresentation, "invalid numeric value for binary wire format")
	}
	return len(encoded), nil
}

func appendNumericCell(dst []byte, cell query.Cell, format int16, rem int) ([]byte, int, error) {
	var rawBuf [64]byte
	raw := numericCellRawBytes(cell, rawBuf[:0])
	if format == formatText {
		if len(raw) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(raw)
		dst = appendUint32(dst, uint32(len(raw)))
		dst = append(dst, raw...)
		return dst, rem, nil
	}
	var binBuf [128]byte
	encoded, err := appendPGNumericBinary(binBuf[:0], string(raw))
	if err != nil {
		return dst, rem, newError(sqlstateInvalidTextRepresentation, "invalid numeric value for binary wire format")
	}
	if len(encoded) > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= len(encoded)
	dst = appendUint32(dst, uint32(len(encoded)))
	dst = append(dst, encoded...)
	return dst, rem, nil
}

// appendPGNumericBinary encodes a decimal number string in PostgreSQL's binary
// numeric wire format (ndigits, weight, sign, dscale, base-10000 digits).
func appendPGNumericBinary(dst []byte, s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, strconv.ErrSyntax
	}
	if strings.EqualFold(s, "nan") {
		return append(dst, 0, 0, 0, 0, 0xC0, 0x00, 0, 0), nil
	}
	var sign uint16
	if s[0] == '-' {
		sign = 0x4000
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	exp := 0
	if eIdx := strings.IndexAny(s, "eE"); eIdx >= 0 {
		e, err := strconv.Atoi(s[eIdx+1:])
		if err != nil {
			return nil, err
		}
		exp = e
		s = s[:eIdx]
	}
	intPart, fracPart := s, ""
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		intPart = s[:dot]
		fracPart = s[dot+1:]
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return nil, strconv.ErrSyntax
		}
	}
	for i := 0; i < len(fracPart); i++ {
		if fracPart[i] < '0' || fracPart[i] > '9' {
			return nil, strconv.ErrSyntax
		}
	}
	if len(intPart) == 0 && len(fracPart) == 0 {
		return nil, strconv.ErrSyntax
	}
	// Apply scientific exponent by shifting digits relative to decimal point.
	allDigits := intPart + fracPart
	decPos := len(intPart) + exp // number of digits before decimal point
	if decPos < 0 {
		allDigits = strings.Repeat("0", -decPos) + allDigits
		decPos = 0
	} else if decPos > len(allDigits) {
		allDigits += strings.Repeat("0", decPos-len(allDigits))
	}
	intDigits := allDigits[:decPos]
	fracDigits := allDigits[decPos:]
	dscale := uint16(len(fracDigits))

	// Strip leading zeros from intDigits.
	intDigits = strings.TrimLeft(intDigits, "0")
	// Pad intDigits on left to multiple of 4, fracDigits on right to multiple of 4.
	if rem := len(intDigits) % 4; rem != 0 {
		intDigits = strings.Repeat("0", 4-rem) + intDigits
	}
	if rem := len(fracDigits) % 4; rem != 0 {
		fracDigits += strings.Repeat("0", 4-rem)
	}
	intGroups := len(intDigits) / 4
	fracGroups := len(fracDigits) / 4
	digits := make([]uint16, 0, intGroups+fracGroups)
	for i := 0; i < len(intDigits); i += 4 {
		v := uint16(intDigits[i]-'0')*1000 + uint16(intDigits[i+1]-'0')*100 + uint16(intDigits[i+2]-'0')*10 + uint16(intDigits[i+3]-'0')
		digits = append(digits, v)
	}
	for i := 0; i < len(fracDigits); i += 4 {
		v := uint16(fracDigits[i]-'0')*1000 + uint16(fracDigits[i+1]-'0')*100 + uint16(fracDigits[i+2]-'0')*10 + uint16(fracDigits[i+3]-'0')
		digits = append(digits, v)
	}
	weight := int16(intGroups - 1)
	// Trim leading zero base-10000 groups.
	for len(digits) > 0 && digits[0] == 0 {
		digits = digits[1:]
		weight--
	}
	// Trim trailing zero base-10000 groups.
	for len(digits) > 0 && digits[len(digits)-1] == 0 {
		digits = digits[:len(digits)-1]
	}
	if len(digits) == 0 {
		// Canonical zero: ndigits=0, weight=0, sign=0, dscale=dscale.
		var hdr [8]byte
		binary.BigEndian.PutUint16(hdr[6:8], dscale)
		return append(dst, hdr[:]...), nil
	}
	var hdr [8]byte
	binary.BigEndian.PutUint16(hdr[0:2], uint16(len(digits)))
	binary.BigEndian.PutUint16(hdr[2:4], uint16(weight))
	binary.BigEndian.PutUint16(hdr[4:6], sign)
	binary.BigEndian.PutUint16(hdr[6:8], dscale)
	dst = append(dst, hdr[:]...)
	for _, d := range digits {
		dst = append(dst, byte(d>>8), byte(d))
	}
	return dst, nil
}

// inferredColumnParamOID returns the PostgreSQL parameter OID advertised in
// Describe for specialized typed columns and BOOL columns so pgx/v5 and ORMs
// can encode Go structs/maps/[]byte/time.Time/uuid/bool directly. Plain STRING
// and INTEGER columns return 0 to preserve schemaless compatibility.
func inferredColumnParamOID(col sqldriver.ColumnInfo, allowJSON bool) int32 {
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
	case "TIMESTAMP":
		return oidTimestamp
	case "TIMESTAMPTZ":
		return oidTimestamptz
	case "NUMERIC":
		return oidNumeric
	}
	if col.Types&^sqlast.TypeNull == sqlast.TypeBool {
		return oidBool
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
