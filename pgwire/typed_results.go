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

// applyTypedResultColumns upgrades plain typeJSON projections in cols to native
// PostgreSQL wire types (text, int8, float8, bool, date, time, timestamp,
// timestamptz, uuid, bytea, numeric) using declared table schemas when
// vibedb.typed_results is enabled. Covers SELECT projections, table aliases,
// joins, SELECT *, and INSERT/UPDATE/DELETE ... RETURNING.
func (s *session) applyTypedResultColumns(cols []column, sqlText string) {
	if s == nil || s.sql == nil || len(cols) == 0 {
		return
	}
	var parser sqlast.Parser
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, sqlText); err != nil {
		return
	}
	tables, err := s.sql.Tables(s.operationContext())
	if err != nil || len(tables) == 0 {
		return
	}
	byName := make(map[string]sqldriver.TableInfo, len(tables))
	for _, t := range tables {
		byName[strings.ToLower(t.Name)] = t
	}

	var sel *sqlast.SelectStmt
	var dmlTable string
	switch stmt.Kind {
	case sqlast.KindSelect:
		sel = stmt.Select
	case sqlast.KindInsert:
		if stmt.Insert != nil {
			sel = stmt.Insert.Returning
			dmlTable = stmt.Insert.Table
		}
	case sqlast.KindUpdate:
		if stmt.Update != nil {
			sel = stmt.Update.Returning
			dmlTable = stmt.Update.Table
		}
	case sqlast.KindDelete:
		if stmt.Delete != nil {
			sel = stmt.Delete.Returning
			dmlTable = stmt.Delete.Table
		}
	default:
		return
	}
	if sel == nil {
		return
	}
	if sel.Set != nil && sel.Set.First != nil {
		sel = sel.Set.First
	}
	if sel == nil {
		return
	}

	// Build source table map for FROM relations (or DML target table for RETURNING).
	var sourceTables []sqldriver.TableInfo
	if dmlTable != "" {
		if info, ok := byName[strings.ToLower(dmlTable)]; ok {
			sourceTables = append(sourceTables, info)
		}
	} else {
		sourceTables = make([]sqldriver.TableInfo, len(sel.From))
		for i, ref := range sel.From {
			if ref.Kind == sqlast.RelationCollection && ref.Name != "" {
				if info, ok := byName[strings.ToLower(ref.Name)]; ok {
					sourceTables[i] = info
				}
			}
		}
	}
	if len(sourceTables) == 0 {
		return
	}

	lookupCol := func(info sqldriver.TableInfo, pointer string) (columnType, bool) {
		for _, col := range info.Columns {
			if col.Path == pointer {
				return nativeColumnTypeForColumn(col)
			}
		}
		return typeJSON, false
	}

	// Direct projection match when output columns correspond 1:1 with SELECT fields.
	if len(sel.Columns) == len(cols) && len(sel.Columns) > 0 {
		for i, field := range sel.Columns {
			if cols[i].typ != typeJSON {
				continue
			}
			if field.Agg != sqlast.AggNone || field.Window != nil || field.Scalar != nil || field.Path == nil || len(field.Path.Segments) == 0 {
				continue
			}
			srcIdx := field.Path.Source
			if srcIdx < 0 || srcIdx >= len(sourceTables) {
				if len(sourceTables) == 1 {
					srcIdx = 0
				} else {
					continue
				}
			}
			if ct, ok := lookupCol(sourceTables[srcIdx], string(field.Path.AppendPointer(nil))); ok {
				cols[i].typ = ct
			}
		}
		return
	}

	// SELECT * / SELECT t.* / expanded star: resolve each output column name
	// uniquely against the query's source table schemas.
	for i := range cols {
		if cols[i].typ != typeJSON || cols[i].name == "" {
			continue
		}
		pointer := "/" + cols[i].name
		var matched columnType
		found := 0
		for _, info := range sourceTables {
			if info.Name == "" {
				continue
			}
			if ct, ok := lookupCol(info, pointer); ok {
				if found == 0 {
					matched = ct
					found = 1
				} else if matched != ct {
					found = 2 // ambiguous type across joined tables; keep typeJSON
					break
				}
			}
		}
		if found == 1 {
			cols[i].typ = matched
		}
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

func timestampCellWireSize(cell query.Cell, format int16, withTZ bool) (int, error) {
	text, ok := cell.TextBytes()
	if !ok {
		return 0, newError(sqlstateInternalError, "a column declared timestamp produced a non-string value")
	}
	if format == formatText {
		return len(text), nil
	}
	if _, err := parsePGTimestamp(string(text), withTZ); err != nil {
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
		if len(text) > rem {
			return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
		}
		rem -= len(text)
		dst = appendUint32(dst, uint32(len(text)))
		dst = append(dst, text...)
		return dst, rem, nil
	}
	t, err := parsePGTimestamp(string(text), withTZ)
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
