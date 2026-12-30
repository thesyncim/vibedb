package driver

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/thesyncim/vibekit/fastconv"
	"github.com/thesyncim/vibemem/memlife"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// typedColumnKind names a declared column type whose text input PostgreSQL
// validates and whose stored spelling is that type's output form.
type typedColumnKind uint8

const (
	typedNone typedColumnKind = iota
	typedTimestamp
	typedTimestampTZ
	typedDate
	typedTime
	typedTimeTZ
	typedInterval
	typedUUID
	typedBytea
	typedVector
	// VARCHAR(n), CHAR(n) and NUMERIC(p,s); see type_modifiers.go.
	typedVarchar
	typedBPChar
	// TEXT and BOOLEAN: a value of the declared JSON type is stored as written,
	// so these only act on a value that needs an assignment cast.
	typedText
	typedBool
	typedNumeric
	// The integer widths: a number is assigned by PostgreSQL's numeric cast
	// (ties away from zero) and text by the integer input function, and the
	// value must fit the declared width (22003).
	typedInt2
	typedInt4
	typedInt8
	// OID: unsigned 32-bit identifier; accepts [-2147483648, 4294967295] with
	// negative int32 wrapping modulo 2^32 per PostgreSQL oidin.
	typedOID
	// REAL / FLOAT4: stored as float4out spells the value.
	typedFloat4
	// DOUBLE PRECISION and FLOAT / FLOAT8: stored as float8out spells the value.
	typedFloat8
	// NAME: internal PostgreSQL identifier type truncated to 63 bytes.
	typedName
)

var typedColumnLabels = [...]string{
	typedTimestamp:   "timestamp",
	typedTimestampTZ: "timestamptz",
	typedDate:        "date",
	typedTime:        "time",
	typedTimeTZ:      "time with time zone",
	typedInterval:    "interval",
	typedUUID:        "uuid",
	typedBytea:       "bytea",
	typedVector:      "vector",
	typedVarchar:     "character varying",
	typedBPChar:      "character",
	typedText:        "text",
	typedBool:        "boolean",
	typedNumeric:     "numeric",
	typedInt2:        "smallint",
	typedInt4:        "integer",
	typedInt8:        "bigint",
	typedOID:         "oid",
	typedFloat4:      "real",
	typedFloat8:      "double precision",
	typedName:        "name",
}

// typedColumn is one top-level column with a typed input function.
type typedColumn struct {
	key  string
	kind typedColumnKind
	dim  int // n of VECTOR(n), VARCHAR(n) or CHAR(n), or a numericModifier
}

// classifyTypedSQLType maps a stored SQLType to its input function. VECTOR
// records its dimension as VECTOR(n), the way format_type spells it.
func classifyTypedSQLType(sqlType string) (typedColumnKind, int) {
	switch sqlast.ClassifyTimestampSQLType(sqlType) {
	case sqlast.TimestampTypeNoTZ:
		return typedTimestamp, 0
	case sqlast.TimestampTypeWithTZ:
		return typedTimestampTZ, 0
	}
	switch len(sqlType) {
	case 3:
		if eqFoldASCII(sqlType, "OID") {
			return typedOID, 0
		}
	case 4:
		switch {
		case eqFoldASCII(sqlType, "DATE"):
			return typedDate, 0
		case eqFoldASCII(sqlType, "TIME"):
			return typedTime, 0
		case eqFoldASCII(sqlType, "UUID"):
			return typedUUID, 0
		case eqFoldASCII(sqlType, "NAME"):
			return typedName, 0
		case eqFoldASCII(sqlType, "REAL"):
			return typedFloat4, 0
		}
	case 5:
		if eqFoldASCII(sqlType, "BYTEA") {
			return typedBytea, 0
		}
	case 6:
		switch {
		case eqFoldASCII(sqlType, "TIMETZ"):
			return typedTimeTZ, 0
		case eqFoldASCII(sqlType, "BIGINT"):
			return typedInt8, 0
		case eqFoldASCII(sqlType, "FLOAT4"):
			return typedFloat4, 0
		case eqFoldASCII(sqlType, "FLOAT8"):
			return typedFloat8, 0
		}
	case 7:
		if eqFoldASCII(sqlType, "INTEGER") {
			return typedInt4, 0
		}
	case 8:
		switch {
		case eqFoldASCII(sqlType, "INTERVAL"):
			return typedInterval, 0
		case eqFoldASCII(sqlType, "SMALLINT"):
			return typedInt2, 0
		}
	case 16:
		if eqFoldASCII(sqlType, "DOUBLE PRECISION") {
			return typedFloat8, 0
		}
	}
	if dim, ok := vectorSQLTypeDim(sqlType); ok {
		return typedVector, dim
	}
	return modifiedSQLType(sqlType)
}

// vectorSQLTypeDim reports whether sqlType is VECTOR or VECTOR(n).
func vectorSQLTypeDim(sqlType string) (int, bool) {
	if len(sqlType) < 6 || !eqFoldASCII(sqlType[:6], "VECTOR") {
		return 0, false
	}
	rest := sqlType[6:]
	if rest == "" {
		return 0, true
	}
	if len(rest) < 3 || rest[0] != '(' || rest[len(rest)-1] != ')' {
		return 0, false
	}
	dim, err := strconv.Atoi(rest[1 : len(rest)-1])
	if err != nil || dim <= 0 {
		return 0, false
	}
	return dim, true
}

func isVectorSQLType(sqlType string) bool {
	_, ok := vectorSQLTypeDim(sqlType)
	return ok
}

// typedKind is classifyTypedSQLType for a stored column. TEXT and
// BOOLEAN have no SQLType: the JSON type alone declares them.
func (f *schemaFieldMeta) typedKind() (typedColumnKind, int) {
	if f.SQLType != "" {
		return classifyTypedSQLType(f.SQLType)
	}
	switch store.SchemaType(f.Types) &^ store.SchemaNull {
	case store.SchemaString:
		return typedText, 0
	case store.SchemaBool:
		return typedBool, 0
	}
	return typedNone, 0
}

func (meta *tableMeta) compileTypedColumns() []typedColumn {
	if meta == nil || meta.Schema == nil {
		return nil
	}
	var cols []typedColumn
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		kind, dim := f.typedKind()
		if kind == typedNone {
			continue
		}
		key, ok := unescapeTopLevelPointerKey(f.Path)
		if !ok {
			continue
		}
		cols = append(cols, typedColumn{key: key, kind: kind, dim: dim})
	}
	return cols
}

// typedColumns returns the table's typed columns, compiled once per
// table-layout epoch alongside its DEFAULT and CHECK runners.
func (meta *tableMeta) typedColumns() []typedColumn {
	if meta == nil || meta.Schema == nil {
		return nil
	}
	return meta.compiledConstraintsFor().typed
}

func (meta *tableMeta) hasTypedColumns() bool {
	return len(meta.typedColumns()) != 0
}

// columnInputError is a typed column's input-function failure. Like the
// CAST errors it names the column, not the rejected value, which may be
// application data.
type columnInputError struct {
	code, msg string
}

func (e *columnInputError) Error() string    { return e.msg }
func (e *columnInputError) SQLState() string { return e.code }

// Unwrap keeps errors.Is(err, query.ErrScalarInvalidText) true for text that
// is not a value of the type at all, and reports a value of the wrong type as
// the schema violation it is.
func (e *columnInputError) Unwrap() error {
	switch e.code {
	case "22007", "22P02":
		return query.ErrScalarInvalidText
	case "42804":
		return store.ErrSchemaViolation
	}
	return nil
}

func (col *typedColumn) syntaxError() error {
	code := "22P02"
	switch col.kind {
	case typedTimestamp, typedTimestampTZ, typedDate, typedTime, typedTimeTZ, typedInterval:
		code = "22007"
	}
	return &columnInputError{code: code, msg: fmt.Sprintf(
		"invalid input syntax for type %s on column %q", typedColumnLabels[col.kind], col.key)}
}

func (col *typedColumn) inputError(err error) error {
	if pe, ok := err.(*pginput.Error); ok && pe != pginput.ErrDateTimeSyntax {
		return &columnInputError{code: pe.SQLState(), msg: fmt.Sprintf("%s on column %q", pe.Error(), col.key)}
	}
	return col.syntaxError()
}

func (col *typedColumn) vectorInputError(format string, args ...any) error {
	return &columnInputError{code: "22000", msg: fmt.Sprintf(format, args...) + fmt.Sprintf(" on column %q", col.key)}
}

// coerceTypedColumns runs each typed column's PostgreSQL input function over
// the document in one pass and stores the type's output spelling: dates as
// YYYY-MM-DD, times as HH:MM:SS[.ffffff], intervals in IntervalStyle
// postgres, UUIDs lowercase and hyphenated, bytea as \x hex, vectors as JSON
// number arrays of float4 values, timestamps as the fixed-width UTC form.
// Values already in canonical form are left in place, so the common write
// patches nothing.
func coerceTypedColumns(document []byte, meta *tableMeta, maxDocumentBytes int) ([]byte, error) {
	return coerceTypedColumnsAt(document, meta, maxDocumentBytes, time.Time{})
}

type coerceTypedScratch struct {
	patches    []jsonObjectPatch
	patchArena []byte
	docBuf     []byte
}

var coerceTypedScratchPool = memlife.NewPool[coerceTypedScratch](func() *coerceTypedScratch {
	return &coerceTypedScratch{
		patches:    make([]jsonObjectPatch, 0, 8),
		patchArena: make([]byte, 0, 256),
		docBuf:     make([]byte, 0, 256),
	}
}, (*coerceTypedScratch).resetForPool)

const coerceTypedScratchMaxBytes = 64 << 10

func (s *coerceTypedScratch) resetForPool() bool {
	s.patches = memlife.ResetSlice(s.patches, 1024)
	s.patchArena = memlife.ReuseBytes(s.patchArena, coerceTypedScratchMaxBytes)
	s.docBuf = memlife.ReuseBytes(s.docBuf, coerceTypedScratchMaxBytes)
	return true
}

func (s *coerceTypedScratch) release() {
	coerceTypedScratchPool.Put(s)
}

func (scratch *coerceTypedScratch) appendPatch(colKey string, raw []byte, asJSONString bool) *coerceTypedScratch {
	if scratch == nil {
		scratch = coerceTypedScratchPool.Get()
	}
	start := len(scratch.patchArena)
	if asJSONString {
		scratch.patchArena = appendJSONStringBytes(scratch.patchArena, raw)
	} else {
		scratch.patchArena = append(scratch.patchArena, raw...)
	}
	scratch.patches = append(scratch.patches, jsonObjectPatch{
		column: colKey,
		value:  scratch.patchArena[start:len(scratch.patchArena)],
	})
	return scratch
}

// parseFastCanonicalTimestamp parses canonical RFC3339, ISO-8601, and
// PostgreSQL space-separated ASCII timestamps (plus bare YYYY-MM-DD dates)
// without allocations or time.Parse overhead, appending the fixed-width
// 27-byte UTC microsecond form "YYYY-MM-DDTHH:MM:SS.uuuuuuZ" to dst.
// Non-canonical inputs (whitespace, named zones, infinity, malformed dates,
// out-of-range years) return (dst, false) so callers fall back to
// sqlast.CanonicalizeTimestampForKind.
func parseFastCanonicalTimestamp(dst, raw []byte, withTZ bool) ([]byte, bool) {
	n := len(raw)
	if n < 10 || raw[4] != '-' || raw[7] != '-' {
		return dst, false
	}
	y, okY := parseASCII4Digits(raw[0:4])
	m, okM := parseASCII2Digits(raw[5:7])
	d, okD := parseASCII2Digits(raw[8:10])
	if !okY || !okM || !okD || m < 1 || m > 12 || d < 1 || d > fastDaysInMonth(y, m) {
		return dst, false
	}
	if n == 10 {
		return appendCanonicalTimestamp27(dst, y, m, d, 0, 0, 0, 0), true
	}
	if n < 19 || (raw[10] != 'T' && raw[10] != ' ') || raw[13] != ':' || raw[16] != ':' {
		return dst, false
	}
	h, okH := parseASCII2Digits(raw[11:13])
	mi, okMi := parseASCII2Digits(raw[14:16])
	se, okSe := parseASCII2Digits(raw[17:19])
	if !okH || !okMi || !okSe || h > 23 || mi > 59 || se > 59 {
		return dst, false
	}
	pos := 19
	micro := 0
	if pos < n && raw[pos] == '.' {
		pos++
		fracStart := pos
		mul := 100000
		for pos < n && raw[pos] >= '0' && raw[pos] <= '9' {
			if pos-fracStart >= 9 {
				return dst, false
			}
			if mul > 0 {
				micro += int(raw[pos]-'0') * mul
				mul /= 10
			}
			pos++
		}
		if pos == fracStart {
			return dst, false
		}
	}
	offSec := 0
	if pos < n {
		switch raw[pos] {
		case 'Z':
			if pos+1 != n {
				return dst, false
			}
		case '+', '-':
			sign := 1
			if raw[pos] == '-' {
				sign = -1
			}
			rem := n - pos
			if rem != 3 && rem != 6 {
				return dst, false
			}
			oh, okOH := parseASCII2Digits(raw[pos+1 : pos+3])
			if !okOH || oh > 23 {
				return dst, false
			}
			om := 0
			if rem == 6 {
				if raw[pos+3] != ':' {
					return dst, false
				}
				var okOM bool
				om, okOM = parseASCII2Digits(raw[pos+4 : pos+6])
				if !okOM || om > 59 {
					return dst, false
				}
			}
			offSec = sign * (oh*3600 + om*60)
		default:
			return dst, false
		}
	}
	if withTZ && offSec != 0 {
		totalSec := fastDaysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se) - int64(offSec)
		days := totalSec / 86400
		remSec := totalSec % 86400
		if remSec < 0 {
			remSec += 86400
			days--
		}
		y, m, d = fastCivilFromDays(days)
		if y < 0 || y > 9999 {
			return dst, false
		}
		h = int(remSec / 3600)
		remSec %= 3600
		mi = int(remSec / 60)
		se = int(remSec % 60)
	}
	return appendCanonicalTimestamp27(dst, y, m, d, h, mi, se, micro), true
}

func parseASCII2Digits(b []byte) (int, bool) {
	d0, d1 := b[0]-'0', b[1]-'0'
	if d0 > 9 || d1 > 9 {
		return 0, false
	}
	return int(d0)*10 + int(d1), true
}

func parseASCII4Digits(b []byte) (int, bool) {
	d0, d1, d2, d3 := b[0]-'0', b[1]-'0', b[2]-'0', b[3]-'0'
	if d0 > 9 || d1 > 9 || d2 > 9 || d3 > 9 {
		return 0, false
	}
	return int(d0)*1000 + int(d1)*100 + int(d2)*10 + int(d3), true
}

func fastDaysInMonth(y, m int) int {
	switch m {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if (y%4 == 0 && y%100 != 0) || y%400 == 0 {
			return 29
		}
		return 28
	}
	return 0
}

// fastDaysFromCivil returns days since 1970-01-01 (Howard Hinnant algorithm).
func fastDaysFromCivil(y, m, d int) int64 {
	return int64(fastconv.FastDaysFromCivil(y, m, d))
}

// fastCivilFromDays converts days since 1970-01-01 back to (y, m, d).
func fastCivilFromDays(z int64) (int, int, int) {
	z += 719468
	era := z
	if era < 0 {
		era -= 146096
	}
	era /= 146097
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y := yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d := doy - (153*mp+2)/5 + 1
	m := mp + 3
	if mp >= 10 {
		m = mp - 9
	}
	if m <= 2 {
		y++
	}
	return int(y), int(m), int(d)
}

func appendCanonicalTimestamp27(dst []byte, y, m, d, h, mi, se, micro int) []byte {
	var b [27]byte
	b[0] = byte('0' + y/1000)
	b[1] = byte('0' + (y/100)%10)
	b[2] = byte('0' + (y/10)%10)
	b[3] = byte('0' + y%10)
	b[4] = '-'
	b[5] = byte('0' + m/10)
	b[6] = byte('0' + m%10)
	b[7] = '-'
	b[8] = byte('0' + d/10)
	b[9] = byte('0' + d%10)
	b[10] = 'T'
	b[11] = byte('0' + h/10)
	b[12] = byte('0' + h%10)
	b[13] = ':'
	b[14] = byte('0' + mi/10)
	b[15] = byte('0' + mi%10)
	b[16] = ':'
	b[17] = byte('0' + se/10)
	b[18] = byte('0' + se%10)
	b[19] = '.'
	b[20] = byte('0' + micro/100000)
	b[21] = byte('0' + (micro/10000)%10)
	b[22] = byte('0' + (micro/1000)%10)
	b[23] = byte('0' + (micro/100)%10)
	b[24] = byte('0' + (micro/10)%10)
	b[25] = byte('0' + micro%10)
	b[26] = 'Z'
	return append(dst, b[:]...)
}

// coerceTypedColumnsAt reads 'now' and 'today' as the given time; the zero
// time means the system clock.
func coerceTypedColumnsAt(document []byte, meta *tableMeta, maxDocumentBytes int, now time.Time) ([]byte, error) {
	return coerceTypedColumnsAtInto(nil, document, meta, maxDocumentBytes, now)
}

// coerceTypedColumnsAtInto writes a patched document into dst (when non-nil and
// independent of document) so warm callers perform zero heap allocations even
// when canonicalizing timestamps or other typed columns. If nothing changes, it
// returns document itself without copying.
func coerceTypedColumnsAtInto(dst, document []byte, meta *tableMeta, maxDocumentBytes int, now time.Time) ([]byte, error) {
	cols := meta.typedColumns()
	if len(cols) == 0 {
		return document, nil
	}
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return document, nil
	}
	iter, isObj := idx.Root().ObjectIter()
	if !isObj {
		releasePooledJSONIndex(poolBuf)
		return document, nil
	}
	var (
		keyScratch  [64]byte
		textScratch [128]byte
		outScratch  [128]byte
		vecScratch  [64]float32
		keyText     = keyScratch[:0]
		scratch     *coerceTypedScratch
	)
	for {
		key, val, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				releasePooledJSONIndex(poolBuf)
				scratch.release()
				return nil, textErr
			}
			keyBytes = keyText
		}
		var col *typedColumn
		for i := range cols {
			if string(keyBytes) == cols[i].key {
				col = &cols[i]
				break
			}
		}
		if col == nil || bytes.Equal(val.Src, jsonNullBytes) {
			continue
		}
		if len(val.Src) > 0 && (col.kind == typedText && val.Src[0] == '"' ||
			col.kind == typedBool && (val.Src[0] == 't' || val.Src[0] == 'f')) {
			continue
		}
		if col.kind >= typedVector {
			var out []byte
			var changed, quote bool
			switch col.kind {
			case typedBool:
				out, changed, err = col.assignBool(&val, textScratch[:0])
			case typedFloat4, typedFloat8:
				out, changed, err = col.assignFloat(val.Src, &val, textScratch[:0], outScratch[:0])
			case typedInt2, typedInt4, typedInt8:
				out, changed, err = col.assignInteger(val.Src, &val, textScratch[:0], outScratch[:0])
			case typedOID:
				out, changed, err = col.assignOID(val.Src, &val, textScratch[:0], outScratch[:0])
			case typedVarchar, typedBPChar, typedText:
				out, changed, err = col.assignText(&val, textScratch[:0])
				quote = true
			case typedName:
				out, changed, err = col.assignName(&val, textScratch[:0])
				quote = true
			case typedNumeric:
				out, changed, err = col.assignNumeric(&val, textScratch[:0], outScratch[:0])
			case typedVector:
				out, changed, err = col.canonicalVector(val.Src, vecScratch[:0], outScratch[:0])
			}
			if err != nil {
				releasePooledJSONIndex(poolBuf)
				scratch.release()
				return nil, err
			}
			if changed {
				scratch = scratch.appendPatch(col.key, out, quote)
			}
			continue
		}
		if len(val.Src) < 2 || val.Src[0] != '"' {
			releasePooledJSONIndex(poolBuf)
			scratch.release()
			if err := col.assignmentMismatch(val.Src); err != nil {
				return nil, err
			}
			return nil, col.syntaxError()
		}
		text, decErr := col.decodeJSONString(&val, textScratch[:0])
		if decErr != nil {
			releasePooledJSONIndex(poolBuf)
			scratch.release()
			return nil, decErr
		}
		if col.kind == typedTimestamp || col.kind == typedTimestampTZ {
			if sqlast.IsCanonicalTimestamptzASCII(text) {
				continue
			}
			if fastOut, ok := parseFastCanonicalTimestamp(outScratch[:0], text, col.kind == typedTimestampTZ); ok {
				scratch = scratch.appendPatch(col.key, fastOut, true)
				continue
			}
		}
		if now.IsZero() && (col.kind == typedDate || col.kind == typedTime || col.kind == typedTimeTZ) {
			now = time.Now()
		}
		out, err := appendCanonicalTypedText(outScratch[:0], col, byteview.String(text), now)
		if err != nil {
			releasePooledJSONIndex(poolBuf)
			scratch.release()
			return nil, err
		}
		if bytes.Equal(out, text) {
			continue
		}
		scratch = scratch.appendPatch(col.key, out, true)
	}
	releasePooledJSONIndex(poolBuf)
	if scratch == nil || len(scratch.patches) == 0 {
		scratch.release()
		return document, nil
	}
	if dst != nil {
		out, patchErr := patchJSONObjectInto(dst[:0], document, scratch.patches, maxDocumentBytes)
		scratch.release()
		return out, patchErr
	}
	patched, err := patchJSONObjectInto(scratch.docBuf[:0], document, scratch.patches, maxDocumentBytes)
	if err != nil {
		scratch.release()
		return nil, err
	}
	owned := make([]byte, len(patched))
	copy(owned, patched)
	scratch.release()
	return owned, nil
}

// appendCanonicalTypedText parses text with the column type's input function
// and appends its output form.
func appendCanonicalTypedText(dst []byte, col *typedColumn, text string, now time.Time) ([]byte, error) {
	switch col.kind {
	case typedTimestamp, typedTimestampTZ:
		kind := sqlast.TimestampTypeNoTZ
		if col.kind == typedTimestampTZ {
			kind = sqlast.TimestampTypeWithTZ
		}
		canonical, ok := sqlast.CanonicalizeTimestampForKind(text, kind)
		if !ok {
			return dst, col.syntaxError()
		}
		return append(dst, canonical...), nil
	case typedDate:
		d, err := pginput.ParseDate(text, now)
		if err != nil {
			return dst, col.inputError(err)
		}
		return pginput.AppendDate(dst, d), nil
	case typedTime, typedTimeTZ:
		withZone := col.kind == typedTimeTZ
		us, zone, err := pginput.ParseTime(text, withZone, now)
		if err != nil {
			return dst, col.inputError(err)
		}
		return pginput.AppendTime(dst, us, zone, withZone), nil
	case typedInterval:
		iv, err := pginput.ParseInterval(text)
		if err != nil {
			return dst, col.inputError(err)
		}
		return pginput.AppendInterval(dst, iv), nil
	case typedUUID:
		var u [16]byte
		if !pginput.UUID(text, &u) {
			return dst, col.syntaxError()
		}
		return pginput.AppendUUID(dst, &u), nil
	case typedBytea:
		out, err := pginput.AppendByteaHex(dst, text)
		if err != nil {
			return dst, col.inputError(err)
		}
		return out, nil
	}
	return append(dst, text...), nil
}

// canonicalVector validates a vector written as pgvector text ('[1,2,3]') or
// as a JSON number array, enforces VECTOR(n), and returns the canonical JSON
// array with each element rounded to float4 and printed in its shortest form.
func (col *typedColumn) canonicalVector(src []byte, vec []float32, dst []byte) ([]byte, bool, error) {
	text := src
	isString := len(src) > 0 && src[0] == '"'
	if isString {
		if len(src) < 2 || src[len(src)-1] != '"' || bytes.IndexByte(src[1:len(src)-1], '\\') >= 0 {
			return nil, false, col.syntaxError()
		}
		text = src[1 : len(src)-1]
	} else if len(src) == 0 || src[0] != '[' {
		return nil, false, col.syntaxError()
	}
	vec, err := ext.ParseVectorTextF32(vec, text)
	if err != nil {
		return nil, false, col.syntaxError()
	}
	if len(vec) == 0 {
		return nil, false, col.vectorInputError("vector must have at least 1 dimension")
	}
	if col.dim != 0 && len(vec) != col.dim {
		return nil, false, col.vectorInputError("expected %d dimensions, not %d", col.dim, len(vec))
	}
	dst = append(dst, '[')
	for i, v := range vec {
		// The text grammar admits only finite numbers, so a non-finite
		// element is a finite input beyond float4.
		if math.IsInf(float64(v), 0) || math.IsNaN(float64(v)) {
			return nil, false, &columnInputError{code: "22003", msg: fmt.Sprintf(
				"value out of range for type vector on column %q", col.key)}
		}
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = strconv.AppendFloat(dst, float64(v), 'g', -1, 32)
	}
	dst = append(dst, ']')
	return dst, isString || !bytes.Equal(dst, src), nil
}

// integerBits is the declared width of an integer column kind.
func (k typedColumnKind) integerBits() int {
	switch k {
	case typedInt2:
		return 16
	case typedInt4:
		return 32
	}
	return 64
}

func (col *typedColumn) integerRangeError() error {
	return &columnInputError{code: "22003", msg: typedColumnLabels[col.kind] + " out of range"}
}

// assignInteger is PostgreSQL's assignment of a value to an int2, int4 or
// int8 column. A JSON integer that fits is stored as written, so the common
// write patches nothing and allocates nothing. A number with a fraction or
// exponent rounds ties away from zero (the numeric-to-integer cast), and a
// string goes through the integer input function (int2in/int4in/int8in).
// Any other JSON kind is left to the schema check.
func (col *typedColumn) assignInteger(src []byte, val *vibejson.RawValue, textBuf, dst []byte) ([]byte, bool, error) {
	bits := col.kind.integerBits()
	lo, hi := int64(-1)<<(bits-1), int64(1)<<(bits-1)-1
	switch {
	case len(src) == 0:
		return nil, false, nil
	case src[0] == '-' || src[0] >= '0' && src[0] <= '9':
		if v, exact := parsePlainJSONInt(src); exact {
			if v < lo || v > hi {
				return nil, false, col.integerRangeError()
			}
			return nil, false, nil
		}
		v, ok := query.RoundNumberToInt64(src)
		if !ok || v < lo || v > hi {
			return nil, false, col.integerRangeError()
		}
		return strconv.AppendInt(dst, v, 10), true, nil
	case src[0] == '"':
		text, err := col.decodeJSONString(val, textBuf)
		if err != nil {
			return nil, false, err
		}
		v, err := pginput.Integer(byteview.String(text), bits, nil)
		switch err {
		case nil:
		case pginput.ErrIntegerRange:
			return nil, false, col.integerRangeError()
		default:
			return nil, false, col.syntaxError()
		}
		return strconv.AppendInt(dst, v, 10), true, nil
	}
	return nil, false, col.assignmentMismatch(src)
}

// assignFloat is PostgreSQL's assignment of a number or text to a float4 or
// float8 column. A float8 number already spelled as float8out spells it is
// stored as written; float4 always parses and formats at 32-bit precision so
// rounding and overflow/underflow checks run. NaN and the infinities have no
// JSON spelling; the schema check refuses them.
func (col *typedColumn) assignFloat(src []byte, val *vibejson.RawValue, textBuf, dst []byte) ([]byte, bool, error) {
	if len(src) == 0 || src[0] != '"' && src[0] != '-' && (src[0] < '0' || src[0] > '9') {
		return nil, false, col.assignmentMismatch(src)
	}
	isFloat4 := col.kind == typedFloat4
	bits := 64
	if isFloat4 {
		bits = 32
	}
	text, isText := src, src[0] == '"'
	if isText {
		decoded, err := col.decodeJSONString(val, textBuf)
		if err != nil {
			return nil, false, err
		}
		text = bytes.TrimSpace(decoded)
	} else if !isFloat4 && pginput.IsPlainFloat8(src) {
		return nil, false, nil
	}
	var v float64
	var ok bool
	if !isFloat4 {
		v, ok = fastconv.ParseFloat64Fast(text)
	}
	if !ok {
		var err error
		if v, err = strconv.ParseFloat(byteview.String(text), bits); errors.Is(err, strconv.ErrRange) || v == 0 && err == nil && bytes.ContainsAny(text, "123456789") {
			return nil, false, col.floatRangeError()
		}
	}
	if isText && !ok {
		if valid, err := pginput.Float(byteview.String(text), bits, nil); err != nil || !valid {
			return nil, false, col.syntaxError()
		}
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, false, nil
	}
	if v == 0 {
		v = 0 // not -0
	}
	if isFloat4 {
		dst = pginput.AppendFloat4(dst, float32(v))
	} else {
		dst = pginput.AppendFloat8(dst, v)
	}
	return dst, isText || !bytes.Equal(dst, src), nil
}

// isPlainFloatInt reports whether float8out spells v with its plain digits.
func isPlainFloatInt(v int64) bool { return v > -1e15 && v < 1e15 }

func (col *typedColumn) floatRangeError() error {
	return &columnInputError{code: "22003", msg: typedColumnLabels[col.kind] + " out of range"}
}

// parsePlainJSONInt parses a JSON number written as an optionally negative
// run of digits that fits int64. exact is false for a fraction, an exponent,
// or a magnitude past int64, which take the rounding path.
func parsePlainJSONInt(src []byte) (v int64, exact bool) {
	i, neg := 0, false
	if src[0] == '-' {
		neg, i = true, 1
	}
	if i == len(src) || len(src)-i > 19 {
		return 0, false
	}
	var mag uint64
	for ; i < len(src); i++ {
		c := src[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		mag = mag*10 + uint64(c-'0')
	}
	if neg {
		if mag > 1<<63 {
			return 0, false
		}
		return -int64(mag), true
	}
	if mag > math.MaxInt64 {
		return 0, false
	}
	return int64(mag), true
}

// typedAssignmentChangesTo reports whether a column's typed input function
// differs between two layouts of one table, as ALTER COLUMN ... TYPE between
// integer widths or from text to a date/time type does. Every existing row
// must then be assigned to the new type again: a value that no longer fits
// is 22003 and text is parsed, exactly as on INSERT.
func (before *tableMeta) typedAssignmentChangesTo(after *tableMeta) bool {
	if after == nil || after.Schema == nil {
		return false
	}
	for i := range after.Schema.Fields {
		f := &after.Schema.Fields[i]
		kind, dim := classifyTypedSQLType(f.SQLType)
		if kind == typedNone {
			continue
		}
		prevKind, prevDim := typedNone, 0
		if before != nil && before.Schema != nil {
			for j := range before.Schema.Fields {
				if before.Schema.Fields[j].Path == f.Path {
					prevKind, prevDim = classifyTypedSQLType(before.Schema.Fields[j].SQLType)
					break
				}
			}
		}
		if kind != prevKind || dim != prevDim {
			return true
		}
	}
	return false
}
