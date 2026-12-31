package driver

import (
	"fmt"
	"strconv"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibekit/fastconv"
	"github.com/thesyncim/vibemem/memlife"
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
	dim  int // n of VECTOR(n), VARCHAR(n) or CHAR(n), p+1 of TIME(p)/TIMETZ(p), or a numericModifier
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
	if !okY || !okM || !okD || y < 1 || m < 1 || m > 12 || d < 1 || d > fastDaysInMonth(y, m) {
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
	roundUp := false
	if pos < n && raw[pos] == '.' {
		pos++
		fracStart := pos
		mul := 100000
		for pos < n && raw[pos] >= '0' && raw[pos] <= '9' {
			idx := pos - fracStart
			if idx >= 9 {
				return dst, false
			}
			if mul > 0 {
				micro += int(raw[pos]-'0') * mul
				mul /= 10
			} else if idx == 6 && raw[pos] >= '5' {
				roundUp = true
			}
			pos++
		}
		if pos == fracStart {
			return dst, false
		}
		if roundUp {
			if micro < 999999 {
				micro++
			} else {
				return dst, false
			}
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
		if y < 1 || y > 9999 {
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
