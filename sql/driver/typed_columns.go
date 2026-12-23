package driver

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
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
	// The integer widths: a number is assigned by PostgreSQL's numeric cast
	// (ties away from zero) and text by the integer input function, and the
	// value must fit the declared width (22003).
	typedInt2
	typedInt4
	typedInt8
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
	typedInt2:        "smallint",
	typedInt4:        "integer",
	typedInt8:        "bigint",
}

// typedColumn is one top-level column with a typed input function.
type typedColumn struct {
	key  string
	kind typedColumnKind
	dim  int // VECTOR(n); zero when undeclared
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
	case 4:
		switch {
		case eqFoldASCII(sqlType, "DATE"):
			return typedDate, 0
		case eqFoldASCII(sqlType, "TIME"):
			return typedTime, 0
		case eqFoldASCII(sqlType, "UUID"):
			return typedUUID, 0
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
	}
	if dim, ok := vectorSQLTypeDim(sqlType); ok {
		return typedVector, dim
	}
	return typedNone, 0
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

func compileTypedColumns(meta *tableMeta) []typedColumn {
	if meta == nil || meta.Schema == nil {
		return nil
	}
	var cols []typedColumn
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		kind, dim := classifyTypedSQLType(f.SQLType)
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

// typedColumnsOf returns the table's typed columns, compiled once per
// table-layout epoch alongside its DEFAULT and CHECK runners.
func typedColumnsOf(meta *tableMeta) []typedColumn {
	if meta == nil || meta.Schema == nil {
		return nil
	}
	return meta.compiledConstraintsFor().typed
}

func hasTypedColumns(meta *tableMeta) bool {
	return len(typedColumnsOf(meta)) != 0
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
// is not a value of the type at all.
func (e *columnInputError) Unwrap() error {
	switch e.code {
	case "22007", "22P02":
		return query.ErrScalarInvalidText
	}
	return nil
}

func typedSyntaxError(col *typedColumn) error {
	code := "22P02"
	switch col.kind {
	case typedTimestamp, typedTimestampTZ, typedDate, typedTime, typedTimeTZ, typedInterval:
		code = "22007"
	}
	return &columnInputError{code: code, msg: fmt.Sprintf(
		"invalid input syntax for type %s on column %q", typedColumnLabels[col.kind], col.key)}
}

func typedInputError(col *typedColumn, err error) error {
	if pe, ok := err.(*pginput.Error); ok && pe != pginput.ErrDateTimeSyntax {
		return &columnInputError{code: pe.SQLState(), msg: fmt.Sprintf("%s on column %q", pe.Error(), col.key)}
	}
	return typedSyntaxError(col)
}

func vectorInputError(col *typedColumn, format string, args ...any) error {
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

// coerceTypedColumnsAt reads 'now' and 'today' as the given time; the zero
// time means the system clock.
func coerceTypedColumnsAt(document []byte, meta *tableMeta, maxDocumentBytes int, now time.Time) ([]byte, error) {
	cols := typedColumnsOf(meta)
	if len(cols) == 0 {
		return document, nil
	}
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return document, nil
	}
	defer releasePooledJSONIndex(poolBuf)
	iter, isObj := idx.Root().ObjectIter()
	if !isObj {
		return document, nil
	}
	var (
		keyScratch  [64]byte
		textScratch [128]byte
		outScratch  [128]byte
		vecScratch  [64]float32
		keyText     = keyScratch[:0]
		patches     []jsonObjectPatch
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
		if col.kind >= typedInt2 {
			out, changed, err := assignInteger(col, val.Src, &val, textScratch[:0], outScratch[:0])
			if err != nil {
				return nil, err
			}
			if changed {
				patches = append(patches, jsonObjectPatch{column: col.key, value: append([]byte(nil), out...)})
			}
			continue
		}
		if col.kind == typedVector {
			out, changed, err := canonicalVector(col, val.Src, vecScratch[:0], outScratch[:0])
			if err != nil {
				return nil, err
			}
			if changed {
				patches = append(patches, jsonObjectPatch{column: col.key, value: append([]byte(nil), out...)})
			}
			continue
		}
		if len(val.Src) < 2 || val.Src[0] != '"' {
			return nil, typedSyntaxError(col)
		}
		text, clean := val.StringBytes()
		if !clean {
			decoded, ok, decErr := val.AppendText(textScratch[:0])
			if decErr != nil || !ok {
				return nil, typedSyntaxError(col)
			}
			text = decoded
		}
		if (col.kind == typedTimestamp || col.kind == typedTimestampTZ) && sqlast.IsCanonicalTimestamptzASCII(text) {
			continue
		}
		if now.IsZero() && (col.kind == typedDate || col.kind == typedTime || col.kind == typedTimeTZ) {
			now = time.Now()
		}
		out, err := appendCanonicalTypedText(outScratch[:0], col, string(text), now)
		if err != nil {
			return nil, err
		}
		if bytes.Equal(out, text) {
			continue
		}
		patches = append(patches, jsonObjectPatch{column: col.key, value: appendJSONStringBytes(nil, out)})
	}
	if len(patches) == 0 {
		return document, nil
	}
	return patchJSONObject(document, patches, maxDocumentBytes)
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
			return dst, typedSyntaxError(col)
		}
		return append(dst, canonical...), nil
	case typedDate:
		d, err := pginput.ParseDate(text, now)
		if err != nil {
			return dst, typedInputError(col, err)
		}
		return pginput.AppendDate(dst, d), nil
	case typedTime, typedTimeTZ:
		withZone := col.kind == typedTimeTZ
		us, zone, err := pginput.ParseTime(text, withZone, now)
		if err != nil {
			return dst, typedInputError(col, err)
		}
		return pginput.AppendTime(dst, us, zone, withZone), nil
	case typedInterval:
		iv, err := pginput.ParseInterval(text)
		if err != nil {
			return dst, typedInputError(col, err)
		}
		return pginput.AppendInterval(dst, iv), nil
	case typedUUID:
		var u [16]byte
		if !pginput.UUID(text, &u) {
			return dst, typedSyntaxError(col)
		}
		return pginput.AppendUUID(dst, &u), nil
	case typedBytea:
		out, err := pginput.AppendByteaHex(dst, text)
		if err != nil {
			return dst, typedInputError(col, err)
		}
		return out, nil
	}
	return append(dst, text...), nil
}

// canonicalVector validates a vector written as pgvector text ('[1,2,3]') or
// as a JSON number array, enforces VECTOR(n), and returns the canonical JSON
// array with each element rounded to float4 and printed in its shortest form.
func canonicalVector(col *typedColumn, src []byte, vec []float32, dst []byte) ([]byte, bool, error) {
	text := src
	isString := len(src) > 0 && src[0] == '"'
	if isString {
		if bytes.IndexByte(src[1:len(src)-1], '\\') >= 0 {
			return nil, false, typedSyntaxError(col)
		}
		text = src[1 : len(src)-1]
	} else if len(src) == 0 || src[0] != '[' {
		return nil, false, typedSyntaxError(col)
	}
	vec, err := ext.ParseVectorTextF32(vec, text)
	if err != nil {
		return nil, false, typedSyntaxError(col)
	}
	if len(vec) == 0 {
		return nil, false, vectorInputError(col, "vector must have at least 1 dimension")
	}
	if col.dim != 0 && len(vec) != col.dim {
		return nil, false, vectorInputError(col, "expected %d dimensions, not %d", col.dim, len(vec))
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

func integerRangeError(col *typedColumn) error {
	return &columnInputError{code: "22003", msg: typedColumnLabels[col.kind] + " out of range"}
}

// assignInteger is PostgreSQL's assignment of a value to an int2, int4 or
// int8 column. A JSON integer that fits is stored as written, so the common
// write patches nothing and allocates nothing. A number with a fraction or
// exponent rounds ties away from zero (the numeric-to-integer cast), and a
// string goes through the integer input function (int2in/int4in/int8in).
// Any other JSON kind is left to the schema check.
func assignInteger(col *typedColumn, src []byte, val *vibejson.RawValue, textBuf, dst []byte) ([]byte, bool, error) {
	bits := col.kind.integerBits()
	lo, hi := int64(-1)<<(bits-1), int64(1)<<(bits-1)-1
	switch {
	case len(src) == 0:
		return nil, false, nil
	case src[0] == '-' || src[0] >= '0' && src[0] <= '9':
		if v, exact := parsePlainJSONInt(src); exact {
			if v < lo || v > hi {
				return nil, false, integerRangeError(col)
			}
			return nil, false, nil
		}
		v, ok := query.RoundNumberToInt64(src)
		if !ok || v < lo || v > hi {
			return nil, false, integerRangeError(col)
		}
		return strconv.AppendInt(dst, v, 10), true, nil
	case src[0] == '"':
		text, clean := val.StringBytes()
		if !clean {
			decoded, ok, err := val.AppendText(textBuf)
			if err != nil || !ok {
				return nil, false, typedSyntaxError(col)
			}
			text = decoded
		}
		v, err := pginput.Integer(byteview.String(text), bits, nil)
		switch err {
		case nil:
		case pginput.ErrIntegerRange:
			return nil, false, integerRangeError(col)
		default:
			return nil, false, typedSyntaxError(col)
		}
		return strconv.AppendInt(dst, v, 10), true, nil
	}
	return nil, false, nil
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

// typedAssignmentChanged reports whether a column's typed input function
// differs between two layouts of one table, as ALTER COLUMN ... TYPE between
// integer widths or from text to a date/time type does. Every existing row
// must then be assigned to the new type again: a value that no longer fits
// is 22003 and text is parsed, exactly as on INSERT.
func typedAssignmentChanged(before, after *tableMeta) bool {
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
