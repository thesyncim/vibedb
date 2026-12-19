package driver

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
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
	switch {
	case strings.EqualFold(sqlType, "DATE"):
		return typedDate, 0
	case strings.EqualFold(sqlType, "TIME"):
		return typedTime, 0
	case strings.EqualFold(sqlType, "TIMETZ"):
		return typedTimeTZ, 0
	case strings.EqualFold(sqlType, "INTERVAL"):
		return typedInterval, 0
	case strings.EqualFold(sqlType, "UUID"):
		return typedUUID, 0
	case strings.EqualFold(sqlType, "BYTEA"):
		return typedBytea, 0
	}
	if dim, ok := vectorSQLTypeDim(sqlType); ok {
		return typedVector, dim
	}
	return typedNone, 0
}

// vectorSQLTypeDim reports whether sqlType is VECTOR or VECTOR(n).
func vectorSQLTypeDim(sqlType string) (int, bool) {
	if len(sqlType) < 6 || !strings.EqualFold(sqlType[:6], "VECTOR") {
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
		now         time.Time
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
