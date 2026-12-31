package driver

import (
	"bytes"
	"errors"
	"fmt"
	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/fastconv"
	"math"
	"strconv"
	"time"
)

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
		var out []byte
		if col.kind == typedDate || col.kind == typedTime || col.kind == typedTimeTZ {
			if now.IsZero() {
				now = time.Now()
			}
			out, err = appendCanonicalDateTime(outScratch[:0], col, string(text), now)
		} else {
			out, err = appendCanonicalTypedText(outScratch[:0], col, byteview.String(text), now)
		}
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

// appendCanonicalDateTime parses DATE/TIME/TIMETZ inputs (kept separate from
// appendCanonicalTypedText so escape analysis around time.LoadLocation does not
// spill coerceTypedColumnsAtInto's stack textScratch to the heap).
func appendCanonicalDateTime(dst []byte, col *typedColumn, text string, now time.Time) ([]byte, error) {
	switch col.kind {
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
		if col.dim > 0 {
			us = pginput.RoundTimeMicros(us, col.dim-1)
		}
		return pginput.AppendTime(dst, us, zone, withZone), nil
	}
	return append(dst, text...), nil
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
		if v, err = strconv.ParseFloat(byteview.String(text), bits); errors.Is(err, strconv.ErrRange) || v == 0 && err == nil && hasNonZeroMantissaDigit(text) {
			if isFloat4 && !isText {
				return nil, false, float4CastRangeError(math.IsInf(v, 0))
			}
			return nil, false, col.floatRangeError()
		} else if err != nil && !isText {
			return nil, false, col.syntaxError()
		}
	}
	if isText && !ok {
		if valid, err := pginput.Float(byteview.String(text), bits, nil); err != nil || !valid {
			return nil, false, col.syntaxError()
		}
		if isHexFloatPrefix(text) {
			hv, err := strconv.ParseFloat(byteview.String(text), bits)
			if errors.Is(err, strconv.ErrRange) {
				return nil, false, col.floatRangeError()
			}
			if err != nil {
				return nil, false, col.syntaxError()
			}
			v = hv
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

func hasNonZeroMantissaDigit(text []byte) bool {
	if isHexFloatPrefix(text) {
		for _, c := range text {
			if c == 'p' || c == 'P' {
				return false
			}
			if (c >= '1' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
				return true
			}
		}
		return false
	}
	for _, c := range text {
		if c == 'e' || c == 'E' || c == 'p' || c == 'P' {
			return false
		}
		if c >= '1' && c <= '9' {
			return true
		}
	}
	return false
}

func isHexFloatPrefix(text []byte) bool {
	if len(text) > 0 && (text[0] == '+' || text[0] == '-') {
		text = text[1:]
	}
	return len(text) >= 2 && text[0] == '0' && (text[1] == 'x' || text[1] == 'X')
}

func (col *typedColumn) floatRangeError() error {
	return &columnInputError{code: "22003", msg: typedColumnLabels[col.kind] + " out of range"}
}

func float4CastRangeError(overflow bool) error {
	if overflow {
		return &columnInputError{code: "22003", msg: "value out of range: overflow"}
	}
	return &columnInputError{code: "22003", msg: "value out of range: underflow"}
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
