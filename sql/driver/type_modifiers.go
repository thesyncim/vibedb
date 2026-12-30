package driver

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/settings"
)

// numericModifier packs NUMERIC(p,s) into typedColumn.dim. PostgreSQL allows a
// precision of 1 to 1000 and a scale of -1000 to 1000.
func numericModifier(precision, scale int) int { return precision<<16 | (scale + 1000) }

func (c *typedColumn) numericPrecisionScale() (precision, scale int) {
	return c.dim >> 16, c.dim&0xffff - 1000
}

// modifiedSQLType splits a stored type that can carry a length or a precision:
// VARCHAR(n), BPCHAR(n), TIME(p), TIMETZ(p), NUMERIC and NUMERIC(p,s), as the
// parser records them. The modifier of a plain NUMERIC/TIME/TIMETZ is zero.
// For TIME(p)/TIMETZ(p), dim is p+1 so zero means unconstrained.
func modifiedSQLType(sqlType string) (typedColumnKind, int) {
	if eqFoldASCII(sqlType, "NUMERIC") {
		return typedNumeric, 0
	}
	open := strings.IndexByte(sqlType, '(')
	if open < 0 || sqlType[len(sqlType)-1] != ')' {
		return typedNone, 0
	}
	args := sqlType[open+1 : len(sqlType)-1]
	switch {
	case eqFoldASCII(sqlType[:open], "TIME"), eqFoldASCII(sqlType[:open], "TIMETZ"):
		p, err := strconv.Atoi(args)
		if err != nil || p < 0 || p > 6 {
			return typedNone, 0
		}
		if open == len("TIMETZ") {
			return typedTimeTZ, p + 1
		}
		return typedTime, p + 1
	case eqFoldASCII(sqlType[:open], "VARCHAR"), eqFoldASCII(sqlType[:open], "BPCHAR"):
		n, err := strconv.Atoi(args)
		if err != nil || n <= 0 {
			return typedNone, 0
		}
		if open == len("BPCHAR") {
			return typedBPChar, n
		}
		return typedVarchar, n
	case eqFoldASCII(sqlType[:open], "NUMERIC"):
		first, second, _ := strings.Cut(args, ",")
		p, err := strconv.Atoi(first)
		if err != nil {
			return typedNone, 0
		}
		s, err := strconv.Atoi(second)
		if err != nil {
			return typedNone, 0
		}
		return typedNumeric, numericModifier(p, s)
	}
	return typedNone, 0
}

// typeModifier is the column's pg_attribute.atttypmod.
func typeModifier(sqlType string) int64 {
	kind, dim := modifiedSQLType(sqlType)
	switch kind {
	case typedVarchar, typedBPChar:
		return int64(dim) + 4
	case typedTime, typedTimeTZ:
		if dim == 0 {
			return -1
		}
		return int64(dim - 1)
	case typedNumeric:
		if dim == 0 {
			return -1
		}
		col := typedColumn{dim: dim}
		p, s := col.numericPrecisionScale()
		return int64(p<<16|s&0x7ff) + 4
	}
	return -1
}

// atttypmod is the column's pg_attribute.atttypmod.
func (c *pgCatalogColSnap) atttypmod() int64 {
	if c.typmod == 0 {
		return -1
	}
	return c.typmod
}

// decodeJSONString returns the unescaped bytes of a JSON string value, using
// textBuf as scratch when decoding is required.
func (col *typedColumn) decodeJSONString(val *vibejson.RawValue, textBuf []byte) ([]byte, error) {
	text, clean := val.StringBytes()
	if !clean {
		decoded, ok, err := val.AppendText(textBuf)
		if err != nil || !ok {
			return nil, col.syntaxError()
		}
		text = decoded
	}
	return text, nil
}

// assignText is PostgreSQL's assignment to VARCHAR(n) or CHAR(n). The common
// value has at most n bytes and is not decoded.
func (col *typedColumn) assignText(val *vibejson.RawValue, textBuf []byte) ([]byte, bool, error) {
	src := val.Src
	if len(src) != 0 && src[0] != '"' {
		text, ok := appendScalarText(textBuf, src)
		if !ok {
			return nil, false, nil // the schema check reports an array or object
		}
		if col.kind != typedText {
			var err error
			if text, err = col.cutText(text); err != nil {
				return nil, false, err
			}
		}
		return text, true, nil
	}
	if len(src)-2 <= col.dim && (col.kind == typedVarchar || len(src) == 2 || src[len(src)-2] != ' ') {
		return nil, false, nil
	}
	text, err := col.decodeJSONString(val, textBuf)
	if err != nil {
		return nil, false, err
	}
	cut, err := col.cutText(text)
	return cut, err == nil && len(cut) != len(text), err
}

// assignName is PostgreSQL's assignment to NAME (OID 19): truncates to 63
// bytes on a UTF-8 sequence boundary (NAMEDATALEN - 1).
func (col *typedColumn) assignName(val *vibejson.RawValue, textBuf []byte) ([]byte, bool, error) {
	src := val.Src
	if len(src) != 0 && src[0] != '"' {
		text, ok := appendScalarText(textBuf, src)
		if !ok {
			return nil, false, nil
		}
		return sqlast.TruncatePGNameBytes(text), true, nil
	}
	if len(src)-2 <= sqlast.PGNameMaxBytes {
		return nil, false, nil
	}
	text, err := col.decodeJSONString(val, textBuf)
	if err != nil {
		return nil, false, err
	}
	cut := sqlast.TruncatePGNameBytes(text)
	return cut, len(cut) != len(text), nil
}

// appendScalarText appends the text PostgreSQL casts a number or a boolean to.
// A number with an exponent is written out, as numeric is, unless it is the
// spelling a float8 column stores, which is float8's text already.
func appendScalarText(dst, src []byte) ([]byte, bool) {
	switch src[0] {
	case 't', 'f':
		return append(dst, src...), true
	case '[', '{':
		return dst, false
	}
	if bytes.IndexAny(src, "eE") >= 0 {
		var spelled [32]byte
		if v, err := strconv.ParseFloat(byteview.String(src), 64); err != nil || !bytes.Equal(pginput.AppendFloat8(spelled[:0], v), src) {
			scale := int(pginput.NumericScale(src))
			if out, _, ok := appendRoundedDecimal(dst, src, scale, maxNumericWeight+scale); ok {
				return out, true
			}
		}
	}
	return append(dst, src...), true
}

// assignBool is PostgreSQL's assignment of text to a BOOLEAN column. A number
// has no assignment cast to boolean.
func (col *typedColumn) assignBool(val *vibejson.RawValue, textBuf []byte) ([]byte, bool, error) {
	if len(val.Src) == 0 || val.Src[0] != '"' {
		return nil, false, col.assignmentMismatch(val.Src)
	}
	text, err := col.decodeJSONString(val, textBuf)
	if err != nil {
		return nil, false, err
	}
	v, ok := settings.ParseBool(byteview.String(text))
	if !ok {
		return nil, false, col.syntaxError()
	}
	return strconv.AppendBool(textBuf[:0], v), true, nil
}

// assignmentMismatch reports a number or a boolean that PostgreSQL has no
// assignment cast for. An array or object is left to the schema check.
func (col *typedColumn) assignmentMismatch(src []byte) error {
	if len(src) == 0 {
		return nil
	}
	var from string
	switch c := src[0]; {
	case c == 't' || c == 'f':
		from = "boolean"
	case c == '-' || c >= '0' && c <= '9':
		from = "numeric"
		if v, exact := parsePlainJSONInt(src); exact && v == int64(int32(v)) {
			from = "integer"
		} else if exact {
			from = "bigint"
		}
	default:
		return nil
	}
	to := typedColumnLabels[col.kind]
	switch col.kind {
	case typedTimestamp:
		to = "timestamp without time zone"
	case typedTimestampTZ:
		to = "timestamp with time zone"
	case typedTime:
		to = "time without time zone"
	}
	return &columnInputError{code: "42804", msg: fmt.Sprintf(
		"column %q is of type %s but expression is of type %s", col.key, to, from)}
}

// cutText returns the part of text that a VARCHAR(n) or CHAR(n) column stores.
// Characters past n are an error unless all of them are spaces, which are cut.
// CHAR(n) stores no trailing spaces at all: PostgreSQL ignores them in
// comparisons, in length() and in casts to text.
func (col *typedColumn) cutText(text []byte) ([]byte, error) {
	if len(text) > col.dim {
		end := 0
		for n := 0; n < col.dim && end < len(text); n++ {
			if text[end] < utf8.RuneSelf {
				end++
				continue
			}
			_, size := utf8.DecodeRune(text[end:])
			end += size
		}
		for _, b := range text[end:] {
			if b != ' ' {
				return nil, &columnInputError{code: "22001", msg: fmt.Sprintf(
					"value too long for type %s(%d)", typedColumnLabels[col.kind], col.dim)}
			}
		}
		text = text[:end]
	}
	if col.kind == typedBPChar {
		text = bytes.TrimRight(text, " ")
	}
	return text, nil
}

// assignNumeric is PostgreSQL's assignment to NUMERIC or NUMERIC(p,s). Text is
// read by the numeric input function. NUMERIC(p,s) rounds to s decimals, ties
// away from zero, and prints all s of them; a number already written that way
// is left as it is.
func (col *typedColumn) assignNumeric(val *vibejson.RawValue, textBuf, dst []byte) ([]byte, bool, error) {
	src, isText := val.Src, false
	if len(src) != 0 && src[0] == '"' {
		text, err := col.decodeJSONString(val, textBuf)
		if err != nil {
			return nil, false, err
		}
		if ok, err := pginput.Numeric(byteview.String(text), 0, 0, nil); err != nil || !ok {
			return nil, false, col.syntaxError()
		}
		src, isText = bytes.TrimPrefix(bytes.TrimSpace(text), []byte("+")), true
		for _, c := range src {
			if (c < '0' || c > '9') && c != '-' && c != '+' && c != '.' && c != 'e' && c != 'E' {
				// NaN, infinity, hexadecimal and digit groups have no JSON
				// spelling here. The schema check refuses the string.
				return nil, false, nil
			}
		}
	}
	if len(src) == 0 || src[0] != '-' && src[0] != '.' && (src[0] < '0' || src[0] > '9') {
		return nil, false, col.assignmentMismatch(src)
	}
	precision, scale := col.numericPrecisionScale()
	if col.dim == 0 {
		if !isText {
			return nil, false, nil
		}
		// Unconstrained: as many decimals as the text has.
		precision, scale = maxNumericWeight, int(pginput.NumericScale(src))
		precision += scale
	}
	out, digits, ok := appendRoundedDecimal(dst, src, scale, precision)
	if !ok || digits > precision-scale {
		return nil, false, &columnInputError{code: "22003", msg: "numeric field overflow"}
	}
	return out, isText || !bytes.Equal(out, src), nil
}

// maxNumericWeight is how many digits a numeric may have before the point.
const maxNumericWeight = 131072

// appendRoundedDecimal appends the JSON number src rounded to scale decimals.
// digits is how many digits the result has before the decimal point, negative
// when zeros follow the point. ok is false when digits is certain to be more
// than precision-scale.
func appendRoundedDecimal(dst, src []byte, scale, precision int) (out []byte, digits int, ok bool) {
	// sig holds the significant digits, and the decimal point stands before
	// sig[point].
	var small [64]byte
	sig, point := small[:0], 0
	i, negative, fraction := 0, src[0] == '-', false
	if negative {
		i = 1
	}
scan:
	for ; i < len(src); i++ {
		switch c := src[i]; {
		case c == '.':
			fraction = true
		case c >= '0' && c <= '9':
			switch {
			case c != '0' || len(sig) != 0:
				sig = append(sig, c)
				if !fraction {
					point++
				}
			case fraction:
				point--
			}
		default: // e or E
			exp, err := strconv.Atoi(string(src[i+1:]))
			switch {
			case err == nil:
				point += exp
			case src[i+1] == '-':
				sig = sig[:0]
			default:
				point = math.MaxInt
			}
			break scan
		}
	}
	if len(sig) != 0 && point > precision-scale {
		return dst, 0, false
	}
	// Keep the digits up to scale decimals and round on the next one.
	keep := max(point+scale, 0)
	if keep < len(sig) {
		up := point+scale >= 0 && sig[keep] >= '5'
		sig = sig[:keep]
		if up {
			for keep > 0 && sig[keep-1] == '9' {
				keep--
				sig[keep] = '0'
			}
			if keep > 0 {
				sig[keep-1]++
			} else {
				sig = append(sig, '0')
				sig[0] = '1'
				point++
			}
		}
	}
	if len(sig) == 0 {
		point, negative = 0, false // zero fits any precision
		digits = precision - scale
	} else {
		digits = point
	}
	if negative {
		dst = append(dst, '-')
	}
	if point <= 0 {
		dst = append(dst, '0')
	}
	digit := func(p int) byte {
		if p < 0 || p >= len(sig) {
			return '0'
		}
		return sig[p]
	}
	for p := 0; p < point; p++ {
		dst = append(dst, digit(p))
	}
	if scale > 0 {
		dst = append(dst, '.')
		for p := point; p < point+scale; p++ {
			dst = append(dst, digit(p))
		}
	}
	return dst, digits, true
}
