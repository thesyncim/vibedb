package query

import (
	"bytes"
	"fmt"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

func bytesEqualFoldASCII(b []byte, lit string) bool {
	if len(b) != len(lit) {
		return false
	}
	for i := range len(b) {
		c := b[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		l := lit[i]
		if l >= 'A' && l <= 'Z' {
			l += 'a' - 'A'
		}
		if c != l {
			return false
		}
	}
	return true
}

// parseArrayParamValues decodes a bound parameter for `col <op> ANY($1)` /
// `ALL($1)` into Go scalar values suitable for native `In` / `Cmp` lowering.
// It accepts JSON array strings/bytes (e.g. `[1,2]`, `["a","b"]`), PostgreSQL
// array text literals (e.g. `{1,2}`, `{"a,b",NULL}`), and typed Go slices.
func isStringBackedSQLType(t sqlast.SQLType) bool {
	switch t {
	case sqlast.SQLTypeText, sqlast.SQLTypeBPChar, sqlast.SQLTypeName,
		sqlast.SQLTypeTimestamp, sqlast.SQLTypeTimestampTZ, sqlast.SQLTypeDate,
		sqlast.SQLTypeTime, sqlast.SQLTypeTimeTZ, sqlast.SQLTypeInterval,
		sqlast.SQLTypeUUID, sqlast.SQLTypeBytea:
		return true
	default:
		return false
	}
}

func (c *compiler) parseArrayParamValues(arg any) (vals []any, hasNull, isNull bool, err error) {
	return c.parseArrayParamValuesForType(arg, sqlast.SQLTypeUnknown)
}

func (c *compiler) parseArrayParamValuesForType(arg any, targetType sqlast.SQLType) (vals []any, hasNull, isNull bool, err error) {
	switch v := arg.(type) {
	case nil:
		return nil, false, true, nil
	case *string:
		if v == nil {
			return nil, false, true, nil
		}
		return c.parseArrayTextValues(byteview.Bytes(*v), targetType)
	case string:
		return c.parseArrayTextValues(byteview.Bytes(v), targetType)
	case *[]byte:
		if v == nil || *v == nil {
			return nil, false, true, nil
		}
		return c.parseArrayTextValues(*v, targetType)
	case []byte:
		if v == nil {
			return nil, false, true, nil
		}
		return c.parseArrayTextValues(v, targetType)
	case vibejson.RawValue:
		return c.parseArrayTextValues(v.Src, targetType)
	case []int64:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, len(v))
		for i, x := range v {
			vals[i] = x
		}
		return vals, false, false, nil
	case []int:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, len(v))
		for i, x := range v {
			vals[i] = int64(x)
		}
		return vals, false, false, nil
	case []int32:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, len(v))
		for i, x := range v {
			vals[i] = int64(x)
		}
		return vals, false, false, nil
	case []float64:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, len(v))
		for i, x := range v {
			vals[i] = x
		}
		return vals, false, false, nil
	case []string:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, len(v))
		for i, x := range v {
			if c != nil {
				box := c.strs.one()
				*box = c.internString(x)
				vals[i] = box
			} else {
				vals[i] = x
			}
		}
		return vals, false, false, nil
	case []bool:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, len(v))
		for i, x := range v {
			vals[i] = x
		}
		return vals, false, false, nil
	case []Number:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, len(v))
		for i, x := range v {
			if c != nil {
				box := c.nums.one()
				*box = Number(c.internString(string(x)))
				vals[i] = box
			} else {
				vals[i] = x
			}
		}
		return vals, false, false, nil
	case []any:
		if v == nil {
			return nil, false, true, nil
		}
		vals = make([]any, 0, len(v))
		for _, elem := range v {
			if elem == nil {
				hasNull = true
				continue
			}
			vals = append(vals, elem)
		}
		return vals, hasNull, false, nil
	default:
		return nil, false, false, fmt.Errorf(
			"%w: ANY/ALL array parameter must be a JSON array, PostgreSQL array literal, or slice, got %T",
			ErrParameterType, arg,
		)
	}
}

func (c *compiler) parseArrayTextValues(raw []byte, targetType sqlast.SQLType) (vals []any, hasNull, isNull bool, err error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, false, false, fmt.Errorf(
			"%w: ANY/ALL array parameter is empty", ErrParameterType,
		)
	}
	if trimmed[0] == '[' {
		var entries [64]vibejson.IndexEntry
		var idx vibejson.Index
		if len(trimmed) < 1024 {
			idx, err = vibejson.BuildIndex(trimmed, entries[:])
		} else {
			idx, err = vibejson.BuildIndex(trimmed, nil)
		}
		if err != nil {
			// Fallback to dynamic index buffer if fixed scratch was too small.
			idx, err = vibejson.BuildIndex(trimmed, nil)
			if err != nil {
				return nil, false, false, fmt.Errorf(
					"%w: invalid JSON array parameter for ANY/ALL: %v", ErrParameterType, err,
				)
			}
		}
		root := idx.Root()
		if root.Kind() != document.Array {
			return nil, false, false, fmt.Errorf(
				"%w: ANY/ALL parameter must be a JSON array", ErrParameterType,
			)
		}
		it, ok := root.ArrayIter()
		if !ok {
			return nil, false, false, nil
		}
		var scratch []byte
		for {
			el, next := it.Next()
			if !next {
				break
			}
			switch el.Kind() {
			case document.Null:
				hasNull = true
			case document.Bool:
				bv, _ := el.Bool()
				vals = append(vals, bv)
			case document.String:
				var sb []byte
				if rawBytes, clean := el.StringBytes(); clean {
					sb = rawBytes
				} else {
					scratch, _ = el.AppendText(scratch[:0])
					sb = scratch
				}
				if c != nil {
					box := c.strs.one()
					*box = c.intern(sb)
					vals = append(vals, box)
				} else {
					vals = append(vals, string(sb))
				}
			case document.Number:
				numRaw := el.Raw().Bytes()
				if iv, pErr := strconv.ParseInt(byteview.String(numRaw), 10, 64); pErr == nil {
					vals = append(vals, iv)
				} else if c != nil {
					box := c.nums.one()
					*box = Number(c.intern(numRaw))
					vals = append(vals, box)
				} else {
					vals = append(vals, Number(string(numRaw)))
				}
			default:
				return nil, false, false, fmt.Errorf(
					"%w: nested containers inside ANY/ALL array parameter are not supported",
					ErrParameterType,
				)
			}
		}
		return vals, hasNull, false, nil
	}
	if trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' {
		return c.parsePGArrayLiteralValues(trimmed, targetType)
	}
	return nil, false, false, fmt.Errorf(
		"%w: ANY/ALL array parameter must start with '[' (JSON array) or '{' (PostgreSQL array)",
		ErrParameterType,
	)
}

func (c *compiler) parsePGArrayLiteralValues(literal []byte, targetType sqlast.SQLType) (vals []any, hasNull, isNull bool, err error) {
	inner := literal[1 : len(literal)-1]
	if len(bytes.TrimSpace(inner)) == 0 {
		return nil, false, false, nil
	}
	var buf []byte
	i := 0
	for i < len(inner) {
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t') {
			i++
		}
		if i >= len(inner) {
			break
		}
		if inner[i] == '"' {
			i++
			buf = buf[:0]
			closed := false
			for i < len(inner) {
				if inner[i] == '\\' && i+1 < len(inner) {
					i++
					buf = append(buf, inner[i])
					i++
					continue
				}
				if inner[i] == '"' {
					i++
					closed = true
					break
				}
				buf = append(buf, inner[i])
				i++
			}
			if !closed {
				return nil, false, false, fmt.Errorf("%w: unterminated quoted element in PostgreSQL array literal", ErrParameterType)
			}
			if c != nil {
				box := c.strs.one()
				*box = c.intern(buf)
				vals = append(vals, box)
			} else {
				vals = append(vals, string(buf))
			}
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return nil, false, false, fmt.Errorf("%w: expected ',' in PostgreSQL array literal", ErrParameterType)
				}
				i++
			}
			continue
		}
		start := i
		for i < len(inner) && inner[i] != ',' {
			i++
		}
		tok := bytes.TrimSpace(inner[start:i])
		if i < len(inner) && inner[i] == ',' {
			i++
		}
		if bytesEqualFoldASCII(tok, "NULL") {
			hasNull = true
			continue
		}
		if !isStringBackedSQLType(targetType) {
			if len(tok) == 4 && tok[0] == 't' && tok[1] == 'r' && tok[2] == 'u' && tok[3] == 'e' || len(tok) == 1 && tok[0] == 't' {
				vals = append(vals, true)
				continue
			}
			if len(tok) == 5 && tok[0] == 'f' && tok[1] == 'a' && tok[2] == 'l' && tok[3] == 's' && tok[4] == 'e' || len(tok) == 1 && tok[0] == 'f' {
				vals = append(vals, false)
				continue
			}
			if iv, pErr := strconv.ParseInt(byteview.String(tok), 10, 64); pErr == nil {
				vals = append(vals, iv)
				continue
			}
			if vibejson.ValidNumber(tok) {
				if c != nil {
					box := c.nums.one()
					*box = Number(c.intern(tok))
					vals = append(vals, box)
				} else {
					vals = append(vals, Number(string(tok)))
				}
				continue
			}
		}
		if c != nil {
			box := c.strs.one()
			*box = c.intern(tok)
			vals = append(vals, box)
		} else {
			vals = append(vals, string(tok))
		}
	}
	return vals, hasNull, false, nil
}

// parseArrayParamScalars decodes an ANY/ALL array parameter into reusable
// scalar values for warm zero-alloc per-row evaluation in statementScalar and
// join ON expressions.
func parseArrayParamScalars(
	dst []scalar,
	c *compiler,
	arg any,
) (out []scalar, hasNull, isNull bool, err error) {
	vals, hasNull, isNull, err := c.parseArrayParamValues(arg)
	if err != nil || isNull {
		return dst[:0], hasNull, isNull, err
	}
	out = dst[:0]
	for _, v := range vals {
		var lit literal
		if c != nil {
			lit, err = c.makeLiteral(v)
		} else {
			var tmp compiler
			lit, err = tmp.makeLiteral(v)
		}
		if err != nil {
			return dst[:0], false, false, err
		}
		out = append(out, classifyLiteral(lit))
	}
	return out, hasNull, false, nil
}

// evalArrayQuantTri evaluates `left <op> ANY/ALL(root)` over a JSON array node
// using exact PostgreSQL three-valued SQL logic.
func evalArrayQuantTri(root vibejson.Node, left scalar, op Op, isAll bool) tri {
	if root.Kind() != document.Array {
		return triFalse
	}
	it, ok := root.ArrayIter()
	if !ok {
		return boolTri(isAll)
	}
	var scratch []byte
	sawElem := false
	sawUnknown := false
	for {
		el, hasNext := it.Next()
		if !hasNext {
			break
		}
		sawElem = true
		if left.kind == kindNull {
			return triUnknown
		}
		right, ok := decodeArrayElemScalar(el, &scratch)
		if !ok {
			sawUnknown = true
			continue
		}
		matched := evalCmp(left, op, right)
		if isAll && !matched {
			return triFalse
		}
		if !isAll && matched {
			return triTrue
		}
	}
	if !sawElem {
		return boolTri(isAll)
	}
	if sawUnknown {
		return triUnknown
	}
	return boolTri(isAll)
}

// buildContainsArrayJSON formats `col @> ARRAY[e1, e2, ...]` (where elements may
// include '?' placeholders) into a JSON array string at bind time.
func buildContainsArrayJSON(dst []byte, s *Statement, list []sqlast.Operand, args []any) ([]byte, error) {
	dst = append(dst[:0], '[')
	for i, op := range list {
		if i > 0 {
			dst = append(dst, ',')
		}
		if s.prepareMode && op.Kind == sqlast.OperandParam {
			dst = append(dst, `""`...)
			continue
		}
		v, known, err := s.operand(op, args)
		if err != nil {
			return nil, err
		}
		if !known {
			dst = append(dst, "null"...)
			continue
		}
		dst, err = appendGoValueJSON(dst, v)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, ']')
	return dst, nil
}

func appendGoValueJSON(dst []byte, v any) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		return strconv.AppendBool(dst, x), nil
	case *bool:
		if x == nil {
			return append(dst, "null"...), nil
		}
		return strconv.AppendBool(dst, *x), nil
	case int:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int8:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int16:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int64:
		return strconv.AppendInt(dst, x, 10), nil
	case *int64:
		if x == nil {
			return append(dst, "null"...), nil
		}
		return strconv.AppendInt(dst, *x, 10), nil
	case uint:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint8:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint16:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint32:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint64:
		return strconv.AppendUint(dst, x, 10), nil
	case float32:
		return strconv.AppendFloat(dst, float64(x), 'g', -1, 32), nil
	case float64:
		return strconv.AppendFloat(dst, x, 'g', -1, 64), nil
	case *float64:
		if x == nil {
			return append(dst, "null"...), nil
		}
		return strconv.AppendFloat(dst, *x, 'g', -1, 64), nil
	case Number:
		return append(dst, string(x)...), nil
	case *Number:
		if x == nil {
			return append(dst, "null"...), nil
		}
		return append(dst, string(*x)...), nil
	case string:
		return appendJSONString(dst, x), nil
	case *string:
		if x == nil {
			return append(dst, "null"...), nil
		}
		return appendJSONString(dst, *x), nil
	case *[]byte:
		if x == nil {
			return append(dst, "null"...), nil
		}
		return appendJSONString(dst, byteview.String(*x)), nil
	case []byte:
		return appendJSONString(dst, byteview.String(x)), nil
	default:
		return nil, fmt.Errorf("%w: unsupported ARRAY[...] element type %T", ErrParameterType, v)
	}
}
