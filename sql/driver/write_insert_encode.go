package driver

import (
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/scanner"
	"github.com/thesyncim/vibetin/pgfts"
)

type flatScalarKind uint8

const (
	flatScalarInvalid flatScalarKind = iota
	flatScalarNull
	flatScalarBool
	flatScalarInt
	flatScalarUint
	flatScalarFloat
	flatScalarString
	flatScalarNumber
	flatScalarRaw
)

func flatIntArg(value any) (num int64, unsigned, ok bool) {
	switch v := value.(type) {
	case int:
		return int64(v), false, true
	case int8:
		return int64(v), false, true
	case int16:
		return int64(v), false, true
	case int32:
		return int64(v), false, true
	case int64:
		return v, false, true
	case uint:
		return int64(v), true, true
	case uint8:
		return int64(v), true, true
	case uint16:
		return int64(v), true, true
	case uint32:
		return int64(v), true, true
	case uint64:
		return int64(v), true, true
	}
	return 0, false, false
}

type flatScalar struct {
	raw  vibejson.RawValue
	str  string
	num  int64
	f64  float64
	kind flatScalarKind
}

func classifyFlatScalar(value any) flatScalar {
	switch v := value.(type) {
	case nil:
		return flatScalar{kind: flatScalarNull}
	case bool:
		return flatScalar{kind: flatScalarBool, num: btoi(v)}
	case *bool:
		return flatScalar{kind: flatScalarBool, num: btoi(*v)}
	case *int64:
		return flatScalar{kind: flatScalarInt, num: *v}
	case float32:
		return flatScalar{kind: flatScalarFloat, f64: float64(v)}
	case float64:
		return flatScalar{kind: flatScalarFloat, f64: v}
	case *float64:
		return flatScalar{kind: flatScalarFloat, f64: *v}
	case string:
		return flatScalar{kind: flatScalarString, str: v}
	case *string:
		return flatScalar{kind: flatScalarString, str: *v}
	case []byte:
		return flatScalar{kind: flatScalarString, str: byteview.String(v)}
	case *[]byte:
		if v == nil {
			return flatScalar{kind: flatScalarNull}
		}
		return flatScalar{kind: flatScalarString, str: byteview.String(*v)}
	case query.Number:
		return flatScalar{kind: flatScalarNumber, str: string(v)}
	case *query.Number:
		return flatScalar{kind: flatScalarNumber, str: string(*v)}
	case vibejson.RawValue:
		return flatScalar{kind: flatScalarRaw, raw: v}
	}
	if n, unsigned, ok := flatIntArg(value); ok {
		kind := flatScalarInt
		if unsigned {
			kind = flatScalarUint
		}
		return flatScalar{kind: kind, num: n}
	}
	return flatScalar{}
}

func btoi(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

// appendFlatInsertOperandDirect appends common literal and parameter operands
// directly into dst without boxing into any. Returns ok=false for unusual,
// pointer, raw, or invalid inputs so the caller falls back to
// operandValueWithValidation + appendScalarJSON with identical error priority.
func appendFlatInsertOperandDirect(dst []byte, op *sqlast.Operand, args []any, isJSON bool) ([]byte, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		if !validJSONNumber(op.Text) {
			return dst, false
		}
		return append(dst, op.Text...), true
	case sqlast.OperandString:
		if op.Text == "null" && isJSON {
			return append(dst, "null"...), true
		}
		return appendJSONString(dst, op.Text), true
	case sqlast.OperandBool:
		return appendJSONBool(dst, op.Bool), true
	case sqlast.OperandNull:
		return append(dst, "null"...), true
	case sqlast.OperandParam:
		if op.Ordinal >= len(args) {
			return dst, false
		}
		arg := args[op.Ordinal]
		switch v := arg.(type) {
		case nil:
			return append(dst, "null"...), true
		case bool:
			return appendJSONBool(dst, v), true
		case float32:
			if out, ok := vibejsonsimd.AppendFloat32(dst, v); ok {
				return out, true
			}
			return dst, false
		case float64:
			if out, ok := vibejsonsimd.AppendFloat64(dst, v); ok {
				return out, true
			}
			return dst, false
		case string:
			return appendJSONString(dst, v), true
		case []byte:
			return appendJSONString(dst, byteview.String(v)), true
		default:
			if n, unsigned, ok := flatIntArg(arg); ok {
				if unsigned {
					return strconv.AppendUint(dst, uint64(n), 10), true
				}
				return strconv.AppendInt(dst, n, 10), true
			}
			return dst, false
		}
	default:
		return dst, false
	}
}

func encodeFlatInsertDocumentWithExprsInto(
	dst []byte, ordinals []uint32, src string, insert *sqlast.InsertStmt, row *sqlast.InsertRow,
	args []any, maxDocumentBytes int, env ExprEnv, meta *tableMeta, tsvScratch *pgfts.TSVector, tsvBufPtr *[]byte,
) ([]byte, error) {
	return encodeFlatInsertDocumentWithExprsPlanInto(dst, ordinals, src, insert, row, args, maxDocumentBytes, env, meta, tsvScratch, tsvBufPtr, nil)
}

func encodeFlatInsertDocumentWithExprsPlanInto(
	dst []byte, ordinals []uint32, src string, insert *sqlast.InsertStmt, row *sqlast.InsertRow,
	args []any, maxDocumentBytes int, env ExprEnv, meta *tableMeta, tsvScratch *pgfts.TSVector, tsvBufPtr *[]byte,
	plan *insertExprPlan,
) ([]byte, error) {
	if len(insert.Columns) != len(row.Values) {
		return dst, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	nCols := len(insert.Columns)
	var exprBuf [32]flatExprCol
	exprs := exprBuf[:min(nCols, len(exprBuf))]
	if nCols > len(exprBuf) {
		exprs = make([]flatExprCol, nCols)
	}
	var localPlan insertExprPlan
	if plan == nil {
		plan = &localPlan
	}
	cols := plan.matchRowExprs(row, args, exprs)
	var evalCursor query.Cursor
	if len(cols) > 0 {
		expressions, owned, cur, err := plan.evalRow(src, row, cols, args, env)
		if err != nil {
			return dst, err
		}
		if owned {
			defer expressions.Release()
		}
		evalCursor = cur
	}
	start := len(dst)
	if dst == nil {
		dst = make([]byte, 0, nCols*24+2)
	}
	var tsvBuf []byte
	if tsvBufPtr != nil {
		tsvBuf = (*tsvBufPtr)[:0]
	}
	planCols := plan.prepare(insert, ordinals, meta)
	quotedBuf := plan.quotedBuf

	dst = append(dst, '{')
	wrote := 0
	for step := range nCols {
		pc := planCols[step]
		i := pc.idx
		if row.Values[i].Kind == sqlast.OperandDefault {
			continue
		}
		if wrote > 0 {
			dst = append(dst, ',')
		}
		wrote++
		dst = append(dst, quotedBuf[pc.quotedStart:pc.quotedEnd]...)
		ec := exprs[i]
		switch {
		case ec.idx == -2:
			if tsvScratch == nil {
				tsvScratch = new(pgfts.TSVector)
			}
			pgfts.ToTSVectorBytesInto(tsvScratch, ec.tsvCfg, byteview.Bytes(ec.text))
			tsvBuf = pgfts.FormatTSVectorAppend(tsvBuf[:0], tsvScratch)
			if tsvBufPtr != nil {
				*tsvBufPtr = tsvBuf
			}
			dst, _ = appendPlainOrEscapedJSONString(dst, tsvBuf, plainInsertText(tsvBuf))
		case ec.idx == -3:
			dst = append(dst, ec.text...)
		case ec.idx >= 0:
			cell := evalCursor.Cell(ec.idx)
			if cell.IsNull() {
				dst = append(dst, "null"...)
			} else {
				val := cell.JSON()
				if cell.Kind() == query.TypeNumber {
					if integer, ok := canonicalComputedInteger(val, maxDocumentBytes); ok {
						val = integer
					}
				}
				dst = append(dst, val...)
			}
		default:
			var ok bool
			if dst, ok = appendFlatInsertOperandDirect(dst, &row.Values[i], args, pc.isJSON); ok {
				continue
			}
			val, err := operandValueWithValidation(row.Values[i], args, false, true, meta, insert.Columns[i].Segments[0].Key)
			if err != nil {
				return dst[:start], err
			}
			dst, err = appendScalarJSON(dst, val)
			if err != nil {
				return dst[:start], err
			}
		}
	}
	dst = append(dst, '}')
	if len(dst)-start > maxDocumentBytes {
		return dst[:start], durable.ErrDocumentTooLarge
	}
	return dst, nil
}

// appendFlatValidJSONString validates UTF-8 and appends value as an HTML-safe
// quoted JSON string to dst in a single scan when value contains no special
// or non-ASCII bytes.
func appendFlatValidJSONString(dst []byte, value string) ([]byte, bool) {
	raw := byteview.Bytes(value)
	if scanner.IndexHTMLStringSpecial(raw, 0) == len(raw) {
		dst = append(dst, '"')
		dst = append(dst, value...)
		return append(dst, '"'), true
	}
	if !utf8.ValidString(value) {
		return dst, false
	}
	return vibejson.AppendStringHTML(dst, value), true
}

// encodeFlatInsertDocumentDirectInto emits canonical flat INSERT JSON directly
// into a caller-supplied warm buffer in a single pass, avoiding the capacity
// pre-pass and vibejson encoder pool. Returns ok=false (with dst restored) on
// any error or document overflow so the caller takes the full two-pass path
// with identical error reporting and priority.
func encodeFlatInsertDocumentDirectInto(
	dst []byte, ordinals []uint32, insert *sqlast.InsertStmt, row *sqlast.InsertRow,
	args []any, maxDocumentBytes int, rawValidated bool, meta *tableMeta,
) ([]byte, bool) {
	start := len(dst)
	dst = append(dst, '{')
	wrote := 0
	for _, ordinal := range ordinals {
		op := &row.Values[ordinal]
		if op.Kind == sqlast.OperandDefault {
			continue
		}
		if wrote != 0 {
			dst = append(dst, ',')
		}
		wrote++
		colKey := insert.Columns[ordinal].Segments[0].Key
		dst = appendJSONString(dst, colKey)
		dst = append(dst, ':')
		value, err := flatInsertOperand(op, args, meta, colKey)
		if err != nil {
			return dst[:start], false
		}
		s := classifyFlatScalar(value)
		switch s.kind {
		case flatScalarNull:
			dst = append(dst, "null"...)
		case flatScalarBool:
			dst = appendJSONBool(dst, s.num != 0)
		case flatScalarInt:
			dst = strconv.AppendInt(dst, s.num, 10)
		case flatScalarUint:
			dst = strconv.AppendUint(dst, uint64(s.num), 10)
		case flatScalarFloat:
			var ok bool
			if dst, ok = vibejsonsimd.AppendFloat64(dst, s.f64); !ok {
				return dst[:start], false
			}
		case flatScalarString:
			var ok bool
			if dst, ok = appendFlatValidJSONString(dst, s.str); !ok {
				return dst[:start], false
			}
		case flatScalarNumber:
			raw := byteview.Bytes(s.str)
			if !vibejson.ValidNumber(raw) {
				return dst[:start], false
			}
			dst = append(dst, raw...)
		case flatScalarRaw:
			var raw []byte
			if rawValidated {
				raw = s.raw.TrimSpace().Src
			} else {
				var ok bool
				if raw, ok = flatInsertRawValueBytes(s.raw); !ok {
					return dst[:start], false
				}
			}
			dst = append(dst, raw...)
		default:
			return dst[:start], false
		}
		if len(dst)-start > maxDocumentBytes {
			return dst[:start], false
		}
	}
	dst = append(dst, '}')
	if len(dst)-start > maxDocumentBytes {
		return dst[:start], false
	}
	return dst, true
}

func encodeFlatInsertDocumentInto(
	dst []byte, ordinals []uint32, keyJSONBytes uint64, insert *sqlast.InsertStmt, row *sqlast.InsertRow,
	args []any, maxDocumentBytes int, rawValidated bool, meta *tableMeta,
) ([]byte, error) {
	if len(ordinals) == 0 || len(insert.Columns) != len(row.Values) {
		return dst, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	if maxDocumentBytes < 0 {
		return dst, durable.ErrDocumentTooLarge
	}
	if dst != nil {
		if encoded, ok := encodeFlatInsertDocumentDirectInto(dst, ordinals, insert, row, args, maxDocumentBytes, rawValidated, meta); ok {
			return encoded, nil
		}
	}
	maxBytes := uint64(maxDocumentBytes)
	encodedBytes := uint64(2)                      // opening and closing object braces
	structuralBytes := uint64(len(insert.Columns)) // one colon per field
	if len(insert.Columns) > 1 {
		structuralBytes += uint64(len(insert.Columns) - 1) // commas
	}
	for index := range insert.Columns {
		if row.Values[index].Kind == sqlast.OperandDefault {
			continue
		}
		value, err := flatInsertOperand(&row.Values[index], args, meta, insert.Columns[index].Segments[0].Key)
		if err != nil {
			return dst, err
		}
		scalarBytes, err := flatScalarEncodedCapacityWithRaw(value, maxBytes, rawValidated)
		if err != nil {
			return dst, err
		}
		if !addFlatEncodedBytes(&encodedBytes, scalarBytes, maxBytes) {
			return dst, durable.ErrDocumentTooLarge
		}
	}
	// Inspect operands before rejecting immutable key/structure overhead so an
	// unbound or malformed scalar retains binding-error priority.
	if !addFlatEncodedBytes(&encodedBytes, keyJSONBytes, maxBytes) ||
		!addFlatEncodedBytes(&encodedBytes, structuralBytes, maxBytes) {
		return dst, durable.ErrDocumentTooLarge
	}
	document := flatInsertDocumentPool.Get()
	*document = flatInsertDocument{insert: insert, row: row, args: args, ordinals: ordinals, meta: meta}
	need := int(encodedBytes)
	if dst == nil {
		dst = make([]byte, 0, need)
	} else if cap(dst)-len(dst) < need {
		grown := make([]byte, len(dst), len(dst)+max(need, cap(dst)))
		copy(grown, dst)
		dst = grown
	}
	encoded, err := flatInsertEncoder().AppendJSON(dst, document)
	documentErr := document.err
	flatInsertDocumentPool.Put(document)
	if documentErr != nil {
		return dst, documentErr
	}
	return encoded, err
}

func flatScalarEncodedCapacityWithRaw(value any, limit uint64, rawValidated bool) (uint64, error) {
	s := classifyFlatScalar(value)
	var encoded uint64
	switch s.kind {
	case flatScalarNull:
		encoded = 4
	case flatScalarBool:
		encoded = 5 - uint64(s.num)
	case flatScalarInt:
		encoded = flatIntBytes(s.num)
	case flatScalarUint:
		encoded = flatUintBytes(uint64(s.num))
	case flatScalarFloat:
		return flatFloat64EncodedBytes(s.f64, limit)
	case flatScalarString:
		return flatJSONStringEncodedBytes(s.str, limit)
	case flatScalarNumber:
		encoded = uint64(len(s.str))
	case flatScalarRaw:
		if rawValidated {
			encoded = uint64(len(s.raw.TrimSpace().Src))
		} else if raw, ok := flatInsertRawValueBytes(s.raw); ok {
			encoded = uint64(len(raw))
		} else {
			return 0, errors.New("vibedb: raw scalar parameter must be a JSON number, object, or array")
		}
	default:
		return 0, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
	if encoded > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatFloat64EncodedBytes(value float64, limit uint64) (uint64, error) {
	var scratch [32]byte
	encoded, ok := vibejsonsimd.AppendFloat64(scratch[:0], value)
	if !ok {
		return 0, errors.New("vibedb: numeric parameters must be finite JSON numbers")
	}
	if uint64(len(encoded)) > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return uint64(len(encoded)), nil
}

func addFlatEncodedBytes(total *uint64, additional, limit uint64) bool {
	if *total > limit || additional > limit-*total {
		return false
	}
	*total += additional
	return true
}

// flatJSONStringEncodedBytes validates UTF-8 and returns the exact byte count
// emitted by TrustedAppender.String under HTML-safe JSON escaping.
func flatJSONStringEncodedBytes(value string, limit uint64) (uint64, error) {
	encoded := uint64(2)
	tooLarge := !addFlatEncodedBytes(&encoded, uint64(len(value)), limit)
	raw := byteview.Bytes(value)
	for cursor := 0; cursor < len(raw); {
		special := scanner.IndexHTMLStringSpecial(raw, cursor)
		if special == len(raw) {
			break
		}
		if raw[special] < utf8.RuneSelf {
			extra := uint64(1)
			switch raw[special] {
			case '\b', '\f', '\n', '\r', '\t', '"', '\\':
			default:
				extra = 5
			}
			if !tooLarge && !addFlatEncodedBytes(&encoded, extra, limit) {
				tooLarge = true
			}
			cursor = special + 1
			continue
		}
		r, width := utf8.DecodeRune(raw[special:])
		if r == utf8.RuneError && width == 1 {
			return 0, errors.New("vibedb: a flat INSERT string must be valid UTF-8")
		}
		if (r == '\u2028' || r == '\u2029') && !tooLarge && !addFlatEncodedBytes(&encoded, 3, limit) {
			tooLarge = true
		}
		cursor = special + width
	}
	if tooLarge {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatIntBytes(value int64) uint64 {
	if value >= 0 {
		return flatUintBytes(uint64(value))
	}
	return 1 + flatUintBytes(uint64(-(value+1))+1)
}

func flatUintBytes(value uint64) uint64 {
	encoded := uint64(1)
	for value >= 10 {
		value /= 10
		encoded++
	}
	return encoded
}

func appendFlatInsertScalar(w vibejson.TrustedAppender, value any) (vibejson.TrustedAppender, error) {
	s := classifyFlatScalar(value)
	switch s.kind {
	case flatScalarNull:
		return w.Null(), nil
	case flatScalarBool:
		return w.Bool(s.num != 0), nil
	case flatScalarInt:
		return w.Int(s.num), nil
	case flatScalarUint:
		return w.Uint(uint64(s.num)), nil
	case flatScalarFloat:
		return w.Float64(s.f64), nil
	case flatScalarString:
		return w.String(s.str), nil
	case flatScalarNumber:
		raw := byteview.Bytes(s.str)
		if !vibejson.ValidNumber(raw) {
			return w, fmt.Errorf("vibedb: invalid JSON number %q", raw)
		}
		return w.RawBytesUnchecked(raw), nil
	case flatScalarRaw:
		// Already validated in flatScalarEncodedCapacityWithRaw / runtimeValues.
		return w.RawBytesUnchecked(s.raw.TrimSpace().Src), nil
	default:
		return w, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
}
