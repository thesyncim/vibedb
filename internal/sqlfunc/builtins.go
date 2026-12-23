package sqlfunc

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/ext"
)

// builtinID identifies a pre-resolved scalar builtin function dispatched by
// opCallBuiltin without runtime string hashing or map lookups.
type builtinID uint16

const (
	builtinInvalid builtinID = iota
	builtinLower
	builtinUpper
	builtinTrim
	builtinLTrim
	builtinRTrim
	builtinLength
	builtinOctetLength
	builtinReplace
	builtinSplitPart
	builtinSubstring
	builtinLeft
	builtinRight
	builtinStrpos
	builtinLPad
	builtinRPad
	builtinConcat
	builtinConcatWS
	builtinUnaccent
	builtinArrayToString
	builtinArrayLength
	builtinCardinality
	builtinStringToArray
	builtinArraySubscript
	builtinNullIf
	builtinAbs
	builtinRound
	builtinFloor
	builtinCeil
	builtinLeast
	builtinGreatest
)

// lookupBuiltin resolves built-in scalar function names at compile time.
// Schema-qualified calls in pg_catalog or public (e.g. public.unaccent)
// resolve directly to their builtin ID for zero-overhead VM dispatch.
func lookupBuiltin(schema, name string) (builtinID, bool) {
	if schema != "" && schema != "pg_catalog" && schema != "public" {
		return builtinInvalid, false
	}
	switch name {
	case "lower":
		return builtinLower, true
	case "upper":
		return builtinUpper, true
	case "trim", "btrim":
		return builtinTrim, true
	case "ltrim":
		return builtinLTrim, true
	case "rtrim":
		return builtinRTrim, true
	case "length", "char_length", "character_length":
		return builtinLength, true
	case "octet_length":
		return builtinOctetLength, true
	case "replace":
		return builtinReplace, true
	case "split_part":
		return builtinSplitPart, true
	case "substring", "substr":
		return builtinSubstring, true
	case "left":
		return builtinLeft, true
	case "right":
		return builtinRight, true
	case "strpos", "position":
		return builtinStrpos, true
	case "lpad":
		return builtinLPad, true
	case "rpad":
		return builtinRPad, true
	case "concat":
		return builtinConcat, true
	case "concat_ws":
		return builtinConcatWS, true
	case "unaccent":
		return builtinUnaccent, true
	case "array_to_string":
		return builtinArrayToString, true
	case "array_length":
		return builtinArrayLength, true
	case "cardinality":
		return builtinCardinality, true
	case "string_to_array":
		return builtinStringToArray, true
	case arraySubscriptBuiltinName:
		return builtinArraySubscript, true
	case "nullif":
		return builtinNullIf, true
	case "abs":
		return builtinAbs, true
	case "round":
		return builtinRound, true
	case "floor":
		return builtinFloor, true
	case "ceil", "ceiling":
		return builtinCeil, true
	case "least":
		return builtinLeast, true
	case "greatest":
		return builtinGreatest, true
	default:
		return builtinInvalid, false
	}
}

type castTarget uint8

const (
	castText castTarget = iota
	castInt
	castBigInt
	castFloat8
	castBool
	castBytes
	castArray
)

func parseCastTarget(typeName string) (castTarget, error) {
	// Zero-alloc fast path for common scalar types (case-insensitive ASCII).
	trimmed := strings.TrimSpace(typeName)
	switch {
	case strings.EqualFold(trimmed, "text"), strings.EqualFold(trimmed, "varchar"), strings.EqualFold(trimmed, "char"),
		strings.EqualFold(trimmed, "character"), strings.EqualFold(trimmed, "bpchar"), strings.EqualFold(trimmed, "name"),
		strings.EqualFold(trimmed, "citext"), strings.EqualFold(trimmed, "regdictionary"),
		strings.EqualFold(trimmed, "json"), strings.EqualFold(trimmed, "jsonb"):
		return castText, nil
	case strings.EqualFold(trimmed, "int"), strings.EqualFold(trimmed, "int4"), strings.EqualFold(trimmed, "integer"),
		strings.EqualFold(trimmed, "int2"), strings.EqualFold(trimmed, "smallint"):
		return castInt, nil
	case strings.EqualFold(trimmed, "bigint"), strings.EqualFold(trimmed, "int8"):
		return castBigInt, nil
	case strings.EqualFold(trimmed, "float8"), strings.EqualFold(trimmed, "float"), strings.EqualFold(trimmed, "float4"),
		strings.EqualFold(trimmed, "real"), strings.EqualFold(trimmed, "numeric"), strings.EqualFold(trimmed, "decimal"):
		return castFloat8, nil
	case strings.EqualFold(trimmed, "boolean"), strings.EqualFold(trimmed, "bool"):
		return castBool, nil
	case strings.EqualFold(trimmed, "bytea"):
		return castBytes, nil
	}
	t := strings.ToLower(trimmed)
	// Strip length/precision modifier e.g. varchar(255), numeric(10,2).
	if idx := strings.IndexByte(t, '('); idx >= 0 {
		suffix := ""
		if end := strings.LastIndexByte(t, ')'); end > idx {
			suffix = strings.TrimSpace(t[end+1:])
		}
		t = strings.TrimSpace(t[:idx]) + suffix
	}
	if strings.HasSuffix(t, "[]") {
		return castArray, nil
	}
	// Collapse internal whitespace (e.g., "double   precision").
	t = strings.Join(strings.Fields(t), " ")
	switch t {
	case "text", "varchar", "character varying", "char", "character", "bpchar", "name", "citext", "regdictionary", "json", "jsonb":
		return castText, nil
	case "int", "int4", "integer", "int2", "smallint":
		return castInt, nil
	case "bigint", "int8":
		return castBigInt, nil
	case "float8", "double precision", "float", "float4", "real", "numeric", "decimal":
		return castFloat8, nil
	case "boolean", "bool":
		return castBool, nil
	case "bytea":
		return castBytes, nil
	default:
		return castText, fmt.Errorf("%w: unsupported cast target type %q", ErrCompile, typeName)
	}
}

// evalBuiltin executes a pre-resolved scalar builtin using args (a subslice of
// scratch.stack) and appends any output bytes into scratch.arena at 0 allocs/op.
func evalBuiltin(id builtinID, args []Value, s *EvalScratch) (Value, error) {
	switch id {
	case builtinLower:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: lower expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		start := len(s.arena)
		s.arena = appendLowerUTF8(s.arena, src)
		return TextValue(s.arena[start:]), nil

	case builtinUpper:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: upper expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		start := len(s.arena)
		s.arena = appendUpperUTF8(s.arena, src)
		return TextValue(s.arena[start:]), nil

	case builtinTrim, builtinLTrim, builtinRTrim:
		if len(args) < 1 || len(args) > 2 {
			return NullValue(), fmt.Errorf("%w: trim expects 1 or 2 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		left := id == builtinTrim || id == builtinLTrim
		right := id == builtinTrim || id == builtinRTrim
		if len(args) == 1 {
			return TextValue(trimSpaceBytes(src, left, right)), nil
		}
		if args[1].Kind == KindNull {
			return NullValue(), nil
		}
		cut, err := requireTextBytes(args[1], s)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(trimCutsetBytes(src, cut, left, right)), nil

	case builtinLength:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: length expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		return Int64Value(int64(runeCountFast(src))), nil

	case builtinOctetLength:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: octet_length expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		return Int64Value(int64(len(src))), nil

	case builtinReplace:
		if len(args) != 3 {
			return NullValue(), fmt.Errorf("%w: replace expects 3 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull || args[2].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		oldB, err := requireTextBytes(args[1], s)
		if err != nil {
			return NullValue(), err
		}
		newB, err := requireTextBytes(args[2], s)
		if err != nil {
			return NullValue(), err
		}
		if len(oldB) == 0 || bytes.Index(src, oldB) < 0 {
			return TextValue(src), nil
		}
		start := len(s.arena)
		s.arena, err = appendReplaceBytes(s.arena, src, oldB, newB)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(s.arena[start:]), nil

	case builtinSplitPart:
		if len(args) != 3 {
			return NullValue(), fmt.Errorf("%w: split_part expects 3 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull || args[2].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		delim, err := requireTextBytes(args[1], s)
		if err != nil {
			return NullValue(), err
		}
		field, err := valueAsInt64(args[2])
		if err != nil {
			return NullValue(), err
		}
		part, err := evalSplitPart(src, delim, field)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(part), nil

	case builtinSubstring:
		if len(args) < 2 || len(args) > 3 {
			return NullValue(), fmt.Errorf("%w: substring expects 2 or 3 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		if len(args) == 3 && args[2].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		startPos, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		var count int64
		hasLen := len(args) == 3
		if hasLen {
			count, err = valueAsInt64(args[2])
			if err != nil {
				return NullValue(), err
			}
		}
		sub, err := evalSubstring(src, startPos, hasLen, count)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(sub), nil

	case builtinLeft:
		if len(args) != 2 {
			return NullValue(), fmt.Errorf("%w: left expects 2 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		n, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		return TextValue(evalLeft(src, n)), nil

	case builtinRight:
		if len(args) != 2 {
			return NullValue(), fmt.Errorf("%w: right expects 2 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		n, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		return TextValue(evalRight(src, n)), nil

	case builtinStrpos:
		if len(args) != 2 {
			return NullValue(), fmt.Errorf("%w: strpos expects 2 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		sub, err := requireTextBytes(args[1], s)
		if err != nil {
			return NullValue(), err
		}
		return Int64Value(evalStrpos(src, sub)), nil

	case builtinLPad, builtinRPad:
		if len(args) < 2 || len(args) > 3 {
			return NullValue(), fmt.Errorf("%w: lpad/rpad expects 2 or 3 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		if len(args) == 3 && args[2].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		targetLen, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		fill := defaultSpaceByte[:]
		if len(args) == 3 {
			fill, err = requireTextBytes(args[2], s)
			if err != nil {
				return NullValue(), err
			}
		}
		start := len(s.arena)
		s.arena, err = appendPadBytes(s.arena, src, targetLen, fill, id == builtinLPad)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(s.arena[start:]), nil

	case builtinConcat:
		start := len(s.arena)
		for i := range args {
			if args[i].Kind == KindNull {
				continue
			}
			var err error
			s.arena, err = appendValueAsTextBounded(s.arena, args[i], start)
			if err != nil {
				return NullValue(), err
			}
		}
		return TextValue(s.arena[start:]), nil

	case builtinConcatWS:
		if len(args) < 1 {
			return NullValue(), fmt.Errorf("%w: concat_ws requires at least 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		sep, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		start := len(s.arena)
		wrote := false
		for i := 1; i < len(args); i++ {
			if args[i].Kind == KindNull {
				continue
			}
			if wrote {
				if len(s.arena)-start+len(sep) > MaxOutputBytes {
					return NullValue(), ErrOutputLimit
				}
				s.arena = append(s.arena, sep...)
			}
			s.arena, err = appendValueAsTextBounded(s.arena, args[i], start)
			if err != nil {
				return NullValue(), err
			}
			wrote = true
		}
		return TextValue(s.arena[start:]), nil

	case builtinUnaccent:
		var textArg Value
		switch len(args) {
		case 1:
			if args[0].Kind == KindNull {
				return NullValue(), nil
			}
			textArg = args[0]
		case 2:
			// PostgreSQL 2-arg form: unaccent(regdictionary, text) e.g. public.unaccent('public.unaccent', input_text)
			if args[0].Kind == KindNull || args[1].Kind == KindNull {
				return NullValue(), nil
			}
			textArg = args[1]
		default:
			return NullValue(), fmt.Errorf("%w: unaccent expects 1 or 2 arguments", ErrArityMismatch)
		}
		src, err := requireTextBytes(textArg, s)
		if err != nil {
			return NullValue(), err
		}
		start := len(s.arena)
		s.arena = ext.AppendUnaccent(s.arena, src)
		return TextValue(s.arena[start:]), nil

	case builtinArrayToString:
		if len(args) < 2 || len(args) > 3 {
			return NullValue(), fmt.Errorf("%w: array_to_string expects 2 or 3 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		rawArr, err := requireTextOrArrayBytes(args[0])
		if err != nil {
			return NullValue(), err
		}
		sep, err := requireTextBytes(args[1], s)
		if err != nil {
			return NullValue(), err
		}
		hasNullStr := false
		var nullStr []byte
		if len(args) == 3 && args[2].Kind != KindNull {
			hasNullStr = true
			nullStr, err = requireTextBytes(args[2], s)
			if err != nil {
				return NullValue(), err
			}
		}
		start := len(s.arena)
		s.arena, err = appendArrayToString(s.arena, rawArr, sep, nullStr, hasNullStr)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(s.arena[start:]), nil

	case builtinArrayLength:
		if len(args) != 2 {
			return NullValue(), fmt.Errorf("%w: array_length expects 2 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		rawArr, err := requireTextOrArrayBytes(args[0])
		if err != nil {
			return NullValue(), err
		}
		dim, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		if dim != 1 {
			return NullValue(), nil
		}
		n, err := countArrayElements(rawArr, true)
		if err != nil {
			return NullValue(), err
		}
		if n == 0 {
			// PostgreSQL: array_length('{}'::text[], 1) is NULL.
			return NullValue(), nil
		}
		return Int64Value(n), nil

	case builtinCardinality:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: cardinality expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		rawArr, err := requireTextOrArrayBytes(args[0])
		if err != nil {
			return NullValue(), err
		}
		n, err := countArrayElements(rawArr, false)
		if err != nil {
			return NullValue(), err
		}
		return Int64Value(n), nil

	case builtinArraySubscript:
		if len(args) != 2 {
			return NullValue(), fmt.Errorf("%w: array subscript expects an array and one index", ErrArityMismatch)
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return NullValue(), nil
		}
		rawArr, err := requireTextOrArrayBytes(args[0])
		if err != nil {
			return NullValue(), err
		}
		index, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		start := len(s.arena)
		var found bool
		s.arena, found, err = appendArrayElement(s.arena, rawArr, index)
		if err != nil || !found {
			s.arena = s.arena[:start]
			return NullValue(), err
		}
		return TextValue(s.arena[start:]), nil

	case builtinStringToArray:
		if len(args) < 2 || len(args) > 3 {
			return NullValue(), fmt.Errorf("%w: string_to_array expects 2 or 3 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		delimNull := args[1].Kind == KindNull
		var delim []byte
		if !delimNull {
			delim, err = requireTextBytes(args[1], s)
			if err != nil {
				return NullValue(), err
			}
		}
		hasNullStr := false
		var nullStr []byte
		if len(args) == 3 && args[2].Kind != KindNull {
			hasNullStr = true
			nullStr, err = requireTextBytes(args[2], s)
			if err != nil {
				return NullValue(), err
			}
		}
		start := len(s.arena)
		s.arena, err = appendStringToArray(s.arena, src, delim, nullStr, delimNull, hasNullStr)
		if err != nil {
			return NullValue(), err
		}
		return ArrayValue(s.arena[start:]), nil

	case builtinNullIf:
		if len(args) != 2 {
			return NullValue(), fmt.Errorf("%w: nullif expects 2 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		if args[1].Kind == KindNull {
			return args[0], nil
		}
		cmp, err := compareValues(args[0], args[1])
		if err != nil {
			return NullValue(), err
		}
		if cmp == 0 {
			return NullValue(), nil
		}
		return args[0], nil

	case builtinAbs:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: abs expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		switch args[0].Kind {
		case KindInt64:
			v := args[0].Int64
			if v == math.MinInt64 {
				return NullValue(), fmt.Errorf("%w: int64 overflow in abs", ErrRuntime)
			}
			if v < 0 {
				v = -v
			}
			return Int64Value(v), nil
		case KindFloat64:
			return Float64Value(math.Abs(args[0].Float)), nil
		default:
			f, err := valueAsFloat64(args[0])
			if err != nil {
				return NullValue(), err
			}
			return Float64Value(math.Abs(f)), nil
		}

	case builtinRound:
		if len(args) < 1 || len(args) > 2 {
			return NullValue(), fmt.Errorf("%w: round expects 1 or 2 arguments", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		if len(args) == 2 && args[1].Kind == KindNull {
			return NullValue(), nil
		}
		if len(args) == 1 {
			if args[0].Kind == KindInt64 {
				return args[0], nil
			}
			f, err := valueAsFloat64(args[0])
			if err != nil {
				return NullValue(), err
			}
			return Float64Value(math.Round(f)), nil
		}
		f, err := valueAsFloat64(args[0])
		if err != nil {
			return NullValue(), err
		}
		digits, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		if digits == 0 {
			return Float64Value(math.Round(f)), nil
		}
		scale := math.Pow(10, float64(digits))
		if math.IsInf(scale, 0) || scale == 0 {
			return Float64Value(f), nil
		}
		return Float64Value(math.Round(f*scale) / scale), nil

	case builtinFloor:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: floor expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		if args[0].Kind == KindInt64 {
			return args[0], nil
		}
		f, err := valueAsFloat64(args[0])
		if err != nil {
			return NullValue(), err
		}
		return Float64Value(math.Floor(f)), nil

	case builtinCeil:
		if len(args) != 1 {
			return NullValue(), fmt.Errorf("%w: ceil expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		if args[0].Kind == KindInt64 {
			return args[0], nil
		}
		f, err := valueAsFloat64(args[0])
		if err != nil {
			return NullValue(), err
		}
		return Float64Value(math.Ceil(f)), nil

	case builtinLeast, builtinGreatest:
		if len(args) == 0 {
			return NullValue(), fmt.Errorf("%w: least/greatest requires at least 1 argument", ErrArityMismatch)
		}
		have := false
		var best Value
		wantLess := id == builtinLeast
		for i := range args {
			if args[i].Kind == KindNull {
				continue
			}
			if !have {
				best = args[i]
				have = true
				continue
			}
			cmp, err := compareValues(args[i], best)
			if err != nil {
				return NullValue(), err
			}
			if (wantLess && cmp < 0) || (!wantLess && cmp > 0) {
				best = args[i]
			}
		}
		if !have {
			return NullValue(), nil
		}
		return best, nil

	default:
		return NullValue(), fmt.Errorf("%w: unknown builtin %d", ErrRuntime, id)
	}
}

var defaultSpaceByte = [1]byte{' '}

func requireTextOrArrayBytes(v Value) ([]byte, error) {
	switch v.Kind {
	case KindText, KindArray, KindBytes:
		return v.Bytes, nil
	default:
		return nil, fmt.Errorf("%w: expected text or array, got %s", ErrTypeMismatch, v.Kind)
	}
}

func requireTextBytes(v Value, s *EvalScratch) ([]byte, error) {
	switch v.Kind {
	case KindText, KindBytes, KindArray:
		return v.Bytes, nil
	case KindInt64:
		start := len(s.arena)
		s.arena = strconv.AppendInt(s.arena, v.Int64, 10)
		return s.arena[start:], nil
	case KindFloat64:
		start := len(s.arena)
		s.arena = strconv.AppendFloat(s.arena, v.Float, 'g', -1, 64)
		return s.arena[start:], nil
	case KindBool:
		if v.Bool {
			return trueBytes, nil
		}
		return falseBytes, nil
	default:
		return nil, fmt.Errorf("%w: cannot convert %s to text", ErrTypeMismatch, v.Kind)
	}
}

var (
	trueBytes  = []byte("true")
	falseBytes = []byte("false")
)

func appendValueAsTextBounded(dst []byte, v Value, startLen int) ([]byte, error) {
	switch v.Kind {
	case KindText, KindBytes, KindArray:
		if len(dst)-startLen+len(v.Bytes) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, v.Bytes...), nil
	case KindInt64:
		dst = strconv.AppendInt(dst, v.Int64, 10)
		if len(dst)-startLen > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return dst, nil
	case KindFloat64:
		dst = strconv.AppendFloat(dst, v.Float, 'g', -1, 64)
		if len(dst)-startLen > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return dst, nil
	case KindBool:
		if v.Bool {
			dst = append(dst, "true"...)
		} else {
			dst = append(dst, "false"...)
		}
		if len(dst)-startLen > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return dst, nil
	default:
		return dst, fmt.Errorf("%w: cannot convert %s to text", ErrTypeMismatch, v.Kind)
	}
}

func evalCast(v Value, target castTarget, s *EvalScratch) (Value, error) {
	if v.Kind == KindNull {
		return NullValue(), nil
	}
	switch target {
	case castText:
		switch v.Kind {
		case KindText:
			return v, nil
		case KindBytes, KindArray:
			return TextValue(v.Bytes), nil
		default:
			start := len(s.arena)
			var err error
			s.arena, err = appendValueAsTextBounded(s.arena, v, start)
			if err != nil {
				return NullValue(), err
			}
			return TextValue(s.arena[start:]), nil
		}
	case castInt:
		n, err := valueAsInt64(v)
		if err != nil {
			return NullValue(), err
		}
		if n < math.MinInt32 || n > math.MaxInt32 {
			return NullValue(), &blockError{"22003", fmt.Errorf("%w: integer out of range: %d", ErrRuntime, n)}
		}
		return Int64Value(n), nil
	case castBigInt:
		n, err := valueAsInt64(v)
		if err != nil {
			return NullValue(), err
		}
		return Int64Value(n), nil
	case castFloat8:
		f, err := valueAsFloat64(v)
		if err != nil {
			return NullValue(), err
		}
		return Float64Value(f), nil
	case castBool:
		b, err := valueAsBool(v)
		if err != nil {
			return NullValue(), err
		}
		return BoolValue(b), nil
	case castBytes:
		switch v.Kind {
		case KindBytes, KindText, KindArray:
			return BytesValue(v.Bytes), nil
		default:
			start := len(s.arena)
			var err error
			s.arena, err = appendValueAsTextBounded(s.arena, v, start)
			if err != nil {
				return NullValue(), err
			}
			return BytesValue(s.arena[start:]), nil
		}
	case castArray:
		switch v.Kind {
		case KindArray, KindText, KindBytes:
			return ArrayValue(v.Bytes), nil
		default:
			return NullValue(), fmt.Errorf("%w: cannot cast %s to array", ErrTypeMismatch, v.Kind)
		}
	default:
		return NullValue(), fmt.Errorf("%w: unknown cast target", ErrRuntime)
	}
}

func valueAsInt64(v Value) (int64, error) {
	switch v.Kind {
	case KindInt64:
		return v.Int64, nil
	case KindFloat64:
		if math.IsNaN(v.Float) || math.IsInf(v.Float, 0) {
			return 0, fmt.Errorf("%w: cannot convert %v to int64", ErrTypeMismatch, v.Float)
		}
		r := math.Round(v.Float)
		if r < float64(math.MinInt64) || r >= float64(math.MaxInt64) {
			return 0, fmt.Errorf("%w: float out of int64 range", ErrRuntime)
		}
		return int64(r), nil
	case KindBool:
		if v.Bool {
			return 1, nil
		}
		return 0, nil
	case KindText, KindBytes:
		return parseInt64Bytes(v.Bytes)
	default:
		return 0, fmt.Errorf("%w: cannot convert %s to int64", ErrTypeMismatch, v.Kind)
	}
}

func valueAsFloat64(v Value) (float64, error) {
	switch v.Kind {
	case KindFloat64:
		return v.Float, nil
	case KindInt64:
		return float64(v.Int64), nil
	case KindText, KindBytes:
		return parseFloat64Bytes(v.Bytes)
	default:
		return 0, fmt.Errorf("%w: cannot convert %s to float64", ErrTypeMismatch, v.Kind)
	}
}

func valueAsBool(v Value) (bool, error) {
	switch v.Kind {
	case KindBool:
		return v.Bool, nil
	case KindInt64:
		return v.Int64 != 0, nil
	case KindText, KindBytes:
		s := trimASCIISpace(v.Bytes)
		switch {
		case equalASCIIFoldBytes(s, "TRUE"), equalASCIIFoldBytes(s, "T"),
			equalASCIIFoldBytes(s, "YES"), equalASCIIFoldBytes(s, "Y"),
			equalASCIIFoldBytes(s, "ON"), equalASCIIFoldBytes(s, "1"):
			return true, nil
		case equalASCIIFoldBytes(s, "FALSE"), equalASCIIFoldBytes(s, "F"),
			equalASCIIFoldBytes(s, "NO"), equalASCIIFoldBytes(s, "N"),
			equalASCIIFoldBytes(s, "OFF"), equalASCIIFoldBytes(s, "0"):
			return false, nil
		default:
			return false, fmt.Errorf("%w: invalid boolean literal %q", ErrTypeMismatch, string(v.Bytes))
		}
	default:
		return false, fmt.Errorf("%w: cannot convert %s to bool", ErrTypeMismatch, v.Kind)
	}
}

func parseInt64Bytes(raw []byte) (int64, error) {
	s := trimASCIISpace(raw)
	if len(s) == 0 {
		return 0, fmt.Errorf("%w: invalid integer syntax %q", ErrTypeMismatch, string(raw))
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, fmt.Errorf("%w: invalid integer syntax %q", ErrTypeMismatch, string(raw))
	}
	var limit uint64 = math.MaxInt64
	if neg {
		limit = math.MaxInt64 + 1
	}
	var acc uint64
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("%w: invalid integer syntax %q", ErrTypeMismatch, string(raw))
		}
		d := uint64(c - '0')
		if acc > (limit-d)/10 {
			return 0, fmt.Errorf("%w: integer out of range %q", ErrRuntime, string(raw))
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == math.MaxInt64+1 {
			return math.MinInt64, nil
		}
		return -int64(acc), nil
	}
	return int64(acc), nil
}

func parseFloat64Bytes(raw []byte) (float64, error) {
	s := trimASCIISpace(raw)
	if len(s) == 0 {
		return 0, fmt.Errorf("%w: invalid float syntax %q", ErrTypeMismatch, string(raw))
	}
	// Fast zero-alloc decimal parser for common forms like -123.456.
	if f, ok := parseSimpleDecimalFloat(s); ok {
		return f, nil
	}
	f, err := strconv.ParseFloat(string(s), 64)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid float syntax %q", ErrTypeMismatch, string(raw))
	}
	return f, nil
}

// parseSimpleDecimalFloat parses plain decimal floats (up to 15 significant
// digits, no exponent) without allocating or touching strconv.ParseFloat.
func parseSimpleDecimalFloat(s []byte) (float64, bool) {
	i := 0
	neg := false
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, false
	}
	var mant uint64
	sigDigits := 0
	seenDot := false
	seenDigit := false
	fracDigits := 0
	for ; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			if seenDot {
				return 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, false
		}
		seenDigit = true
		if mant != 0 || c != '0' {
			sigDigits++
			if sigDigits > 15 {
				return 0, false
			}
		}
		mant = mant*10 + uint64(c-'0')
		if seenDot {
			fracDigits++
			if fracDigits > 15 {
				return 0, false
			}
		}
	}
	if !seenDigit {
		return 0, false
	}
	f := float64(mant)
	if fracDigits > 0 {
		f /= pow10Table[fracDigits]
	}
	if neg {
		f = -f
	}
	return f, true
}

var pow10Table = [16]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7,
	1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
}

// compareValues compares two non-NULL Values. Returns -1, 0, or 1.
func compareValues(a, b Value) (int, error) {
	if a.Kind == b.Kind {
		switch a.Kind {
		case KindInt64:
			if a.Int64 < b.Int64 {
				return -1, nil
			}
			if a.Int64 > b.Int64 {
				return 1, nil
			}
			return 0, nil
		case KindFloat64:
			return compareFloat64(a.Float, b.Float), nil
		case KindBool:
			if a.Bool == b.Bool {
				return 0, nil
			}
			if !a.Bool {
				return -1, nil
			}
			return 1, nil
		case KindText, KindBytes, KindArray:
			return bytes.Compare(a.Bytes, b.Bytes), nil
		}
	}
	// Numeric cross-comparison.
	if (a.Kind == KindInt64 || a.Kind == KindFloat64) && (b.Kind == KindInt64 || b.Kind == KindFloat64) {
		af := a.Float
		if a.Kind == KindInt64 {
			af = float64(a.Int64)
		}
		bf := b.Float
		if b.Kind == KindInt64 {
			bf = float64(b.Int64)
		}
		return compareFloat64(af, bf), nil
	}
	// Text/Array/Bytes cross-comparison.
	if (a.Kind == KindText || a.Kind == KindArray || a.Kind == KindBytes) &&
		(b.Kind == KindText || b.Kind == KindArray || b.Kind == KindBytes) {
		return bytes.Compare(a.Bytes, b.Bytes), nil
	}
	return 0, fmt.Errorf("%w: cannot compare %s and %s", ErrTypeMismatch, a.Kind, b.Kind)
}

func compareFloat64(a, b float64) int {
	// PostgreSQL orders NaN == NaN and NaN > all finite/infinite values.
	aNaN := math.IsNaN(a)
	bNaN := math.IsNaN(b)
	if aNaN && bNaN {
		return 0
	}
	if aNaN {
		return 1
	}
	if bNaN {
		return -1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// appendLowerUTF8 appends UTF-8 lowercase of src into dst at 0 allocs/op.
func appendLowerUTF8(dst, src []byte) []byte {
	for i := 0; i < len(src); {
		b := src[i]
		if b < utf8.RuneSelf {
			if b >= 'A' && b <= 'Z' {
				dst = append(dst, b+('a'-'A'))
			} else {
				dst = append(dst, b)
			}
			i++
			continue
		}
		r, w := utf8.DecodeRune(src[i:])
		dst = utf8.AppendRune(dst, unicode.ToLower(r))
		i += w
	}
	return dst
}

// appendUpperUTF8 appends UTF-8 uppercase of src into dst at 0 allocs/op.
func appendUpperUTF8(dst, src []byte) []byte {
	for i := 0; i < len(src); {
		b := src[i]
		if b < utf8.RuneSelf {
			if b >= 'a' && b <= 'z' {
				dst = append(dst, b-('a'-'A'))
			} else {
				dst = append(dst, b)
			}
			i++
			continue
		}
		r, w := utf8.DecodeRune(src[i:])
		dst = utf8.AppendRune(dst, unicode.ToUpper(r))
		i += w
	}
	return dst
}

func trimSpaceBytes(src []byte, left, right bool) []byte {
	start := 0
	end := len(src)
	if left {
		for start < end {
			if src[start] < utf8.RuneSelf {
				if isASCIISpace(src[start]) {
					start++
					continue
				}
				break
			}
			r, w := utf8.DecodeRune(src[start:end])
			if unicode.IsSpace(r) {
				start += w
				continue
			}
			break
		}
	}
	if right {
		for end > start {
			if src[end-1] < utf8.RuneSelf {
				if isASCIISpace(src[end-1]) {
					end--
					continue
				}
				break
			}
			r, w := utf8.DecodeLastRune(src[start:end])
			if unicode.IsSpace(r) {
				end -= w
				continue
			}
			break
		}
	}
	return src[start:end]
}

func trimCutsetBytes(src, cutset []byte, left, right bool) []byte {
	if len(src) == 0 || len(cutset) == 0 {
		return src
	}
	var asciiMask [2]uint64
	hasNonASCII := false
	for i := 0; i < len(cutset); i++ {
		b := cutset[i]
		if b < utf8.RuneSelf {
			asciiMask[b>>6] |= 1 << (b & 63)
		} else {
			hasNonASCII = true
		}
	}

	start := 0
	end := len(src)
	if left {
		for start < end {
			b := src[start]
			if b < utf8.RuneSelf {
				if asciiMask[b>>6]&(1<<(b&63)) != 0 {
					start++
					continue
				}
				break
			}
			if !hasNonASCII {
				break
			}
			r, w := utf8.DecodeRune(src[start:end])
			if bytesContainsRune(cutset, r) {
				start += w
				continue
			}
			break
		}
	}
	if right {
		for end > start {
			b := src[end-1]
			if b < utf8.RuneSelf {
				if asciiMask[b>>6]&(1<<(b&63)) != 0 {
					end--
					continue
				}
				break
			}
			if !hasNonASCII {
				break
			}
			r, w := utf8.DecodeLastRune(src[start:end])
			if bytesContainsRune(cutset, r) {
				end -= w
				continue
			}
			break
		}
	}
	return src[start:end]
}

func bytesContainsRune(b []byte, target rune) bool {
	for i := 0; i < len(b); {
		r, w := utf8.DecodeRune(b[i:])
		if r == target {
			return true
		}
		i += w
	}
	return false
}

func runeCountFast(src []byte) int {
	pos := findNonASCII(src)
	if pos < 0 {
		return len(src)
	}
	return pos + utf8.RuneCount(src[pos:])
}

func isASCII(src []byte) bool {
	return findNonASCII(src) < 0
}

func appendReplaceBytes(dst, src, oldB, newB []byte) ([]byte, error) {
	startLen := len(dst)
	rest := src
	for {
		idx := bytes.Index(rest, oldB)
		if idx < 0 {
			if len(dst)-startLen+len(rest) > MaxOutputBytes {
				return dst, ErrOutputLimit
			}
			return append(dst, rest...), nil
		}
		if len(dst)-startLen+idx+len(newB) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, rest[:idx]...)
		dst = append(dst, newB...)
		rest = rest[idx+len(oldB):]
	}
}

func evalSplitPart(src, delim []byte, field int64) ([]byte, error) {
	if field == 0 {
		return nil, fmt.Errorf("%w: split_part field position must not be zero", ErrRuntime)
	}
	if len(delim) == 0 {
		if field == 1 || field == -1 {
			return src, nil
		}
		return nil, nil
	}
	if field > 0 {
		rest := src
		var cur int64 = 1
		for {
			idx := bytes.Index(rest, delim)
			if idx < 0 {
				if cur == field {
					return rest, nil
				}
				return nil, nil
			}
			if cur == field {
				return rest[:idx], nil
			}
			rest = rest[idx+len(delim):]
			cur++
		}
	}
	// Negative field: count from the end (PostgreSQL 14+ semantics).
	target := -field
	rest := src
	var cur int64 = 1
	for {
		idx := bytes.LastIndex(rest, delim)
		if idx < 0 {
			if cur == target {
				return rest, nil
			}
			return nil, nil
		}
		if cur == target {
			return rest[idx+len(delim):], nil
		}
		rest = rest[:idx]
		cur++
	}
}

func evalSubstring(src []byte, start int64, hasLen bool, count int64) ([]byte, error) {
	if hasLen && count < 0 {
		return nil, fmt.Errorf("%w: negative substring length not allowed", ErrRuntime)
	}
	if hasLen && count == 0 {
		return nil, nil
	}
	var end int64
	if hasLen {
		if start > 0 && count > math.MaxInt64-start {
			end = math.MaxInt64
		} else {
			end = start + count
		}
		if end <= 1 {
			return nil, nil
		}
	}
	if start < 1 {
		start = 1
	}

	if isASCII(src) {
		n := int64(len(src))
		if start > n {
			return nil, nil
		}
		sIdx := int(start - 1)
		if !hasLen || end > n+1 {
			return src[sIdx:], nil
		}
		eIdx := int(end - 1)
		if eIdx <= sIdx {
			return nil, nil
		}
		return src[sIdx:eIdx], nil
	}

	// UTF-8 rune walk.
	var runeIdx int64 = 1
	byteStart := -1
	byteEnd := len(src)
	for i := 0; i < len(src); {
		if runeIdx == start {
			byteStart = i
			if !hasLen {
				return src[byteStart:], nil
			}
		}
		if hasLen && runeIdx == end {
			byteEnd = i
			break
		}
		_, w := utf8.DecodeRune(src[i:])
		i += w
		runeIdx++
	}
	if byteStart < 0 {
		return nil, nil
	}
	if byteEnd <= byteStart {
		return nil, nil
	}
	return src[byteStart:byteEnd], nil
}

func evalLeft(src []byte, n int64) []byte {
	if n == 0 || len(src) == 0 {
		return nil
	}
	if isASCII(src) {
		total := int64(len(src))
		if n < 0 {
			keep := total + n
			if keep <= 0 {
				return nil
			}
			return src[:int(keep)]
		}
		if n >= total {
			return src
		}
		return src[:int(n)]
	}
	total := int64(runeCountFast(src))
	keep := n
	if n < 0 {
		keep = total + n
	}
	if keep <= 0 {
		return nil
	}
	if keep >= total {
		return src
	}
	byteEnd := 0
	for c := int64(0); c < keep && byteEnd < len(src); c++ {
		_, w := utf8.DecodeRune(src[byteEnd:])
		byteEnd += w
	}
	return src[:byteEnd]
}

func evalRight(src []byte, n int64) []byte {
	if n == 0 || len(src) == 0 {
		return nil
	}
	if isASCII(src) {
		total := int64(len(src))
		if n < 0 {
			skip := -n
			if skip >= total {
				return nil
			}
			return src[int(skip):]
		}
		if n >= total {
			return src
		}
		return src[int(total-n):]
	}
	total := int64(runeCountFast(src))
	var skip int64
	if n < 0 {
		skip = -n
	} else {
		skip = total - n
	}
	if skip <= 0 {
		return src
	}
	if skip >= total {
		return nil
	}
	byteStart := 0
	for c := int64(0); c < skip && byteStart < len(src); c++ {
		_, w := utf8.DecodeRune(src[byteStart:])
		byteStart += w
	}
	return src[byteStart:]
}

func evalStrpos(src, sub []byte) int64 {
	if len(sub) == 0 {
		return 1
	}
	idx := bytes.Index(src, sub)
	if idx < 0 {
		return 0
	}
	return int64(runeCountFast(src[:idx])) + 1
}

func appendPadBytes(dst, src []byte, targetLen int64, fill []byte, padLeft bool) ([]byte, error) {
	if targetLen <= 0 {
		return dst, nil
	}
	if targetLen > MaxOutputBytes {
		return dst, ErrOutputLimit
	}
	srcRunes := int64(runeCountFast(src))
	if srcRunes >= targetLen {
		trunc := evalLeft(src, targetLen)
		if len(trunc) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, trunc...), nil
	}
	if len(fill) == 0 {
		if len(src) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, src...), nil
	}

	need := targetLen - srcRunes
	startLen := len(dst)
	if !padLeft {
		if len(src) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src...)
	}

	// Repeat fill runes until `need` runes have been appended.
	fillPos := 0
	for added := int64(0); added < need; added++ {
		if fillPos >= len(fill) {
			fillPos = 0
		}
		var w int
		if fill[fillPos] < utf8.RuneSelf {
			w = 1
		} else {
			_, w = utf8.DecodeRune(fill[fillPos:])
		}
		if len(dst)-startLen+w > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, fill[fillPos:fillPos+w]...)
		fillPos += w
	}

	if padLeft {
		if len(dst)-startLen+len(src) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src...)
	}
	return dst, nil
}

// matchLike matches text against a PostgreSQL LIKE / ILIKE pattern using
// iterative two-pointer backtracking at 0 B/op, 0 allocs/op.
func matchLike(text, pattern []byte, escape byte, foldCase bool) bool {
	ti, pi := 0, 0
	starPI := -1
	starTI := 0

	for ti < len(text) {
		if pi < len(pattern) {
			pc := pattern[pi]
			if pc == '%' {
				// Collapse consecutive '%' wildcards.
				for pi < len(pattern) && pattern[pi] == '%' {
					pi++
				}
				starPI = pi
				starTI = ti
				continue
			}
			if pc == '_' {
				_, tw := decodeRuneFast(text[ti:])
				ti += tw
				pi++
				continue
			}
			if escape != 0 && pc == escape && pi+1 < len(pattern) {
				pi++
			}
			pr, pw := decodeRuneFast(pattern[pi:])
			tr, tw := decodeRuneFast(text[ti:])
			if runesEqual(tr, pr, foldCase) {
				ti += tw
				pi += pw
				continue
			}
		}
		if starPI >= 0 {
			_, tw := decodeRuneFast(text[starTI:])
			starTI += tw
			ti = starTI
			pi = starPI
			continue
		}
		return false
	}

	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}
	return pi == len(pattern)
}

func decodeRuneFast(b []byte) (rune, int) {
	if b[0] < utf8.RuneSelf {
		return rune(b[0]), 1
	}
	return utf8.DecodeRune(b)
}

func runesEqual(a, b rune, foldCase bool) bool {
	if a == b {
		return true
	}
	if !foldCase {
		return false
	}
	if a < utf8.RuneSelf && b < utf8.RuneSelf {
		if a >= 'A' && a <= 'Z' {
			a += 'a' - 'A'
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		return a == b
	}
	return unicode.ToLower(a) == unicode.ToLower(b)
}
