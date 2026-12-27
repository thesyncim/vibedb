package sqlfunc

import (
	"bytes"
	"fmt"
	"math"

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

// evalBuiltin executes a pre-resolved scalar builtin using args (a subslice of
// scratch.stack) and appends any output bytes into scratch.arena at 0 allocs/op.
func evalBuiltin(id builtinID, args []Value, s *EvalScratch) (Value, error) {
	switch id {
	case builtinLower, builtinUpper:
		if len(args) != 1 {
			if id == builtinUpper {
				return NullValue(), fmt.Errorf("%w: upper expects 1 argument", ErrArityMismatch)
			}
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
		if id == builtinLower {
			s.arena = appendLowerUTF8(s.arena, src)
		} else {
			s.arena = appendUpperUTF8(s.arena, src)
		}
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

	case builtinLength, builtinOctetLength:
		if len(args) != 1 {
			if id == builtinOctetLength {
				return NullValue(), fmt.Errorf("%w: octet_length expects 1 argument", ErrArityMismatch)
			}
			return NullValue(), fmt.Errorf("%w: length expects 1 argument", ErrArityMismatch)
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		src, err := requireTextBytes(args[0], s)
		if err != nil {
			return NullValue(), err
		}
		if id == builtinOctetLength {
			return Int64Value(int64(len(src))), nil
		}
		return Int64Value(int64(runeCountFast(src))), nil

	case builtinReplace:
		if len(args) != 3 {
			return NullValue(), fmt.Errorf("%w: replace expects 3 arguments", ErrArityMismatch)
		}
		if hasNullArg(args) {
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
		if len(oldB) == 0 {
			return TextValue(src), nil
		}
		first := bytes.Index(src, oldB)
		if first < 0 {
			return TextValue(src), nil
		}
		start := len(s.arena)
		s.arena, err = appendReplaceBytes(s.arena, src, oldB, newB, first)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(s.arena[start:]), nil

	case builtinSplitPart:
		if len(args) != 3 {
			return NullValue(), fmt.Errorf("%w: split_part expects 3 arguments", ErrArityMismatch)
		}
		if hasNullArg(args) {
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
		if hasNullArg(args) {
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

	case builtinLeft, builtinRight:
		if len(args) != 2 {
			if id == builtinRight {
				return NullValue(), fmt.Errorf("%w: right expects 2 arguments", ErrArityMismatch)
			}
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
		if id == builtinRight {
			return TextValue(evalRight(src, n)), nil
		}
		return TextValue(evalLeft(src, n)), nil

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
		if hasNullArg(args) {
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

	case builtinFloor, builtinCeil:
		if len(args) != 1 {
			name := "floor"
			if id == builtinCeil {
				name = "ceil"
			}
			return NullValue(), fmt.Errorf("%w: %s expects 1 argument", ErrArityMismatch, name)
		}
		if args[0].Kind == KindNull || args[0].Kind == KindInt64 {
			return args[0], nil
		}
		f, err := valueAsFloat64(args[0])
		if err != nil {
			return NullValue(), err
		}
		if id == builtinCeil {
			return Float64Value(math.Ceil(f)), nil
		}
		return Float64Value(math.Floor(f)), nil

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

func hasNullArg(args []Value) bool {
	for i := range args {
		if args[i].Kind == KindNull {
			return true
		}
	}
	return false
}
