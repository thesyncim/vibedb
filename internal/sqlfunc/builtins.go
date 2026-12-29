package sqlfunc

import (
	"bytes"
	"fmt"
	"math"

	ext "github.com/thesyncim/vibedb-ext"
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

func builtinArity(name string, got, lo, hi int) error {
	if got >= lo && got <= hi {
		return nil
	}
	if lo == hi {
		return fmt.Errorf("%w: %s expects %d argument(s)", ErrArityMismatch, name, lo)
	}
	return fmt.Errorf("%w: %s expects %d..%d arguments", ErrArityMismatch, name, lo, hi)
}

func builtinName(id builtinID) string {
	switch id {
	case builtinLower:
		return "lower"
	case builtinUpper:
		return "upper"
	case builtinTrim, builtinLTrim, builtinRTrim:
		return "trim"
	case builtinLength:
		return "length"
	case builtinOctetLength:
		return "octet_length"
	case builtinReplace:
		return "replace"
	case builtinSplitPart:
		return "split_part"
	case builtinSubstring:
		return "substring"
	case builtinLeft:
		return "left"
	case builtinRight:
		return "right"
	case builtinStrpos:
		return "strpos"
	case builtinLPad, builtinRPad:
		return "lpad/rpad"
	case builtinConcatWS:
		return "concat_ws"
	case builtinUnaccent:
		return "unaccent"
	case builtinArrayToString:
		return "array_to_string"
	case builtinArrayLength:
		return "array_length"
	case builtinCardinality:
		return "cardinality"
	case builtinArraySubscript:
		return "array subscript"
	case builtinStringToArray:
		return "string_to_array"
	case builtinNullIf:
		return "nullif"
	case builtinAbs:
		return "abs"
	case builtinRound:
		return "round"
	case builtinFloor:
		return "floor"
	case builtinCeil:
		return "ceil"
	case builtinLeast, builtinGreatest:
		return "least/greatest"
	default:
		return "builtin"
	}
}

func requireTextAt(args []Value, i int, s *EvalScratch) ([]byte, error) {
	return requireTextBytes(args[i], s)
}

func evalUnaryText(id builtinID, args []Value, s *EvalScratch, fn func([]byte, []byte) []byte) (Value, error) {
	if err := builtinArity(builtinName(id), len(args), 1, 1); err != nil {
		return NullValue(), err
	}
	if args[0].Kind == KindNull {
		return NullValue(), nil
	}
	src, err := requireTextAt(args, 0, s)
	if err != nil {
		return NullValue(), err
	}
	start := len(s.arena)
	s.arena = fn(s.arena, src)
	return TextValue(s.arena[start:]), nil
}

// evalBuiltin executes a pre-resolved scalar builtin using args (a subslice of
// scratch.stack) and appends any output bytes into scratch.arena at 0 allocs/op.
func evalBuiltin(id builtinID, args []Value, s *EvalScratch) (Value, error) {
	switch id {
	case builtinLower, builtinUpper:
		fn := appendLowerUTF8
		if id == builtinUpper {
			fn = appendUpperUTF8
		}
		return evalUnaryText(id, args, s, fn)

	case builtinTrim, builtinLTrim, builtinRTrim:
		if err := builtinArity(builtinName(id), len(args), 1, 2); err != nil {
			return NullValue(), err
		}
		if hasNullArg(args) {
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
		cut, err := requireTextBytes(args[1], s)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(trimCutsetBytes(src, cut, left, right)), nil

	case builtinLength, builtinOctetLength:
		if err := builtinArity(builtinName(id), len(args), 1, 1); err != nil {
			return NullValue(), err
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
		if err := builtinArity("replace", len(args), 3, 3); err != nil {
			return NullValue(), err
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
		if err := builtinArity("split_part", len(args), 3, 3); err != nil {
			return NullValue(), err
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
		if err := builtinArity("substring", len(args), 2, 3); err != nil {
			return NullValue(), err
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
		if err := builtinArity(builtinName(id), len(args), 2, 2); err != nil {
			return NullValue(), err
		}
		if hasNullArg(args) {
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
		if err := builtinArity("strpos", len(args), 2, 2); err != nil {
			return NullValue(), err
		}
		if hasNullArg(args) {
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
		if err := builtinArity("lpad/rpad", len(args), 2, 3); err != nil {
			return NullValue(), err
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
			if s.arena, err = appendValueAsTextBounded(s.arena, args[i], start); err != nil {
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
			if s.arena, err = appendValueAsTextBounded(s.arena, args[i], start); err != nil {
				return NullValue(), err
			}
			wrote = true
		}
		return TextValue(s.arena[start:]), nil

	case builtinUnaccent:
		if err := builtinArity("unaccent", len(args), 1, 2); err != nil {
			return NullValue(), err
		}
		if hasNullArg(args) {
			return NullValue(), nil
		}
		// 2-arg PostgreSQL form: unaccent(regdictionary, text)
		src, err := requireTextBytes(args[len(args)-1], s)
		if err != nil {
			return NullValue(), err
		}
		start := len(s.arena)
		s.arena = ext.AppendUnaccent(s.arena, src)
		return TextValue(s.arena[start:]), nil

	case builtinArrayToString:
		if err := builtinArity("array_to_string", len(args), 2, 3); err != nil {
			return NullValue(), err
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
		hasNullStr := len(args) == 3 && args[2].Kind != KindNull
		var nullStr []byte
		if hasNullStr {
			if nullStr, err = requireTextBytes(args[2], s); err != nil {
				return NullValue(), err
			}
		}
		start := len(s.arena)
		s.arena, err = appendArrayToString(s.arena, rawArr, sep, nullStr, hasNullStr)
		if err != nil {
			return NullValue(), err
		}
		return TextValue(s.arena[start:]), nil

	case builtinArrayLength, builtinCardinality, builtinArraySubscript:
		lo, hi := 2, 2
		if id == builtinCardinality {
			lo, hi = 1, 1
		}
		if err := builtinArity(builtinName(id), len(args), lo, hi); err != nil {
			return NullValue(), err
		}
		if hasNullArg(args) {
			return NullValue(), nil
		}
		rawArr, err := requireTextOrArrayBytes(args[0])
		if err != nil {
			return NullValue(), err
		}
		if id == builtinCardinality {
			n, err := countArrayElements(rawArr, false)
			if err != nil {
				return NullValue(), err
			}
			return Int64Value(n), nil
		}
		arg1, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		if id == builtinArrayLength {
			if arg1 != 1 {
				return NullValue(), nil
			}
			n, err := countArrayElements(rawArr, true)
			if err != nil || n == 0 {
				return NullValue(), err
			}
			return Int64Value(n), nil
		}
		start := len(s.arena)
		var found bool
		s.arena, found, err = appendArrayElement(s.arena, rawArr, arg1)
		if err != nil || !found {
			s.arena = s.arena[:start]
			return NullValue(), err
		}
		return TextValue(s.arena[start:]), nil

	case builtinStringToArray:
		if err := builtinArity("string_to_array", len(args), 2, 3); err != nil {
			return NullValue(), err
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
			if delim, err = requireTextBytes(args[1], s); err != nil {
				return NullValue(), err
			}
		}
		hasNullStr := len(args) == 3 && args[2].Kind != KindNull
		var nullStr []byte
		if hasNullStr {
			if nullStr, err = requireTextBytes(args[2], s); err != nil {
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
		if err := builtinArity("nullif", len(args), 2, 2); err != nil {
			return NullValue(), err
		}
		if args[0].Kind == KindNull || args[1].Kind == KindNull {
			return args[0], nil
		}
		cmp, err := compareValues(args[0], args[1])
		if err != nil || cmp == 0 {
			return NullValue(), err
		}
		return args[0], nil

	case builtinAbs:
		if err := builtinArity("abs", len(args), 1, 1); err != nil {
			return NullValue(), err
		}
		if args[0].Kind == KindNull {
			return NullValue(), nil
		}
		if args[0].Kind == KindInt64 {
			v := args[0].Int64
			if v == math.MinInt64 {
				return NullValue(), fmt.Errorf("%w: int64 overflow in abs", ErrRuntime)
			}
			if v < 0 {
				v = -v
			}
			return Int64Value(v), nil
		}
		f, err := valueAsFloat64(args[0])
		if err != nil {
			return NullValue(), err
		}
		return Float64Value(math.Abs(f)), nil

	case builtinRound:
		if err := builtinArity("round", len(args), 1, 2); err != nil {
			return NullValue(), err
		}
		if hasNullArg(args) {
			return NullValue(), nil
		}
		if len(args) == 1 && args[0].Kind == KindInt64 {
			return args[0], nil
		}
		f, err := valueAsFloat64(args[0])
		if err != nil {
			return NullValue(), err
		}
		if len(args) == 1 {
			return Float64Value(math.Round(f)), nil
		}
		digits, err := valueAsInt64(args[1])
		if err != nil {
			return NullValue(), err
		}
		scale := math.Pow(10, float64(digits))
		if digits == 0 {
			return Float64Value(math.Round(f)), nil
		}
		if math.IsInf(scale, 0) || scale == 0 {
			return Float64Value(f), nil
		}
		return Float64Value(math.Round(f*scale) / scale), nil

	case builtinFloor, builtinCeil:
		if err := builtinArity(builtinName(id), len(args), 1, 1); err != nil {
			return NullValue(), err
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
				best, have = args[i], true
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
