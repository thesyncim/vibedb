package query

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/nodemem"
)

func builtinScalarFuncValueType(name string) ValueType {
	switch name {
	case "length", "char_length", "character_length", "octet_length", "strpos", "ascii",
		"abs", "ceil", "ceiling", "floor", "round", "trunc", "power", "pow", "sqrt",
		"mod", "gcd", "lcm", "sign", "ln", "log", "log10", "exp", "pi", "random",
		"sinh", "cosh", "tanh", "asinh", "acosh", "atanh",
		"sind", "cosd", "tand", "asind", "acosd", "atand", "atan2d",
		"gamma", "lgamma", "erf", "erfc",
		"extract", "json_array_length", "jsonb_array_length",
		"array_length", "array_lower", "array_ndims", "array_upper", "cardinality", "regexp_count",
		"graph_cost", "graph_distance", "graph_node_count", "nextval", "currval", "setval", "lastval":
		return TypeNumber
	case "graph_reachable", "starts_with", "regexp_like", "pg_table_is_visible", "pg_input_is_valid":
		return TypeBool
	case "graph_edges", "graph_path", "json_build_object", "jsonb_build_object", "json_build_array", "jsonb_build_array",
		"to_json", "to_jsonb", "json_extract_path", "jsonb_extract_path",
		"json_strip_nulls", "jsonb_strip_nulls", "jsonb_set", "json_set", "string_to_array",
		"current_schemas", "parse_ident":
		return TypeAny
	default:
		if vt, ok := extScalarFuncValueType(name); ok {
			return vt
		}
		if isBuiltinSQLStringFunc(name) {
			return TypeString
		}
		return TypeAny
	}
}

func builtinScalarFuncRepresentation(name string) OutputRepresentation {
	switch builtinScalarFuncValueType(name) {
	case TypeNumber:
		return OutputSQLNumber
	case TypeBool:
		return OutputSQLBool
	case TypeString:
		return OutputSQLText
	default:
		return OutputJSON
	}
}

func (r *statementScalar) evalFunc(
	node *statementScalarNode,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) (statementScalarValue, error) {
	argIdx := node.funcArgs
	argc := len(argIdx)
	name := node.funcName
	if r.replay {
		if err := r.replayError(name); err != nil {
			return statementScalarValue{}, err
		}
	}

	// Non-strict functions (handle NULLs themselves).
	switch name {
	case "concat":
		var need int64
		for _, idx := range argIdx {
			a := r.values[idx]
			if a.isNull() {
				continue
			}
			need = saturatedBytes(need, scalarDisplayLen(a))
		}
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar concat workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		for _, idx := range argIdx {
			a := r.values[idx]
			if a.isNull() {
				continue
			}
			*arena = appendScalarDisplay(*arena, a)
		}
		return arenaStringValue(arena, start), nil
	case "concat_ws":
		return r.evalStringNonStrictFunc(name, argIdx, argc, arena, intermediate, intermediateCharge)
	case "now", "transaction_timestamp", "statement_timestamp", "clock_timestamp",
		"current_timestamp", "localtimestamp", "current_time", "localtime",
		"current_date":
		return r.evalDateTimeNonStrictFunc(name, argIdx, argc, arena)
	case "pi":
		return statementScalarValue{value: arenaFloatScalar(arena, math.Pi)}, nil
	case "json_build_array", "jsonb_build_array",
		"json_build_object", "jsonb_build_object",
		"to_json", "to_jsonb",
		"json_typeof", "jsonb_typeof":
		return r.evalJSONNonStrictFunc(name, argIdx, argc, arena, intermediate, intermediateCharge)
	case "gen_random_uuid",
		"graph_cost", "graph_edges", "graph_path", "graph_distance", "graph_node_count", "graph_reachable",
		"nextval", "currval", "lastval", "setval", "set_config", "current_setting",
		"current_schema", "current_database", "current_catalog",
		"current_user", "session_user", "current_role",
		"version", "format_type", "obj_description", "col_description":
		return r.evalMiscNonStrictFunc(name, argIdx, argc, arena, intermediate, intermediateCharge)
	}

	// Built-in ext/ extension functions and runtime WASM UDFs manage their own
	// enablement checks and strict/non-strict NULL semantics.
	if r.isExtOrCustomFunc(name) {
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}

	// Array conversions accept a NULL marker, and a NULL split delimiter
	// selects character splitting. Other arguments are strict.
	for i, idx := range argIdx {
		if r.values[idx].isNull() {
			if (name == "string_to_array" && i > 0) || (name == "array_to_string" && i == 2) {
				continue
			}
			return nullScalarValue(), nil
		}
	}

	switch name {
	case "lower":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if v, ok := evalDateRangeBoundIfRange(s, false, arena); ok {
			return v, nil
		}
		out, err := appendLower(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "upper":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if v, ok := evalDateRangeBoundIfRange(s, true, arena); ok {
			return v, nil
		}
		out, err := appendUpper(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "length", "char_length", "character_length":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaIntScalar(arena, int64(runeCountFast(s)))}, nil
	case "octet_length":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		byteLen := len(s)
		if n := int(r.nodes[argIdx[0]].typeMod); n > 0 {
			if rc := runeCountFast(s); rc < n {
				byteLen += n - rc
			}
		}
		return statementScalarValue{value: arenaIntScalar(arena, int64(byteLen))}, nil
	case "trim", "btrim":
		if argc == 1 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: trimRightSpaceFast(trimLeftSpaceFast(s))}}, nil
		}
		return r.evalStringFunc(node, name, argIdx, argc, arena, intermediate, intermediateCharge, cancel)
	case "ltrim", "rtrim", "replace", "substring", "substr", "left", "right",
		"split_part", "strpos", "reverse", "repeat", "lpad", "rpad",
		"initcap", "md5", "ascii", "chr", "starts_with", "translate",
		"regexp_like", "regexp_count", "regexp_substr", "similar_to_escape", "regexp_replace":
		return r.evalStringFunc(node, name, argIdx, argc, arena, intermediate, intermediateCharge, cancel)
	case "abs":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		arg0 := r.values[argIdx[0]]
		if node.sqlType.IsInteger() {
			// int2abs/int4abs/int8abs: |minimum| does not fit the type.
			v, ok := scalarInt64(arg0.value)
			if !ok || v == math.MinInt64 {
				return statementScalarValue{}, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
			}
			if v < 0 {
				v = -v
			}
			v, err := node.checkIntegerRange(v)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
		}
		if node.sqlType.IsFloat() || isNonFiniteFloat(arg0.value) {
			f, ok := scalarFloat64(arg0.value)
			if !ok {
				return statementScalarValue{}, &ScalarTypeError{Pos: node.pos, Operation: name, Left: valueTypeOfScalar(arg0.value), Right: TypeAny}
			}
			return pgFloatTypedResult(arena, math.Abs(f), node.sqlType == sqlast.SQLTypeFloat4), nil
		}
		if node.sqlType == sqlast.SQLTypeNumeric && arg0.value.kind == kindNumber && !arg0.value.isInt {
			// numeric_abs is exact and keeps the scale: abs(-1.50) is 1.50.
			num := arg0.value.num
			if len(num) > 0 && num[0] == '-' {
				num = num[1:]
			}
			return statementScalarValue{value: scalar{kind: kindNumber, num: num}}, nil
		}
		if arg0.value.kind == kindNumber && arg0.value.isInt {
			if arg0.value.ival == math.MinInt64 {
				start := len(*arena)
				*arena = append(*arena, "9223372036854775808"...)
				return statementScalarValue{value: scalar{kind: kindNumber, num: (*arena)[start:len(*arena):len(*arena)]}}, nil
			}
			v := arg0.value.ival
			if v < 0 {
				v = -v
			}
			return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
		}
		n, err := requireNumberArg(name, arg0)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Abs(n))}, nil
	case "ceil", "ceiling", "floor", "round", "trunc",
		"power", "pow", "sqrt", "mod", "gcd", "lcm", "sign", "ln", "log", "log10", "exp",
		"sinh", "cosh", "tanh", "asinh", "acosh", "atanh",
		"sind", "cosd", "tand", "asind", "acosd", "atand", "atan2d",
		"gamma", "lgamma", "erf", "erfc":
		return r.evalMathFunc(name, argIdx, argc, arena)
	case "to_timestamp", "date_trunc", "extract":
		return r.evalDateTimeFunc(name, argIdx, argc, arena)
	case "json_array_length", "jsonb_array_length",
		"json_extract_path", "jsonb_extract_path", "json_extract_path_text", "jsonb_extract_path_text",
		"json_strip_nulls", "jsonb_strip_nulls", "jsonb_pretty", "jsonb_set", "json_set":
		return r.evalJSONFunc(name, argIdx, argc, arena, intermediate, intermediateCharge, cancel)
	case "current_schemas", "pg_get_expr", "pg_table_is_visible",
		"pg_get_serial_sequence", "pg_get_indexdef", "pg_get_constraintdef",
		"pg_input_is_valid",
		"array_dims", "array_length", "array_lower", "array_ndims", "array_upper", "cardinality",
		"array_to_string", "string_to_array":
		return r.evalMiscFunc(name, argIdx, argc, arena, intermediate, intermediateCharge, cancel)
	case "parse_ident":
		return r.evalParseIdent(argIdx, arena)
	case "random":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: function random expects 0 arguments, got %d", ErrScalarType, argc)
		}
		return statementScalarValue{value: arenaFloatScalar(arena, rand.Float64())}, nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func nullScalarValue() statementScalarValue {
	return statementScalarValue{value: scalar{kind: kindNull}}
}

func arenaStringValue(arena *[]byte, start int) statementScalarValue {
	return statementScalarValue{
		value: scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])},
	}
}

func arenaJSONValue(arena *[]byte, start int) statementScalarValue {
	end := len(*arena)
	raw := (*arena)[start:end:end]
	val := classifyRawInto(vibejson.RawValue{Src: raw}, arena)
	return statementScalarValue{value: val, cell: cellFromScalar(val), exact: true}
}

func arenaJSONValueBounded(
	arena *[]byte,
	start int,
	intermediate *intermediateBudget,
	charge *int64,
	resource string,
) (statementScalarValue, error) {
	end := len(*arena)
	if end > start && (*arena)[start] == '"' {
		// Escaped JSON strings append decoded text into *arena during classifyRawInto.
		rawLen := int64(end - start)
		if err := intermediate.reserveScalarArena(charge, arena, rawLen, resource); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(rawLen))
	}
	raw := (*arena)[start:end:end]
	val := classifyRawInto(vibejson.RawValue{Src: raw}, arena)
	return statementScalarValue{value: val, cell: cellFromScalar(val), exact: true}, nil
}

const maxUnboundedScalarEvalArenaBytes int64 = 256 << 20

var (
	emptyByteBacking [1]byte
	emptyNonNilBytes = emptyByteBacking[:0:0]
)

func isScalarControlErr(err error) bool {
	return errors.Is(err, ErrIntermediateBudget) ||
		errors.Is(err, nodemem.ErrQueryMemory) ||
		errors.Is(err, nodemem.ErrQueryShed) ||
		errors.Is(err, ErrCanceled)
}

func (intermediate *intermediateBudget) reserveScalarArena(
	charge *int64,
	arena *[]byte,
	additional int64,
	resource string,
) error {
	if additional <= 0 {
		return nil
	}
	curLen := int64(0)
	if arena != nil {
		curLen = int64(len(*arena))
	}
	total := saturatedBytes(curLen, additional)
	if additional > int64(math.MaxInt) || total > int64(math.MaxInt) {
		limit := int64(-1)
		if intermediate != nil {
			limit = intermediate.limit
		}
		return &IntermediateBudgetError{
			Resource: resource,
			Bytes:    math.MaxInt64,
			Limit:    limit,
		}
	}
	if intermediate == nil {
		if total > maxUnboundedScalarEvalArenaBytes {
			return &IntermediateBudgetError{
				Resource: resource,
				Bytes:    total,
				Limit:    maxUnboundedScalarEvalArenaBytes,
			}
		}
		return nil
	}
	if (intermediate.limit < 0 || intermediate.limit >= NoByteLimit) && intermediate.node.res == nil && total > maxUnboundedScalarEvalArenaBytes {
		return &IntermediateBudgetError{
			Resource: resource,
			Bytes:    total,
			Limit:    maxUnboundedScalarEvalArenaBytes,
		}
	}
	if err := intermediate.reserve(resource, additional); err != nil {
		return err
	}
	if charge != nil {
		*charge = saturatedBytes(*charge, additional)
	}
	return nil
}

func growScalarArena(arena *[]byte, additional int) {
	if additional <= 0 || cap(*arena)-len(*arena) >= additional {
		return
	}
	need := len(*arena) + additional
	newCap := need
	if need <= maxRetainedScalarEvalArenaBytes {
		if doubled := cap(*arena) * 2; doubled > newCap {
			newCap = min(doubled, maxRetainedScalarEvalArenaBytes)
		}
	}
	buf := make([]byte, len(*arena), newCap)
	copy(buf, *arena)
	*arena = buf
}

func cellJSONLen(cell Cell) int64 {
	if len(cell.raw) != 0 {
		return int64(len(cell.raw))
	}
	switch cell.kind {
	case TypeNull:
		return 4
	case TypeBool:
		if cell.flag&cellTrue != 0 {
			return 4
		}
		return 5
	case TypeString:
		return jsonStringEncodedLen(cell.text)
	case TypeNumber:
		var scratch [32]byte
		return int64(len(cell.AppendJSON(scratch[:0])))
	default:
		return 0
	}
}

func scalarDisplayLen(v statementScalarValue) int64 {
	switch v.value.kind {
	case kindString:
		return int64(len(v.value.sval))
	case kindBool:
		if v.value.bval {
			return 4
		}
		return 5
	case kindNumber:
		if len(v.value.num) == 0 && v.value.isInt {
			return intDisplayLen(v.value.ival)
		}
		return int64(len(v.value.num))
	default:
		if v.direct || v.exact {
			return cellJSONLen(v.cell)
		}
		return 0
	}
}

func scalarJSONEncodedLen(v statementScalarValue) int64 {
	if v.isNull() {
		return 4
	}
	if v.direct || v.exact {
		return cellJSONLen(v.cell)
	}
	switch v.value.kind {
	case kindString:
		return jsonStringEncodedLen(v.value.sval)
	case kindBool:
		if v.value.bval {
			return 4
		}
		return 5
	case kindNumber:
		if len(v.value.num) == 0 && v.value.isInt {
			return intDisplayLen(v.value.ival)
		}
		return int64(len(v.value.num))
	default:
		return 4
	}
}

func scalarJSONBytesBounded(
	v statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
	resource string,
) ([]byte, error) {
	if v.isNull() {
		return nullBytes, nil
	}
	if (v.direct || v.exact) && v.cell.raw != nil {
		return v.cell.raw, nil
	}
	if v.value.kind == kindNumber && len(v.value.num) != 0 {
		return v.value.num, nil
	}
	if v.value.kind == kindBool {
		if v.value.bval {
			return trueBytes, nil
		}
		return falseBytes, nil
	}
	need := scalarJSONEncodedLen(v)
	if err := intermediate.reserveScalarArena(charge, arena, need, resource); err != nil {
		return nil, err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	*arena = appendScalarJSON(*arena, v)
	return (*arena)[start:len(*arena):len(*arena)], nil
}

func (v statementScalarValue) isNull() bool {
	if v.direct {
		return v.cell.IsNull() && !v.exact
	}
	return v.value.kind == kindNull && !v.exact
}

func intDisplayLen(v int64) int64 {
	n := int64(intDigits64(v))
	if v < 0 {
		n++
	}
	return n
}

func arenaIntScalar(_ *[]byte, n int64) scalar {
	return scalar{kind: kindNumber, isInt: true, ival: n}
}

func arenaFloatScalar(arena *[]byte, f float64) scalar {
	if f == 0 {
		f = 0 // normalize -0 to +0
	}
	if math.Trunc(f) == f && f >= math.MinInt64 && f <= 9223372036854774784 {
		return scalar{kind: kindNumber, isInt: true, ival: int64(f)}
	}
	start := len(*arena)
	*arena = strconv.AppendFloat(*arena, f, 'f', -1, 64)
	return scalar{kind: kindNumber, num: (*arena)[start:len(*arena):len(*arena)]}
}

func (r *statementScalar) requireOneString(name string, argIdx []int32) (string, error) {
	if len(argIdx) != 1 {
		return "", fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
	}
	return requireStringArg(name, r.values[argIdx[0]])
}

func requireStringArg(name string, v statementScalarValue) (string, error) {
	if v.value.kind == kindString {
		return v.value.sval, nil
	}
	return "", fmt.Errorf("%w: %s requires a string argument", ErrScalarType, name)
}

func (r *statementScalar) requireOneNumber(name string, argIdx []int32) (float64, error) {
	if len(argIdx) != 1 {
		return 0, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
	}
	return requireNumberArg(name, r.values[argIdx[0]])
}

func requireInt64Arg(name string, v statementScalarValue) (int64, error) {
	if v.value.kind == kindNumber {
		if v.value.isInt {
			return v.value.ival, nil
		}
		if n, ok := parseASCIIInt64(v.value.num); ok {
			return n, nil
		}
		return 0, fmt.Errorf("%w: %s requires an integer argument", ErrScalarNumericRange, name)
	}
	if v.exact && v.cell.kind == TypeNumber {
		if v.cell.flag&cellInteger != 0 {
			return int64(v.cell.word), nil
		}
		var buf [64]byte
		raw := v.cell.AppendJSON(buf[:0])
		if n, ok := parseASCIIInt64(raw); ok {
			return n, nil
		}
		return 0, fmt.Errorf("%w: %s requires an integer argument", ErrScalarNumericRange, name)
	}
	return 0, fmt.Errorf("%w: %s requires an integer argument", ErrScalarType, name)
}

func requireBoolArg(name string, v statementScalarValue) (bool, error) {
	if v.value.kind == kindBool {
		return v.value.bval, nil
	}
	if v.exact && v.cell.kind == TypeBool {
		b, ok := v.cell.Bool()
		if ok {
			return b, nil
		}
	}
	return false, fmt.Errorf("%w: %s requires a boolean argument", ErrScalarType, name)
}

func requireNumberArg(name string, v statementScalarValue) (float64, error) {
	if v.value.kind == kindNumber {
		if v.value.isInt {
			return float64(v.value.ival), nil
		}
		f, ok := parseScalarFloat64(v.value.num)
		if !ok {
			return 0, ErrScalarNumericRange
		}
		return f, nil
	}
	if v.exact && v.cell.kind == TypeNumber {
		if v.cell.flag&cellInteger != 0 {
			return float64(int64(v.cell.word)), nil
		}
		var buf [64]byte
		raw := v.cell.AppendJSON(buf[:0])
		f, ok := parseScalarFloat64(raw)
		if !ok {
			return 0, ErrScalarNumericRange
		}
		return f, nil
	}
	return 0, fmt.Errorf("%w: %s requires a numeric argument", ErrScalarType, name)
}

func appendScalarDisplay(dst []byte, v statementScalarValue) []byte {
	switch v.value.kind {
	case kindString:
		return append(dst, v.value.sval...)
	case kindBool:
		if v.value.bval {
			return append(dst, trueBytes...)
		}
		return append(dst, falseBytes...)
	case kindNumber:
		if len(v.value.num) == 0 && v.value.isInt {
			return strconv.AppendInt(dst, v.value.ival, 10)
		}
		return append(dst, v.value.num...)
	default:
		if v.direct || v.exact {
			return v.cell.AppendJSON(dst)
		}
		return dst
	}
}

func appendScalarJSON(dst []byte, v statementScalarValue) []byte {
	if v.isNull() {
		return append(dst, nullBytes...)
	}
	if v.direct || v.exact {
		return v.cell.AppendJSON(dst)
	}
	switch v.value.kind {
	case kindString:
		return appendJSONString(dst, v.value.sval)
	case kindBool:
		if v.value.bval {
			return append(dst, trueBytes...)
		}
		return append(dst, falseBytes...)
	case kindNumber:
		if len(v.value.num) == 0 && v.value.isInt {
			return strconv.AppendInt(dst, v.value.ival, 10)
		}
		return append(dst, v.value.num...)
	default:
		return append(dst, nullBytes...)
	}
}

func scalarJSONBytes(v statementScalarValue, arena *[]byte) []byte {
	if v.isNull() {
		return nullBytes
	}
	if (v.direct || v.exact) && v.cell.raw != nil {
		return v.cell.raw
	}
	if v.value.kind == kindNumber && len(v.value.num) != 0 {
		return v.value.num
	}
	if v.value.kind == kindBool {
		if v.value.bval {
			return trueBytes
		}
		return falseBytes
	}
	start := len(*arena)
	*arena = appendScalarJSON(*arena, v)
	return (*arena)[start:len(*arena):len(*arena)]
}
