package query

import (
	"bytes"
	"fmt"
	"math"
	"strconv"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// UndefinedFunctionError reports a SQL scalar function invocation whose
// providing extension is not enabled or whose runtime function does not exist
// (PostgreSQL SQLSTATE 42883).
type UndefinedFunctionError struct {
	Function  string
	Extension string
}

func (e *UndefinedFunctionError) Error() string {
	if e.Extension != "" {
		return fmt.Sprintf("function %s does not exist; enable extension %q with CREATE EXTENSION", e.Function, e.Extension)
	}
	return fmt.Sprintf("function %s does not exist", e.Function)
}

// SQLState returns PostgreSQL's undefined_function SQLSTATE ("42883").
func (e *UndefinedFunctionError) SQLState() string { return "42883" }

// CustomFuncProvider resolves dynamically registered SQL scalar functions
// (such as runtime TinyGo WASM UDFs created via CREATE FUNCTION ... LANGUAGE wasm).
type CustomFuncProvider interface {
	LookupCustomFunc(name string) (CustomFunc, bool)
}

// CustomFunc evaluates one dynamically registered scalar function invocation
// directly into dst with zero allocations on the warm path.
type CustomFunc interface {
	ReturnKind() ext.Kind
	Strict() bool
	EvalScalarInto(dst []byte, args []ext.Arg) ([]byte, ext.Kind, bool, error)
}

// BatchCustomFunc is optionally implemented by a CustomFunc backed by a
// vectorized columnar batch kernel (such as wasmext.BatchRunner).
type BatchCustomFunc interface {
	CustomFunc
	// BatchKind reports the supported vectorized batch kernel:
	// "i64", "f64", "f32", "i64_binary", "bytes", or "".
	BatchKind() string
	EvalI64Batch(in []int64, dst []int64) error
	EvalF64Batch(in []float64, dst []float64) error
	EvalF32Batch(in []float32, dst []float32) error
	EvalI64BinaryBatch(a, b, dst []int64) error
	EvalBytesBatch(inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error)
}

// extEvalState owns reusable per-statement scratch storage for ext/ and WASM
// function evaluation so warm executions achieve 0 B/op, 0 allocs/op.
type extEvalState struct {
	graphEdges       bool
	graph            *GraphBinding
	extensions       *ext.Manager
	customFuncs      CustomFuncProvider
	settings         SessionSettingProvider
	args             [8]ext.Arg
	argsSlice        []ext.Arg
	scratch          []byte
	inI64            []int64
	inI64B           []int64
	outI64           []int64
	inF64            []float64
	outF64           []float64
	inF32            []float32
	outF32           []float32
	inBytes          []byte
	inOffsets        []uint32
	dstBytes         []byte
	dstOffsets       []uint32
	nulls            []bool
	staged           []Cell
	vecBufA          []float32
	vecCacheRaw      []byte
	vecCacheF32      []float32
	pgfts            *pgftsEvalScratch
	trgmScratch      trgmEvalScratch
	trgmThreshold    float32
	trgmThresholdSet bool
	sparse           *sparseEvalScratch
}

func (r *statementScalar) extManager() *ext.Manager {
	if r.extState == nil {
		return nil
	}
	return r.extState.extensions
}

func (r *statementScalar) customFuncProvider() CustomFuncProvider {
	if r.extState == nil {
		return nil
	}
	return r.extState.customFuncs
}

// maybeExtOrCustomFuncName reports whether funcName may invoke an ext/ built-in
// or dynamic runtime UDF (such as TinyGo WASM), allowing ordinary core SQL
// statements to keep r.extState == nil with zero cold allocations.
func maybeExtOrCustomFuncName(name string) bool {
	if builtinExtensionProvider(name) != "" || name == "gen_random_uuid" || name == "current_setting" || name == "set_config" {
		return true
	}
	switch name {
	case "abs", "array_dims", "array_length", "array_lower", "array_ndims", "array_to_string", "array_upper", "ascii",
		"btrim", "cardinality", "ceil", "ceiling", "char_length", "character_length",
		"chr", "clock_timestamp", "col_description", "concat", "concat_ws",
		"current_catalog", "current_database", "current_date", "current_role", "current_schema", "current_schemas",
		"current_time", "current_timestamp", "current_user", "currval",
		"date_trunc", "exp", "extract", "floor", "format_type",
		"initcap", "json_array_length", "json_build_array", "json_build_object",
		"json_extract_path", "json_extract_path_text", "json_set", "json_strip_nulls", "json_typeof",
		"jsonb_array_length", "jsonb_build_array", "jsonb_build_object",
		"jsonb_extract_path", "jsonb_extract_path_text", "jsonb_pretty", "jsonb_set", "jsonb_strip_nulls", "jsonb_typeof",
		"lastval", "left", "length", "localtime", "localtimestamp", "ln", "log", "log10", "lower", "lpad", "ltrim",
		"md5", "mod", "nextval", "now", "obj_description", "octet_length",
		"pg_get_constraintdef", "pg_get_expr", "pg_get_indexdef", "pg_get_serial_sequence", "pg_input_is_valid", "pg_table_is_visible",
		"pi", "pow", "power",
		"regexp_count", "regexp_like", "regexp_replace", "regexp_substr",
		"repeat", "replace", "reverse", "right", "round", "rpad", "rtrim",
		"session_user", "setval", "sign", "similar_to_escape", "split_part", "sqrt", "starts_with",
		"statement_timestamp", "string_to_array", "strpos", "substr", "substring",
		"to_json", "to_jsonb", "to_timestamp", "transaction_timestamp", "translate", "trim", "trunc", "upper", "version":
		return false
	default:
		return true
	}
}

func (r *statementScalar) ensureExtState() *extEvalState {
	if r.extState == nil {
		r.extState = &extEvalState{
			scratch: make([]byte, 0, 128),
		}
	}
	return r.extState
}

// builtinExtensionProvider returns the canonical built-in ext/ extension name
// that provides scalar function name, or "" if name is not a known built-in
// extension function. Zero allocations.
func builtinExtensionProvider(name string) string {
	switch name {
	case "uuid_generate_v4", "uuid_generate_v5", "uuid_nil",
		"uuid_ns_dns", "uuid_ns_url", "uuid_ns_oid", "uuid_ns_x500":
		return "uuid-ossp"
	case "digest", "hmac", "gen_random_bytes", "gen_salt", "crypt":
		return "pgcrypto"
	case "similarity", "word_similarity", "show_trgm":
		return "pg_trgm"
	case "citext_eq", "citext_ne", "citext_cmp", "citext_hash":
		return "citext"
	case "l2_distance", "cosine_distance", "inner_product", "l1_distance",
		"vector_dims", "vector_norm", "colbert_maxsim", "rrf_score":
		return "vector"
	case "pg_stat_statements_reset":
		return "pg_stat_statements"
	case "unaccent":
		return "unaccent"
	case "levenshtein", "levenshtein_less_equal", "soundex", "dmetaphone", "dmetaphone_alt":
		return "fuzzystrmatch"
	case "daterange", "lower_inf", "upper_inf", "isempty",
		"daterange_contains_date", "daterange_overlaps", "daterange_contains_range":
		return "daterange"
	case "to_char":
		return "pg_compat_format"
	default:
		return ""
	}
}

// isPGCoreExtFallback reports whether name is a PostgreSQL core built-in
// function implemented in VibeDB's ext/ package (daterange / to_char) that
// should remain available even when CREATE EXTENSION has not been run.
func isPGCoreExtFallback(name string) bool {
	switch name {
	case "to_char", "daterange", "lower_inf", "upper_inf", "isempty",
		"daterange_contains_date", "daterange_overlaps", "daterange_contains_range",
		"immutable_unaccent":
		return true
	default:
		return false
	}
}

// extScalarFuncValueType returns the output ValueType for a known built-in ext/
// scalar function, or (TypeAny, false) if name is not an ext/ function.
func extScalarFuncValueType(name string) (ValueType, bool) {
	if vt, ok := pgftsScalarFuncValueType(name); ok {
		return vt, true
	}
	switch name {
	case "similarity", "word_similarity",
		"citext_cmp", "citext_hash",
		"l2_distance", "cosine_distance", "inner_product", "l1_distance",
		"vector_dims", "vector_norm", "colbert_maxsim", "rrf_score",
		"levenshtein", "levenshtein_less_equal":
		return TypeNumber, true
	case "citext_eq", "citext_ne",
		"lower_inf", "upper_inf", "isempty",
		"daterange_contains_date", "daterange_overlaps", "daterange_contains_range":
		return TypeBool, true
	case "uuid_generate_v4", "uuid_generate_v5", "uuid_nil",
		"uuid_ns_dns", "uuid_ns_url", "uuid_ns_oid", "uuid_ns_x500",
		"digest", "hmac", "gen_random_bytes", "gen_salt", "crypt",
		"show_trgm", "pg_stat_statements_reset",
		"unaccent", "immutable_unaccent", "soundex", "dmetaphone", "dmetaphone_alt",
		"daterange", "to_char":
		return TypeString, true
	default:
		return TypeAny, false
	}
}

// isBuiltinSQLStringFunc reports whether name is a built-in SQL scalar function
// returning TEXT (as opposed to an unknown/dynamic custom UDF whose return type
// is dynamic TypeAny).
func isBuiltinSQLStringFunc(name string) bool {
	switch name {
	case "btrim", "chr", "clock_timestamp", "col_description", "concat", "concat_ws",
		"current_catalog", "current_database", "current_date", "current_role", "current_schema",
		"current_setting", "current_time", "current_timestamp", "current_user", "localtime", "localtimestamp",
		"date_trunc", "format_type", "gen_random_uuid", "initcap",
		"json_extract_path_text", "jsonb_extract_path_text", "jsonb_pretty",
		"left", "lower", "lpad", "ltrim", "md5", "now", "obj_description",
		"pg_get_constraintdef", "pg_get_expr", "pg_get_indexdef", "pg_get_serial_sequence",
		"regexp_replace", "regexp_substr", "repeat", "replace", "reverse", "right",
		"rpad", "rtrim", "session_user", "set_config", "similar_to_escape", "split_part", "statement_timestamp",
		"substr", "substring", "to_timestamp", "transaction_timestamp", "translate", "trim", "upper", "version",
		"json_typeof", "jsonb_typeof", "array_dims", "array_to_string":
		return true
	default:
		return false
	}
}

// isExtOrCustomFunc reports whether name should bypass the core built-in strict
// NULL short-circuit and dispatch directly through evalExtOrCustomFunc.
func (r *statementScalar) isExtOrCustomFunc(name string) bool {
	if isPGFTSFuncName(name) || builtinExtensionProvider(name) != "" {
		return true
	}
	if cf := r.customFuncProvider(); cf != nil {
		if _, ok := cf.LookupCustomFunc(name); ok {
			return true
		}
	}
	if extMgr := r.extManager(); extMgr != nil {
		if _, ok := extMgr.LookupScalar(name); ok {
			return true
		}
	}
	return false
}

// evalExtOrCustomFunc dispatches a scalar function call to:
//  1. An enabled built-in ext.Manager scalar function (0 B/op, 0 allocs/op)
//  2. A runtime-registered CustomFunc (e.g. TinyGo WASM UDF, 0 B/op, 0 allocs/op)
//  3. PostgreSQL core built-ins hosted in ext/ (to_char, daterange*)
//  4. A clear 42883 UndefinedFunctionError naming the providing extension when disabled.
func (r *statementScalar) evalExtOrCustomFunc(
	name string,
	argIdx []int32,
	arena *[]byte,
) (statementScalarValue, error) {
	// 0. PostgreSQL core built-in FTS functions backed by internal/pgfts (0 allocs/op warm).
	if isPGFTSFuncName(name) {
		return r.evalPGFTSFunc(name, argIdx, arena)
	}
	// 1. Built-in ext.Manager enabled function (lock-free, 0 allocs/op).
	if extMgr := r.extManager(); extMgr != nil {
		if def, ok := extMgr.LookupScalar(name); ok {
			argc := len(argIdx)
			if argc < def.MinArgs || (def.MaxArgs >= 0 && argc > def.MaxArgs) {
				return statementScalarValue{}, fmt.Errorf("%w: function %s expects %d..%d arguments, got %d", ErrScalarType, def.Name, def.MinArgs, def.MaxArgs, argc)
			}
			if def.Strict {
				for _, idx := range argIdx {
					if r.values[idx].isNull() {
						return nullScalarValue(), nil
					}
				}
			}
			args := r.buildExtArgs(argIdx)
			if len(args) == 2 {
				if v, ok := r.tryFastVectorBinary(name, args[0], args[1], arena); ok {
					return v, nil
				}
			}
			return r.invokeExtScalar(def.Func, def.ReturnKind, args, arena)
		}
	}

	// 2. Runtime custom function (TinyGo WASM UDF).
	if cf := r.customFuncProvider(); cf != nil {
		if fn, ok := cf.LookupCustomFunc(name); ok {
			if fn.Strict() {
				for _, idx := range argIdx {
					if r.values[idx].isNull() {
						return nullScalarValue(), nil
					}
				}
			}
			args := r.buildExtArgs(argIdx)
			return r.invokeCustomScalar(fn, args, arena)
		}
	}

	// 3. PostgreSQL 16 core built-ins implemented in ext/ (to_char, daterange*, immutable_unaccent).
	if name == "immutable_unaccent" {
		if len(argIdx) < 1 || len(argIdx) > 2 {
			return statementScalarValue{}, fmt.Errorf("%w: function immutable_unaccent expects 1..2 arguments, got %d", ErrScalarType, len(argIdx))
		}
		for _, idx := range argIdx {
			if r.values[idx].isNull() {
				return nullScalarValue(), nil
			}
		}
		srcArg := scalarValueToExtArg(r.values[argIdx[len(argIdx)-1]])
		start := len(*arena)
		*arena = ext.AppendUnaccent(*arena, srcArg.Bytes)
		return arenaStringValue(arena, start), nil
	}
	if isPGCoreExtFallback(name) {
		if def, ok := lookupCorePGExtFunc(name); ok {
			argc := len(argIdx)
			if argc < def.MinArgs || (def.MaxArgs >= 0 && argc > def.MaxArgs) {
				return statementScalarValue{}, fmt.Errorf("%w: function %s expects %d..%d arguments, got %d", ErrScalarType, def.Name, def.MinArgs, def.MaxArgs, argc)
			}
			if def.Strict {
				for _, idx := range argIdx {
					if r.values[idx].isNull() {
						return nullScalarValue(), nil
					}
				}
			}
			args := r.buildExtArgs(argIdx)
			return r.invokeExtScalar(def.Func, def.ReturnKind, args, arena)
		}
	}

	// 4. Disabled built-in extension function or dropped custom function -> 42883.
	return statementScalarValue{}, &UndefinedFunctionError{
		Function:  name,
		Extension: builtinExtensionProvider(name),
	}
}

func lookupCorePGExtFunc(name string) (*ext.ScalarFuncDef, bool) {
	extName := builtinExtensionProvider(name)
	if extName == "" {
		return nil, false
	}
	e, ok := ext.DefaultRegistry().Get(extName)
	if !ok {
		return nil, false
	}
	for i := range e.ScalarFuncs {
		if e.ScalarFuncs[i].Name == name {
			return &e.ScalarFuncs[i], true
		}
	}
	return nil, false
}

// evalDateRangeBoundIfRange handles PostgreSQL lower(daterange) and upper(daterange)
// when lower()/upper() receives a canonical PostgreSQL range string like
// '[2020-01-01,2024-01-01)' or '[2020-01-01,)'. Non-range text skips in O(1)
// on the first byte and runs ordinary string lower()/upper().
func evalDateRangeBoundIfRange(s string, isUpper bool, arena *[]byte) (statementScalarValue, bool) {
	if len(s) < 3 {
		return statementScalarValue{}, false
	}
	first, last := s[0], s[len(s)-1]
	if (first != '[' && first != '(') || (last != ']' && last != ')') {
		return statementScalarValue{}, false
	}
	b := byteview.Bytes(s)
	if bytes.IndexByte(b, ',') < 0 {
		return statementScalarValue{}, false
	}
	dr, err := ext.ParseDateRange(b)
	if err != nil {
		return statementScalarValue{}, false
	}
	if dr.Empty {
		return nullScalarValue(), true
	}
	if isUpper {
		if dr.UpperInf {
			return nullScalarValue(), true
		}
		start := len(*arena)
		*arena = ext.AppendISODate(*arena, dr.Upper)
		return arenaStringValue(arena, start), true
	}
	if dr.LowerInf {
		return nullScalarValue(), true
	}
	start := len(*arena)
	*arena = ext.AppendISODate(*arena, dr.Lower)
	return arenaStringValue(arena, start), true
}

func isSparseVecLiteralBytes(b []byte) bool {
	b = bytes.TrimSpace(b)
	return len(b) > 0 && b[0] == '{'
}

func isDenseVecLiteralBytes(b []byte) bool {
	b = bytes.TrimSpace(b)
	return len(b) > 0 && b[0] == '['
}

// evalVectorBinaryOp evaluates pgvector's infix operators (<=>, <->, <#>) for
// dense vectors (ext/vector) and sparsevec ({idx:val}/dim via internal/sparsevec),
// as well as pg_trgm text distance (`a <-> b` = 1 - similarity(a, b)), all at
// 0 B/op, 0 allocs/op on warm paths.
func (r *statementScalar) evalVectorBinaryOp(
	op sqlast.ScalarOp,
	left, right statementScalarValue,
	arena *[]byte,
) (statementScalarValue, error) {
	argA := scalarValueToExtArg(left)
	argB := scalarValueToExtArg(right)
	// Fast path 1: sparsevec `{idx:val,...}/dim` literals via internal/sparsevec.
	if (argA.Kind == ext.KindText || argA.Kind == ext.KindBytes) &&
		(argB.Kind == ext.KindText || argB.Kind == ext.KindBytes) {
		if isSparseVecLiteralBytes(argA.Bytes) || isSparseVecLiteralBytes(argB.Bytes) {
			return r.evalSparseVectorBinaryOp(op, argA.Bytes, argB.Bytes, arena)
		}
		// Fast path 2: pg_trgm text distance `a <-> b` when operands are plain
		// strings (not dense vector `[...]` literals).
		if op == sqlast.ScalarVecL2Dist &&
			!isDenseVecLiteralBytes(argA.Bytes) && !isDenseVecLiteralBytes(argB.Bytes) {
			return r.evalTrgmDistanceOp(argA.Bytes, argB.Bytes, arena)
		}
	}

	var fnName string
	negate := false
	switch op {
	case sqlast.ScalarVecCosineDist:
		fnName = "cosine_distance"
	case sqlast.ScalarVecL2Dist:
		fnName = "l2_distance"
	case sqlast.ScalarVecInnerProduct:
		fnName = "inner_product"
		negate = true
	default:
		return statementScalarValue{}, fmt.Errorf("query: invalid vector binary op %d", op)
	}
	extMgr := r.extManager()
	if extMgr == nil {
		return statementScalarValue{}, &UndefinedFunctionError{Function: fnName, Extension: "vector"}
	}
	def, ok := extMgr.LookupScalar(fnName)
	if !ok {
		return statementScalarValue{}, &UndefinedFunctionError{Function: fnName, Extension: "vector"}
	}
	if v, fast := r.tryFastVectorBinaryNeg(fnName, negate, argA, argB, arena); fast {
		return v, nil
	}
	st := r.ensureExtState()
	st.args[0] = argA
	st.args[1] = argB
	out, kind, isNull, err := def.Func.EvalInto(st.scratch[:0], st.args[:2])
	st.scratch = out
	if err != nil {
		return statementScalarValue{}, err
	}
	if isNull || kind == ext.KindNull {
		return nullScalarValue(), nil
	}
	if kind == ext.KindFloat64 {
		f := ext.DecodeFloat64(out)
		if negate {
			f = -f
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nullScalarValue(), nil
		}
		return statementScalarValue{value: arenaFloatScalar(arena, f)}, nil
	}
	return decodeExtResult(out, kind, isNull, arena)
}

func (r *statementScalar) buildExtArgs(argIdx []int32) []ext.Arg {
	st := r.ensureExtState()
	argc := len(argIdx)
	var dst []ext.Arg
	if argc <= len(st.args) {
		dst = st.args[:argc]
	} else {
		if cap(st.argsSlice) < argc {
			st.argsSlice = make([]ext.Arg, argc)
		}
		dst = st.argsSlice[:argc]
	}
	for i, idx := range argIdx {
		dst[i] = scalarValueToExtArg(r.values[idx])
	}
	return dst
}

func scalarValueToExtArg(v statementScalarValue) ext.Arg {
	if v.isNull() {
		return ext.NullArg()
	}
	if v.direct || v.exact {
		switch v.cell.kind {
		case TypeNull:
			return ext.NullArg()
		case TypeBool:
			return ext.BoolArg(v.cell.flag&cellTrue != 0)
		case TypeString:
			return ext.TextArg(byteview.Bytes(v.cell.text))
		case TypeNumber:
			if n, ok := v.cell.Int64(); ok {
				return ext.Int64Arg(n)
			}
			if len(v.cell.raw) > 0 {
				if f, err := strconv.ParseFloat(byteview.String(v.cell.raw), 64); err == nil {
					return ext.Float64Arg(f)
				}
			}
			var buf [64]byte
			raw := v.cell.AppendJSON(buf[:0])
			if f, err := strconv.ParseFloat(byteview.String(raw), 64); err == nil {
				return ext.Float64Arg(f)
			}
			return ext.NullArg()
		case TypeJSON:
			// Raw JSON arrays like [0.1, 0.2, 0.3] parse directly in ext/vector.go!
			return ext.TextArg(v.cell.raw)
		default:
			return ext.NullArg()
		}
	}
	switch v.value.kind {
	case kindNull:
		return ext.NullArg()
	case kindBool:
		return ext.BoolArg(v.value.bval)
	case kindNumber:
		if v.value.isInt {
			return ext.Int64Arg(v.value.ival)
		}
		if len(v.value.num) > 0 {
			s := byteview.String(v.value.num)
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return ext.Int64Arg(n)
			}
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return ext.Float64Arg(f)
			}
		}
		return ext.NullArg()
	case kindString:
		return ext.TextArg(byteview.Bytes(v.value.sval))
	default:
		if len(v.value.raw) > 0 {
			return ext.TextArg(v.value.raw)
		}
		return ext.NullArg()
	}
}

func (r *statementScalar) invokeExtScalar(
	fn ext.ScalarFunc,
	expectedKind ext.Kind,
	args []ext.Arg,
	arena *[]byte,
) (statementScalarValue, error) {
	// Text and UUID results write straight into *arena with zero extra copy.
	if expectedKind == ext.KindText || expectedKind == ext.KindUUID {
		start := len(*arena)
		out, kind, isNull, err := fn.EvalInto(*arena, args)
		if err != nil {
			*arena = (*arena)[:start]
			return statementScalarValue{}, err
		}
		*arena = out
		if isNull || kind == ext.KindNull {
			*arena = (*arena)[:start]
			return nullScalarValue(), nil
		}
		return arenaStringValue(arena, start), nil
	}

	st := r.ensureExtState()
	out, kind, isNull, err := fn.EvalInto(st.scratch[:0], args)
	st.scratch = out
	if err != nil {
		return statementScalarValue{}, err
	}
	return decodeExtResult(out, kind, isNull, arena)
}

// tryFastVectorBinary accelerates repeated binary vector distance calls where
// the second operand (e.g. a query literal or bound parameter) is unchanged
// across rows by caching its parsed float32 vector in extEvalState (0 allocs/op).
func (r *statementScalar) tryFastVectorBinary(
	name string,
	a, b ext.Arg,
	arena *[]byte,
) (statementScalarValue, bool) {
	return r.tryFastVectorBinaryNeg(name, false, a, b, arena)
}

func (r *statementScalar) tryFastVectorBinaryNeg(
	name string,
	negate bool,
	a, b ext.Arg,
	arena *[]byte,
) (statementScalarValue, bool) {
	switch name {
	case "cosine_distance", "l2_distance", "inner_product", "l1_distance":
	default:
		return statementScalarValue{}, false
	}
	if a.IsNull() || b.IsNull() {
		return statementScalarValue{}, false
	}
	if (a.Kind != ext.KindText && a.Kind != ext.KindBytes) ||
		(b.Kind != ext.KindText && b.Kind != ext.KindBytes) {
		return statementScalarValue{}, false
	}
	st := r.ensureExtState()
	vecA, err := ext.ParseVectorTextF32(st.vecBufA[:0], a.Bytes)
	st.vecBufA = vecA
	if err != nil || len(vecA) == 0 {
		return statementScalarValue{}, false
	}
	var vecB []float32
	if len(st.vecCacheF32) > 0 && bytes.Equal(b.Bytes, st.vecCacheRaw) {
		vecB = st.vecCacheF32
	} else {
		parsed, err := ext.ParseVectorTextF32(st.vecCacheF32[:0], b.Bytes)
		if err != nil || len(parsed) == 0 {
			return statementScalarValue{}, false
		}
		st.vecCacheF32 = parsed
		st.vecCacheRaw = append(st.vecCacheRaw[:0], b.Bytes...)
		vecB = parsed
	}
	if len(vecA) != len(vecB) {
		return statementScalarValue{}, false
	}
	var d float64
	switch name {
	case "cosine_distance":
		d = ext.CosineDistanceF32(vecA, vecB)
	case "l2_distance":
		d = ext.L2DistanceF32(vecA, vecB)
	case "inner_product":
		d = ext.InnerProductF32(vecA, vecB)
	case "l1_distance":
		d = ext.L1DistanceF32(vecA, vecB)
	}
	if negate {
		d = -d
	}
	if math.IsNaN(d) || math.IsInf(d, 0) {
		return nullScalarValue(), true
	}
	return statementScalarValue{value: arenaFloatScalar(arena, d)}, true
}

func (r *statementScalar) invokeCustomScalar(
	fn CustomFunc,
	args []ext.Arg,
	arena *[]byte,
) (statementScalarValue, error) {
	if rk := fn.ReturnKind(); rk == ext.KindText || rk == ext.KindUUID {
		start := len(*arena)
		out, kind, isNull, err := fn.EvalScalarInto(*arena, args)
		if err != nil {
			*arena = (*arena)[:start]
			return statementScalarValue{}, err
		}
		*arena = out
		if isNull || kind == ext.KindNull {
			*arena = (*arena)[:start]
			return nullScalarValue(), nil
		}
		return arenaStringValue(arena, start), nil
	}

	st := r.ensureExtState()
	out, kind, isNull, err := fn.EvalScalarInto(st.scratch[:0], args)
	st.scratch = out
	if err != nil {
		return statementScalarValue{}, err
	}
	return decodeExtResult(out, kind, isNull, arena)
}

const extHexDigits = "0123456789abcdef"

func decodeExtResult(
	payload []byte,
	kind ext.Kind,
	isNull bool,
	arena *[]byte,
) (statementScalarValue, error) {
	if isNull || kind == ext.KindNull {
		return nullScalarValue(), nil
	}
	switch kind {
	case ext.KindBool:
		return statementScalarValue{value: scalar{kind: kindBool, bval: ext.DecodeBool(payload)}}, nil
	case ext.KindInt64:
		return statementScalarValue{value: arenaIntScalar(arena, ext.DecodeInt64(payload))}, nil
	case ext.KindFloat64:
		f := ext.DecodeFloat64(payload)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nullScalarValue(), nil
		}
		return statementScalarValue{value: arenaFloatScalar(arena, f)}, nil
	case ext.KindText, ext.KindUUID:
		start := len(*arena)
		*arena = append(*arena, payload...)
		return arenaStringValue(arena, start), nil
	case ext.KindBytes:
		// PostgreSQL canonical hex bytea encoding (\x<lowercase-hex>), valid UTF-8 & 0 allocs.
		start := len(*arena)
		need := 2 + len(payload)*2
		growScalarArena(arena, need)
		*arena = append(*arena, '\\', 'x')
		for _, b := range payload {
			*arena = append(*arena, extHexDigits[b>>4], extHexDigits[b&0x0f])
		}
		return arenaStringValue(arena, start), nil
	default:
		start := len(*arena)
		*arena = append(*arena, payload...)
		return arenaStringValue(arena, start), nil
	}
}
