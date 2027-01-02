package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/extops"
	"github.com/thesyncim/vibedb-ext/graphfn"
	extplan "github.com/thesyncim/vibedb-ext/plan"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
)

// UndefinedFunctionError reports a SQL scalar function invocation whose
// providing extension is not enabled or whose runtime function does not exist
// (PostgreSQL SQLSTATE 42883).
type UndefinedFunctionError = extops.UndefinedFunctionError

// CustomFuncProvider resolves dynamically registered SQL scalar functions
// (such as native functions created via CREATE FUNCTION ... LANGUAGE plan).
type CustomFuncProvider = extops.CustomFuncProvider

// CustomFunc evaluates one dynamically registered scalar function invocation
// directly into dst with zero allocations on the warm path.
type CustomFunc = extops.CustomFunc

// extEvalState owns reusable per-statement scratch storage for extension and custom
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
	batchInputs      []ext.BatchColumn
	batchOutput      ext.BatchOutput
	widePlans        []batchColPlan
	staged           []Cell
	vecBufA          []float32
	vecCacheRaw      []byte
	vecCacheF32      []float32
	pgfts            *pgftsEvalScratch
	trgmOps          extops.TrgmOps
	trgmThreshold    float32
	trgmThresholdSet bool
	sparseOps        extops.SparseVecOps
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
// or dynamic runtime UDF, allowing ordinary core SQL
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
		"date_trunc", "exp", "extract", "floor", "format_type", "gcd",
		"initcap", "json_array_length", "json_build_array", "json_build_object",
		"json_extract_path", "json_extract_path_text", "json_set", "json_strip_nulls", "json_typeof",
		"jsonb_array_length", "jsonb_build_array", "jsonb_build_object",
		"jsonb_extract_path", "jsonb_extract_path_text", "jsonb_pretty", "jsonb_set", "jsonb_strip_nulls", "jsonb_typeof",
		"lastval", "lcm", "left", "length", "localtime", "localtimestamp", "ln", "log", "log10", "lower", "lpad", "ltrim",
		"md5", "mod", "nextval", "now", "obj_description", "octet_length",
		"pg_get_constraintdef", "pg_get_expr", "pg_get_indexdef", "pg_get_serial_sequence", "pg_input_is_valid", "pg_table_is_visible",
		"pi", "pow", "power", "random",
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
	return extops.BuiltinExtensionProvider(name)
}

// isPGCoreExtFallback reports whether name is a PostgreSQL core built-in
// function implemented in VibeDB's ext/ package (daterange / to_char) that
// should remain available even when CREATE EXTENSION has not been run.
func isPGCoreExtFallback(name string) bool {
	return extops.IsPGCoreExtFallback(name)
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
		"daterange", "to_char",
		"float4send", "float8send", "getdatabaseencoding":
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
		"date_trunc", "format_type", "gen_random_uuid", "getdatabaseencoding", "initcap",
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
	if name == "float4send" || name == "float8send" || name == "getdatabaseencoding" {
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

func (r *statementScalar) callExtScalarDef(
	def *ext.ScalarFuncDef,
	argIdx []int32,
	arena *[]byte,
) (statementScalarValue, error) {
	argc := len(argIdx)
	if argc < def.MinArgs || (def.MaxArgs >= 0 && argc > def.MaxArgs) {
		return statementScalarValue{}, fmt.Errorf("%w: function %s expects %d..%d arguments, got %d", ErrScalarType, def.Name, def.MinArgs, def.MaxArgs, argc)
	}
	if def.Strict && r.anyArgNull(argIdx) {
		return nullScalarValue(), nil
	}
	args := r.buildExtArgs(argIdx)
	if k, ok := def.Func.(ext.Kernel); ok {
		promoteKernelArgs(k, args)
	}
	if len(args) == 2 {
		if v, ok := r.tryFastVectorBinary(def.Name, args[0], args[1], arena); ok {
			return v, nil
		}
	}
	return r.invokeExtResult(def.ReturnKind, args, arena, def.Func.EvalInto)
}

// SQL admits integer literals in DOUBLE PRECISION positions. Column packing
// already performs this widening via Cell.Float64.
func promoteKernelArgs(k ext.Kernel, args []ext.Arg) {
	for i := range args {
		if args[i].Kind == ext.KindInt64 && k.InputKind(i) == ext.KindFloat64 {
			args[i] = ext.Float64Arg(float64(args[i].Int64))
		}
	}
}

func (r *statementScalar) anyArgNull(argIdx []int32) bool {
	for _, idx := range argIdx {
		if r.state.Values[idx].Value.Kind == kindNull {
			return true
		}
	}
	return false
}

// evalExtOrCustomFunc dispatches a scalar function call to:
//  1. An enabled built-in ext.Manager scalar function (0 B/op, 0 allocs/op)
//  2. A runtime-registered CustomFunc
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
	// 0b. PostgreSQL core encoding & binary-send built-ins (0 allocs/op warm).
	if name == "getdatabaseencoding" {
		if len(argIdx) != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: function getdatabaseencoding expects 0 arguments, got %d", ErrScalarType, len(argIdx))
		}
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindString, SVal: "UTF8"}}, nil
	}
	if name == "float4send" || name == "float8send" {
		return evalFloatSendFunc(name, argIdx, r.state.Values, arena)
	}
	// 1. Built-in ext.Manager enabled function (lock-free, 0 allocs/op).
	if extMgr := r.extManager(); extMgr != nil {
		if def, ok := extMgr.LookupScalar(name); ok {
			return r.callExtScalarDef(def, argIdx, arena)
		}
	}

	// 2. Runtime custom function.
	if cf := r.customFuncProvider(); cf != nil {
		if fn, ok := cf.LookupCustomFunc(name); ok {
			p, isPlan := fn.(*extplan.Program)
			if isPlan && len(argIdx) != p.Arity() {
				return statementScalarValue{}, fmt.Errorf("%w: %s expects %d arguments", ErrScalarType, name, p.Arity())
			}
			if fn.Strict() && r.anyArgNull(argIdx) {
				return nullScalarValue(), nil
			}
			args := r.buildExtArgs(argIdx)
			if isPlan {
				promoteKernelArgs(p, args)
				if p.GraphName() != "" {
					st := r.extState
					g := st.graph
					if g == nil {
						return statementScalarValue{}, fmt.Errorf("%w: %s requires a bound graph", ErrScalarType, name)
					}
					b := graphfn.Binding{Reader: g.Reader, Catalog: g.Catalog, Context: g.Context}
					out, k, null, err := p.EvalGraph(&b, name, st.scratch[:0], args)
					st.scratch = out
					if err != nil {
						return statementScalarValue{}, mapGraphErr(err)
					}
					return decodeExtResult(out, k, null, arena)
				}
			}
			return r.invokeExtResult(fn.ReturnKind(), args, arena, fn.EvalInto)
		}
	}

	// 3. PostgreSQL 16 core built-ins implemented in ext/ (to_char, daterange*, immutable_unaccent).
	if name == "immutable_unaccent" {
		if len(argIdx) < 1 || len(argIdx) > 2 {
			return statementScalarValue{}, fmt.Errorf("%w: function immutable_unaccent expects 1..2 arguments, got %d", ErrScalarType, len(argIdx))
		}
		if r.anyArgNull(argIdx) {
			return nullScalarValue(), nil
		}
		srcArg := scalarValueToExtArg(r.state.Values[argIdx[len(argIdx)-1]])
		start := len(*arena)
		*arena = ext.AppendUnaccent(*arena, srcArg.Bytes)
		return arenaStringValue(arena, start), nil
	}
	if isPGCoreExtFallback(name) {
		if name == "to_char" && len(argIdx) == 2 {
			first, second := r.state.Values[argIdx[0]], r.state.Values[argIdx[1]]
			if first.Value.Kind == kindNull || second.Value.Kind == kindNull {
				return nullScalarValue(), nil
			}
			if first.Value.Kind == kindNumber && second.Value.Kind == kindString {
				start := len(*arena)
				var err error
				if *arena, err = appendPGToCharNumber(*arena, first, second.Value.SVal); err != nil {
					return statementScalarValue{}, err
				}
				return arenaStringValue(arena, start), nil
			}
		}
		if def, ok := lookupCorePGExtFunc(name); ok {
			return r.callExtScalarDef(def, argIdx, arena)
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
	return extops.IsSparseVecLiteral(b)
}

func isDenseVecLiteralBytes(b []byte) bool {
	return extops.IsDenseVecLiteral(b)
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
		return statementScalarValue{Value: arenaFloatScalar(arena, f)}, nil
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
		dst[i] = scalarValueToExtArg(r.state.Values[idx])
	}
	return dst
}

func scalarValueToExtArg(v statementScalarValue) ext.Arg {
	if v.Value.Kind == kindNull {
		return ext.NullArg()
	}
	if v.Direct || v.Exact {
		switch fromQCell(v.Cell).kind {
		case TypeNull:
			return ext.NullArg()
		case TypeBool:
			return ext.BoolArg(fromQCell(v.Cell).flag&cellTrue != 0)
		case TypeString:
			return ext.TextArg(byteview.Bytes(v.Cell.Text))
		case TypeNumber:
			if n, ok := v.Cell.Int64(); ok {
				return ext.Int64Arg(n)
			}
			if len(v.Cell.Raw) > 0 {
				if f, err := strconv.ParseFloat(byteview.String(v.Cell.Raw), 64); err == nil {
					return ext.Float64Arg(f)
				}
			}
			var buf [64]byte
			raw := v.Cell.AppendJSON(buf[:0])
			if f, err := strconv.ParseFloat(byteview.String(raw), 64); err == nil {
				return ext.Float64Arg(f)
			}
			return ext.NullArg()
		case TypeJSON:
			// Raw JSON arrays like [0.1, 0.2, 0.3] parse directly in ext/vector.go!
			return ext.TextArg(v.Cell.Raw)
		default:
			return ext.NullArg()
		}
	}
	switch v.Value.Kind {
	case kindNull:
		return ext.NullArg()
	case kindBool:
		return ext.BoolArg(v.Value.BVal)
	case kindNumber:
		if v.Value.IsInt {
			return ext.Int64Arg(v.Value.IVal)
		}
		if len(v.Value.Num) > 0 {
			s := byteview.String(v.Value.Num)
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return ext.Int64Arg(n)
			}
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return ext.Float64Arg(f)
			}
		}
		return ext.NullArg()
	case kindString:
		return ext.TextArg(byteview.Bytes(v.Value.SVal))
	default:
		if len(v.Value.Raw) > 0 {
			return ext.TextArg(v.Value.Raw)
		}
		return ext.NullArg()
	}
}

func (r *statementScalar) invokeExtResult(
	expectedKind ext.Kind,
	args []ext.Arg,
	arena *[]byte,
	eval func(dst []byte, args []ext.Arg) ([]byte, ext.Kind, bool, error),
) (statementScalarValue, error) {
	// Text and UUID results write straight into *arena with zero extra copy.
	if expectedKind == ext.KindText || expectedKind == ext.KindUUID {
		start := len(*arena)
		out, kind, isNull, err := eval(*arena, args)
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
	out, kind, isNull, err := eval(st.scratch[:0], args)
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
	return statementScalarValue{Value: arenaFloatScalar(arena, d)}, true
}

const extHexDigits = "0123456789abcdef"

// AppendFloatSendHex appends PostgreSQL's IEEE-754 big-endian bytea hex (\x...)
// for float4 (bits == 32) or float8 (bits == 64) with canonical quiet NaN bits.
func AppendFloatSendHex(dst []byte, f float64, bits int) []byte {
	var buf [8]byte
	var raw []byte
	if bits == 32 {
		u := uint32(0x7fc00000)
		if !math.IsNaN(f) {
			u = math.Float32bits(float32(f))
		}
		binary.BigEndian.PutUint32(buf[:4], u)
		raw = buf[:4]
	} else {
		u := uint64(0x7ff8000000000000)
		if !math.IsNaN(f) {
			u = math.Float64bits(f)
		}
		binary.BigEndian.PutUint64(buf[:], u)
		raw = buf[:]
	}
	dst = append(dst, '\\', 'x')
	for _, b := range raw {
		dst = append(dst, extHexDigits[b>>4], extHexDigits[b&0x0f])
	}
	return dst
}

// FloatTextOutOfRange reports whether lit overflows or underflows an IEEE-754
// float of width bits (32 or 64) under PostgreSQL's input semantics.
func FloatTextOutOfRange(lit string, bits int) bool {
	s := strings.TrimSpace(lit)
	f, err := strconv.ParseFloat(s, bits)
	if errors.Is(err, strconv.ErrRange) {
		return true
	}
	if err != nil || f != 0 {
		return false
	}
	if len(s) > 0 && (s[0] == '+' || s[0] == '-') {
		s = s[1:]
	}
	isHex := len(s) > 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X')
	if isHex {
		s = s[2:]
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (isHex && (c == 'p' || c == 'P')) || (!isHex && (c == 'e' || c == 'E')) {
			break
		}
		if (c >= '1' && c <= '9') || (isHex && ((c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
			return true
		}
	}
	return false
}

func evalFloatSendFunc(name string, argIdx []int32, values []sqlscalar.ScalarValue, arena *[]byte) (statementScalarValue, error) {
	if len(argIdx) != 1 {
		return statementScalarValue{}, fmt.Errorf("%w: function %s expects 1 argument, got %d", ErrScalarType, name, len(argIdx))
	}
	v := values[argIdx[0]]
	if v.Value.Kind == kindNull {
		return nullScalarValue(), nil
	}
	bits, sqlType, target := 64, sqlast.SQLTypeFloat8, "DOUBLE PRECISION"
	if name == "float4send" {
		bits, sqlType, target = 32, sqlast.SQLTypeFloat4, "REAL"
	}
	var f float64
	var lit string
	validate, haveFloat := false, false
	switch {
	case (v.Direct || v.Exact) && fromQCell(v.Cell).kind == TypeNull:
		return nullScalarValue(), nil
	case (v.Direct || v.Exact) && fromQCell(v.Cell).kind == TypeNumber:
		if n, ok := v.Cell.Int64(); ok {
			f, haveFloat = float64(n), true
		} else if len(v.Cell.Raw) > 0 {
			lit = byteview.String(v.Cell.Raw)
		} else {
			var buf [64]byte
			lit = byteview.String(v.Cell.AppendJSON(buf[:0]))
		}
	case (v.Direct || v.Exact) && fromQCell(v.Cell).kind == TypeString:
		lit, validate = v.Cell.Text, true
	case v.Value.Kind == kindNumber:
		if v.Value.IsInt {
			f, haveFloat = float64(v.Value.IVal), true
		} else {
			lit = byteview.String(v.Value.Num)
		}
	case v.Value.Kind == kindString:
		lit, validate = v.Value.SVal, true
	default:
		return statementScalarValue{}, fmt.Errorf("%w: %s requires a numeric argument", ErrScalarType, name)
	}
	if !haveFloat {
		if validate {
			if valid, err := pginput.Float(lit, bits, nil); err != nil || !valid {
				if err == nil && FloatTextOutOfRange(lit, bits) {
					return statementScalarValue{}, &ScalarFloatRangeError{Type: sqlType}
				}
				return statementScalarValue{}, &ScalarInvalidTextError{Target: target}
			}
		}
		s := strings.TrimSpace(lit)
		var err error
		if f, err = strconv.ParseFloat(s, bits); err != nil && !errors.Is(err, strconv.ErrRange) {
			return statementScalarValue{}, &ScalarInvalidTextError{Target: target}
		}
		if !validate && (errors.Is(err, strconv.ErrRange) || (f == 0 && FloatTextOutOfRange(s, bits))) {
			return statementScalarValue{}, &ScalarFloatRangeError{Type: sqlType}
		}
	}
	growScalarArena(arena, 2+(bits/8)*2)
	start := len(*arena)
	*arena = AppendFloatSendHex(*arena, f, bits)
	return arenaStringValue(arena, start), nil
}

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
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindBool, BVal: ext.DecodeBool(payload)}}, nil
	case ext.KindInt64:
		return statementScalarValue{Value: arenaIntScalar(arena, ext.DecodeInt64(payload))}, nil
	case ext.KindFloat64:
		f := ext.DecodeFloat64(payload)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nullScalarValue(), nil
		}
		return statementScalarValue{Value: arenaFloatScalar(arena, f)}, nil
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

func appendPGToCharNumber(dst []byte, num statementScalarValue, fmtStr string) ([]byte, error) {
	v := num.Value
	in := ext.PGNumberValue{
		IsInt:  v.IsInt,
		IntVal: v.IVal,
		Num:    v.Num,
		Str:    v.SVal,
	}
	switch v.Kind {
	case kindNumber:
		in.Kind = ext.PGNumberKindDecimal
	case kindString:
		in.Kind = ext.PGNumberKindString
	default:
		in.Kind = ext.PGNumberKindInt
	}
	return ext.AppendPGToCharNumber(dst, in, fmtStr)
}
