package query

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

func builtinScalarFuncValueType(name string) ValueType {
	switch name {
	case "length", "char_length", "character_length", "octet_length", "strpos", "ascii",
		"abs", "ceil", "ceiling", "floor", "round", "trunc", "power", "pow", "sqrt",
		"mod", "sign", "ln", "log", "log10", "exp", "pi",
		"extract", "json_array_length", "jsonb_array_length",
		"array_length", "array_lower", "array_ndims", "array_upper", "cardinality", "regexp_count",
		"graph_cost", "graph_distance", "graph_node_count", "nextval", "currval", "setval", "lastval":
		return TypeNumber
	case "graph_reachable", "starts_with", "regexp_like", "pg_table_is_visible", "pg_input_is_valid":
		return TypeBool
	case "graph_edges", "graph_path", "json_build_object", "jsonb_build_object", "json_build_array", "jsonb_build_array",
		"to_json", "to_jsonb", "json_extract_path", "jsonb_extract_path",
		"json_strip_nulls", "jsonb_strip_nulls", "jsonb_set", "json_set", "string_to_array",
		"current_schemas":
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
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar concat workspace"); err != nil {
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
		if argc < 1 {
			return statementScalarValue{}, fmt.Errorf("%w: concat_ws requires at least 1 argument", ErrScalarType)
		}
		first := r.values[argIdx[0]]
		if first.isNull() {
			return nullScalarValue(), nil
		}
		var sep string
		if first.value.kind == kindString {
			sep = first.value.sval
		} else {
			sepLen := scalarDisplayLen(first)
			if err := reserveScalarArena(intermediate, intermediateCharge, arena, sepLen, "scalar concat_ws workspace"); err != nil {
				return statementScalarValue{}, err
			}
			growScalarArena(arena, int(sepLen))
			sepStart := len(*arena)
			*arena = appendScalarDisplay(*arena, first)
			sep = byteview.String((*arena)[sepStart:len(*arena):len(*arena)])
		}
		var need int64
		nonNull := 0
		for _, idx := range argIdx[1:] {
			a := r.values[idx]
			if a.isNull() {
				continue
			}
			if nonNull > 0 {
				need = saturatedBytes(need, int64(len(sep)))
			}
			need = saturatedBytes(need, scalarDisplayLen(a))
			nonNull++
		}
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar concat_ws workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		wrote := false
		for _, idx := range argIdx[1:] {
			a := r.values[idx]
			if a.isNull() {
				continue
			}
			if wrote {
				*arena = append(*arena, sep...)
			}
			*arena = appendScalarDisplay(*arena, a)
			wrote = true
		}
		return arenaStringValue(arena, start), nil
	case "now", "transaction_timestamp", "statement_timestamp", "clock_timestamp":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes no arguments", ErrScalarType, name)
		}
		var at time.Time
		switch name {
		case "statement_timestamp":
			at = microsTime(r.clock.Statement)
		case "clock_timestamp":
			at = time.Now()
			if r.clock.Submitted != 0 {
				at = microsTime(r.clock.Submitted)
			}
		default:
			at = microsTime(r.clock.Transaction)
		}
		start := len(*arena)
		*arena = appendCanonicalTimestampUTC(*arena, at)
		return arenaStringValue(arena, start), nil
	case "current_timestamp", "localtimestamp", "current_time", "localtime":
		now, err := r.sqlValueFuncNow(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		switch name {
		case "current_time":
			*arena = appendPGTimeOfDay(*arena, now, true)
		case "localtime":
			*arena = appendPGTimeOfDay(*arena, now, false)
		default:
			// The session time zone is UTC, so LOCALTIMESTAMP's wall clock
			// and CURRENT_TIMESTAMP's instant share one canonical spelling;
			// the node's timestamp kind tells them apart.
			*arena = appendCanonicalTimestampUTC(*arena, now)
		}
		return arenaStringValue(arena, start), nil
	case "current_date":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: current_date takes no arguments", ErrScalarType)
		}
		start := len(*arena)
		*arena = microsTime(r.clock.Transaction).AppendFormat(*arena, "2006-01-02")
		return arenaStringValue(arena, start), nil
	case "gen_random_uuid":
		if extMgr := r.extManager(); extMgr != nil && extMgr.IsEnabled("pgcrypto") {
			return r.evalExtOrCustomFunc(name, argIdx, arena)
		}
		var u [16]byte
		_, _ = rand.Read(u[:])
		u[6] = (u[6] & 0x0f) | 0x40
		u[8] = (u[8] & 0x3f) | 0x80
		start := len(*arena)
		*arena = appendUUID(*arena, u)
		return arenaStringValue(arena, start), nil
	case "pi":
		return statementScalarValue{value: arenaFloatScalar(arena, math.Pi)}, nil
	case "graph_cost", "graph_edges", "graph_path", "graph_distance", "graph_node_count", "graph_reachable":
		return r.graphValue(name, argIdx, arena, intermediate, intermediateCharge)
	case "nextval":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: nextval requires 1 argument", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() {
			return nullScalarValue(), nil
		}
		seqName, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if r.sequences == nil {
			return statementScalarValue{}, fmt.Errorf("%w: nextval requires an active database sequence catalog", ErrScalarType)
		}
		v, err := r.sequences.NextVal(seqName)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
	case "currval":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: currval requires 1 argument", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() {
			return nullScalarValue(), nil
		}
		seqName, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if r.sequences == nil {
			return statementScalarValue{}, fmt.Errorf("%w: currval requires an active database sequence catalog", ErrScalarType)
		}
		v, err := r.sequences.CurrVal(seqName)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
	case "lastval":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: lastval takes no arguments", ErrScalarType)
		}
		if r.sequences == nil {
			return statementScalarValue{}, fmt.Errorf("%w: lastval requires an active database sequence catalog", ErrScalarType)
		}
		v, err := r.sequences.LastVal()
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
	case "setval":
		if argc != 2 && argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: setval requires 2 or 3 arguments", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() || r.values[argIdx[1]].isNull() || (argc == 3 && r.values[argIdx[2]].isNull()) {
			return nullScalarValue(), nil
		}
		seqName, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		val, err := requireInt64Arg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		isCalled := true
		if argc == 3 {
			b, err := requireBoolArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
			isCalled = b
		}
		if r.sequences == nil {
			return statementScalarValue{}, fmt.Errorf("%w: setval requires an active database sequence catalog", ErrScalarType)
		}
		v, err := r.sequences.SetVal(seqName, val, isCalled)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
	case "set_config":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: set_config requires 3 arguments", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() {
			return nullScalarValue(), nil
		}
		if _, err := requireStringArg(name, r.values[argIdx[0]]); err != nil {
			return statementScalarValue{}, err
		}
		if !r.values[argIdx[2]].isNull() {
			if _, err := requireBoolArg(name, r.values[argIdx[2]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		if r.values[argIdx[1]].isNull() {
			return nullScalarValue(), nil
		}
		valStr, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = append(*arena, valStr...)
		return arenaStringValue(arena, start), nil
	case "json_build_array", "jsonb_build_array":
		var need int64 = 2
		for i, idx := range argIdx {
			if i > 0 {
				need = saturatedBytes(need, 1)
			}
			need = saturatedBytes(need, scalarJSONEncodedLen(r.values[idx]))
		}
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar json_build_array workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, '[')
		for i, idx := range argIdx {
			if i > 0 {
				*arena = append(*arena, ',')
			}
			*arena = appendScalarJSON(*arena, r.values[idx])
		}
		*arena = append(*arena, ']')
		return arenaJSONValue(arena, start), nil
	case "json_build_object", "jsonb_build_object":
		if argc%2 != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires an even number of arguments", ErrScalarType, name)
		}
		nPairs := argc / 2
		if name == "jsonb_build_object" && nPairs > 1 {
			var keyStack [16]string
			var keys []string
			if nPairs <= len(keyStack) {
				keys = keyStack[:nPairs]
			} else {
				keys = make([]string, nPairs)
			}
			for i := 0; i < nPairs; i++ {
				k := r.values[argIdx[i*2]]
				if k.isNull() {
					return statementScalarValue{}, fmt.Errorf("%w: %s key must not be null", ErrScalarType, name)
				}
				if k.value.kind == kindString {
					keys[i] = k.value.sval
				} else {
					kLen := scalarDisplayLen(k)
					if err := reserveScalarArena(intermediate, intermediateCharge, arena, kLen, "scalar jsonb_build_object workspace"); err != nil {
						return statementScalarValue{}, err
					}
					growScalarArena(arena, int(kLen))
					ks := len(*arena)
					*arena = appendScalarDisplay(*arena, k)
					keys[i] = byteview.String((*arena)[ks:len(*arena):len(*arena)])
				}
			}
			var need int64 = 2
			wroteCount := false
			for i := 0; i < nPairs; i++ {
				dup := false
				for j := i + 1; j < nPairs; j++ {
					if keys[j] == keys[i] {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
				if wroteCount {
					need = saturatedBytes(need, 1)
				}
				wroteCount = true
				need = saturatedBytes(need, jsonStringEncodedLen(keys[i]))
				need = saturatedBytes(need, 1)
				need = saturatedBytes(need, scalarJSONEncodedLen(r.values[argIdx[i*2+1]]))
			}
			if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar jsonb_build_object workspace"); err != nil {
				return statementScalarValue{}, err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, '{')
			wrote := false
			for i := 0; i < nPairs; i++ {
				dup := false
				for j := i + 1; j < nPairs; j++ {
					if keys[j] == keys[i] {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
				if wrote {
					*arena = append(*arena, ',')
				}
				wrote = true
				*arena = appendJSONString(*arena, keys[i])
				*arena = append(*arena, ':')
				*arena = appendScalarJSON(*arena, r.values[argIdx[i*2+1]])
			}
			*arena = append(*arena, '}')
			return arenaJSONValue(arena, start), nil
		}
		var need int64 = 2
		for i := 0; i < argc; i += 2 {
			k := r.values[argIdx[i]]
			if k.isNull() {
				return statementScalarValue{}, fmt.Errorf("%w: %s key must not be null", ErrScalarType, name)
			}
			if i > 0 {
				need = saturatedBytes(need, 1)
			}
			need = saturatedBytes(need, scalarDisplayJSONStringLen(k))
			need = saturatedBytes(need, 1)
			need = saturatedBytes(need, scalarJSONEncodedLen(r.values[argIdx[i+1]]))
		}
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar json_build_object workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, '{')
		for i := 0; i < argc; i += 2 {
			k := r.values[argIdx[i]]
			if i > 0 {
				*arena = append(*arena, ',')
			}
			if k.value.kind == kindString {
				*arena = appendJSONString(*arena, k.value.sval)
			} else if (k.direct || k.exact) && len(k.cell.raw) != 0 {
				*arena = appendJSONString(*arena, byteview.String(k.cell.raw))
			} else {
				var kbuf [64]byte
				kb := appendScalarDisplay(kbuf[:0], k)
				*arena = appendJSONString(*arena, byteview.String(kb))
			}
			*arena = append(*arena, ':')
			*arena = appendScalarJSON(*arena, r.values[argIdx[i+1]])
		}
		*arena = append(*arena, '}')
		return arenaJSONValue(arena, start), nil
	case "to_json", "to_jsonb":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		need := scalarJSONEncodedLen(r.values[argIdx[0]])
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar to_json workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendScalarJSON(*arena, r.values[argIdx[0]])
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar to_json workspace")
	case "json_typeof", "jsonb_typeof":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		v := r.values[argIdx[0]]
		if v.isNull() {
			return nullScalarValue(), nil
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: scalarJSONTypeOf(v)}}, nil
	case "current_schema":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: current_schema takes no arguments", ErrScalarType)
		}
		schema := "public"
		if r.catalogFuncs != nil {
			if s := r.catalogFuncs.CurrentSchema(); s != "" {
				schema = s
			}
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: schema}}, nil
	case "current_database", "current_catalog":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: current_database takes no arguments", ErrScalarType)
		}
		dbName := "vibedb"
		if r.catalogFuncs != nil {
			if d := r.catalogFuncs.CurrentDatabase(); d != "" {
				dbName = d
			}
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: dbName}}, nil
	case "current_user", "session_user", "current_role":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes no arguments", ErrScalarType, name)
		}
		userName := "postgres"
		if r.catalogFuncs != nil {
			if u := r.catalogFuncs.CurrentUser(); u != "" {
				userName = u
			}
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: userName}}, nil
	case "version":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: version takes no arguments", ErrScalarType)
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: "PostgreSQL 16.0 (vibedb)"}}, nil
	case "format_type":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: format_type requires 2 arguments", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() {
			return nullScalarValue(), nil
		}
		typeOID, err := requireOIDOrInt64Arg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		var typmod int64 = -1
		if !r.values[argIdx[1]].isNull() {
			typmod, err = requireOIDOrInt64Arg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		if formatted, ok := formatPGTypeStatic(typeOID, typmod); ok {
			return statementScalarValue{value: scalar{kind: kindString, sval: formatted}}, nil
		}
		start := len(*arena)
		*arena = appendFormatPGType(*arena, typeOID, typmod)
		return arenaStringValue(arena, start), nil
	case "obj_description":
		if argc != 1 && argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: obj_description requires 1 or 2 arguments", ErrScalarType)
		}
		return nullScalarValue(), nil
	case "col_description":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: col_description requires 2 arguments", ErrScalarType)
		}
		return nullScalarValue(), nil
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
	case "current_schemas":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: current_schemas requires 1 argument", ErrScalarType)
		}
		includeImplicit, err := requireBoolArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		raw := `["public"]`
		if includeImplicit {
			raw = `["pg_catalog","public"]`
		}
		start := len(*arena)
		*arena = append(*arena, raw...)
		return arenaJSONValue(arena, start), nil
	case "pg_get_expr":
		if argc != 2 && argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: pg_get_expr requires 2 or 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if argc == 3 {
			if _, err := requireBoolArg(name, r.values[argIdx[2]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: s}}, nil
	case "pg_table_is_visible":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: pg_table_is_visible requires 1 argument", ErrScalarType)
		}
		if _, err := requireOIDOrInt64Arg(name, r.values[argIdx[0]]); err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindBool, bval: true}}, nil
	case "pg_get_serial_sequence":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: pg_get_serial_sequence requires 2 arguments", ErrScalarType)
		}
		tbl, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		col, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tblNorm := normalizePGIdentArg(tbl)
		colNorm := normalizePGIdentArg(col)
		if tblNorm == "" || colNorm == "" {
			return nullScalarValue(), nil
		}
		if r.catalogFuncs != nil {
			seqName, ok := r.catalogFuncs.SerialSequence(tblNorm, colNorm)
			if !ok || seqName == "" {
				return nullScalarValue(), nil
			}
			start := len(*arena)
			*arena = append(*arena, "public."...)
			*arena = append(*arena, seqName...)
			return arenaStringValue(arena, start), nil
		}
		start := len(*arena)
		*arena = append(*arena, "public."...)
		*arena = append(*arena, tblNorm...)
		*arena = append(*arena, '_')
		*arena = append(*arena, colNorm...)
		*arena = append(*arena, "_seq"...)
		return arenaStringValue(arena, start), nil
	case "pg_get_indexdef":
		if argc < 1 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: pg_get_indexdef requires 1 to 3 arguments", ErrScalarType)
		}
		oid, err := requireOIDOrInt64Arg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		colNo := 0
		if argc >= 2 {
			n, err := requireOIDOrInt64Arg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			colNo = int(n)
		}
		if argc == 3 {
			if _, err := requireBoolArg(name, r.values[argIdx[2]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		if r.catalogFuncs != nil {
			if def, ok := r.catalogFuncs.IndexDef(oid, colNo); ok {
				start := len(*arena)
				*arena = append(*arena, def...)
				return arenaStringValue(arena, start), nil
			}
		}
		return nullScalarValue(), nil
	case "pg_get_constraintdef":
		if argc != 1 && argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: pg_get_constraintdef requires 1 or 2 arguments", ErrScalarType)
		}
		oid, err := requireOIDOrInt64Arg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if argc == 2 {
			if _, err := requireBoolArg(name, r.values[argIdx[1]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		if r.catalogFuncs != nil {
			if def, ok := r.catalogFuncs.ConstraintDef(oid); ok {
				start := len(*arena)
				*arena = append(*arena, def...)
				return arenaStringValue(arena, start), nil
			}
		}
		return nullScalarValue(), nil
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
		return statementScalarValue{value: arenaIntScalar(arena, int64(len(s)))}, nil
	case "trim", "btrim":
		if argc == 1 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: strings.TrimSpace(s)}}, nil
		}
		if argc == 2 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			cut, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: strings.Trim(s, cut)}}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	case "ltrim":
		if argc == 1 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: trimLeftSpaceFast(s)}}, nil
		}
		if argc == 2 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			cut, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: strings.TrimLeft(s, cut)}}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	case "rtrim":
		if argc == 1 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: trimRightSpaceFast(s)}}, nil
		}
		if argc == 2 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			cut, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: strings.TrimRight(s, cut)}}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	case "replace":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: replace requires 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		oldS, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		newS, err := requireStringArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendReplaceAll(arena, s, oldS, newS, intermediate, intermediateCharge, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "substring", "substr":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 2 or 3 arguments", ErrScalarType, name)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		startF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		hasLen := argc == 3
		var nF float64
		if hasLen {
			nF, err = requireNumberArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if nF < 0 {
				return statementScalarValue{}, fmt.Errorf("%w: negative substring length", ErrScalarNumericRange)
			}
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: substrSlice(s, startF, hasLen, nF)}}, nil
	case "left":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: left requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: leftSlice(s, nF)}}, nil
	case "right":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: right requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: rightSlice(s, nF)}}, nil
	case "split_part":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: split_part requires 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		delim, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		fieldF, err := requireNumberArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		field := clampFloatToInt(fieldF)
		if field == 0 {
			return statementScalarValue{}, fmt.Errorf("%w: field position must not be zero", ErrScalarNumericRange)
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: splitPartSlice(s, delim, field)}}, nil
	case "strpos":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: strpos requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		sub, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		idx := strings.Index(s, sub)
		if idx < 0 {
			return statementScalarValue{value: arenaIntScalar(arena, 0)}, nil
		}
		pos := runeCountFast(s[:idx]) + 1
		return statementScalarValue{value: arenaIntScalar(arena, int64(pos))}, nil
	case "reverse":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendReverse(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "repeat":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: repeat requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if nF <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		if len(s) == 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		if nF > float64((1<<20)/len(s)) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		n := int(nF)
		if n <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		total := saturatedProduct(int64(n), int64(len(s)))
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, total, "scalar repeat workspace"); err != nil {
			return statementScalarValue{}, err
		}
		need := int(total)
		growScalarArena(arena, need)
		start := len(*arena)
		*arena = (*arena)[:start+need]
		dst := (*arena)[start : start+need]
		copied := copy(dst, s)
		for copied < need {
			copied += copy(dst[copied:], dst[:copied])
		}
		return arenaStringValue(arena, start), nil
	case "lpad", "rpad":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 2 or 3 arguments", ErrScalarType, name)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		fill := " "
		if argc == 3 {
			fill, err = requireStringArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		if nF <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		if nF > float64(1<<20) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		n := int(nF)
		if n <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		out, err := appendPad(arena, s, n, fill, name == "lpad", intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "initcap":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendInitcap(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "md5":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		sum := md5.Sum(byteview.Bytes(s))
		var hexBuf [32]byte
		hex.Encode(hexBuf[:], sum[:])
		start := len(*arena)
		*arena = append(*arena, hexBuf[:]...)
		return arenaStringValue(arena, start), nil
	case "ascii":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if s == "" {
			return statementScalarValue{value: arenaIntScalar(arena, 0)}, nil
		}
		ch, _ := utf8.DecodeRuneInString(s)
		return statementScalarValue{value: arenaIntScalar(arena, int64(ch))}, nil
	case "chr":
		nF, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		ch := utf8.RuneError
		if nF >= 0 && nF <= utf8.MaxRune {
			ch = rune(int(nF))
		}
		start := len(*arena)
		*arena = utf8.AppendRune(*arena, ch)
		return arenaStringValue(arena, start), nil
	case "pg_input_is_valid":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: pg_input_is_valid requires 2 arguments", ErrScalarType)
		}
		text, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		target, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		valid, err := pgInputIsValid(text, target, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindBool, bval: valid}}, nil
	case "starts_with":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: starts_with requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		pref, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindBool, bval: strings.HasPrefix(s, pref)}}, nil
	case "translate":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: translate requires 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		from, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		to, err := requireStringArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendTranslate(arena, s, from, to, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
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
			v, err := checkIntegerRange(node, v)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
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
	case "ceil", "ceiling":
		if argc == 1 {
			if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
		}
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Ceil(n))}, nil
	case "floor":
		if argc == 1 {
			if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
		}
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Floor(n))}, nil
	case "round":
		if argc == 1 {
			arg0 := r.values[argIdx[0]]
			if arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
			n, err := requireNumberArg(name, arg0)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, math.Round(n))}, nil
		}
		if argc == 2 {
			n, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			scale, err := requireNumberArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			res, err := roundOrTruncScale(n, scale, true)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: round takes 1 or 2 arguments", ErrScalarType)
	case "trunc":
		if argc == 1 {
			arg0 := r.values[argIdx[0]]
			if arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
			n, err := requireNumberArg(name, arg0)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, math.Trunc(n))}, nil
		}
		if argc == 2 {
			n, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			scale, err := requireNumberArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			res, err := roundOrTruncScale(n, scale, false)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: trunc takes 1 or 2 arguments", ErrScalarType)
	case "power", "pow":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
		}
		a, err := requireNumberArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		b, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		res := math.Pow(a, b)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	case "sqrt":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if n < 0 {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Sqrt(n))}, nil
	case "mod":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: mod requires 2 arguments", ErrScalarType)
		}
		arg0, arg1 := r.values[argIdx[0]], r.values[argIdx[1]]
		if arg0.value.kind == kindNumber && arg0.value.isInt && arg1.value.kind == kindNumber && arg1.value.isInt {
			if arg1.value.ival == 0 {
				return statementScalarValue{}, ErrScalarDivisionByZero
			}
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival % arg1.value.ival}}, nil
		}
		a, err := requireNumberArg(name, arg0)
		if err != nil {
			return statementScalarValue{}, err
		}
		b, err := requireNumberArg(name, arg1)
		if err != nil {
			return statementScalarValue{}, err
		}
		if b == 0 {
			return statementScalarValue{}, ErrScalarDivisionByZero
		}
		res := math.Mod(a, b)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	case "sign":
		if argc == 1 {
			if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
				var out int64
				if arg0.value.ival > 0 {
					out = 1
				} else if arg0.value.ival < 0 {
					out = -1
				}
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: out}}, nil
			}
		}
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		var out int64
		if n > 0 {
			out = 1
		} else if n < 0 {
			out = -1
		}
		return statementScalarValue{value: arenaIntScalar(arena, out)}, nil
	case "ln":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if n <= 0 {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		res := math.Log(n)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	case "log", "log10":
		if argc == 1 {
			n, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if n <= 0 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			res := math.Log10(n)
			if math.IsNaN(res) || math.IsInf(res, 0) {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		if argc == 2 && name == "log" {
			base, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			val, err := requireNumberArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if base <= 0 || base == 1 || val <= 0 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			res := math.Log(val) / math.Log(base)
			if math.IsNaN(res) || math.IsInf(res, 0) {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s invalid argument count", ErrScalarType, name)
	case "exp":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		res := math.Exp(n)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	case "to_timestamp":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: to_timestamp takes 1 argument, seconds since 1970-01-01 00:00:00 UTC; to_timestamp(text, text) is not supported", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() {
			return nullScalarValue(), nil
		}
		secs, err := requireNumberArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tm, err := timestampFromEpochSeconds(secs)
		if err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = appendCanonicalTimestampUTC(*arena, tm)
		return arenaStringValue(arena, start), nil
	case "date_trunc":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: date_trunc requires 2 arguments", ErrScalarType)
		}
		field, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tsStr, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tm, err := parseFlexibleTimestamp(tsStr)
		infinite, isInfinite := "", false
		if err != nil {
			if infinite, isInfinite = sqlast.InfiniteTimestamp(tsStr); !isInfinite {
				return statementScalarValue{}, fmt.Errorf("%w: %v", ErrScalarInvalidText, err)
			}
		}
		tm = tm.UTC()
		var trunc time.Time
		switch {
		case strings.EqualFold(field, "year"):
			trunc = time.Date(tm.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
		case strings.EqualFold(field, "month"):
			trunc = time.Date(tm.Year(), tm.Month(), 1, 0, 0, 0, 0, time.UTC)
		case strings.EqualFold(field, "day"):
			trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), 0, 0, 0, 0, time.UTC)
		case strings.EqualFold(field, "hour"):
			trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), tm.Hour(), 0, 0, 0, time.UTC)
		case strings.EqualFold(field, "minute"):
			trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), tm.Hour(), tm.Minute(), 0, 0, time.UTC)
		case strings.EqualFold(field, "second"):
			trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), tm.Hour(), tm.Minute(), tm.Second(), 0, time.UTC)
		default:
			return statementScalarValue{}, fmt.Errorf("%w: unsupported date_trunc field %q", ErrScalarInvalidText, field)
		}
		if isInfinite {
			return statementScalarValue{value: scalar{kind: kindString, sval: infinite}}, nil
		}
		start := len(*arena)
		*arena = appendCanonicalTimestampUTC(*arena, trunc)
		return arenaStringValue(arena, start), nil
	case "extract":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: extract requires 2 arguments", ErrScalarType)
		}
		field, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tsStr, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tm, err := parseFlexibleTimestamp(tsStr)
		if err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: %v", ErrScalarInvalidText, err)
		}
		tm = tm.UTC()
		switch {
		case strings.EqualFold(field, "year"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Year())}}, nil
		case strings.EqualFold(field, "month"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Month())}}, nil
		case strings.EqualFold(field, "day"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Day())}}, nil
		case strings.EqualFold(field, "hour"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Hour())}}, nil
		case strings.EqualFold(field, "minute"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Minute())}}, nil
		case strings.EqualFold(field, "second"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Second())}}, nil
		case strings.EqualFold(field, "dow"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Weekday())}}, nil
		case strings.EqualFold(field, "doy"):
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.YearDay())}}, nil
		case strings.EqualFold(field, "epoch"):
			out := float64(tm.Unix()) + float64(tm.Nanosecond())/1e9
			return statementScalarValue{value: arenaFloatScalar(arena, out)}, nil
		default:
			return statementScalarValue{}, fmt.Errorf("%w: unsupported extract field %q", ErrScalarInvalidText, field)
		}
	case "json_array_length", "jsonb_array_length":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		raw := scalarJSONBytes(r.values[argIdx[0]], arena)
		var count int64
		if err := vibejson.EachArray(raw, func(_ int, _ vibejson.RawValue) error {
			count++
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: %s expects a JSON array", ErrScalarType, name)
		}
		return statementScalarValue{value: arenaIntScalar(arena, count)}, nil
	case "array_dims", "array_length", "array_lower", "array_ndims", "array_upper", "cardinality":
		var shape sqlArrayShape
		var dim int
		if name == "array_length" || name == "array_lower" || name == "array_upper" {
			if argc != 2 {
				return statementScalarValue{}, fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
			}
			d, err := requireInt64Arg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if d < 1 || d > int64(len(shape.lengths)) {
				return nullScalarValue(), nil
			}
			dim = int(d)
		} else if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		raw, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar array workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		if err := shape.walk(raw, 0, cancel, nil); err != nil {
			return statementScalarValue{}, err
		}
		if name == "cardinality" {
			return statementScalarValue{value: arenaIntScalar(arena, shape.cardinality)}, nil
		}
		if shape.cardinality == 0 || dim > shape.rank {
			return nullScalarValue(), nil
		}
		// JSON arrays carry no explicit lower bounds. SQL uses one-based
		// indexing, so each upper bound equals its dimension's length.
		switch name {
		case "array_dims":
			lengths := shape.lengths[:shape.rank]
			size := 0
			for _, n := range lengths {
				size += 4 + intDigits64(n) // [1:n]
			}
			if err := reserveScalarArena(intermediate, intermediateCharge, arena, int64(size), "scalar array_dims workspace"); err != nil {
				return statementScalarValue{}, err
			}
			start := len(*arena)
			for _, n := range lengths {
				*arena = append(*arena, '[', '1', ':')
				*arena = strconv.AppendInt(*arena, n, 10)
				*arena = append(*arena, ']')
			}
			return arenaStringValue(arena, start), nil
		case "array_ndims":
			return statementScalarValue{value: arenaIntScalar(arena, int64(shape.rank))}, nil
		case "array_lower":
			return statementScalarValue{value: arenaIntScalar(arena, 1)}, nil
		default: // array_length, array_upper
			return statementScalarValue{value: arenaIntScalar(arena, shape.lengths[dim-1])}, nil
		}
	case "array_to_string":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: array_to_string takes 2 or 3 arguments", ErrScalarType)
		}
		delim, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		hasNullStr := argc == 3 && !r.values[argIdx[2]].isNull()
		nullStr := ""
		if hasNullStr {
			nullStr, err = requireStringArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		raw, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar array_to_string workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		wrote := false
		var shape sqlArrayShape
		if err := shape.walk(raw, 0, cancel, func(elem vibejson.RawValue) error {
			if elem.IsNull() {
				if !hasNullStr {
					return nil
				}
				add := int64(len(nullStr))
				if wrote {
					add = saturatedBytes(add, int64(len(delim)))
				}
				if err := reserveScalarArena(intermediate, intermediateCharge, arena, add, "scalar array_to_string workspace"); err != nil {
					return err
				}
				if wrote {
					*arena = append(*arena, delim...)
				}
				*arena = append(*arena, nullStr...)
				wrote = true
				return nil
			}
			elemBytes := elem.Bytes()
			add := int64(len(elemBytes))
			if wrote {
				add = saturatedBytes(add, int64(len(delim)))
			}
			if err := reserveScalarArena(intermediate, intermediateCharge, arena, add, "scalar array_to_string workspace"); err != nil {
				return err
			}
			if wrote {
				*arena = append(*arena, delim...)
			}
			if elem.Kind() == document.String {
				var ok bool
				var decErr error
				*arena, ok, decErr = elem.AppendText(*arena)
				if !ok || decErr != nil {
					*arena = append(*arena, elemBytes...)
				}
			} else {
				*arena = append(*arena, elemBytes...)
			}
			wrote = true
			return nil
		}); err != nil {
			return statementScalarValue{}, err
		}
		return arenaStringValue(arena, start), nil
	case "string_to_array":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: string_to_array takes 2 or 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		byRune := r.values[argIdx[1]].isNull()
		hasMarker := argc == 3 && !r.values[argIdx[2]].isNull()
		var delim, marker string
		if !byRune {
			delim, err = requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		if hasMarker {
			marker, err = requireStringArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, 2, "scalar string_to_array workspace"); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = append(*arena, '[')
		// Empty input has no fields. A trailing delimiter adds an empty field.
		rem := s
		for iter, more := 0, s != ""; more; iter++ {
			if err := cancellationCheckpoint(cancel, iter); err != nil {
				return statementScalarValue{}, err
			}
			var part string
			switch {
			case byRune:
				_, size := utf8.DecodeRuneInString(rem)
				part, rem = rem[:size], rem[size:]
				more = rem != ""
			case delim == "":
				part, more = rem, false
			default:
				part, rem, more = strings.Cut(rem, delim)
			}
			isNull := hasMarker && part == marker
			add := int64(4)
			if !isNull {
				add = jsonStringEncodedLen(part)
			}
			if iter != 0 {
				add = saturatedBytes(add, 1)
			}
			if err := reserveScalarArena(intermediate, intermediateCharge, arena, add, "scalar string_to_array workspace"); err != nil {
				return statementScalarValue{}, err
			}
			if iter != 0 {
				*arena = append(*arena, ',')
			}
			if isNull {
				*arena = append(*arena, "null"...)
			} else {
				*arena = appendJSONString(*arena, part)
			}
		}
		*arena = append(*arena, ']')
		return arenaJSONValue(arena, start), nil
	case "json_extract_path", "jsonb_extract_path", "json_extract_path_text", "jsonb_extract_path_text":
		if argc < 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires at least 1 argument", ErrScalarType, name)
		}
		rawBytes, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar json_extract_path workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		raw := trimASCIIBytes(rawBytes)
		if !vibejson.Valid(raw) {
			return nullScalarValue(), nil
		}
		cur := vibejson.RawValue{Src: raw}
		for _, pathIdx := range argIdx[1:] {
			key, err := requireStringArg(name, r.values[pathIdx])
			if err != nil {
				return statementScalarValue{}, err
			}
			switch cur.Kind() {
			case document.Object:
				var next vibejson.RawValue
				found := false
				if err := vibejson.EachObject(cur.Bytes(), func(k string, v vibejson.RawValue) error {
					if k == key {
						next = v
						found = true
					}
					return nil
				}); err != nil || !found {
					return nullScalarValue(), nil
				}
				cur = next
			case document.Array:
				idx, ok := parseASCIIInt(key)
				if !ok || idx < 0 {
					return nullScalarValue(), nil
				}
				var next vibejson.RawValue
				found := false
				if err := vibejson.EachArray(cur.Bytes(), func(i int, v vibejson.RawValue) error {
					if i == idx {
						next = v
						found = true
					}
					return nil
				}); err != nil || !found {
					return nullScalarValue(), nil
				}
				cur = next
			default:
				return nullScalarValue(), nil
			}
		}
		if cur.IsNull() {
			return nullScalarValue(), nil
		}
		if strings.HasSuffix(name, "_text") {
			if cur.Kind() == document.String {
				if content, clean := cur.StringBytes(); clean {
					return statementScalarValue{value: scalar{kind: kindString, sval: byteview.String(content)}}, nil
				}
				curBytes := cur.Bytes()
				if err := reserveScalarArena(intermediate, intermediateCharge, arena, int64(len(curBytes)), "scalar json_extract_path workspace"); err != nil {
					return statementScalarValue{}, err
				}
				start := len(*arena)
				var ok bool
				var err error
				*arena, ok, err = cur.AppendText(*arena)
				if !ok || err != nil {
					*arena = append(*arena, curBytes...)
				}
				return arenaStringValue(arena, start), nil
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: byteview.String(cur.Bytes())}}, nil
		}
		curBytes := cur.Bytes()
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, int64(len(curBytes)), "scalar json_extract_path workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, len(curBytes))
		start := len(*arena)
		*arena = append(*arena, curBytes...)
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar json_extract_path workspace")
	case "json_strip_nulls", "jsonb_strip_nulls":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		rawBytes, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar json_strip_nulls workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		raw := trimASCIIBytes(rawBytes)
		if err := vibejson.Validate(raw); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		if err := appendStripJSONNulls(arena, vibejson.RawValue{Src: raw}, intermediate, intermediateCharge, cancel); err != nil {
			return statementScalarValue{}, err
		}
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar json_strip_nulls workspace")
	case "jsonb_pretty":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: jsonb_pretty requires 1 argument", ErrScalarType)
		}
		raw, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar jsonb_pretty workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		if err := vibejson.Validate(raw); err != nil {
			return statementScalarValue{}, err
		}
		need := jsonPrettyUpperBound(raw)
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar jsonb_pretty workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena, err = vibejson.AppendIndent(*arena, raw, "", "    ")
		if err != nil {
			return statementScalarValue{}, err
		}
		return arenaStringValue(arena, start), nil
	case "jsonb_set", "json_set":
		if argc < 3 || argc > 4 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 3 or 4 arguments", ErrScalarType, name)
		}
		targetRaw, err := scalarJSONSetTarget(r.values[argIdx[0]], arena, intermediate, intermediateCharge)
		if err != nil {
			if isScalarControlErr(err) {
				return statementScalarValue{}, err
			}
			return statementScalarValue{}, fmt.Errorf("%w: %s target is not valid JSON", ErrScalarType, name)
		}
		pathStr, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		var pathBuf [16]string
		segments, err := parsePGJSONPathInto(pathStr, pathBuf[:0], arena, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		newValRaw, err := scalarJSONSetValue(r.values[argIdx[2]], arena, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		createMissing := true
		if argc == 4 && r.values[argIdx[3]].value.kind == kindBool {
			createMissing = r.values[argIdx[3]].value.bval
		}
		start := len(*arena)
		if err := appendJSONSetPath(arena, vibejson.RawValue{Src: targetRaw}, segments, newValRaw, createMissing, intermediate, intermediateCharge, cancel); err != nil {
			return statementScalarValue{}, err
		}
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar jsonb_set workspace")
	case "regexp_like", "regexp_count", "regexp_substr":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 2 or 3 arguments", ErrScalarType, name)
		}
		src, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		cr := node.compiledRegex
		if cr == nil {
			cr = node.boundRegex
		}
		if cr == nil {
			pat, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			flags := ""
			if argc == 3 {
				flags, err = requireStringArg(name, r.values[argIdx[2]])
				if err != nil {
					return statementScalarValue{}, err
				}
			}
			cr, err = cachedCompiledPGRegexp(pat, flags)
			if err != nil {
				return statementScalarValue{}, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
			}
		}
		switch name {
		case "regexp_like":
			return statementScalarValue{value: scalar{kind: kindBool, bval: cr.re.MatchString(src)}}, nil
		case "regexp_count":
			count, err := regexpCount(cr, src, cancel)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaIntScalar(arena, count)}, nil
		default:
			b := byteview.Bytes(src)
			if len(b) == 0 {
				b = emptyNonNilBytes
			}
			m := cr.re.Find(b)
			if m == nil {
				return nullScalarValue(), nil
			}
			if len(m) == 0 {
				return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: byteview.String(m)}}, nil
		}
	case "similar_to_escape":
		// PostgreSQL's similar_to_escape(pattern [, escape]): strict, so a
		// NULL pattern or escape yields NULL (handled by the caller's strict
		// NULL short-circuit); one argument selects the default backslash.
		if argc < 1 || argc > 2 {
			return statementScalarValue{}, fmt.Errorf("%w: similar_to_escape takes 1 or 2 arguments", ErrScalarType)
		}
		pat, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		esc := ""
		if argc == 2 {
			if esc, err = requireStringArg(name, r.values[argIdx[1]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		need := int64(len(pat))*4 + 16
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar similar_to_escape workspace"); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		out, err := sqlast.AppendSimilarToRegex(*arena, pat, esc, argc == 2)
		if err != nil {
			return statementScalarValue{}, err
		}
		*arena = out
		return arenaStringValue(arena, start), nil
	case "regexp_replace":
		if argc < 3 || argc > 4 {
			return statementScalarValue{}, fmt.Errorf("%w: regexp_replace takes 3 or 4 arguments", ErrScalarType)
		}
		src, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		repl, err := requireStringArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		cr := node.compiledRegex
		if cr == nil {
			cr = node.boundRegex
		}
		flags := ""
		if cr != nil {
			if argc == 4 {
				flags = r.values[argIdx[3]].value.sval
			}
		} else {
			pat, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if argc == 4 {
				flags, err = requireStringArg(name, r.values[argIdx[3]])
				if err != nil {
					return statementScalarValue{}, err
				}
			}
			cr, err = cachedCompiledPGRegexp(pat, flags)
			if err != nil {
				return statementScalarValue{}, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
			}
		}
		global := strings.ContainsRune(flags, 'g')
		out, err := appendRegexpReplace(arena, cr, src, repl, global, intermediate, intermediateCharge, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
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
		if err := reserveScalarArena(intermediate, charge, arena, rawLen, resource); err != nil {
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

func reserveScalarArena(
	intermediate *intermediateBudget,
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
	if intermediate.limit < 0 && intermediate.node.res == nil && total > maxUnboundedScalarEvalArenaBytes {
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

func scalarDisplayJSONStringLen(v statementScalarValue) int64 {
	switch v.value.kind {
	case kindString:
		return jsonStringEncodedLen(v.value.sval)
	case kindBool:
		if v.value.bval {
			return 6 // "true"
		}
		return 7 // "false"
	case kindNumber:
		if len(v.value.num) == 0 && v.value.isInt {
			return intDisplayLen(v.value.ival) + 2
		}
		return saturatedBytes(int64(len(v.value.num)), 2)
	default:
		if v.direct || v.exact {
			if len(v.cell.raw) != 0 {
				return jsonStringEncodedLen(byteview.String(v.cell.raw))
			}
			var buf [64]byte
			b := v.cell.AppendJSON(buf[:0])
			return jsonStringEncodedLen(byteview.String(b))
		}
		return 2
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
	if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
		return nil, err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	*arena = appendScalarJSON(*arena, v)
	return (*arena)[start:len(*arena):len(*arena)], nil
}

// jsonPrettyUpperBound computes a tight upper bound on the byte length of
// vibejson.AppendIndent(dst, raw, "", "    ") without allocating.
func jsonPrettyUpperBound(raw []byte) int64 {
	total := int64(len(raw))
	var depth int64
	inString := false
	escaped := false
	for _, b := range raw {
		if inString {
			if escaped {
				escaped = false
			} else if b == '\\' {
				escaped = true
			} else if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			total = saturatedBytes(total, saturatedBytes(1, saturatedProduct(depth, 4)))
		case ',':
			total = saturatedBytes(total, saturatedBytes(1, saturatedProduct(depth, 4)))
		case ':':
			total = saturatedBytes(total, 1)
		case '}', ']':
			if depth > 0 {
				depth--
			}
			total = saturatedBytes(total, saturatedBytes(1, saturatedProduct(depth, 4)))
		}
	}
	return total
}

func regexpCount(cr *compiledPGRegexp, src string, cancel *CancelFlag) (int64, error) {
	re := cr.re
	if !cr.hasLeftAnchor {
		if prefix, complete := re.LiteralPrefix(); complete {
			if prefix == "" {
				return int64(runeCountFast(src) + 1), nil
			}
			return int64(strings.Count(src, prefix)), nil
		}
		var count int64
		pos := 0
		prevMatchEnd := -1
		iter := 0
		for pos <= len(src) {
			if err := cancellationCheckpoint(cancel, iter); err != nil {
				return 0, err
			}
			iter++
			loc := re.FindStringIndex(src[pos:])
			if loc == nil {
				break
			}
			m0 := pos + loc[0]
			m1 := pos + loc[1]
			accept := true
			if m1 == pos {
				if m0 == prevMatchEnd {
					accept = false
				}
				if pos < len(src) {
					_, width := utf8.DecodeRuneInString(src[pos:])
					pos += width
				} else {
					pos = len(src) + 1
				}
			} else {
				pos = m1
			}
			prevMatchEnd = m1
			if accept {
				count++
			}
		}
		return count, nil
	}
	if cr.beginTextOnly {
		if re.MatchString(src) {
			return 1, nil
		}
		return 0, nil
	}
	return int64(len(re.FindAllStringIndex(src, -1))), nil
}

func extractRegexpExpandName(str string) (name string, num int, rest string, ok bool) {
	if str == "" {
		return "", 0, "", false
	}
	brace := false
	if str[0] == '{' {
		brace = true
		str = str[1:]
	}
	i := 0
	for i < len(str) {
		r, size := utf8.DecodeRuneInString(str[i:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			break
		}
		i += size
	}
	if i == 0 {
		return "", 0, "", false
	}
	name = str[:i]
	if brace {
		if i >= len(str) || str[i] != '}' {
			return "", 0, "", false
		}
		i++
	}
	num = 0
	for j := 0; j < len(name); j++ {
		if name[j] < '0' || name[j] > '9' || num >= 1e8 {
			num = -1
			break
		}
		num = num*10 + int(name[j]) - '0'
	}
	if name[0] == '0' && len(name) > 1 {
		num = -1
	}
	return name, num, str[i:], true
}

func regexpExpandLen(re *regexp.Regexp, template string, match []int) int64 {
	var total int64
	for len(template) > 0 {
		before, after, ok := strings.Cut(template, "$")
		if !ok {
			total = saturatedBytes(total, int64(len(template)))
			break
		}
		total = saturatedBytes(total, int64(len(before)))
		template = after
		if template != "" && template[0] == '$' {
			total = saturatedBytes(total, 1)
			template = template[1:]
			continue
		}
		name, num, rest, ok := extractRegexpExpandName(template)
		if !ok {
			total = saturatedBytes(total, 1)
			continue
		}
		template = rest
		if num >= 0 {
			if 2*num+1 < len(match) && match[2*num] >= 0 {
				total = saturatedBytes(total, int64(match[2*num+1]-match[2*num]))
			}
		} else if idx := re.SubexpIndex(name); idx >= 0 && 2*idx+1 < len(match) && match[2*idx] >= 0 {
			total = saturatedBytes(total, int64(match[2*idx+1]-match[2*idx]))
		}
	}
	return total
}

func appendRegexpReplace(
	arena *[]byte,
	cr *compiledPGRegexp,
	src, repl string,
	global bool,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) (string, error) {
	const resource = "scalar regexp_replace workspace"
	re := cr.re
	hasExpand := strings.IndexByte(repl, '$') >= 0
	if !global || cr.beginTextOnly {
		if !hasExpand {
			loc := re.FindStringIndex(src)
			if loc == nil {
				return src, nil
			}
			need := saturatedBytes(saturatedBytes(int64(loc[0]), int64(len(repl))), int64(len(src)-loc[1]))
			if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, src[:loc[0]]...)
			*arena = append(*arena, repl...)
			*arena = append(*arena, src[loc[1]:]...)
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		loc := re.FindStringSubmatchIndex(src)
		if loc == nil {
			return src, nil
		}
		expanded := regexpExpandLen(re, repl, loc)
		need := saturatedBytes(saturatedBytes(int64(loc[0]), expanded), int64(len(src)-loc[1]))
		if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, src[:loc[0]]...)
		*arena = re.ExpandString(*arena, repl, src, loc)
		*arena = append(*arena, src[loc[1]:]...)
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}

	if !cr.hasLeftAnchor {
		if !hasExpand {
			if prefix, complete := re.LiteralPrefix(); complete {
				return appendReplaceAll(arena, src, prefix, repl, intermediate, charge, cancel)
			}
		}
		var loc []int
		if !hasExpand {
			loc = re.FindStringIndex(src)
		} else {
			loc = re.FindStringSubmatchIndex(src)
		}
		if loc == nil {
			return src, nil
		}
		start := len(*arena)
		lastMatchEnd := 0
		searchPos := 0
		iter := 0
		for {
			if iter > 0 {
				if err := cancellationCheckpoint(cancel, iter); err != nil {
					return "", err
				}
				if searchPos > len(src) {
					break
				}
				if !hasExpand {
					loc = re.FindStringIndex(src[searchPos:])
				} else {
					loc = re.FindStringSubmatchIndex(src[searchPos:])
				}
				if loc == nil {
					break
				}
				for j := range loc {
					if loc[j] >= 0 {
						loc[j] += searchPos
					}
				}
			}
			iter++
			a0, a1 := loc[0], loc[1]
			unmatched := int64(a0 - lastMatchEnd)
			var replLen int64
			doReplace := a1 > lastMatchEnd || a0 == 0
			if doReplace {
				if !hasExpand {
					replLen = int64(len(repl))
				} else {
					replLen = regexpExpandLen(re, repl, loc)
				}
			}
			if err := reserveScalarArena(intermediate, charge, arena, saturatedBytes(unmatched, replLen), resource); err != nil {
				return "", err
			}
			*arena = append(*arena, src[lastMatchEnd:a0]...)
			if doReplace {
				if !hasExpand {
					*arena = append(*arena, repl...)
				} else {
					*arena = re.ExpandString(*arena, repl, src, loc)
				}
			}
			lastMatchEnd = a1
			_, width := utf8.DecodeRuneInString(src[searchPos:])
			if searchPos+width > a1 {
				searchPos += width
			} else if searchPos+1 > a1 {
				searchPos++
			} else {
				searchPos = a1
			}
		}
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(src)-lastMatchEnd), resource); err != nil {
			return "", err
		}
		*arena = append(*arena, src[lastMatchEnd:]...)
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}

	// Left-context anchored global pattern ((?m)^, \b, \B, a|^b).
	if !re.MatchString(src) {
		return src, nil
	}
	maxMatches := -1
	if !hasExpand && len(repl) > 0 {
		rem := intermediate.remaining()
		if rem >= 0 {
			limitMatches := rem/int64(len(repl)) + 2
			if limitMatches < int64(math.MaxInt) {
				maxMatches = int(limitMatches)
			}
		}
	}
	var locs [][]int
	if !hasExpand {
		locs = re.FindAllStringIndex(src, maxMatches)
	} else {
		locs = re.FindAllStringSubmatchIndex(src, maxMatches)
	}
	if len(locs) == 0 {
		return src, nil
	}
	var total int64
	lastEnd := 0
	for i, loc := range locs {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return "", err
		}
		total = saturatedBytes(total, int64(loc[0]-lastEnd))
		if !hasExpand {
			total = saturatedBytes(total, int64(len(repl)))
		} else {
			total = saturatedBytes(total, regexpExpandLen(re, repl, loc))
		}
		lastEnd = loc[1]
	}
	total = saturatedBytes(total, int64(len(src)-lastEnd))
	if err := reserveScalarArena(intermediate, charge, arena, total, resource); err != nil {
		return "", err
	}
	growScalarArena(arena, int(total))
	start := len(*arena)
	lastEnd = 0
	for _, loc := range locs {
		*arena = append(*arena, src[lastEnd:loc[0]]...)
		if !hasExpand {
			*arena = append(*arena, repl...)
		} else {
			*arena = re.ExpandString(*arena, repl, src, loc)
		}
		lastEnd = loc[1]
	}
	*arena = append(*arena, src[lastEnd:]...)
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendUUID(dst []byte, u [16]byte) []byte {
	const hexDigits = "0123456789abcdef"
	var buf [36]byte
	pos := 0
	for i, b := range u {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			buf[pos] = '-'
			pos++
		}
		buf[pos] = hexDigits[b>>4]
		buf[pos+1] = hexDigits[b&0x0f]
		pos += 2
	}
	return append(dst, buf[:]...)
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func runeCountFast(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return i + utf8.RuneCountInString(s[i:])
		}
	}
	return len(s)
}

func appendLower(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	needsChange := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			need := int64(i)
			for j := i; j < len(s); {
				b := s[j]
				if b < utf8.RuneSelf {
					need++
					j++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[j:])
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToLower(ch))))
				j += size
			}
			if err := reserveScalarArena(intermediate, charge, arena, need, "scalar lower workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, s[:i]...)
			if needsChange {
				dst := (*arena)[start : start+i]
				for j := range dst {
					if dst[j] >= 'A' && dst[j] <= 'Z' {
						dst[j] += 'a' - 'A'
					}
				}
			}
			for i < len(s) {
				b := s[i]
				if b < utf8.RuneSelf {
					if b >= 'A' && b <= 'Z' {
						b += 'a' - 'A'
					}
					*arena = append(*arena, b)
					i++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[i:])
				*arena = utf8.AppendRune(*arena, unicode.ToLower(ch))
				i += size
			}
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		if c >= 'A' && c <= 'Z' {
			needsChange = true
		}
	}
	if !needsChange {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar lower workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	*arena = append(*arena, s...)
	dst := (*arena)[start:len(*arena)]
	for i := range dst {
		if dst[i] >= 'A' && dst[i] <= 'Z' {
			dst[i] += 'a' - 'A'
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendUpper(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	needsChange := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			need := int64(i)
			for j := i; j < len(s); {
				b := s[j]
				if b < utf8.RuneSelf {
					need++
					j++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[j:])
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToUpper(ch))))
				j += size
			}
			if err := reserveScalarArena(intermediate, charge, arena, need, "scalar upper workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, s[:i]...)
			if needsChange {
				dst := (*arena)[start : start+i]
				for j := range dst {
					if dst[j] >= 'a' && dst[j] <= 'z' {
						dst[j] -= 'a' - 'A'
					}
				}
			}
			for i < len(s) {
				b := s[i]
				if b < utf8.RuneSelf {
					if b >= 'a' && b <= 'z' {
						b -= 'a' - 'A'
					}
					*arena = append(*arena, b)
					i++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[i:])
				*arena = utf8.AppendRune(*arena, unicode.ToUpper(ch))
				i += size
			}
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		if c >= 'a' && c <= 'z' {
			needsChange = true
		}
	}
	if !needsChange {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar upper workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	*arena = append(*arena, s...)
	dst := (*arena)[start:len(*arena)]
	for i := range dst {
		if dst[i] >= 'a' && dst[i] <= 'z' {
			dst[i] -= 'a' - 'A'
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

func trimLeftSpaceFast(s string) string {
	i := 0
	for i < len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return strings.TrimLeftFunc(s[i:], unicode.IsSpace)
		}
		if !isASCIISpace(c) {
			return s[i:]
		}
		i++
	}
	return ""
}

func trimRightSpaceFast(s string) string {
	i := len(s)
	for i > 0 {
		c := s[i-1]
		if c >= utf8.RuneSelf {
			return strings.TrimRightFunc(s[:i], unicode.IsSpace)
		}
		if !isASCIISpace(c) {
			return s[:i]
		}
		i--
	}
	return ""
}

func appendReplaceAll(
	arena *[]byte,
	s, oldS, newS string,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) (string, error) {
	if oldS == newS {
		return s, nil
	}
	if oldS == "" {
		runes := int64(runeCountFast(s))
		need := saturatedBytes(int64(len(s)), saturatedProduct(saturatedBytes(runes, 1), int64(len(newS))))
		if err := reserveScalarArena(intermediate, charge, arena, need, "scalar replace workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, newS...)
		iter := 0
		for i := 0; i < len(s); {
			if err := cancellationCheckpoint(cancel, iter); err != nil {
				return "", err
			}
			iter++
			_, size := utf8.DecodeRuneInString(s[i:])
			*arena = append(*arena, s[i:i+size]...)
			*arena = append(*arena, newS...)
			i += size
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	idx := strings.Index(s, oldS)
	if idx < 0 {
		return s, nil
	}
	count := int64(strings.Count(s[idx:], oldS))
	var need int64
	if len(newS) >= len(oldS) {
		need = saturatedBytes(int64(len(s)), saturatedProduct(count, int64(len(newS)-len(oldS))))
	} else {
		need = int64(len(s)) - count*int64(len(oldS)-len(newS))
	}
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar replace workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	pos := 0
	iter := 0
	for {
		if err := cancellationCheckpoint(cancel, iter); err != nil {
			return "", err
		}
		iter++
		*arena = append(*arena, s[pos:pos+idx]...)
		*arena = append(*arena, newS...)
		pos += idx + len(oldS)
		idx = strings.Index(s[pos:], oldS)
		if idx < 0 {
			*arena = append(*arena, s[pos:]...)
			break
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func clampFloatToInt(f float64) int {
	if f >= float64(math.MaxInt32) {
		return math.MaxInt32
	}
	if f <= float64(math.MinInt32) {
		return math.MinInt32
	}
	return int(f)
}

func substrSlice(s string, startF float64, hasLen bool, nF float64) string {
	if s == "" {
		return ""
	}
	start := 0
	if startF > 1 {
		if startF > float64(len(s))+1 {
			return ""
		}
		start = int(startF) - 1
	}
	maxLen := len(s)
	limit := maxLen
	if hasLen {
		if nF <= 0 {
			return ""
		}
		if nF < float64(maxLen) {
			limit = int(nF)
		}
	}
	if isASCII(s) {
		if start >= len(s) {
			return ""
		}
		end := len(s)
		if hasLen && start+limit < end {
			end = start + limit
		}
		return s[start:end]
	}
	runeIdx := 0
	byteStart := -1
	byteEnd := len(s)
	targetEnd := -1
	if hasLen {
		targetEnd = start + limit
	}
	for i := 0; i < len(s); {
		if runeIdx == start {
			byteStart = i
		}
		if targetEnd >= 0 && runeIdx == targetEnd {
			byteEnd = i
			break
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
		runeIdx++
	}
	if byteStart < 0 {
		return ""
	}
	return s[byteStart:byteEnd]
}

func leftSlice(s string, nF float64) string {
	if s == "" {
		return ""
	}
	if isASCII(s) {
		n := clampFloatToInt(nF)
		if n < 0 {
			n = len(s) + n
		}
		if n <= 0 {
			return ""
		}
		if n >= len(s) {
			return s
		}
		return s[:n]
	}
	n := clampFloatToInt(nF)
	if n < 0 {
		n = utf8.RuneCountInString(s) + n
	}
	if n <= 0 {
		return ""
	}
	count := 0
	for i := 0; i < len(s); {
		if count == n {
			return s[:i]
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
		count++
	}
	return s
}

func rightSlice(s string, nF float64) string {
	if s == "" {
		return ""
	}
	if isASCII(s) {
		n := clampFloatToInt(nF)
		if n < 0 {
			n = len(s) + n
		}
		if n <= 0 {
			return ""
		}
		if n >= len(s) {
			return s
		}
		return s[len(s)-n:]
	}
	n := clampFloatToInt(nF)
	if n < 0 {
		n = utf8.RuneCountInString(s) + n
	}
	if n <= 0 {
		return ""
	}
	count := 0
	for i := len(s); i > 0; {
		if count == n {
			return s[i:]
		}
		_, size := utf8.DecodeLastRuneInString(s[:i])
		i -= size
		count++
	}
	return s
}

func splitPartSlice(s, delim string, field int) string {
	if delim == "" {
		total := runeCountFast(s)
		if field < 0 {
			field = total + field + 1
		}
		if field < 1 || field > total {
			return ""
		}
		if isASCII(s) {
			return s[field-1 : field]
		}
		idx := 1
		for i := 0; i < len(s); {
			_, size := utf8.DecodeRuneInString(s[i:])
			if idx == field {
				return s[i : i+size]
			}
			i += size
			idx++
		}
		return ""
	}
	if field < 0 {
		total := strings.Count(s, delim) + 1
		field = total + field + 1
		if field < 1 || field > total {
			return ""
		}
	}
	part := 1
	rem := s
	for {
		idx := strings.Index(rem, delim)
		if idx < 0 {
			if part == field {
				return rem
			}
			return ""
		}
		if part == field {
			return rem[:idx]
		}
		rem = rem[idx+len(delim):]
		part++
	}
}

func appendReverse(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if len(s) <= 1 {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar reverse workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	if isASCII(s) {
		*arena = append(*arena, s...)
		dst := (*arena)[start:len(*arena)]
		for i, j := 0, len(dst)-1; i < j; i, j = i+1, j-1 {
			dst[i], dst[j] = dst[j], dst[i]
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	for i := len(s); i > 0; {
		_, size := utf8.DecodeLastRuneInString(s[:i])
		*arena = append(*arena, s[i-size:i]...)
		i -= size
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendPad(
	arena *[]byte,
	s string,
	n int,
	fill string,
	leftPad bool,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	runeLen := runeCountFast(s)
	if runeLen >= n {
		return leftSlice(s, float64(n)), nil
	}
	if fill == "" {
		return s, nil
	}
	need := n - runeLen
	asciiFill := isASCII(fill)
	var outBytes int64
	var full int
	var remStr string
	if asciiFill {
		outBytes = saturatedBytes(int64(len(s)), int64(need))
	} else {
		fillRunes := runeCountFast(fill)
		full = need / fillRunes
		rem := need % fillRunes
		if rem > 0 {
			remStr = leftSlice(fill, float64(rem))
		}
		outBytes = saturatedBytes(
			saturatedBytes(int64(len(s)), saturatedProduct(int64(full), int64(len(fill)))),
			int64(len(remStr)),
		)
	}
	if err := reserveScalarArena(intermediate, charge, arena, outBytes, "scalar pad workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(outBytes))
	start := len(*arena)
	if !leftPad {
		*arena = append(*arena, s...)
	}
	if asciiFill {
		for need > 0 {
			chunk := len(fill)
			if chunk > need {
				chunk = need
			}
			*arena = append(*arena, fill[:chunk]...)
			need -= chunk
		}
	} else {
		for i := 0; i < full; i++ {
			*arena = append(*arena, fill...)
		}
		if len(remStr) > 0 {
			*arena = append(*arena, remStr...)
		}
	}
	if leftPad {
		*arena = append(*arena, s...)
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendInitcap(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if s == "" {
		return "", nil
	}
	newWord := true
	if isASCII(s) {
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar initcap workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, len(s))
		start := len(*arena)
		*arena = append(*arena, s...)
		dst := (*arena)[start:len(*arena)]
		for i, c := range dst {
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
				if newWord {
					if c >= 'a' && c <= 'z' {
						dst[i] = c - ('a' - 'A')
					}
					newWord = false
				} else if c >= 'A' && c <= 'Z' {
					dst[i] = c + ('a' - 'A')
				}
			} else {
				newWord = true
			}
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	var need int64
	scanNewWord := true
	for _, ch := range s {
		if unicode.IsLetter(ch) || unicode.IsDigit(ch) {
			if scanNewWord {
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToUpper(ch))))
				scanNewWord = false
			} else {
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToLower(ch))))
			}
		} else {
			need = saturatedBytes(need, int64(utf8.RuneLen(ch)))
			scanNewWord = true
		}
	}
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar initcap workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	for _, ch := range s {
		if unicode.IsLetter(ch) || unicode.IsDigit(ch) {
			if newWord {
				*arena = utf8.AppendRune(*arena, unicode.ToUpper(ch))
				newWord = false
			} else {
				*arena = utf8.AppendRune(*arena, unicode.ToLower(ch))
			}
		} else {
			*arena = utf8.AppendRune(*arena, ch)
			newWord = true
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendTranslate(
	arena *[]byte,
	s, from, to string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if s == "" || from == "" {
		return s, nil
	}
	if isASCII(s) && isASCII(from) && isASCII(to) {
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar translate workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, len(s))
		start := len(*arena)
		var tbl [128]int16
		for i := range tbl {
			tbl[i] = -1
		}
		for i := 0; i < len(from); i++ {
			ch := from[i]
			if tbl[ch] != -1 {
				continue
			}
			if i < len(to) {
				tbl[ch] = int16(to[i])
			} else {
				tbl[ch] = -2
			}
		}
		for i := 0; i < len(s); i++ {
			mapped := tbl[s[i]]
			if mapped == -2 {
				continue
			}
			if mapped >= 0 {
				*arena = append(*arena, byte(mapped))
			} else {
				*arena = append(*arena, s[i])
			}
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	var need int64
	for _, ch := range s {
		matchIdx := -1
		fi := 0
		for _, fc := range from {
			if fc == ch {
				matchIdx = fi
				break
			}
			fi++
		}
		if matchIdx < 0 {
			need = saturatedBytes(need, int64(utf8.RuneLen(ch)))
			continue
		}
		ti := 0
		for _, tc := range to {
			if ti == matchIdx {
				need = saturatedBytes(need, int64(utf8.RuneLen(tc)))
				break
			}
			ti++
		}
	}
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar translate workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	for _, ch := range s {
		matchIdx := -1
		fi := 0
		for _, fc := range from {
			if fc == ch {
				matchIdx = fi
				break
			}
			fi++
		}
		if matchIdx < 0 {
			*arena = utf8.AppendRune(*arena, ch)
			continue
		}
		ti := 0
		found := false
		for _, tc := range to {
			if ti == matchIdx {
				*arena = utf8.AppendRune(*arena, tc)
				found = true
				break
			}
			ti++
		}
		if !found {
			// Deleted rune (matchIdx >= len(to runes)).
			continue
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func roundOrTruncScale(n, scale float64, doRound bool) (float64, error) {
	sc := math.Trunc(scale)
	if sc == 0 {
		if doRound {
			return math.Round(n), nil
		}
		return math.Trunc(n), nil
	}
	if sc < 0 {
		pow := math.Pow(10, -sc)
		if math.IsInf(pow, 0) {
			// Huge negative scale: rounds/truncates to 0.
			return 0, nil
		}
		scaled := n / pow
		var res float64
		if doRound {
			res = math.Round(scaled) * pow
		} else {
			res = math.Trunc(scaled) * pow
		}
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return 0, ErrScalarNumericRange
		}
		return res, nil
	}
	pow := math.Pow(10, sc)
	if math.IsInf(pow, 0) {
		// Huge positive scale: float64 already has fewer fractional digits.
		return n, nil
	}
	scaled := n * pow
	if math.IsInf(scaled, 0) {
		return n, nil
	}
	var res float64
	if doRound {
		res = math.Round(scaled) / pow
	} else {
		res = math.Trunc(scaled) / pow
	}
	if math.IsNaN(res) || math.IsInf(res, 0) {
		return 0, ErrScalarNumericRange
	}
	return res, nil
}

// canonicalTimestampLayout uses fixed-width 6-digit UTC microseconds so
// string-ordered comparisons, range scans, and ORDER BY agree with temporal
// ordering (unlike RFC3339Nano, where "...00Z" sorts after "...00.5Z").
func appendCanonicalTimestampUTC(dst []byte, tm time.Time) []byte {
	return sqlast.AppendCanonicalTimestamptzUTC(dst, tm)
}

// addPGInterval adds years, months, days, and sub-day duration to ts using
// PostgreSQL's month-end clamping semantics (e.g. Jan 31 + 1 month = Feb 28
// rather than Go's time.AddDate overflow to Mar 3).
func addPGInterval(ts time.Time, years, months, days int, dur time.Duration) time.Time {
	if years != 0 || months != 0 {
		y := ts.Year() + years
		m := int(ts.Month()) - 1 + months
		q := m / 12
		r := m % 12
		if r < 0 {
			r += 12
			q--
		}
		y += q
		targetMonth := time.Month(r + 1)
		lastDay := time.Date(y, targetMonth+1, 0, 0, 0, 0, 0, time.UTC).Day()
		d := ts.Day()
		if d > lastDay {
			d = lastDay
		}
		ts = time.Date(y, targetMonth, d, ts.Hour(), ts.Minute(), ts.Second(), ts.Nanosecond(), ts.Location())
	}
	if days != 0 {
		ts = ts.AddDate(0, 0, days)
	}
	if dur != 0 {
		ts = ts.Add(dur)
	}
	return ts
}

func evalTimestampIntervalArith(arena *[]byte, tsStr, intervalStr string, subtract bool) (scalar, bool) {
	ts, hasTime, ok := parseTimestampForArith(tsStr)
	if !ok {
		// An infinite timestamp stays the same whatever is added to it.
		if infinite, ok := sqlast.InfiniteTimestamp(tsStr); ok {
			_, _, _, _, ok = parsePGInterval(intervalStr)
			return scalar{kind: kindString, sval: infinite}, ok
		}
		if infinite, ok := sqlast.InfiniteTimestamp(intervalStr); ok && !subtract {
			_, _, _, _, ok = parsePGInterval(tsStr)
			return scalar{kind: kindString, sval: infinite}, ok
		}
		if !subtract {
			// Support commutative INTERVAL + TIMESTAMP addition.
			if ts2, hasTime2, ok2 := parseTimestampForArith(intervalStr); ok2 {
				years, months, days, dur, iok := parsePGInterval(tsStr)
				if iok {
					res := addPGInterval(ts2, years, months, days, dur)
					start := len(*arena)
					if !hasTime2 && dur == 0 {
						*arena = res.AppendFormat(*arena, "2006-01-02")
					} else {
						*arena = appendCanonicalTimestampUTC(*arena, res)
					}
					return scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])}, true
				}
			}
		}
		return scalar{}, false
	}
	years, months, days, dur, ok := parsePGInterval(intervalStr)
	if !ok {
		return scalar{}, false
	}
	if subtract {
		years, months, days, dur = -years, -months, -days, -dur
	}
	res := addPGInterval(ts, years, months, days, dur)
	start := len(*arena)
	if !hasTime && dur == 0 {
		*arena = res.AppendFormat(*arena, "2006-01-02")
	} else {
		*arena = appendCanonicalTimestampUTC(*arena, res)
	}
	return scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])}, true
}

func parseTimestampForArith(s string) (time.Time, bool, bool) {
	s = strings.TrimSpace(s)
	if t, ok := sqlast.ParseTimestampWithTime(s); ok {
		return t, true, true
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t, false, true
	}
	return time.Time{}, false, false
}

// parsePGInterval reads interval text with PostgreSQL's interval input
// function. Months and days stay apart from the clock part; years fold into
// months, as PostgreSQL stores them.
func parsePGInterval(s string) (years, months, days int, dur time.Duration, ok bool) {
	iv, err := pginput.ParseInterval(s)
	if err != nil || iv.Micros > math.MaxInt64/1000 || iv.Micros < math.MinInt64/1000 {
		return 0, 0, 0, 0, false
	}
	return 0, int(iv.Months), int(iv.Days), time.Duration(iv.Micros) * time.Microsecond, true
}

func parsePGJSONPathInto(
	s string,
	dst []string,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) ([]string, error) {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '{' && s[len(s)-1] == '}' {
		inner := s[1 : len(s)-1]
		if inner == "" {
			return dst, nil
		}
		rem := inner
		for {
			idx := strings.IndexByte(rem, ',')
			var part string
			if idx < 0 {
				part = rem
			} else {
				part = rem[:idx]
			}
			part = strings.Trim(strings.TrimSpace(part), `"`)
			dst = append(dst, part)
			if idx < 0 {
				break
			}
			rem = rem[idx+1:]
		}
		return dst, nil
	}
	if len(s) >= 2 && s[0] == '[' && s[len(s)-1] == ']' {
		baseLen := len(dst)
		var controlErr error
		err := vibejson.EachArray(byteview.Bytes(s), func(_ int, elem vibejson.RawValue) error {
			if elem.Kind() != document.String {
				return ErrScalarType
			}
			if content, clean := elem.StringBytes(); clean {
				dst = append(dst, byteview.String(content))
				return nil
			}
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(elem.Bytes())), "scalar jsonb_set workspace"); err != nil {
				controlErr = err
				return err
			}
			start := len(*arena)
			var ok bool
			var decErr error
			*arena, ok, decErr = elem.AppendText(*arena)
			if !ok || decErr != nil {
				return ErrScalarType
			}
			dst = append(dst, byteview.String((*arena)[start:len(*arena):len(*arena)]))
			return nil
		})
		if controlErr != nil {
			return nil, controlErr
		}
		if err == nil {
			return dst, nil
		}
		dst = dst[:baseLen]
	}
	if s == "" {
		return dst, nil
	}
	return append(dst, s), nil
}

func trimASCIIBytes(b []byte) []byte {
	start := 0
	for start < len(b) && isASCIISpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isASCIISpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func scalarJSONSetTarget(
	v statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) ([]byte, error) {
	const resource = "scalar jsonb_set workspace"
	if !v.direct && !v.exact && v.value.kind == kindString {
		trimmed := strings.TrimSpace(v.value.sval)
		if len(trimmed) > 0 && vibejson.Valid(byteview.Bytes(trimmed)) {
			return byteview.Bytes(trimmed), nil
		}
		need := jsonStringEncodedLen(v.value.sval)
		if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
			return nil, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendJSONString(*arena, v.value.sval)
		return (*arena)[start:len(*arena):len(*arena)], nil
	}
	rawBytes, err := scalarJSONBytesBounded(v, arena, intermediate, charge, resource)
	if err != nil {
		return nil, err
	}
	raw := trimASCIIBytes(rawBytes)
	if err := vibejson.Validate(raw); err != nil {
		return nil, err
	}
	rv := vibejson.RawValue{Src: raw}
	if rv.Kind() == document.String {
		if content, clean := rv.StringBytes(); clean {
			trimmed := trimASCIIBytes(content)
			if len(trimmed) > 0 && vibejson.Valid(trimmed) {
				return trimmed, nil
			}
		} else {
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(raw)), resource); err != nil {
				return nil, err
			}
			start := len(*arena)
			if decoded, ok, err := rv.AppendText(*arena); ok && err == nil {
				*arena = decoded
				cand := trimASCIIBytes((*arena)[start:len(*arena):len(*arena)])
				if len(cand) > 0 && vibejson.Valid(cand) {
					return cand, nil
				}
			}
		}
	}
	return raw, nil
}

func scalarJSONSetValue(
	v statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) ([]byte, error) {
	const resource = "scalar jsonb_set workspace"
	if v.direct || v.exact {
		raw, err := scalarJSONBytesBounded(v, arena, intermediate, charge, resource)
		if err != nil {
			return nil, err
		}
		if vibejson.Valid(raw) {
			return raw, nil
		}
		need := jsonStringEncodedLen(byteview.String(raw))
		if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
			return nil, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendJSONString(*arena, byteview.String(raw))
		return (*arena)[start:len(*arena):len(*arena)], nil
	}
	if v.value.kind == kindString {
		if vibejson.Valid(byteview.Bytes(v.value.sval)) {
			return byteview.Bytes(v.value.sval), nil
		}
		need := jsonStringEncodedLen(v.value.sval)
		if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
			return nil, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendJSONString(*arena, v.value.sval)
		return (*arena)[start:len(*arena):len(*arena)], nil
	}
	return scalarJSONBytesBounded(v, arena, intermediate, charge, resource)
}

func appendJSONSetPath(
	arena *[]byte,
	target vibejson.RawValue,
	path []string,
	newVal []byte,
	createMissing bool,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) error {
	const resource = "scalar jsonb_set workspace"
	if len(path) == 0 {
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(newVal)), resource); err != nil {
			return err
		}
		*arena = append(*arena, newVal...)
		return nil
	}
	key := path[0]
	switch target.Kind() {
	case document.Object:
		if err := reserveScalarArena(intermediate, charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '{')
		first := true
		found := false
		count := 0
		err := vibejson.EachObject(target.Bytes(), func(k string, v vibejson.RawValue) error {
			if err := cancellationCheckpoint(cancel, count); err != nil {
				return err
			}
			count++
			keyBytes := saturatedBytes(jsonStringEncodedLen(k), 2)
			if err := reserveScalarArena(intermediate, charge, arena, keyBytes, resource); err != nil {
				return err
			}
			if !first {
				*arena = append(*arena, ',')
			}
			first = false
			*arena = appendJSONString(*arena, k)
			*arena = append(*arena, ':')
			if k == key {
				found = true
				if len(path) == 1 {
					if err := reserveScalarArena(intermediate, charge, arena, int64(len(newVal)), resource); err != nil {
						return err
					}
					*arena = append(*arena, newVal...)
					return nil
				}
				return appendJSONSetPath(arena, v, path[1:], newVal, createMissing, intermediate, charge, cancel)
			}
			vb := v.Bytes()
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(vb)), resource); err != nil {
				return err
			}
			*arena = append(*arena, vb...)
			return nil
		})
		if err != nil {
			return err
		}
		if !found && createMissing && len(path) == 1 {
			add := saturatedBytes(saturatedBytes(jsonStringEncodedLen(key), 2), int64(len(newVal)))
			if err := reserveScalarArena(intermediate, charge, arena, add, resource); err != nil {
				return err
			}
			if !first {
				*arena = append(*arena, ',')
			}
			*arena = appendJSONString(*arena, key)
			*arena = append(*arena, ':')
			*arena = append(*arena, newVal...)
		}
		*arena = append(*arena, '}')
		return nil
	case document.Array:
		idx, ok := parseASCIIInt(key)
		if !ok {
			tb := target.Bytes()
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(tb)), resource); err != nil {
				return err
			}
			*arena = append(*arena, tb...)
			return nil
		}
		arrLen := 0
		if err := vibejson.EachArray(target.Bytes(), func(_ int, _ vibejson.RawValue) error {
			arrLen++
			return nil
		}); err != nil {
			return err
		}
		if idx < 0 {
			idx = arrLen + idx
		}
		if idx < 0 || idx >= arrLen {
			if !createMissing || len(path) != 1 {
				tb := target.Bytes()
				if err := reserveScalarArena(intermediate, charge, arena, int64(len(tb)), resource); err != nil {
					return err
				}
				*arena = append(*arena, tb...)
				return nil
			}
			if err := reserveScalarArena(intermediate, charge, arena, saturatedBytes(int64(len(newVal)), 3), resource); err != nil {
				return err
			}
			*arena = append(*arena, '[')
			first := true
			if idx < 0 {
				*arena = append(*arena, newVal...)
				first = false
			}
			if err := vibejson.EachArray(target.Bytes(), func(i int, v vibejson.RawValue) error {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					return err
				}
				vb := v.Bytes()
				if err := reserveScalarArena(intermediate, charge, arena, saturatedBytes(int64(len(vb)), 1), resource); err != nil {
					return err
				}
				if !first {
					*arena = append(*arena, ',')
				}
				first = false
				*arena = append(*arena, vb...)
				return nil
			}); err != nil {
				return err
			}
			if idx >= arrLen {
				if !first {
					*arena = append(*arena, ',')
				}
				*arena = append(*arena, newVal...)
			}
			*arena = append(*arena, ']')
			return nil
		}
		if err := reserveScalarArena(intermediate, charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '[')
		err := vibejson.EachArray(target.Bytes(), func(i int, v vibejson.RawValue) error {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return err
			}
			if i > 0 {
				if err := reserveScalarArena(intermediate, charge, arena, 1, resource); err != nil {
					return err
				}
				*arena = append(*arena, ',')
			}
			if i == idx {
				if len(path) == 1 {
					if err := reserveScalarArena(intermediate, charge, arena, int64(len(newVal)), resource); err != nil {
						return err
					}
					*arena = append(*arena, newVal...)
					return nil
				}
				return appendJSONSetPath(arena, v, path[1:], newVal, createMissing, intermediate, charge, cancel)
			}
			vb := v.Bytes()
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(vb)), resource); err != nil {
				return err
			}
			*arena = append(*arena, vb...)
			return nil
		})
		if err != nil {
			return err
		}
		*arena = append(*arena, ']')
		return nil
	default:
		tb := target.Bytes()
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(tb)), resource); err != nil {
			return err
		}
		*arena = append(*arena, tb...)
		return nil
	}
}

func appendStripJSONNulls(
	arena *[]byte,
	raw vibejson.RawValue,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) error {
	const resource = "scalar json_strip_nulls workspace"
	switch raw.Kind() {
	case document.Object:
		if err := reserveScalarArena(intermediate, charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '{')
		first := true
		count := 0
		err := vibejson.EachObject(raw.Bytes(), func(k string, v vibejson.RawValue) error {
			if err := cancellationCheckpoint(cancel, count); err != nil {
				return err
			}
			count++
			if v.IsNull() {
				return nil
			}
			add := saturatedBytes(jsonStringEncodedLen(k), 2)
			if err := reserveScalarArena(intermediate, charge, arena, add, resource); err != nil {
				return err
			}
			if !first {
				*arena = append(*arena, ',')
			}
			first = false
			*arena = appendJSONString(*arena, k)
			*arena = append(*arena, ':')
			return appendStripJSONNulls(arena, v, intermediate, charge, cancel)
		})
		if err != nil {
			return err
		}
		*arena = append(*arena, '}')
		return nil
	case document.Array:
		if err := reserveScalarArena(intermediate, charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '[')
		err := vibejson.EachArray(raw.Bytes(), func(i int, v vibejson.RawValue) error {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return err
			}
			if i > 0 {
				if err := reserveScalarArena(intermediate, charge, arena, 1, resource); err != nil {
					return err
				}
				*arena = append(*arena, ',')
			}
			return appendStripJSONNulls(arena, v, intermediate, charge, cancel)
		})
		if err != nil {
			return err
		}
		*arena = append(*arena, ']')
		return nil
	default:
		rb := raw.Bytes()
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(rb)), resource); err != nil {
			return err
		}
		*arena = append(*arena, rb...)
		return nil
	}
}

func (v statementScalarValue) isNull() bool {
	if v.direct {
		return v.cell.IsNull()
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

func parseASCIIInt64(raw []byte) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	i := 0
	neg := false
	switch raw[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i == len(raw) {
		return 0, false
	}
	const maxPos = uint64(math.MaxInt64)
	limit := maxPos
	if neg {
		limit = maxPos + 1
	}
	var acc uint64
	for ; i < len(raw); i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		if acc > (limit-uint64(d))/10 {
			return 0, false
		}
		acc = acc*10 + uint64(d)
	}
	if neg {
		return int64(-acc), true
	}
	return int64(acc), true
}

func parseASCIIInt(s string) (int, bool) {
	n, ok := parseASCIIInt64(byteview.Bytes(s))
	if !ok || n < math.MinInt || n > math.MaxInt {
		return 0, false
	}
	return int(n), true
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

var pow10Exact = [23]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
	1e20, 1e21, 1e22,
}

func parseScalarFloat64(raw []byte) (float64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	i := 0
	neg := false
	switch raw[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i == len(raw) {
		return 0, false
	}
	const maxExactMant = uint64(1) << 53
	var mant uint64
	fracDigits := 0
	seenDot := false
	digits := 0
	fast := true
	for ; i < len(raw); i++ {
		c := raw[i]
		d := c - '0'
		if d <= 9 {
			digits++
			if seenDot {
				fracDigits++
			}
			if mant > (maxExactMant-uint64(d))/10 {
				fast = false
				break
			}
			mant = mant*10 + uint64(d)
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			continue
		}
		fast = false
		break
	}
	if fast && digits > 0 && fracDigits < len(pow10Exact) {
		f := float64(mant)
		if fracDigits != 0 {
			f /= pow10Exact[fracDigits]
		}
		if neg {
			f = -f
		}
		return f, true
	}
	f, err := strconv.ParseFloat(byteview.String(raw), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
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

func jsonTypeFromRaw(raw []byte) string {
	for _, b := range raw {
		if isASCIISpace(b) {
			continue
		}
		switch b {
		case '{':
			return "object"
		case '[':
			return "array"
		case '"':
			return "string"
		case 't', 'f':
			return "boolean"
		case 'n':
			return "null"
		default:
			return "number"
		}
	}
	return "null"
}

func scalarJSONTypeOf(v statementScalarValue) string {
	if v.direct || v.exact {
		switch v.cell.kind {
		case TypeNull:
			return "null"
		case TypeBool:
			return "boolean"
		case TypeNumber:
			return "number"
		case TypeString:
			return "string"
		default:
			return jsonTypeFromRaw(v.cell.raw)
		}
	}
	switch v.value.kind {
	case kindString:
		return "string"
	case kindBool:
		return "boolean"
	case kindNumber:
		return "number"
	case kindNull:
		return "null"
	default:
		return jsonTypeFromRaw(v.value.raw)
	}
}

const (
	// postgresEpochUnixSeconds is 2000-01-01 00:00:00 UTC, the epoch
	// PostgreSQL counts timestamps from.
	postgresEpochUnixSeconds = 946684800
	// minTimestampUnixMicros and endTimestampUnixMicros bound the timestamps
	// the engine represents: 0001-01-01 00:00:00 UTC up to, and not
	// including, 10000-01-01 00:00:00 UTC.
	minTimestampUnixMicros = -62135596800 * 1_000_000
	endTimestampUnixMicros = 253402300800 * 1_000_000
)

// timestampFromEpochSeconds converts seconds since 1970-01-01 00:00:00 UTC to
// a UTC timestamp the way PostgreSQL's to_timestamp(double precision) does:
// the value is shifted to the 2000-01-01 epoch and then rounded to the nearest
// microsecond, ties to even. The shift comes first because it decides how the
// floating-point product rounds.
func timestampFromEpochSeconds(secs float64) (time.Time, error) {
	// Bound the input before converting, so the product below cannot overflow
	// int64. NaN fails both comparisons and is rejected here too.
	if !(secs >= -62135596801 && secs <= 253402300801) {
		return time.Time{}, fmt.Errorf("%w: timestamp out of range", ErrScalarNumericRange)
	}
	micros := int64(math.RoundToEven((secs-postgresEpochUnixSeconds)*1e6)) + postgresEpochUnixSeconds*1_000_000
	if micros < minTimestampUnixMicros || micros >= endTimestampUnixMicros {
		return time.Time{}, fmt.Errorf("%w: timestamp out of range", ErrScalarNumericRange)
	}
	return time.UnixMicro(micros).UTC(), nil
}

func parseFlexibleTimestamp(s string) (time.Time, error) {
	if t, ok := sqlast.ParseTimestamp(s); ok {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("cannot parse timestamp %q", s)
}

func requireOIDOrInt64Arg(name string, v statementScalarValue) (int64, error) {
	if v.value.kind == kindString {
		s := strings.TrimSpace(v.value.sval)
		if n, ok := parseASCIIInt64(byteview.Bytes(s)); ok {
			return n, nil
		}
		return 0, fmt.Errorf("%w: %s requires an integer OID argument", ErrScalarType, name)
	}
	return requireInt64Arg(name, v)
}

func normalizePGIdentArg(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// Strip optional schema qualification (e.g. public.users or "public"."users").
	if dot := strings.LastIndexByte(s, '.'); dot >= 0 {
		s = strings.TrimSpace(s[dot+1:])
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return strings.ToLower(s)
}

// formatPGTypeStatic returns the canonical PostgreSQL SQL type name when the
// result is a fixed string literal that requires no formatting.
func formatPGTypeStatic(oid, typmod int64) (string, bool) {
	switch oid {
	case 0:
		return "-", true
	case 16:
		return "boolean", true
	case 17:
		return "bytea", true
	case 18:
		return `"char"`, true
	case 19:
		return "name", true
	case 20:
		return "bigint", true
	case 21:
		return "smallint", true
	case 23:
		return "integer", true
	case 25:
		return "text", true
	case 26:
		return "oid", true
	case 114:
		return "json", true
	case 142:
		return "xml", true
	case 199:
		return "json[]", true
	case 650:
		return "cidr", true
	case 700:
		return "real", true
	case 701:
		return "double precision", true
	case 790:
		return "money", true
	case 829:
		return "macaddr", true
	case 869:
		return "inet", true
	case 1000:
		return "boolean[]", true
	case 1001:
		return "bytea[]", true
	case 1003:
		return "name[]", true
	case 1005:
		return "smallint[]", true
	case 1007:
		return "integer[]", true
	case 1009:
		return "text[]", true
	case 1014:
		return "character[]", true
	case 1015:
		return "character varying[]", true
	case 1016:
		return "bigint[]", true
	case 1021:
		return "real[]", true
	case 1022:
		return "double precision[]", true
	case 1028:
		return "oid[]", true
	case 1042:
		if typmod <= 4 {
			return "character", true
		}
	case 1043:
		if typmod <= 4 {
			return "character varying", true
		}
	case 1082:
		return "date", true
	case 1083:
		if typmod < 0 {
			return "time without time zone", true
		}
	case 1114:
		if typmod < 0 {
			return "timestamp without time zone", true
		}
	case 1115:
		return "timestamp without time zone[]", true
	case 1182:
		return "date[]", true
	case 1183:
		return "time without time zone[]", true
	case 1184:
		if typmod < 0 {
			return "timestamp with time zone", true
		}
	case 1185:
		return "timestamp with time zone[]", true
	case 1186:
		return "interval", true
	case 1231:
		return "numeric[]", true
	case 1266:
		if typmod < 0 {
			return "time with time zone", true
		}
	case 1560:
		if typmod <= 0 {
			return "bit", true
		}
	case 1562:
		if typmod <= 0 {
			return "bit varying", true
		}
	case 1700:
		if typmod <= 4 {
			return "numeric", true
		}
	case 2205:
		return "regclass", true
	case 2206:
		return "regtype", true
	case 2950:
		return "uuid", true
	case 2951:
		return "uuid[]", true
	case 3614:
		return "tsvector", true
	case 3615:
		return "tsquery", true
	case 3802:
		return "jsonb", true
	case 3807:
		return "jsonb[]", true
	}
	return "", false
}

// appendFormatPGType appends the canonical PostgreSQL SQL type name matching
// pg_catalog.format_type(oid, typmod) without allocating.
func appendFormatPGType(dst []byte, oid, typmod int64) []byte {
	if s, ok := formatPGTypeStatic(oid, typmod); ok {
		return append(dst, s...)
	}
	switch oid {
	case 1042:
		dst = append(dst, "character("...)
		dst = strconv.AppendInt(dst, typmod-4, 10)
		return append(dst, ')')
	case 1043:
		dst = append(dst, "character varying("...)
		dst = strconv.AppendInt(dst, typmod-4, 10)
		return append(dst, ')')
	case 1083:
		dst = append(dst, "time("...)
		dst = strconv.AppendInt(dst, typmod, 10)
		return append(dst, ") without time zone"...)
	case 1114:
		dst = append(dst, "timestamp("...)
		dst = strconv.AppendInt(dst, typmod, 10)
		return append(dst, ") without time zone"...)
	case 1184:
		dst = append(dst, "timestamp("...)
		dst = strconv.AppendInt(dst, typmod, 10)
		return append(dst, ") with time zone"...)
	case 1266:
		dst = append(dst, "time("...)
		dst = strconv.AppendInt(dst, typmod, 10)
		return append(dst, ") with time zone"...)
	case 1560:
		dst = append(dst, "bit("...)
		dst = strconv.AppendInt(dst, typmod, 10)
		return append(dst, ')')
	case 1562:
		dst = append(dst, "bit varying("...)
		dst = strconv.AppendInt(dst, typmod, 10)
		return append(dst, ')')
	case 1700:
		precision := ((typmod - 4) >> 16) & 0xffff
		scale := (typmod - 4) & 0xffff
		dst = append(dst, "numeric("...)
		dst = strconv.AppendInt(dst, precision, 10)
		dst = append(dst, ',')
		dst = strconv.AppendInt(dst, scale, 10)
		return append(dst, ')')
	default:
		return strconv.AppendInt(dst, oid, 10)
	}
}

// formatPGType maps a PostgreSQL type OID and optional typmod onto its canonical
// PostgreSQL SQL type name, matching pg_catalog.format_type(oid, typmod).
func formatPGType(oid, typmod int64) string {
	if s, ok := formatPGTypeStatic(oid, typmod); ok {
		return s
	}
	var buf [64]byte
	return string(appendFormatPGType(buf[:0], oid, typmod))
}

// sqlValueFuncNow returns the transaction start for CURRENT_TIME,
// CURRENT_TIMESTAMP, LOCALTIME and LOCALTIMESTAMP, rounded to the optional
// precision the way PostgreSQL's AdjustTimestampForTypmod rounds: half away
// from zero, with precisions above 6 reduced to microseconds.
func (r *statementScalar) sqlValueFuncNow(name string, argIdx []int32) (time.Time, error) {
	now := microsTime(r.clock.Transaction)
	switch len(argIdx) {
	case 0:
		return now.Truncate(time.Microsecond), nil
	case 1:
	default:
		return time.Time{}, fmt.Errorf("%w: %s takes at most one precision", ErrScalarType, name)
	}
	p, err := requireNumberArg(name, r.values[argIdx[0]])
	if err != nil {
		return time.Time{}, err
	}
	if p < 0 || p != math.Trunc(p) {
		return time.Time{}, fmt.Errorf("%w: %s precision must be a non-negative integer", ErrScalarType, name)
	}
	if p >= 6 {
		return now.Truncate(time.Microsecond), nil
	}
	unit := time.Second
	for i := 0; i < int(p); i++ {
		unit /= 10
	}
	return now.Truncate(time.Microsecond).Round(unit), nil
}

// appendPGTimeOfDay appends t's UTC time of day in PostgreSQL's TIME output
// format: HH:MM:SS, then the fractional seconds with trailing zeros removed,
// then "+00" for TIME WITH TIME ZONE in the UTC session zone.
func appendPGTimeOfDay(dst []byte, t time.Time, withTZ bool) []byte {
	t = t.UTC()
	dst = appendTwoDigits(dst, t.Hour())
	dst = append(dst, ':')
	dst = appendTwoDigits(dst, t.Minute())
	dst = append(dst, ':')
	dst = appendTwoDigits(dst, t.Second())
	if us := t.Nanosecond() / 1000; us != 0 {
		var frac [6]byte
		for i := 5; i >= 0; i-- {
			frac[i] = byte('0' + us%10)
			us /= 10
		}
		n := 6
		for n > 0 && frac[n-1] == '0' {
			n--
		}
		dst = append(dst, '.')
		dst = append(dst, frac[:n]...)
	}
	if withTZ {
		dst = append(dst, "+00"...)
	}
	return dst
}

func appendTwoDigits(dst []byte, v int) []byte {
	return append(dst, byte('0'+v/10), byte('0'+v%10))
}
