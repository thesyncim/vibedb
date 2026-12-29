package query

import (
	"crypto/rand"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

type settingSQLStateError struct {
	code string
	msg  string
}

func (e *settingSQLStateError) Error() string    { return e.msg }
func (e *settingSQLStateError) SQLState() string { return e.code }

func (r *statementScalar) settingsProvider() SessionSettingProvider {
	if r.extState == nil {
		return nil
	}
	return r.extState.settings
}

func arenaCopyString(arena *[]byte, s string) (statementScalarValue, error) {
	start := len(*arena)
	*arena = append(*arena, s...)
	return arenaStringValue(arena, start), nil
}

func requireStringPair(name string, a, b statementScalarValue) (string, string, error) {
	s1, err := requireStringArg(name, a)
	if err != nil {
		return "", "", err
	}
	s2, err := requireStringArg(name, b)
	if err != nil {
		return "", "", err
	}
	return s1, s2, nil
}

func settingResult(arena *[]byte, outVal string, outValid bool, err error) (statementScalarValue, error) {
	if err != nil {
		return statementScalarValue{}, err
	}
	if !outValid {
		return nullScalarValue(), nil
	}
	return arenaCopyString(arena, outVal)
}

func nonEmptyOr(s, fallback string) string {
	if s != "" {
		return s
	}
	return fallback
}

func (r *statementScalar) requireSeqCatalog(name string) error {
	if r.sequences == nil {
		return fmt.Errorf("%w: %s requires an active database sequence catalog", ErrScalarType, name)
	}
	return nil
}

func (r *statementScalar) evalMiscNonStrictFunc(name string, argIdx []int32, argc int, arena *[]byte, intermediate *intermediateBudget, intermediateCharge *int64) (statementScalarValue, error) {
	switch name {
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
	case "graph_cost", "graph_edges", "graph_path", "graph_distance", "graph_node_count", "graph_reachable":
		return r.graphValue(name, argIdx, arena, intermediate, intermediateCharge)
	case "nextval", "currval":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		if r.values[argIdx[0]].isNull() {
			return nullScalarValue(), nil
		}
		seqName, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if err := r.requireSeqCatalog(name); err != nil {
			return statementScalarValue{}, err
		}
		var v int64
		if name == "nextval" {
			v, err = r.sequences.NextVal(seqName)
		} else {
			v, err = r.sequences.CurrVal(seqName)
		}
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaIntScalar(arena, v)}, nil
	case "lastval":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: lastval takes no arguments", ErrScalarType)
		}
		if err := r.requireSeqCatalog(name); err != nil {
			return statementScalarValue{}, err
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
			if isCalled, err = requireBoolArg(name, r.values[argIdx[2]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		if err := r.requireSeqCatalog(name); err != nil {
			return statementScalarValue{}, err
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
		settings := r.settingsProvider()
		var paramName, valStr string
		var err error
		if r.values[argIdx[0]].isNull() {
			if settings == nil {
				return nullScalarValue(), nil
			}
			return statementScalarValue{}, &settingSQLStateError{code: "22004", msg: "SET requires parameter name"}
		}
		if paramName, err = requireStringArg(name, r.values[argIdx[0]]); err != nil {
			return statementScalarValue{}, err
		}
		valValid := !r.values[argIdx[1]].isNull()
		if valValid {
			if valStr, err = requireStringArg(name, r.values[argIdx[1]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		isLocal := false
		if !r.values[argIdx[2]].isNull() {
			if isLocal, err = requireBoolArg(name, r.values[argIdx[2]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		if settings == nil {
			if !valValid {
				return nullScalarValue(), nil
			}
			return arenaCopyString(arena, valStr)
		}
		outVal, outValid, err := settings.SetConfig(paramName, valStr, valValid, isLocal)
		return settingResult(arena, outVal, outValid, err)
	case "current_setting":
		if argc != 1 && argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: current_setting requires 1 or 2 arguments", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() || (argc == 2 && r.values[argIdx[1]].isNull()) {
			return nullScalarValue(), nil
		}
		paramName, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		missingOK := false
		if argc == 2 {
			missingOK, err = requireBoolArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		settings := r.settingsProvider()
		if settings == nil {
			if missingOK {
				return nullScalarValue(), nil
			}
			return statementScalarValue{}, &settingSQLStateError{code: "42704", msg: fmt.Sprintf("unrecognized configuration parameter %q", paramName)}
		}
		outVal, outValid, err := settings.CurrentSetting(paramName, missingOK)
		return settingResult(arena, outVal, outValid, err)
	case "current_schema", "current_database", "current_catalog", "current_user", "session_user", "current_role", "version":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes no arguments", ErrScalarType, name)
		}
		var out string
		switch name {
		case "current_schema":
			out = "public"
			if r.catalogFuncs != nil {
				out = nonEmptyOr(r.catalogFuncs.CurrentSchema(), out)
			}
		case "current_database", "current_catalog":
			out = "vibedb"
			if r.catalogFuncs != nil {
				out = nonEmptyOr(r.catalogFuncs.CurrentDatabase(), out)
			}
		case "version":
			out = "PostgreSQL 16.0 (vibedb)"
		default:
			out = "postgres"
			if r.catalogFuncs != nil {
				out = nonEmptyOr(r.catalogFuncs.CurrentUser(), out)
			}
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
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
	case "obj_description", "col_description":
		minArgs := 2
		if name == "obj_description" {
			minArgs = 1
		}
		if argc < minArgs || argc > 2 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires %d to 2 arguments", ErrScalarType, name, minArgs)
		}
		return nullScalarValue(), nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func (r *statementScalar) evalMiscFunc(name string, argIdx []int32, argc int, arena *[]byte, intermediate *intermediateBudget, intermediateCharge *int64, cancel *CancelFlag) (statementScalarValue, error) {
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
		tbl, col, err := requireStringPair(name, r.values[argIdx[0]], r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tblNorm, err := normalizePGIdentArg(tbl, arena, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		colNorm, err := normalizePGIdentArg(col, arena, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		if tblNorm == "" || colNorm == "" {
			return nullScalarValue(), nil
		}
		start := len(*arena)
		*arena = append(*arena, "public."...)
		if r.catalogFuncs != nil {
			seqName, ok := r.catalogFuncs.SerialSequence(tblNorm, colNorm)
			if !ok || seqName == "" {
				return nullScalarValue(), nil
			}
			*arena = append(*arena, seqName...)
			return arenaStringValue(arena, start), nil
		}
		*arena = append(*arena, tblNorm...)
		*arena = append(*arena, '_')
		*arena = append(*arena, colNorm...)
		*arena = append(*arena, "_seq"...)
		return arenaStringValue(arena, start), nil
	case "pg_get_indexdef", "pg_get_constraintdef":
		maxArgs := 2
		if name == "pg_get_indexdef" {
			maxArgs = 3
		}
		if argc < 1 || argc > maxArgs {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 to %d arguments", ErrScalarType, name, maxArgs)
		}
		oid, err := requireOIDOrInt64Arg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		colNo := 0
		if name == "pg_get_indexdef" && argc >= 2 {
			n, err := requireOIDOrInt64Arg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			colNo = int(n)
		}
		if argc == maxArgs {
			if _, err := requireBoolArg(name, r.values[argIdx[maxArgs-1]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		if r.catalogFuncs != nil {
			var def string
			var ok bool
			if name == "pg_get_indexdef" {
				def, ok = r.catalogFuncs.IndexDef(oid, colNo)
			} else {
				def, ok = r.catalogFuncs.ConstraintDef(oid)
			}
			if ok {
				return arenaCopyString(arena, def)
			}
		}
		return nullScalarValue(), nil
	case "pg_input_is_valid":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: pg_input_is_valid requires 2 arguments", ErrScalarType)
		}
		text, target, err := requireStringPair(name, r.values[argIdx[0]], r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		valid, err := pgInputIsValid(text, target, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindBool, bval: valid}}, nil
	case "array_dims", "array_length", "array_lower", "array_ndims", "array_upper", "cardinality":
		return r.evalArrayShapeFunc(name, argIdx, argc, arena, intermediate, intermediateCharge, cancel)
	case "array_to_string":
		return r.evalArrayToStringFunc(name, argIdx, argc, arena, intermediate, intermediateCharge, cancel)
	case "string_to_array":
		return r.evalStringToArrayFunc(name, argIdx, argc, arena, intermediate, intermediateCharge, cancel)
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func (r *statementScalar) evalArrayShapeFunc(name string, argIdx []int32, argc int, arena *[]byte, intermediate *intermediateBudget, intermediateCharge *int64, cancel *CancelFlag) (statementScalarValue, error) {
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
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, int64(size), "scalar array_dims workspace"); err != nil {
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
}

func (r *statementScalar) evalArrayToStringFunc(name string, argIdx []int32, argc int, arena *[]byte, intermediate *intermediateBudget, intermediateCharge *int64, cancel *CancelFlag) (statementScalarValue, error) {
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
		if nullStr, err = requireStringArg(name, r.values[argIdx[2]]); err != nil {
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
		elemBytes := elem.Bytes()
		if elem.IsNull() {
			if !hasNullStr {
				return nil
			}
			elemBytes = byteview.Bytes(nullStr)
		}
		add := int64(len(elemBytes))
		if wrote {
			add = saturatedBytes(add, int64(len(delim)))
		}
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, add, "scalar array_to_string workspace"); err != nil {
			return err
		}
		if wrote {
			*arena = append(*arena, delim...)
		}
		if !elem.IsNull() && elem.Kind() == document.String {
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
}

func (r *statementScalar) evalStringToArrayFunc(name string, argIdx []int32, argc int, arena *[]byte, intermediate *intermediateBudget, intermediateCharge *int64, cancel *CancelFlag) (statementScalarValue, error) {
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
		if delim, err = requireStringArg(name, r.values[argIdx[1]]); err != nil {
			return statementScalarValue{}, err
		}
	}
	if hasMarker {
		if marker, err = requireStringArg(name, r.values[argIdx[2]]); err != nil {
			return statementScalarValue{}, err
		}
	}
	if err := intermediate.reserveScalarArena(intermediateCharge, arena, 2, "scalar string_to_array workspace"); err != nil {
		return statementScalarValue{}, err
	}
	start := len(*arena)
	*arena = append(*arena, '[')
	// Empty input has no fields. A trailing delimiter adds an empty field.
	rem := s
	for iter, more := 0, s != ""; more; iter++ {
		if err := cancel.checkpoint(iter); err != nil {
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
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, add, "scalar string_to_array workspace"); err != nil {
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

func normalizePGIdentArg(raw string, arena *[]byte, intermediate *intermediateBudget, charge *int64) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	// Strip optional schema qualification (e.g. public.users or "public"."users").
	if dot := strings.LastIndexByte(s, '.'); dot >= 0 {
		s = strings.TrimSpace(s[dot+1:])
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
		if !strings.Contains(s, "\"\"") {
			return s, nil
		}
		if err := intermediate.reserveScalarArena(charge, arena, int64(len(s)), "quoted identifier"); err != nil {
			return "", err
		}
		start := len(*arena)
		for {
			before, after, found := strings.Cut(s, "\"\"")
			*arena = append(*arena, before...)
			if !found {
				break
			}
			*arena = append(*arena, '"')
			s = after
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	return appendLower(arena, s, intermediate, charge)
}

var pgStaticTypeNames = map[int64]string{
	0: "-", 16: "boolean", 17: "bytea", 18: `"char"`, 19: "name",
	20: "bigint", 21: "smallint", 23: "integer", 25: "text", 26: "oid",
	114: "json", 142: "xml", 199: "json[]", 650: "cidr", 700: "real",
	701: "double precision", 790: "money", 829: "macaddr", 869: "inet",
	1000: "boolean[]", 1001: "bytea[]", 1003: "name[]", 1005: "smallint[]",
	1007: "integer[]", 1009: "text[]", 1014: "character[]", 1015: "character varying[]",
	1016: "bigint[]", 1021: "real[]", 1022: "double precision[]", 1028: "oid[]",
	1082: "date", 1115: "timestamp without time zone[]", 1182: "date[]",
	1183: "time without time zone[]", 1185: "timestamp with time zone[]",
	1186: "interval", 1231: "numeric[]", 2205: "regclass", 2206: "regtype",
	2950: "uuid", 2951: "uuid[]", 3614: "tsvector", 3615: "tsquery",
	3802: "jsonb", 3807: "jsonb[]",
}

type pgParamTypeFmt struct {
	base    string
	prefix  string
	suffix  string
	minMod  int64
	modBias int64
}

var pgParamTypeFmts = map[int64]pgParamTypeFmt{
	1042: {base: "character", prefix: "character(", suffix: ")", minMod: 5, modBias: 4},
	1043: {base: "character varying", prefix: "character varying(", suffix: ")", minMod: 5, modBias: 4},
	1083: {base: "time without time zone", prefix: "time(", suffix: ") without time zone", minMod: 0},
	1114: {base: "timestamp without time zone", prefix: "timestamp(", suffix: ") without time zone", minMod: 0},
	1184: {base: "timestamp with time zone", prefix: "timestamp(", suffix: ") with time zone", minMod: 0},
	1266: {base: "time with time zone", prefix: "time(", suffix: ") with time zone", minMod: 0},
	1560: {base: "bit", prefix: "bit(", suffix: ")", minMod: 1},
	1562: {base: "bit varying", prefix: "bit varying(", suffix: ")", minMod: 1},
}

// formatPGTypeStatic returns the canonical PostgreSQL SQL type name when the
// result is a fixed string literal that requires no formatting.
func formatPGTypeStatic(oid, typmod int64) (string, bool) {
	if s, ok := pgStaticTypeNames[oid]; ok {
		return s, true
	}
	if oid == 1700 && typmod <= 4 {
		return "numeric", true
	}
	if f, ok := pgParamTypeFmts[oid]; ok && typmod < f.minMod {
		return f.base, true
	}
	return "", false
}

// appendFormatPGType appends the canonical PostgreSQL SQL type name matching
// pg_catalog.format_type(oid, typmod) without allocating.
func appendFormatPGType(dst []byte, oid, typmod int64) []byte {
	if s, ok := formatPGTypeStatic(oid, typmod); ok {
		return append(dst, s...)
	}
	if f, ok := pgParamTypeFmts[oid]; ok {
		dst = append(dst, f.prefix...)
		dst = strconv.AppendInt(dst, typmod-f.modBias, 10)
		return append(dst, f.suffix...)
	}
	if oid == 1700 {
		precision := ((typmod - 4) >> 16) & 0xffff
		scale := ((typmod-4)&0x7ff ^ 1024) - 1024 // an 11-bit signed field
		dst = append(dst, "numeric("...)
		dst = strconv.AppendInt(dst, precision, 10)
		dst = append(dst, ',')
		dst = strconv.AppendInt(dst, scale, 10)
		return append(dst, ')')
	}
	return strconv.AppendInt(dst, oid, 10)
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
