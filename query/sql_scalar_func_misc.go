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

func (r *statementScalar) evalMiscNonStrictFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
) (statementScalarValue, error) {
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
		if r.sequences == nil {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires an active database sequence catalog", ErrScalarType, name)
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
		settings := r.settingsProvider()
		if settings == nil {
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
		}
		if r.values[argIdx[0]].isNull() {
			return statementScalarValue{}, &settingSQLStateError{code: "22004", msg: "SET requires parameter name"}
		}
		paramName, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		var valStr string
		valValid := !r.values[argIdx[1]].isNull()
		if valValid {
			valStr, err = requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		isLocal := false
		if !r.values[argIdx[2]].isNull() {
			isLocal, err = requireBoolArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		outVal, outValid, err := settings.SetConfig(paramName, valStr, valValid, isLocal)
		if err != nil {
			return statementScalarValue{}, err
		}
		if !outValid {
			return nullScalarValue(), nil
		}
		start := len(*arena)
		*arena = append(*arena, outVal...)
		return arenaStringValue(arena, start), nil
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
			return statementScalarValue{}, &settingSQLStateError{
				code: "42704",
				msg:  fmt.Sprintf("unrecognized configuration parameter %q", paramName),
			}
		}
		outVal, outValid, err := settings.CurrentSetting(paramName, missingOK)
		if err != nil {
			return statementScalarValue{}, err
		}
		if !outValid {
			return nullScalarValue(), nil
		}
		start := len(*arena)
		*arena = append(*arena, outVal...)
		return arenaStringValue(arena, start), nil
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
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func (r *statementScalar) evalMiscFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) (statementScalarValue, error) {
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
			var elemBytes []byte
			if elem.IsNull() {
				if !hasNullStr {
					return nil
				}
				elemBytes = byteview.Bytes(nullStr)
			} else {
				elemBytes = elem.Bytes()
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
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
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

// formatPGTypeStatic returns the canonical PostgreSQL SQL type name when the
// result is a fixed string literal that requires no formatting.
func formatPGTypeStatic(oid, typmod int64) (string, bool) {
	if s, ok := pgStaticTypeNames[oid]; ok {
		return s, true
	}
	switch oid {
	case 1042:
		if typmod <= 4 {
			return "character", true
		}
	case 1043:
		if typmod <= 4 {
			return "character varying", true
		}
	case 1083:
		if typmod < 0 {
			return "time without time zone", true
		}
	case 1114:
		if typmod < 0 {
			return "timestamp without time zone", true
		}
	case 1184:
		if typmod < 0 {
			return "timestamp with time zone", true
		}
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
	}
	return "", false
}

// appendFormatPGType appends the canonical PostgreSQL SQL type name matching
// pg_catalog.format_type(oid, typmod) without allocating.
func appendFormatPGType(dst []byte, oid, typmod int64) []byte {
	if s, ok := formatPGTypeStatic(oid, typmod); ok {
		return append(dst, s...)
	}
	var prefix, suffix string
	val := typmod
	switch oid {
	case 1042:
		prefix, suffix, val = "character(", ")", typmod-4
	case 1043:
		prefix, suffix, val = "character varying(", ")", typmod-4
	case 1083:
		prefix, suffix = "time(", ") without time zone"
	case 1114:
		prefix, suffix = "timestamp(", ") without time zone"
	case 1184:
		prefix, suffix = "timestamp(", ") with time zone"
	case 1266:
		prefix, suffix = "time(", ") with time zone"
	case 1560:
		prefix, suffix = "bit(", ")"
	case 1562:
		prefix, suffix = "bit varying(", ")"
	case 1700:
		precision := ((typmod - 4) >> 16) & 0xffff
		scale := ((typmod-4)&0x7ff ^ 1024) - 1024 // an 11-bit signed field
		dst = append(dst, "numeric("...)
		dst = strconv.AppendInt(dst, precision, 10)
		dst = append(dst, ',')
		dst = strconv.AppendInt(dst, scale, 10)
		return append(dst, ')')
	default:
		return strconv.AppendInt(dst, oid, 10)
	}
	dst = append(dst, prefix...)
	dst = strconv.AppendInt(dst, val, 10)
	return append(dst, suffix...)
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
