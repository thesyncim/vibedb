package query

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type unsupportedInputType struct{}

func (unsupportedInputType) Error() string {
	return "pg_input_is_valid does not support this target type"
}
func (unsupportedInputType) SQLState() string { return "0A000" }

const pgSpace = " \t\r\n\v\f"

// pgInputIsValid uses a closed built-in type list. An unavailable type is an
// error, distinct from a supported input function rejecting a value.
func pgInputIsValid(text, target string, cancel *CancelFlag) (bool, error) {
	if err := cancellationError(cancel); err != nil {
		return false, err
	}
	target = strings.Trim(target, pgSpace)
	var name [64]byte
	if len(target) > len(name) {
		return false, unsupportedInputType{}
	}
	for i := 0; i < len(target); i++ {
		c := target[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		name[i] = c
	}
	target = byteview.String(name[:len(target)])
	// SQL aliases are recognized only without a schema. In particular,
	// CHAR defaults to CHARACTER(1), while pg_catalog.char is a distinct
	// internal type. Keep qualified names limited to known catalog entries.
	typ, qualified := strings.CutPrefix(target, "pg_catalog.")
	if qualified {
		base, _, _ := strings.Cut(typ, "(")
		switch strings.TrimRight(base, pgSpace) {
		case "bool", "text", "varchar", "name", "uuid", "inet", "cidr", "macaddr", "macaddr8", "json", "jsonb", "bytea", "bit", "varbit", "int2vector",
			"oid", "oidvector", "tid", "pg_lsn", "int2", "int4", "int8", "bpchar", "numeric", "float4", "float8",
			"date", "time", "timetz", "interval":
			target = typ
		default:
			return false, unsupportedInputType{}
		}
	}
	var check func() error
	if cancel != nil {
		check = func() error { return cancellationError(cancel) }
	}
	switch target {
	case "bool", "boolean":
		_, ok := pginput.Boolean(text)
		return ok, nil
	case "char", "character":
		return utf8.RuneCountInString(strings.TrimRight(text, " ")) <= 1, nil
	case "text", "varchar", "character varying", "name", "bpchar":
		return true, nil
	case "oid", "oidvector":
		return pginput.OID(text, target == "oidvector", check)
	case "tid":
		return pginput.TID(text, check)
	case "pg_lsn":
		return pginput.LSN(text), nil
	case "uuid":
		var id [16]byte
		return pginput.UUID(text, &id), nil
	case "macaddr", "macaddr8":
		return pginput.MAC(text, target == "macaddr8", check)
	case "inet", "cidr":
		return pginput.Network(text, target == "cidr", check)
	case "bytea":
		return pginput.Bytea(text, check)
	case "date":
		_, err := pginput.ParseDate(text, time.Now())
		return err == nil, nil
	case "time", "time without time zone", "timetz", "time with time zone":
		withZone := target == "timetz" || target == "time with time zone"
		_, _, err := pginput.ParseTime(text, withZone, time.Now())
		return err == nil, nil
	case "interval":
		_, err := pginput.ParseInterval(text)
		return err == nil, nil
	case "jsonb":
		if !vibejson.Valid(byteview.Bytes(text)) {
			return false, nil
		}
		return pginput.JSONBScalars(text, check)
	case "json":
		return vibejson.Valid(byteview.Bytes(text)), nil
	case "int2vector":
		return validInt2Vector(text, cancel)
	case "int2", "smallint", "int4", "int", "integer", "int8", "bigint":
		bits := 32
		switch target {
		case "int2", "smallint":
			bits = 16
		case "int8", "bigint":
			bits = 64
		}
		_, err := pginput.Integer(text, bits, check)
		if err == pginput.ErrIntegerSyntax || err == pginput.ErrIntegerRange {
			return false, nil
		}
		return err == nil, err
	}
	// PostgreSQL permits excess trailing spaces beyond the character limit.
	// Count Unicode characters, not the byte length of the UTF-8 input.
	base, mod, hasMod := strings.Cut(target, "(")
	base = strings.TrimRight(base, pgSpace)
	switch base {
	case "numeric", "decimal", "dec", "float4", "float8", "float", "real", "double precision":
		return validNumberInput(text, base, mod, hasMod, check)
	case "bit", "bit varying", "varbit", "char", "character", "varchar", "character varying", "bpchar":
		bitString := base == "bit" || base == "varbit" || base == "bit varying"
		limit := 10 * 1024 * 1024
		if bitString {
			limit *= 8
			if !hasMod {
				width := 0
				if base == "bit" && !qualified {
					width = 1
				}
				return pginput.BitString(text, width, base != "bit", check)
			}
		}
		if !hasMod || !strings.HasSuffix(mod, ")") {
			return false, unsupportedInputType{}
		}
		mod = strings.Trim(mod[:len(mod)-1], pgSpace)
		width := 0
		for i := 0; i < len(mod); i++ {
			if mod[i] < '0' || mod[i] > '9' {
				return false, unsupportedInputType{}
			}
			width = width*10 + int(mod[i]-'0')
			if width > limit {
				return false, unsupportedInputType{}
			}
		}
		if width == 0 {
			return false, unsupportedInputType{}
		}
		if bitString {
			return pginput.BitString(text, width, base != "bit", check)
		}
		return utf8.RuneCountInString(strings.TrimRight(text, " ")) <= width, nil
	}
	return false, unsupportedInputType{}
}

// Unlike int2, int2vector takes only signed decimal elements. A separator
// starts with a literal space, then can contain further SQL whitespace.
func validInt2Vector(text string, cancel *CancelFlag) (bool, error) {
	for i := 0; i < len(text); {
		for i < len(text) && strings.IndexByte(pgSpace, text[i]) >= 0 {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return false, err
			}
			i++
		}
		if i == len(text) {
			break
		}
		limit := 32767
		if text[i] == '-' || text[i] == '+' {
			if text[i] == '-' {
				limit++
			}
			i++
		}
		start := i
		n := 0
		for i < len(text) && text[i] >= '0' && text[i] <= '9' {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return false, err
			}
			n = n*10 + int(text[i]-'0')
			if n > limit {
				return false, nil
			}
			i++
		}
		if i == start || i < len(text) && text[i] != ' ' {
			return false, nil
		}
	}
	return true, nil
}

// validNumberInput parses the numeric type modifiers separately from the
// input value so an unknown target never masquerades as an invalid number.
func validNumberInput(text, base, mod string, hasMod bool, check func() error) (bool, error) {
	precision, scale := 0, 0
	if hasMod {
		if !strings.HasSuffix(mod, ")") {
			return false, unsupportedInputType{}
		}
		p, s, hasScale := strings.Cut(mod[:len(mod)-1], ",")
		precision = numberModifier(p)
		if precision <= 0 {
			return false, unsupportedInputType{}
		}
		if hasScale {
			if base == "float" {
				return false, unsupportedInputType{}
			}
			s = strings.Trim(s, pgSpace)
			negative := strings.HasPrefix(s, "-")
			if negative {
				s = s[1:]
			}
			scale = numberModifier(s)
			if scale < 0 {
				return false, unsupportedInputType{}
			}
			if negative {
				scale = -scale
			}
		}
	}
	switch base {
	case "numeric", "decimal", "dec":
		return pginput.Numeric(text, precision, scale, check)
	case "float":
		if precision > 53 {
			return false, unsupportedInputType{}
		}
		if precision > 0 && precision <= 24 {
			return pginput.Float(text, 32, check)
		}
	default:
		if hasMod {
			return false, unsupportedInputType{}
		}
		if base == "real" || base == "float4" {
			return pginput.Float(text, 32, check)
		}
	}
	return pginput.Float(text, 64, check)
}

// Precision and absolute scale are bounded by 1000 in PostgreSQL 18.
func numberModifier(s string) int {
	s = strings.Trim(s, pgSpace)
	if s == "" {
		return -1
	}
	n := 0
	for i := range s {
		if s[i] < '0' || s[i] > '9' {
			return -1
		}
		n = n*10 + int(s[i]-'0')
		if n > 1000 {
			return -1
		}
	}
	return n
}
