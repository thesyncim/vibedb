package pgwire

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/pginput"
)

// parsePGInputErrorInfoCancelable recognizes:
//
//	SELECT * FROM [pg_catalog.]pg_input_error_info('<value>', '<type>')
//
// and answers with PostgreSQL 18.6's 4-column diagnostic record using
// internal/pginput validation.
func parsePGInputErrorInfoCancelable(src string, check func() error) (fixedResult, bool, error) {
	s := newScanner(src, check)
	if !eqUpperASCII(s.word(), "SELECT") {
		return fixedResult{}, false, nil
	}
	if !s.symbol('*') {
		return fixedResult{}, false, nil
	}
	if !eqUpperASCII(s.word(), "FROM") {
		return fixedResult{}, false, nil
	}
	word := s.word()
	if eqUpperASCII(word, "PG_CATALOG") && s.symbol('.') {
		word = s.word()
	}
	if !eqUpperASCII(word, "PG_INPUT_ERROR_INFO") {
		return fixedResult{}, false, nil
	}
	if !s.symbol('(') {
		return fixedResult{}, false, nil
	}
	val, ok := s.quoted()
	if !ok {
		return fixedResult{}, false, nil
	}
	if !s.symbol(',') {
		return fixedResult{}, false, nil
	}
	typ, ok := s.quoted()
	if !ok {
		return fixedResult{}, false, nil
	}
	if !s.symbol(')') || !s.atEnd() {
		return fixedResult{}, false, nil
	}
	if s.cancelErr != nil {
		return fixedResult{}, false, s.cancelErr
	}
	msg, code, hasErr, supported := pgInputErrorInfo(val, typ)
	if !supported {
		return fixedResult{}, false, nil
	}
	cols := []column{
		{name: "message", typ: typeText},
		{name: "detail", typ: typeText},
		{name: "hint", typ: typeText},
		{name: "sql_error_code", typ: typeText},
	}
	if !hasErr {
		return fixedResult{
			cols: cols,
			rows: singleRowFixed([]string{"", "", "", ""}, []uint64{0}),
			tag:  "SELECT 1",
		}, true, nil
	}
	// Columns 0 (message) and 3 (sql_error_code) non-NULL; detail and hint NULL.
	return fixedResult{
		cols: cols,
		rows: singleRowFixed([]string{msg, "", "", code}, []uint64{0b1001}),
		tag:  "SELECT 1",
	}, true, nil
}

// validatePGOID matches PostgreSQL's uint32in / oidin rules: leading/trailing
// ASCII whitespace allowed, optional sign, values in [-2147483648, 4294967295]
// accepted (negative int32 wraps modulo 2^32).
func validatePGOID(raw string) (val uint32, code string) {
	s := strings.Trim(raw, " \t\n\r\f\v")
	if s == "" {
		return 0, "22P02"
	}
	neg := false
	if s[0] == '-' {
		neg = true
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	if s == "" {
		return 0, "22P02"
	}
	var mag uint64
	overflow := false
	for i := 0; i < len(s); i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, "22P02"
		}
		if mag > (0xffffffff-uint64(d))/10 {
			overflow = true
		} else {
			mag = mag*10 + uint64(d)
		}
	}
	if overflow {
		return 0, "22003"
	}
	if neg {
		if mag > 2147483648 {
			return 0, "22003"
		}
		return uint32(-int64(mag)), ""
	}
	return uint32(mag), ""
}

func pgInputErrorInfo(val, typ string) (msg, code string, hasErr, supported bool) {
	norm := strings.ToLower(strings.TrimSpace(typ))
	norm = strings.TrimPrefix(norm, "pg_catalog.")
	switch norm {
	case "bool", "boolean":
		if _, ok := pginput.Boolean(val); ok {
			return "", "", false, true
		}
		return fmt.Sprintf("invalid input syntax for type boolean: %q", val), "22P02", true, true
	case "int2", "smallint":
		_, err := pginput.Integer(val, 16, nil)
		if err == nil {
			return "", "", false, true
		}
		if errors.Is(err, pginput.ErrIntegerRange) {
			return "smallint out of range", "22003", true, true
		}
		return fmt.Sprintf("invalid input syntax for type smallint: %q", val), "22P02", true, true
	case "int4", "int", "integer":
		_, err := pginput.Integer(val, 32, nil)
		if err == nil {
			return "", "", false, true
		}
		if errors.Is(err, pginput.ErrIntegerRange) {
			return "integer out of range", "22003", true, true
		}
		return fmt.Sprintf("invalid input syntax for type integer: %q", val), "22P02", true, true
	case "int8", "bigint":
		_, err := pginput.Integer(val, 64, nil)
		if err == nil {
			return "", "", false, true
		}
		if errors.Is(err, pginput.ErrIntegerRange) {
			return "bigint out of range", "22003", true, true
		}
		return fmt.Sprintf("invalid input syntax for type bigint: %q", val), "22P02", true, true
	case "oid":
		if _, errCode := validatePGOID(val); errCode == "" {
			return "", "", false, true
		} else if errCode == "22003" {
			return fmt.Sprintf("value %q is out of range for type oid", val), "22003", true, true
		}
		return fmt.Sprintf("invalid input syntax for type oid: %q", val), "22P02", true, true
	case "oidvector":
		for _, tok := range strings.Fields(val) {
			if _, errCode := validatePGOID(tok); errCode == "22003" {
				return fmt.Sprintf("value %q is out of range for type oid", tok), "22003", true, true
			} else if errCode != "" {
				// PostgreSQL's uint32in advances past leading digits before reporting
				// the offending suffix inside oidvector (e.g. "01XYZ" -> "XYZ").
				trimmed := strings.TrimLeft(tok, "0123456789")
				if trimmed == "" {
					trimmed = tok
				}
				return fmt.Sprintf("invalid input syntax for type oid: %q", trimmed), "22P02", true, true
			}
		}
		return "", "", false, true
	case "uuid":
		var u [16]byte
		if pginput.UUID(val, &u) {
			return "", "", false, true
		}
		return fmt.Sprintf("invalid input syntax for type uuid: %q", val), "22P02", true, true
	case "float4", "real":
		if ok, err := pginput.Float(val, 32, nil); err == nil && ok {
			return "", "", false, true
		} else if err == nil {
			if _, ferr := strconv.ParseFloat(strings.TrimSpace(val), 32); errors.Is(ferr, strconv.ErrRange) {
				return fmt.Sprintf("value %q is out of range for type real", val), "22003", true, true
			}
		}
		return fmt.Sprintf("invalid input syntax for type real: %q", val), "22P02", true, true
	case "float8", "double precision":
		if ok, err := pginput.Float(val, 64, nil); err == nil && ok {
			return "", "", false, true
		} else if err == nil {
			if _, ferr := strconv.ParseFloat(strings.TrimSpace(val), 64); errors.Is(ferr, strconv.ErrRange) {
				return fmt.Sprintf("value %q is out of range for type double precision", val), "22003", true, true
			}
		}
		return fmt.Sprintf("invalid input syntax for type double precision: %q", val), "22P02", true, true
	}
	if strings.HasPrefix(norm, "varchar(") && strings.HasSuffix(norm, ")") {
		n, err := strconv.Atoi(norm[8 : len(norm)-1])
		if err != nil || n <= 0 {
			return "", "", false, false
		}
		if utf8.RuneCountInString(val) <= n || strings.TrimRight(val, " ") == val[:min(len(val), n)] {
			return "", "", false, true
		}
		return fmt.Sprintf("value too long for type character varying(%d)", n), "22001", true, true
	}
	if (strings.HasPrefix(norm, "char(") || strings.HasPrefix(norm, "bpchar(") || strings.HasPrefix(norm, "character(")) && strings.HasSuffix(norm, ")") {
		open := strings.IndexByte(norm, '(')
		n, err := strconv.Atoi(norm[open+1 : len(norm)-1])
		if err != nil || n <= 0 {
			return "", "", false, false
		}
		if utf8.RuneCountInString(val) <= n || strings.TrimRight(val, " ") == val[:min(len(val), n)] {
			return "", "", false, true
		}
		return fmt.Sprintf("value too long for type character(%d)", n), "22001", true, true
	}
	return "", "", false, false
}
