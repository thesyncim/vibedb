package pgwire

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibeexpr/pginput"
)

// parsePGInputErrorInfoCancelable recognizes:
//
//	SELECT * FROM [pg_catalog.]pg_input_error_info('<value>', '<type>')
//
// and answers with PostgreSQL 18.6's 4-column diagnostic record using
// vibeexpr/pginput validation.
func parsePGInputErrorInfoCancelable(src string, check func() error) (fixedResult, bool, error) {
	s := newScanner(src, check)
	if !eqUpperASCII(s.word(), "SELECT") || !s.symbol('*') || !eqUpperASCII(s.word(), "FROM") {
		return fixedResult{}, false, nil
	}
	word := s.word()
	if eqUpperASCII(word, "PG_CATALOG") && s.symbol('.') {
		word = s.word()
	}
	if !eqUpperASCII(word, "PG_INPUT_ERROR_INFO") || !s.symbol('(') {
		return fixedResult{}, false, nil
	}
	val, ok := s.quoted()
	if !ok || !s.symbol(',') {
		return fixedResult{}, false, nil
	}
	typ, ok := s.quoted()
	if !ok || !s.symbol(')') || !s.atEnd() {
		return fixedResult{}, false, nil
	}
	if s.CancelErr != nil {
		return fixedResult{}, false, s.CancelErr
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
	norm := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(typ)), "pg_catalog.")
	outRange := func(v, name string) (string, string, bool, bool) {
		return fmt.Sprintf("value %q is out of range for type %s", v, name), "22003", true, true
	}
	badSyntax := func(v, name string) (string, string, bool, bool) {
		return fmt.Sprintf("invalid input syntax for type %s: %q", name, v), "22P02", true, true
	}
	checkInt := func(v string, bits int, name string) (string, string, bool, bool) {
		_, err := pginput.Integer(v, bits, nil)
		if err == nil {
			return "", "", false, true
		}
		if errors.Is(err, pginput.ErrIntegerRange) {
			return outRange(v, name)
		}
		return badSyntax(v, name)
	}
	checkFloat := func(bits int, name string) (string, string, bool, bool) {
		if ok, err := pginput.Float(val, bits, nil); err == nil && ok {
			return "", "", false, true
		} else if err == nil && query.FloatTextOutOfRange(val, bits) {
			return fmt.Sprintf("%q is out of range for type %s", val, name), "22003", true, true
		}
		return badSyntax(val, name)
	}
	checkWidth := func(label string) (string, string, bool, bool) {
		open := strings.IndexByte(norm, '(')
		n, err := strconv.Atoi(norm[open+1 : len(norm)-1])
		if err != nil || n <= 0 {
			return "", "", false, false
		}
		if utf8.RuneCountInString(val) <= n || strings.TrimRight(val, " ") == val[:min(len(val), n)] {
			return "", "", false, true
		}
		return fmt.Sprintf("value too long for type %s(%d)", label, n), "22001", true, true
	}
	switch norm {
	case "bool", "boolean":
		if _, ok := pginput.Boolean(val); ok {
			return "", "", false, true
		}
		return badSyntax(val, "boolean")
	case "int2", "smallint":
		return checkInt(val, 16, "smallint")
	case "int4", "int", "integer":
		return checkInt(val, 32, "integer")
	case "int8", "bigint":
		return checkInt(val, 64, "bigint")
	case "oid":
		if _, errCode := validatePGOID(val); errCode == "" {
			return "", "", false, true
		} else if errCode == "22003" {
			return outRange(val, "oid")
		}
		return badSyntax(val, "oid")
	case "int2vector":
		for _, tok := range strings.Fields(val) {
			if m, c, has, _ := checkInt(tok, 16, "smallint"); has {
				return m, c, true, true
			}
		}
		return "", "", false, true
	case "oidvector":
		for _, tok := range strings.Fields(val) {
			if _, errCode := validatePGOID(tok); errCode == "22003" {
				return outRange(tok, "oid")
			} else if errCode != "" {
				trimmed := strings.TrimLeft(tok, "0123456789")
				if trimmed == "" {
					trimmed = tok
				}
				return badSyntax(trimmed, "oid")
			}
		}
		return "", "", false, true
	case "uuid":
		var u [16]byte
		if pginput.UUID(val, &u) {
			return "", "", false, true
		}
		return badSyntax(val, "uuid")
	case "float4", "real":
		return checkFloat(32, "real")
	case "float8", "double precision":
		return checkFloat(64, "double precision")
	case "time", "time without time zone", "timetz", "time with time zone":
		withZone, label := norm == "timetz" || norm == "time with time zone", "time"
		if withZone {
			label = "time with time zone"
		}
		if _, _, err := pginput.ParseTime(val, withZone, time.Now()); err == nil {
			return "", "", false, true
		} else if pe, ok := err.(*pginput.Error); ok && pe.SQLState() == "22008" {
			return fmt.Sprintf("date/time field value out of range: %q", val), "22008", true, true
		}
		return fmt.Sprintf("invalid input syntax for type %s: %q", label, val), "22007", true, true
	}
	if strings.HasPrefix(norm, "varchar(") && strings.HasSuffix(norm, ")") {
		return checkWidth("character varying")
	}
	if (strings.HasPrefix(norm, "char(") || strings.HasPrefix(norm, "bpchar(") || strings.HasPrefix(norm, "character(")) && strings.HasSuffix(norm, ")") {
		return checkWidth("character")
	}
	return "", "", false, false
}
