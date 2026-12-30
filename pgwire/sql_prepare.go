package pgwire

import (
	"fmt"
	"github.com/thesyncim/vibekit/pgscan"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type sqlPrepareCommand struct {
	name      string
	paramOIDs []int32
	query     string
	fullSQL   string
}

type sqlExecuteArg struct {
	isNull  bool
	text    string
	oid     int32
	rawExpr string
}

type sqlExecuteCommand struct {
	name string
	args []sqlExecuteArg
}

var sqlTypeAliases = []struct {
	alias string
	oid   int32
}{
	{"bool", oidBool}, {"boolean", oidBool},
	{"int2", oidInt2}, {"smallint", oidInt2}, {"smallserial", oidInt2},
	{"int", oidInt4}, {"int4", oidInt4}, {"integer", oidInt4}, {"serial", oidInt4},
	{"int8", oidInt8}, {"bigint", oidInt8}, {"bigserial", oidInt8},
	{"float4", oidFloat4}, {"real", oidFloat4},
	{"float", oidFloat8}, {"float8", oidFloat8}, {"double precision", oidFloat8},
	{"numeric", oidNumeric}, {"decimal", oidNumeric}, {"text", oidText},
	{"varchar", oidVarchar}, {"character varying", oidVarchar},
	{"char", oidBPChar}, {"bpchar", oidBPChar}, {"character", oidBPChar},
	{"name", oidName}, {"bytea", oidBytea}, {"uuid", oidUUID},
	{"json", oidJSON}, {"jsonb", oidJSONB}, {"date", oidDate},
	{"time", oidTime}, {"time without time zone", oidTime},
	{"timetz", oidTimetz}, {"time with time zone", oidTimetz},
	{"timestamp", oidTimestamp}, {"timestamp without time zone", oidTimestamp},
	{"timestamptz", oidTimestamptz}, {"timestamp with time zone", oidTimestamptz},
	{"interval", oidInterval}, {"unknown", oidUnknown},
}

var pgOIDTypeNames = map[int32]string{
	oidBool: "boolean", oidBytea: "bytea", oidName: "name",
	oidInt2: "smallint", oidInt4: "integer", oidInt8: "bigint",
	oidText: "text", oidVarchar: "character varying", oidBPChar: "character",
	oidFloat4: "real", oidFloat8: "double precision", oidNumeric: "numeric",
	oidJSON: "json", oidJSONB: "jsonb", oidUUID: "uuid", oidDate: "date",
	oidTime: "time without time zone", oidTimetz: "time with time zone",
	oidTimestamp: "timestamp without time zone", oidTimestamptz: "timestamp with time zone",
	oidInterval: "interval", oidVoid: "void",
}

func resolveSQLTypeOID(name string) (int32, error) {
	for _, entry := range sqlTypeAliases {
		if entry.alias == name {
			return entry.oid, nil
		}
	}
	return 0, newError(sqlstateUndefinedObject, fmt.Sprintf("type %q does not exist", name))
}

func pgTypeNameForOID(oid int32) string {
	if name, ok := pgOIDTypeNames[oid]; ok {
		return name
	}
	return "unknown"
}

func parseSQLStatementName(s *scanner, cmd string) (string, error) {
	s.skip()
	if s.CancelErr != nil {
		return "", s.CancelErr
	}
	if s.Malformed || s.Pos >= len(s.Src) {
		return "", newError(sqlstateSyntaxError, cmd+" requires a prepared statement name")
	}
	var name string
	if s.Src[s.Pos] == '"' {
		var ok bool
		name, ok = s.readDoubleQuoted()
		if !ok {
			if s.CancelErr != nil {
				return "", s.CancelErr
			}
			return "", newError(sqlstateSyntaxError, "malformed quoted statement name in "+cmd)
		}
		if len(name) == 0 {
			return "", newError(sqlstateSyntaxError, "malformed quoted statement name in "+cmd)
		}
	} else {
		tok := s.word()
		if tok == "" {
			return "", newError(sqlstateSyntaxError, cmd+" requires a prepared statement name")
		}
		name = asciiLowerIfUpper(tok)
	}
	if len(name) > maxIdentifier {
		return "", newError(sqlstateNameTooLong, fmt.Sprintf("prepared statement name in %s is too long", cmd))
	}
	return name, nil
}

// skipSQLAtom skips one quoted literal (including PostgreSQL E'...'),
// dollar-quoted string, or comment.
func skipSQLAtom(s *scanner, what string) (bool, error) {
	c := s.Src[s.Pos]
	switch {
	case (c == 'E' || c == 'e') && s.Pos+1 < len(s.Src) && s.Src[s.Pos+1] == '\'' &&
		(s.Pos == 0 || !pgscan.IsWordByte(s.Src[s.Pos-1])):
		i := s.Pos + 2
		for i < len(s.Src) {
			if s.canceledAt(i) {
				return false, s.CancelErr
			}
			if s.Src[i] == '\\' {
				i += 2
				continue
			}
			if s.Src[i] == '\'' {
				if i+1 < len(s.Src) && s.Src[i+1] == '\'' {
					i += 2
					continue
				}
				s.Pos = i + 1
				return true, nil
			}
			i++
		}
		return false, newError(sqlstateSyntaxError, "unterminated escape string literal in "+what)
	case c == '\'' || c == '"':
		end, ok, err := pgscan.SkipQuotedCheckedCancelable(s.Src, s.Pos, c, s.check)
		if err != nil {
			s.CancelErr = err
			return false, err
		}
		if !ok {
			return false, newError(sqlstateSyntaxError, "unterminated quoted literal in "+what)
		}
		s.Pos = end
		return true, nil
	case c == '$':
		end, ok := skipDollarQuotedAt(s.Src, s.Pos)
		if !ok {
			return false, nil
		}
		if end < 0 {
			return false, newError(sqlstateSyntaxError, "unterminated dollar-quoted literal in "+what)
		}
		s.Pos = end
		return true, nil
	case c == '-' && s.Pos+1 < len(s.Src) && s.Src[s.Pos+1] == '-':
		end, err := pgscan.SkipLineCommentCancelable(s.Src, s.Pos, s.check)
		if err != nil {
			s.CancelErr = err
			return false, err
		}
		s.Pos = end
		return true, nil
	case c == '/' && s.Pos+1 < len(s.Src) && s.Src[s.Pos+1] == '*':
		end, ok, err := pgscan.SkipBlockCommentCancelable(s.Src, s.Pos, s.check)
		if err != nil {
			s.CancelErr = err
			return false, err
		}
		if !ok {
			s.Malformed = true
			return false, newError(sqlstateSyntaxError, "unterminated block comment in "+what)
		}
		s.Pos = end
		return true, nil
	default:
		return false, nil
	}
}

func skipDollarQuotedAt(src string, pos int) (int, bool) {
	if pos >= len(src) || src[pos] != '$' {
		return 0, false
	}
	endTag := pos + 1
	if endTag < len(src) && src[endTag] >= '0' && src[endTag] <= '9' {
		return 0, false
	}
	for endTag < len(src) && pgscan.IsWordByte(src[endTag]) {
		endTag++
	}
	if endTag >= len(src) || src[endTag] != '$' {
		return 0, false
	}
	tag := src[pos : endTag+1]
	closeIdx := strings.Index(src[endTag+1:], tag)
	if closeIdx < 0 {
		return -1, true
	}
	return endTag + 1 + closeIdx + len(tag), true
}

func parseSQLPrepareCancelable(src string, check func() error) (*sqlPrepareCommand, error) {
	return scanWithCancel(src, check, func(s *scanner) (*sqlPrepareCommand, error) {
		s.word() // PREPARE
		name, err := parseSQLStatementName(s, "PREPARE")
		if err != nil {
			return nil, err
		}
		var paramOIDs []int32
		if s.symbol('(') {
			if s.symbol(')') {
				return nil, newError(sqlstateSyntaxError, "PREPARE parameter type list cannot be empty")
			}
			for {
				oid, err := parseSQLTypeName(s)
				if err != nil {
					return nil, err
				}
				if paramOIDs = append(paramOIDs, oid); len(paramOIDs) > maxParameters {
					return nil, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
						"a PostgreSQL prepared statement may hold at most %d parameters", maxParameters))
				}
				if s.symbol(',') {
					continue
				}
				if !s.symbol(')') {
					return nil, newError(sqlstateSyntaxError, "expected ',' or ')' in PREPARE parameter type list")
				}
				break
			}
		}
		if !eqUpperASCII(s.word(), "AS") {
			return nil, newError(sqlstateSyntaxError, "PREPARE requires AS before the statement")
		}
		body, err := scanSQLStatementBody(s)
		if err != nil {
			return nil, err
		}
		if body == "" {
			return nil, newError(sqlstateSyntaxError, "PREPARE requires a statement after AS")
		}
		if err := validatePreparableBody(body, check); err != nil {
			return nil, err
		}
		return &sqlPrepareCommand{name: name, paramOIDs: paramOIDs, query: body, fullSQL: src}, nil
	})
}

func validatePreparableBody(body string, check func() error) error {
	s := newScanner(body, check)
	word := s.word()
	if s.CancelErr != nil {
		return s.CancelErr
	}
	if word == "" {
		if s.skip(); s.Pos < len(s.Src) && s.Src[s.Pos] == '(' {
			return nil
		}
		return newError(sqlstateSyntaxError, "PREPARE requires a statement after AS")
	}
	var buf [16]byte
	if len(word) <= len(buf) {
		switch string(appendASCIIUpper(buf[:0], word)) {
		case "SELECT", "INSERT", "UPDATE", "DELETE", "VALUES", "WITH", "TABLE", "MERGE":
			return nil
		}
	}
	return newError(sqlstateSyntaxError, fmt.Sprintf("cannot prepare %s statements", strings.ToUpper(word))).
		withHint("PREPARE supports SELECT, INSERT, UPDATE, DELETE, VALUES, WITH, TABLE, and MERGE")
}

func scanSQLStatementBody(s *scanner) (string, error) {
	s.skip()
	if s.CancelErr != nil {
		return "", s.CancelErr
	}
	if s.Malformed {
		return "", newError(sqlstateSyntaxError, "malformed comment in PREPARE body")
	}
	start, semanticEnd := s.Pos, s.Pos
	for s.Pos < len(s.Src) {
		if s.canceledAt(s.Pos) {
			return "", s.CancelErr
		}
		c := s.Src[s.Pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' {
			s.Pos++
			continue
		}
		if c == ';' {
			s.Pos++
			if s.skip(); s.Malformed || s.Pos != len(s.Src) {
				return "", newError(sqlstateSyntaxError, "PREPARE body cannot contain multiple statements")
			}
			break
		}
		isComment := (c == '-' && s.Pos+1 < len(s.Src) && s.Src[s.Pos+1] == '-') ||
			(c == '/' && s.Pos+1 < len(s.Src) && s.Src[s.Pos+1] == '*')
		consumed, err := skipSQLAtom(s, "PREPARE")
		if err != nil {
			return "", err
		}
		if !consumed {
			s.Pos++
		}
		if !isComment {
			semanticEnd = s.Pos
		}
	}
	text, err := pgscan.TrimSpaceCancelable(s.Src[start:semanticEnd], s.check)
	if err != nil {
		return "", err
	}
	s.Pos = len(s.Src)
	return text, nil
}

func parseSQLTypeName(s *scanner) (int32, error) {
	raw, ok := readSQLTypeSpec(s)
	if !ok {
		if s.CancelErr != nil {
			return 0, s.CancelErr
		}
		return 0, newError(sqlstateSyntaxError, "expected a type name")
	}
	return resolveSQLTypeOID(raw)
}

func readSQLTypeSpec(s *scanner) (string, bool) {
	if s.skip(); s.CancelErr != nil || s.Pos >= len(s.Src) {
		return "", false
	}
	part, ok := s.parameterNamePart()
	if !ok {
		return "", false
	}
	if s.symbol('.') {
		s.skip()
		second, ok2 := s.parameterNamePart()
		if !ok2 {
			return "", false
		}
		if eqUpperASCII(part, "PG_CATALOG") || eqUpperASCII(part, "PUBLIC") {
			part = second
		} else {
			part += "." + second
		}
	}
	spec := strings.ToLower(part)
	switch {
	case spec == "character" && eqUpperASCII(s.peekWord(), "VARYING"):
		s.word()
		spec = "character varying"
	case spec == "double" && eqUpperASCII(s.peekWord(), "PRECISION"):
		s.word()
		spec = "double precision"
	case spec == "bit" && eqUpperASCII(s.peekWord(), "VARYING"):
		s.word()
		spec = "bit varying"
	}
	if s.symbol('(') {
		depth := 1
		for s.Pos < len(s.Src) && depth > 0 {
			if s.canceledAt(s.Pos) {
				return "", false
			}
			if s.Src[s.Pos] == '(' {
				depth++
			} else if s.Src[s.Pos] == ')' {
				depth--
			}
			s.Pos++
		}
		if depth != 0 {
			return "", false
		}
	}
	if spec == "timestamp" || spec == "time" {
		save, saveNext := s.Pos, s.nextCheck
		if next := s.word(); eqUpperASCII(next, "WITH") || eqUpperASCII(next, "WITHOUT") {
			if !eqUpperASCII(s.word(), "TIME") || !eqUpperASCII(s.word(), "ZONE") {
				return "", false
			}
			if eqUpperASCII(next, "WITH") {
				spec += " with time zone"
			} else {
				spec += " without time zone"
			}
		} else {
			s.Pos, s.nextCheck = save, saveNext
		}
	}
	return spec, true
}

func consumeTypeCasts(s *scanner, arg *sqlExecuteArg) error {
	for s.skip(); s.Pos+1 < len(s.Src) && s.Src[s.Pos] == ':' && s.Src[s.Pos+1] == ':'; s.skip() {
		s.Pos += 2
		oid, err := parseSQLTypeName(s)
		if err != nil {
			return err
		}
		arg.oid = oid
	}
	return s.CancelErr
}

func parseSQLExecuteCancelable(src string, check func() error) (*sqlExecuteCommand, error) {
	return scanWithCancel(src, check, func(s *scanner) (*sqlExecuteCommand, error) {
		s.word() // EXECUTE
		name, err := parseSQLStatementName(s, "EXECUTE")
		if err != nil {
			return nil, err
		}
		var args []sqlExecuteArg
		if s.symbol('(') {
			if s.symbol(')') {
				return nil, newError(sqlstateSyntaxError, "EXECUTE argument list cannot be empty")
			}
			for {
				raw, err := scanSQLExecuteArg(s)
				if err != nil {
					return nil, err
				}
				arg, err := parseSQLExecuteArg(raw, check)
				if err != nil {
					return nil, err
				}
				if args = append(args, arg); len(args) > maxParameters {
					return nil, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
						"a PostgreSQL prepared statement may hold at most %d parameters", maxParameters))
				}
				if s.symbol(',') {
					continue
				}
				if !s.symbol(')') {
					return nil, newError(sqlstateSyntaxError, "expected ',' or ')' in EXECUTE argument list")
				}
				break
			}
		}
		if !s.atEnd() {
			return nil, newError(sqlstateSyntaxError, "EXECUTE has unexpected tokens after the statement")
		}
		return &sqlExecuteCommand{name: name, args: args}, nil
	})
}

func scanSQLExecuteArg(s *scanner) (string, error) {
	if s.skip(); s.CancelErr != nil {
		return "", s.CancelErr
	}
	if s.Malformed || s.Pos >= len(s.Src) {
		return "", newError(sqlstateSyntaxError, "expected expression in EXECUTE argument list")
	}
	start, depth := s.Pos, 0
	for s.Pos < len(s.Src) {
		if s.canceledAt(s.Pos) {
			return "", s.CancelErr
		}
		c := s.Src[s.Pos]
		if (c == ')' || c == ',') && depth == 0 {
			trimmed, err := pgscan.TrimSpaceCancelable(s.Src[start:s.Pos], s.check)
			if err != nil {
				return "", err
			}
			if trimmed == "" {
				return "", newError(sqlstateSyntaxError, "empty expression in EXECUTE argument list")
			}
			return trimmed, nil
		}
		switch c {
		case '(':
			depth++
			s.Pos++
		case ')':
			depth--
			s.Pos++
		case ';':
			return "", newError(sqlstateSyntaxError, "unexpected ';' in EXECUTE argument list")
		default:
			if consumed, err := skipSQLAtom(s, "EXECUTE argument"); err != nil {
				return "", err
			} else if !consumed {
				s.Pos++
			}
		}
	}
	return "", newError(sqlstateSyntaxError, "unterminated EXECUTE argument list")
}

func parseSQLExecuteArg(raw string, check func() error) (sqlExecuteArg, error) {
	s := newScanner(raw, check)
	if arg, ok, err := parseSimpleExecutePrimary(&s); err != nil {
		return sqlExecuteArg{}, err
	} else if ok {
		if err := consumeTypeCasts(&s, &arg); err != nil {
			return sqlExecuteArg{}, err
		}
		if s.skip(); s.Pos == len(s.Src) && s.CancelErr == nil {
			return arg, nil
		}
	}
	s = newScanner(raw, check)
	for s.skip(); s.Pos < len(s.Src); s.skip() {
		if s.canceledAt(s.Pos) {
			return sqlExecuteArg{}, s.CancelErr
		}
		if consumed, err := skipSQLAtom(&s, "EXECUTE argument"); err != nil {
			return sqlExecuteArg{}, err
		} else if consumed {
			continue
		}
		c := s.Src[s.Pos]
		if c == '$' || c == '?' {
			return sqlExecuteArg{}, newError(sqlstateSyntaxError, "parameters cannot be used in EXECUTE arguments")
		}
		if pgscan.IsWordByte(c) {
			if eqUpperASCII(s.word(), "DEFAULT") {
				return sqlExecuteArg{}, newError(sqlstateSyntaxError, "DEFAULT is not allowed in EXECUTE arguments")
			}
			continue
		}
		s.Pos++
	}
	return sqlExecuteArg{rawExpr: raw}, nil
}

func parseSimpleExecutePrimary(s *scanner) (sqlExecuteArg, bool, error) {
	if s.skip(); s.CancelErr != nil || s.Pos >= len(s.Src) {
		return sqlExecuteArg{}, false, s.CancelErr
	}
	switch c := s.Src[s.Pos]; {
	case c == '(':
		s.Pos++
		inner, ok, err := parseSimpleExecutePrimary(s)
		if err != nil || !ok {
			return sqlExecuteArg{}, false, err
		}
		if err := consumeTypeCasts(s, &inner); err != nil {
			return sqlExecuteArg{}, false, err
		}
		return inner, s.symbol(')'), nil
	case c == '\'':
		text, err := scanQuotedString(s, false)
		return sqlExecuteArg{text: text}, err == nil, err
	case c == '$':
		end, ok := skipDollarQuotedAt(s.Src, s.Pos)
		if !ok {
			return sqlExecuteArg{}, false, newError(sqlstateSyntaxError, "parameters cannot be used in EXECUTE arguments")
		}
		if end < 0 {
			return sqlExecuteArg{}, false, newError(sqlstateSyntaxError, "unterminated dollar-quoted literal in EXECUTE argument")
		}
		tagEnd := strings.IndexByte(s.Src[s.Pos+1:], '$') + s.Pos + 2
		body := s.Src[tagEnd : end-(tagEnd-s.Pos)]
		s.Pos = end
		return sqlExecuteArg{text: body}, true, nil
	case c == '-' || c == '+' || (c >= '0' && c <= '9') || c == '.':
		text, ok := scanSignedNumberLiteral(s)
		return sqlExecuteArg{text: text}, ok, nil
	case pgscan.IsWordByte(c):
		save, saveNext := s.Pos, s.nextCheck
		w := s.word()
		switch {
		case eqUpperASCII(w, "NULL"):
			return sqlExecuteArg{isNull: true}, true, nil
		case eqUpperASCII(w, "TRUE"):
			return sqlExecuteArg{text: "true", oid: oidBool}, true, nil
		case eqUpperASCII(w, "FALSE"):
			return sqlExecuteArg{text: "false", oid: oidBool}, true, nil
		case eqUpperASCII(w, "DEFAULT"):
			return sqlExecuteArg{}, false, newError(sqlstateSyntaxError, "DEFAULT is not allowed in EXECUTE arguments")
		case (w == "E" || w == "e") && s.Pos < len(s.Src) && s.Src[s.Pos] == '\'':
			text, err := scanQuotedString(s, true)
			return sqlExecuteArg{text: text}, err == nil, err
		case eqUpperASCII(w, "CAST") && s.symbol('('):
			inner, ok, err := parseSimpleExecutePrimary(s)
			if err != nil || !ok || consumeTypeCasts(s, &inner) != nil || !eqUpperASCII(s.word(), "AS") {
				return sqlExecuteArg{}, false, err
			}
			oid, err := parseSQLTypeName(s)
			if err != nil || !s.symbol(')') {
				return sqlExecuteArg{}, false, err
			}
			inner.oid = oid
			return inner, true, nil
		}
		s.Pos, s.nextCheck = save, saveNext
		if spec, ok := readSQLTypeSpec(s); ok {
			if s.skip(); s.Pos < len(s.Src) && s.Src[s.Pos] == '\'' {
				oid, err := resolveSQLTypeOID(spec)
				if err != nil {
					return sqlExecuteArg{}, false, err
				}
				text, err := scanQuotedString(s, false)
				return sqlExecuteArg{text: text, oid: oid}, err == nil, err
			}
		}
		s.Pos, s.nextCheck = save, saveNext
	}
	return sqlExecuteArg{}, false, nil
}

func scanQuotedString(s *scanner, escapes bool) (string, error) {
	s.Pos++ // leading '\''
	var buf strings.Builder
	for s.Pos < len(s.Src) {
		if s.canceledAt(s.Pos) {
			return "", s.CancelErr
		}
		c := s.Src[s.Pos]
		s.Pos++
		if c == '\'' {
			if s.Pos < len(s.Src) && s.Src[s.Pos] == '\'' {
				buf.WriteByte('\'')
				s.Pos++
				continue
			}
			return buf.String(), nil
		}
		if !escapes || c != '\\' {
			buf.WriteByte(c)
			continue
		}
		if s.Pos >= len(s.Src) {
			return "", newError(sqlstateSyntaxError, "unterminated escape sequence in string literal")
		}
		esc := s.Src[s.Pos]
		s.Pos++
		switch esc {
		case 'n':
			buf.WriteByte('\n')
		case 'r':
			buf.WriteByte('\r')
		case 't':
			buf.WriteByte('\t')
		case 'b':
			buf.WriteByte('\b')
		case 'f':
			buf.WriteByte('\f')
		case '\\', '\'':
			buf.WriteByte(esc)
		case 'x', 'u', 'U':
			want := map[byte]int{'x': 2, 'u': 4, 'U': 8}[esc]
			end := s.Pos
			for end < len(s.Src) && end-s.Pos < want && strings.IndexByte("0123456789abcdefABCDEF", s.Src[end]) >= 0 {
				end++
			}
			n := end - s.Pos
			if n == 0 || (esc != 'x' && n != want) {
				return "", newError(sqlstateSyntaxError, "invalid escape sequence in string literal")
			}
			val, _ := strconv.ParseUint(s.Src[s.Pos:end], 16, 32)
			if val == 0 || (esc != 'x' && !utf8.ValidRune(rune(val))) {
				return "", newError(sqlstateCharacterNotInRepertoire, "invalid escape value in string literal")
			}
			if esc == 'x' {
				buf.WriteByte(byte(val))
			} else {
				buf.WriteRune(rune(val))
			}
			s.Pos = end
		default:
			if esc >= '0' && esc <= '7' {
				end := s.Pos
				for end < len(s.Src) && end-s.Pos < 2 && s.Src[end] >= '0' && s.Src[end] <= '7' {
					end++
				}
				val, _ := strconv.ParseUint(string(esc)+s.Src[s.Pos:end], 8, 16)
				if val == 0 || val > 255 {
					return "", newError(sqlstateCharacterNotInRepertoire, "invalid octal escape value")
				}
				buf.WriteByte(byte(val))
				s.Pos = end
			} else {
				buf.WriteByte(esc)
			}
		}
	}
	return "", newError(sqlstateSyntaxError, "unterminated quoted string")
}

func scanSignedNumberLiteral(s *scanner) (string, bool) {
	save, saveNext := s.Pos, s.nextCheck
	neg := false
	if s.Pos < len(s.Src) && (s.Src[s.Pos] == '-' || s.Src[s.Pos] == '+') {
		neg = s.Src[s.Pos] == '-'
		s.Pos++
		s.skip()
	}
	start, digits := s.Pos, false
	for s.Pos < len(s.Src) && s.Src[s.Pos] >= '0' && s.Src[s.Pos] <= '9' {
		digits, s.Pos = true, s.Pos+1
	}
	if s.Pos < len(s.Src) && s.Src[s.Pos] == '.' {
		s.Pos++
		for s.Pos < len(s.Src) && s.Src[s.Pos] >= '0' && s.Src[s.Pos] <= '9' {
			digits, s.Pos = true, s.Pos+1
		}
	}
	if !digits {
		s.Pos, s.nextCheck = save, saveNext
		return "", false
	}
	if s.Pos < len(s.Src) && (s.Src[s.Pos] == 'e' || s.Src[s.Pos] == 'E') {
		expSave := s.Pos
		s.Pos++
		if s.Pos < len(s.Src) && (s.Src[s.Pos] == '+' || s.Src[s.Pos] == '-') {
			s.Pos++
		}
		expDigits := false
		for s.Pos < len(s.Src) && s.Src[s.Pos] >= '0' && s.Src[s.Pos] <= '9' {
			expDigits, s.Pos = true, s.Pos+1
		}
		if !expDigits {
			s.Pos = expSave
		}
	}
	if neg {
		return "-" + s.Src[start:s.Pos], true
	}
	return s.Src[start:s.Pos], true
}

func (s *session) executeSQLPrepare(cmd *sqlPrepareCommand) error {
	if _, exists := s.statements.get(cmd.name); exists {
		return newError(sqlstateDuplicateStatement, fmt.Sprintf("prepared statement %q already exists", cmd.name))
	}
	if s.statements.namedLen() >= maxStatements {
		return newError(sqlstateProgramLimitExceeded, fmt.Sprintf("this connection already holds %d prepared statements", maxStatements))
	}
	stmt, retained, err := s.admitPreparedStatement(cmd.name, cmd.query, cmd.paramOIDs, len(cmd.fullSQL), 0, sqlstateSyntaxError, false)
	if err != nil {
		return err
	}
	ownedName := stmt.name
	stmt.fromSQL, stmt.prepareSQL, stmt.prepareTime = true, strings.Clone(cmd.fullSQL), time.Now().UTC()
	if err := s.commitAdmittedStatement(stmt, retained); err != nil {
		return err
	}
	s.statements.set(ownedName, stmt)
	_ = s.takeCancel()
	s.w.commandComplete("PREPARE")
	return nil
}

func (s *session) executeSQLExecute(p *portal, limit int32, sendRowDesc bool) error {
	if s.sql != nil && s.sql.State() == sqldriver.SessionFailedTransaction {
		return asPGError(sqldriver.ErrTransactionFailed)
	}
	if s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction {
		if checker, ok := s.sql.(BackendSessionTransactionChecker); ok {
			if err := checker.CheckTransaction(s.operationContext()); err != nil {
				return s.backendError(err, p.stmt.sql)
			}
		}
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	cmd := p.stmt.sqlExecute
	target, ok := s.statements.get(cmd.name)
	if !ok {
		return newError(sqlstateInvalidStatementName, fmt.Sprintf("prepared statement %q does not exist", cmd.name))
	}
	if target.kind == kindPrepare || target.kind == kindExecute || target.kind == kindDeallocate {
		return newError(sqlstateSyntaxError, fmt.Sprintf("cannot EXECUTE statement %q of this kind", cmd.name))
	}
	if len(cmd.args) != target.wireParams {
		return newError(sqlstateSyntaxError, fmt.Sprintf("wrong number of parameters for prepared statement %q", cmd.name)).
			withDetail(fmt.Sprintf("Expected %d parameters but got %d.", target.wireParams, len(cmd.args)))
	}
	resolved := make([]sqlExecuteArg, len(cmd.args))
	rawParams := make([][]byte, len(cmd.args))
	for i, arg := range cmd.args {
		if arg.rawExpr != "" {
			var err error
			if arg, err = s.evalSQLExecuteExpr(arg.rawExpr); err != nil {
				return err
			}
		}
		if arg.oid != 0 && !arg.isNull {
			if d := target.parameterOID(i); d != 0 && d != oidUnknown &&
				((arg.oid == oidBool && d != oidBool && !isStringParameterOID(d)) ||
					(d == oidBool && arg.oid != oidBool && !isStringParameterOID(arg.oid))) {
				return newError(sqlstateDatatypeMismatch, fmt.Sprintf(
					"parameter $%d of type %s cannot be coerced to the expected type %s",
					i+1, pgTypeNameForOID(arg.oid), pgTypeNameForOID(d)))
			}
		}
		resolved[i] = arg
		if !arg.isNull {
			rawParams[i] = []byte(arg.text)
		}
	}
	tp := s.sparePortal
	s.sparePortal = nil
	if tp == nil {
		tp = new(portal)
	}
	tp.session = s
	tp.resetForBind("", target)
	defer s.recyclePortal(tp)

	msg := frontendMessage{params: rawParams, resultFormats: p.formats}
	if err := s.bindInto(tp, &msg, target); err != nil {
		return asPGError(err)
	}
	for wire, arg := range resolved {
		if arg.isNull || arg.oid == 0 || target.parameterOID(wire) != 0 {
			continue
		}
		val, err := bindParameterWithJSONContainer(
			rawParams[wire], formatText, arg.oid,
			target.paramKind(wire), target.paramType(wire),
			target.allowsJSONContainerParam(wire),
			&tp.valueSlots[wire], &tp.decodeStore,
		)
		if err != nil {
			return target.documentBindError(wire, asPGError(err))
		}
		tp.wireArgs[wire] = val
		if target.paramOrder == nil {
			tp.args[wire] = val
		} else {
			for occ, w := range target.paramOrder {
				if w-1 == wire {
					tp.args[occ] = val
				}
			}
		}
	}
	if sendRowDesc && len(target.cols) != 0 {
		if err := s.w.preparedRowDescription(target, p.formats); err != nil {
			return err
		}
	}
	return s.execute(tp, limit)
}

func (s *session) evalSQLExecuteExpr(expr string) (sqlExecuteArg, error) {
	sqlText := "SELECT (" + expr + ")"
	stmt, err := s.sql.Prepare(s.operationContext(), sqlText)
	if err != nil {
		return sqlExecuteArg{}, s.backendError(err, sqlText)
	}
	defer func() { _ = stmt.Close() }()
	if !stmt.ReturnsRows() || len(stmt.Columns()) != 1 {
		return sqlExecuteArg{}, newError(sqlstateSyntaxError, "EXECUTE argument expression must return a single scalar value")
	}
	var rows BackendRows
	if err := stmt.QueryInto(s.operationContext(), nil, &rows); err != nil {
		return sqlExecuteArg{}, s.backendError(err, sqlText)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() || rows.Cell(0).IsNull() {
		return sqlExecuteArg{isNull: true}, nil
	}
	cell := rows.Cell(0)
	if b, ok := cell.Bool(); ok {
		return sqlExecuteArg{text: strconv.FormatBool(b), oid: oidBool}, nil
	}
	if text, ok := cell.Text(); ok {
		return sqlExecuteArg{text: text}, nil
	}
	return sqlExecuteArg{text: string(cell.JSON())}, nil
}

func (s *session) preparedStatementsInTxShim(text string, check func() error) (*fixedResult, bool, error) {
	if s.sql == nil || s.sql.State() != sqldriver.SessionInTransaction {
		return nil, false, nil
	}
	q, ok := parseVirtualCatalogQuery(text)
	if !ok || (q.table != "pg_catalog.pg_prepared_statements" && q.table != "pg_prepared_statements") {
		return nil, false, nil
	}
	return s.virtualCatalogShim(text, check)
}

func (s *session) buildPreparedStatementsTable() ([]column, catalogRowBuilder) {
	cols := textCols("name", "statement", "prepare_time", "parameter_types", "result_types", "from_sql", "generic_plans", "custom_plans")
	type entry struct {
		name string
		stmt *prepared
	}
	entries := make([]entry, 0, s.statements.namedLen())
	for nameBytes, stmt := range s.statements.eachNamed {
		entries = append(entries, entry{name: string(nameBytes), stmt: stmt})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
	b := newCatalogRowBuilder(len(cols), len(entries))
	for _, e := range entries {
		st, stmtSQL, prepTime := e.stmt, e.stmt.sql, e.stmt.prepareTime
		if st.fromSQL && st.prepareSQL != "" {
			stmtSQL = st.prepareSQL
		}
		if prepTime.IsZero() {
			prepTime = time.Now().UTC()
		}
		b.addAll(e.name, stmtSQL, prepTime.Format("2006-01-02 15:04:05.999999+00"),
			formatOIDArray(st, true), formatOIDArray(st, false), boolWord(st.fromSQL, "true", "false"))
		b.addInt64(0)
		b.addInt64(0)
	}
	return cols, b
}

func formatOIDArray(st *prepared, params bool) string {
	var buf strings.Builder
	buf.WriteByte('{')
	if params {
		for i := range st.wireParams {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(pgTypeNameForOID(st.parameterOID(i)))
		}
	} else {
		for i, col := range st.cols {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(pgTypeNameForOID(col.typ.oid))
		}
	}
	buf.WriteByte('}')
	return buf.String()
}
