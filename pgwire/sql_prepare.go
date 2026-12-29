package pgwire

import (
	"fmt"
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
	if s.cancelErr != nil {
		return "", s.cancelErr
	}
	if s.malformed || s.pos >= len(s.src) {
		return "", newError(sqlstateSyntaxError, cmd+" requires a prepared statement name")
	}
	var name string
	if s.src[s.pos] == '"' {
		s.pos++
		var stack [128]byte
		buf, closed := stack[:0], false
		for s.pos < len(s.src) {
			if s.canceledAt(s.pos) {
				return "", s.cancelErr
			}
			c := s.src[s.pos]
			s.pos++
			if c == '"' {
				if s.pos < len(s.src) && s.src[s.pos] == '"' {
					buf = append(buf, '"')
					s.pos++
					continue
				}
				closed = true
				break
			}
			buf = append(buf, c)
		}
		if !closed || len(buf) == 0 {
			return "", newError(sqlstateSyntaxError, "malformed quoted statement name in "+cmd)
		}
		name = string(buf)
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
	c := s.src[s.pos]
	switch {
	case (c == 'E' || c == 'e') && s.pos+1 < len(s.src) && s.src[s.pos+1] == '\'' &&
		(s.pos == 0 || !isWordByte(s.src[s.pos-1])):
		i := s.pos + 2
		for i < len(s.src) {
			if s.canceledAt(i) {
				return false, s.cancelErr
			}
			if s.src[i] == '\\' {
				i += 2
				continue
			}
			if s.src[i] == '\'' {
				if i+1 < len(s.src) && s.src[i+1] == '\'' {
					i += 2
					continue
				}
				s.pos = i + 1
				return true, nil
			}
			i++
		}
		return false, newError(sqlstateSyntaxError, "unterminated escape string literal in "+what)
	case c == '\'' || c == '"':
		end, ok, err := skipQuotedCheckedCancelable(s.src, s.pos, c, s.check)
		if err != nil {
			s.cancelErr = err
			return false, err
		}
		if !ok {
			return false, newError(sqlstateSyntaxError, "unterminated quoted literal in "+what)
		}
		s.pos = end
		return true, nil
	case c == '$':
		end, ok := skipDollarQuotedAt(s.src, s.pos)
		if !ok {
			return false, nil
		}
		if end < 0 {
			return false, newError(sqlstateSyntaxError, "unterminated dollar-quoted literal in "+what)
		}
		s.pos = end
		return true, nil
	case c == '-' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '-':
		end, err := skipLineCommentCancelable(s.src, s.pos, s.check)
		if err != nil {
			s.cancelErr = err
			return false, err
		}
		s.pos = end
		return true, nil
	case c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*':
		end, ok, err := skipBlockCommentCancelable(s.src, s.pos, s.check)
		if err != nil {
			s.cancelErr = err
			return false, err
		}
		if !ok {
			s.malformed = true
			return false, newError(sqlstateSyntaxError, "unterminated block comment in "+what)
		}
		s.pos = end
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
	for endTag < len(src) && isWordByte(src[endTag]) {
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

func parseSQLPrepareCancelable(src string, check func() error) (cmd *sqlPrepareCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd, err = nil, s.cancelErr
		}
	}()
	s.word() // PREPARE
	name, err := parseSQLStatementName(&s, "PREPARE")
	if err != nil {
		return nil, err
	}
	var paramOIDs []int32
	if s.symbol('(') {
		if s.symbol(')') {
			return nil, newError(sqlstateSyntaxError, "PREPARE parameter type list cannot be empty")
		}
		for {
			oid, err := parseSQLTypeName(&s)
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
	body, err := scanSQLStatementBody(&s)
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
}

func validatePreparableBody(body string, check func() error) error {
	s := newScanner(body, check)
	word := s.word()
	if s.cancelErr != nil {
		return s.cancelErr
	}
	if word == "" {
		if s.skip(); s.pos < len(s.src) && s.src[s.pos] == '(' {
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
	if s.cancelErr != nil {
		return "", s.cancelErr
	}
	if s.malformed {
		return "", newError(sqlstateSyntaxError, "malformed comment in PREPARE body")
	}
	start, semanticEnd := s.pos, s.pos
	for s.pos < len(s.src) {
		if s.canceledAt(s.pos) {
			return "", s.cancelErr
		}
		c := s.src[s.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' {
			s.pos++
			continue
		}
		if c == ';' {
			s.pos++
			if s.skip(); s.malformed || s.pos != len(s.src) {
				return "", newError(sqlstateSyntaxError, "PREPARE body cannot contain multiple statements")
			}
			break
		}
		isComment := (c == '-' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '-') ||
			(c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*')
		consumed, err := skipSQLAtom(s, "PREPARE")
		if err != nil {
			return "", err
		}
		if !consumed {
			s.pos++
		}
		if !isComment {
			semanticEnd = s.pos
		}
	}
	text, err := trimSpaceCancelable(s.src[start:semanticEnd], s.check)
	if err != nil {
		return "", err
	}
	s.pos = len(s.src)
	return text, nil
}

func parseSQLTypeName(s *scanner) (int32, error) {
	raw, ok := readSQLTypeSpec(s)
	if !ok {
		if s.cancelErr != nil {
			return 0, s.cancelErr
		}
		return 0, newError(sqlstateSyntaxError, "expected a type name")
	}
	return resolveSQLTypeOID(raw)
}

func readSQLTypeSpec(s *scanner) (string, bool) {
	if s.skip(); s.cancelErr != nil || s.pos >= len(s.src) {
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
		for s.pos < len(s.src) && depth > 0 {
			if s.canceledAt(s.pos) {
				return "", false
			}
			if s.src[s.pos] == '(' {
				depth++
			} else if s.src[s.pos] == ')' {
				depth--
			}
			s.pos++
		}
		if depth != 0 {
			return "", false
		}
	}
	if spec == "timestamp" || spec == "time" {
		save, saveNext := s.pos, s.nextCheck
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
			s.pos, s.nextCheck = save, saveNext
		}
	}
	return spec, true
}

func consumeTypeCasts(s *scanner, arg *sqlExecuteArg) error {
	for s.skip(); s.pos+1 < len(s.src) && s.src[s.pos] == ':' && s.src[s.pos+1] == ':'; s.skip() {
		s.pos += 2
		oid, err := parseSQLTypeName(s)
		if err != nil {
			return err
		}
		arg.oid = oid
	}
	return s.cancelErr
}

func parseSQLExecuteCancelable(src string, check func() error) (cmd *sqlExecuteCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd, err = nil, s.cancelErr
		}
	}()
	s.word() // EXECUTE
	name, err := parseSQLStatementName(&s, "EXECUTE")
	if err != nil {
		return nil, err
	}
	var args []sqlExecuteArg
	if s.symbol('(') {
		if s.symbol(')') {
			return nil, newError(sqlstateSyntaxError, "EXECUTE argument list cannot be empty")
		}
		for {
			raw, err := scanSQLExecuteArg(&s)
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
}

func scanSQLExecuteArg(s *scanner) (string, error) {
	if s.skip(); s.cancelErr != nil {
		return "", s.cancelErr
	}
	if s.malformed || s.pos >= len(s.src) {
		return "", newError(sqlstateSyntaxError, "expected expression in EXECUTE argument list")
	}
	start, depth := s.pos, 0
	for s.pos < len(s.src) {
		if s.canceledAt(s.pos) {
			return "", s.cancelErr
		}
		c := s.src[s.pos]
		if (c == ')' || c == ',') && depth == 0 {
			trimmed, err := trimSpaceCancelable(s.src[start:s.pos], s.check)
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
			s.pos++
		case ')':
			depth--
			s.pos++
		case ';':
			return "", newError(sqlstateSyntaxError, "unexpected ';' in EXECUTE argument list")
		default:
			if consumed, err := skipSQLAtom(s, "EXECUTE argument"); err != nil {
				return "", err
			} else if !consumed {
				s.pos++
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
		if s.skip(); s.pos == len(s.src) && s.cancelErr == nil {
			return arg, nil
		}
	}
	s = newScanner(raw, check)
	for s.skip(); s.pos < len(s.src); s.skip() {
		if s.canceledAt(s.pos) {
			return sqlExecuteArg{}, s.cancelErr
		}
		if consumed, err := skipSQLAtom(&s, "EXECUTE argument"); err != nil {
			return sqlExecuteArg{}, err
		} else if consumed {
			continue
		}
		c := s.src[s.pos]
		if c == '$' || c == '?' {
			return sqlExecuteArg{}, newError(sqlstateSyntaxError, "parameters cannot be used in EXECUTE arguments")
		}
		if isWordByte(c) {
			if eqUpperASCII(s.word(), "DEFAULT") {
				return sqlExecuteArg{}, newError(sqlstateSyntaxError, "DEFAULT is not allowed in EXECUTE arguments")
			}
			continue
		}
		s.pos++
	}
	return sqlExecuteArg{rawExpr: raw}, nil
}

func parseSimpleExecutePrimary(s *scanner) (sqlExecuteArg, bool, error) {
	if s.skip(); s.cancelErr != nil || s.pos >= len(s.src) {
		return sqlExecuteArg{}, false, s.cancelErr
	}
	switch c := s.src[s.pos]; {
	case c == '(':
		s.pos++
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
		end, ok := skipDollarQuotedAt(s.src, s.pos)
		if !ok {
			return sqlExecuteArg{}, false, newError(sqlstateSyntaxError, "parameters cannot be used in EXECUTE arguments")
		}
		if end < 0 {
			return sqlExecuteArg{}, false, newError(sqlstateSyntaxError, "unterminated dollar-quoted literal in EXECUTE argument")
		}
		tagEnd := strings.IndexByte(s.src[s.pos+1:], '$') + s.pos + 2
		body := s.src[tagEnd : end-(tagEnd-s.pos)]
		s.pos = end
		return sqlExecuteArg{text: body}, true, nil
	case c == '-' || c == '+' || (c >= '0' && c <= '9') || c == '.':
		text, ok := scanSignedNumberLiteral(s)
		return sqlExecuteArg{text: text}, ok, nil
	case isWordByte(c):
		save, saveNext := s.pos, s.nextCheck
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
		case (w == "E" || w == "e") && s.pos < len(s.src) && s.src[s.pos] == '\'':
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
		s.pos, s.nextCheck = save, saveNext
		if spec, ok := readSQLTypeSpec(s); ok {
			if s.skip(); s.pos < len(s.src) && s.src[s.pos] == '\'' {
				oid, err := resolveSQLTypeOID(spec)
				if err != nil {
					return sqlExecuteArg{}, false, err
				}
				text, err := scanQuotedString(s, false)
				return sqlExecuteArg{text: text, oid: oid}, err == nil, err
			}
		}
		s.pos, s.nextCheck = save, saveNext
	}
	return sqlExecuteArg{}, false, nil
}

func scanQuotedString(s *scanner, escapes bool) (string, error) {
	s.pos++ // leading '\''
	var buf strings.Builder
	for s.pos < len(s.src) {
		if s.canceledAt(s.pos) {
			return "", s.cancelErr
		}
		c := s.src[s.pos]
		s.pos++
		if c == '\'' {
			if s.pos < len(s.src) && s.src[s.pos] == '\'' {
				buf.WriteByte('\'')
				s.pos++
				continue
			}
			return buf.String(), nil
		}
		if !escapes || c != '\\' {
			buf.WriteByte(c)
			continue
		}
		if s.pos >= len(s.src) {
			return "", newError(sqlstateSyntaxError, "unterminated escape sequence in string literal")
		}
		esc := s.src[s.pos]
		s.pos++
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
			end := s.pos
			for end < len(s.src) && end-s.pos < want && strings.IndexByte("0123456789abcdefABCDEF", s.src[end]) >= 0 {
				end++
			}
			n := end - s.pos
			if n == 0 || (esc != 'x' && n != want) {
				return "", newError(sqlstateSyntaxError, "invalid escape sequence in string literal")
			}
			val, _ := strconv.ParseUint(s.src[s.pos:end], 16, 32)
			if val == 0 || (esc != 'x' && !utf8.ValidRune(rune(val))) {
				return "", newError(sqlstateCharacterNotInRepertoire, "invalid escape value in string literal")
			}
			if esc == 'x' {
				buf.WriteByte(byte(val))
			} else {
				buf.WriteRune(rune(val))
			}
			s.pos = end
		default:
			if esc >= '0' && esc <= '7' {
				end := s.pos
				for end < len(s.src) && end-s.pos < 2 && s.src[end] >= '0' && s.src[end] <= '7' {
					end++
				}
				val, _ := strconv.ParseUint(string(esc)+s.src[s.pos:end], 8, 16)
				if val == 0 || val > 255 {
					return "", newError(sqlstateCharacterNotInRepertoire, "invalid octal escape value")
				}
				buf.WriteByte(byte(val))
				s.pos = end
			} else {
				buf.WriteByte(esc)
			}
		}
	}
	return "", newError(sqlstateSyntaxError, "unterminated quoted string")
}

func scanSignedNumberLiteral(s *scanner) (string, bool) {
	save, saveNext := s.pos, s.nextCheck
	neg := false
	if s.pos < len(s.src) && (s.src[s.pos] == '-' || s.src[s.pos] == '+') {
		neg = s.src[s.pos] == '-'
		s.pos++
		s.skip()
	}
	start, digits := s.pos, false
	for s.pos < len(s.src) && s.src[s.pos] >= '0' && s.src[s.pos] <= '9' {
		digits, s.pos = true, s.pos+1
	}
	if s.pos < len(s.src) && s.src[s.pos] == '.' {
		s.pos++
		for s.pos < len(s.src) && s.src[s.pos] >= '0' && s.src[s.pos] <= '9' {
			digits, s.pos = true, s.pos+1
		}
	}
	if !digits {
		s.pos, s.nextCheck = save, saveNext
		return "", false
	}
	if s.pos < len(s.src) && (s.src[s.pos] == 'e' || s.src[s.pos] == 'E') {
		expSave := s.pos
		s.pos++
		if s.pos < len(s.src) && (s.src[s.pos] == '+' || s.src[s.pos] == '-') {
			s.pos++
		}
		expDigits := false
		for s.pos < len(s.src) && s.src[s.pos] >= '0' && s.src[s.pos] <= '9' {
			expDigits, s.pos = true, s.pos+1
		}
		if !expDigits {
			s.pos = expSave
		}
	}
	if neg {
		return "-" + s.src[start:s.pos], true
	}
	return s.src[start:s.pos], true
}

func (s *session) executeSQLPrepare(cmd *sqlPrepareCommand) error {
	if _, exists := s.statements.get(cmd.name); exists {
		return newError(sqlstateDuplicateStatement, fmt.Sprintf("prepared statement %q already exists", cmd.name))
	}
	if s.statements.namedLen() >= maxStatements {
		return newError(sqlstateProgramLimitExceeded, fmt.Sprintf("this connection already holds %d prepared statements", maxStatements))
	}
	charge := preparedChargeAdd(preparedInputCharge(cmd.name, cmd.query, len(cmd.paramOIDs)), len(cmd.fullSQL))
	if s.statementBytes+charge > maxPreparedInputBytes {
		s.dropParked()
	}
	retained := s.statementBytes + charge
	if charge > maxPreparedInputBytes || retained > maxPreparedInputBytes {
		return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"prepared statements on one connection may retain at most %d bytes", maxPreparedInputBytes))
	}
	ownedName, ownedQuery, err := ownPreparedTextCancelable(cmd.name, cmd.query, s.cancelCheck)
	if err != nil {
		return asPGErrorIn(err, cmd.query)
	}
	stmt, err := s.prepare(ownedName, ownedQuery, cmd.paramOIDs)
	if err != nil {
		return err
	}
	if len(cmd.paramOIDs) > stmt.wireParams {
		stmt.release()
		return newError(sqlstateSyntaxError, fmt.Sprintf(
			"PREPARE declares %d parameter types, but the statement has %d parameters",
			len(cmd.paramOIDs), stmt.wireParams))
	}
	derivedCharge := stmt.derivedCharge()
	if parked := s.statementBytes; retained > maxPreparedInputBytes-derivedCharge && s.dropParked() {
		retained -= parked - s.statementBytes
	}
	if derivedCharge > maxPreparedInputBytes-charge || retained > maxPreparedInputBytes-derivedCharge {
		stmt.release()
		return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"prepared statements on one connection may retain at most %d bytes", maxPreparedInputBytes))
	}
	charge += derivedCharge
	retained += derivedCharge
	stmt.retainedBytes = charge
	if len(cmd.paramOIDs) != 0 {
		stmt.paramOIDs = append([]int32(nil), cmd.paramOIDs...)
	}
	if err := stmt.validateDeclaredParamOIDs(); err != nil {
		stmt.release()
		return err
	}
	stmt.fromSQL, stmt.prepareSQL, stmt.prepareTime = true, strings.Clone(cmd.fullSQL), time.Now().UTC()
	added := retained - s.statementBytes
	s.statementBytes = retained
	if err := s.syncConnMem(); err != nil {
		s.statementBytes -= added
		stmt.release()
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
					"parameter $%d is of type %s but expression is of type %s",
					i+1, pgTypeNameForOID(d), pgTypeNameForOID(arg.oid)))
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
