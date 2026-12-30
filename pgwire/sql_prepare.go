package pgwire

import (
	"fmt"
	"github.com/thesyncim/vibekit/pgscan"
	"strings"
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
		var ok bool
		name, ok = s.readDoubleQuoted()
		if !ok {
			if s.cancelErr != nil {
				return "", s.cancelErr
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
	c := s.src[s.pos]
	switch {
	case (c == 'E' || c == 'e') && s.pos+1 < len(s.src) && s.src[s.pos+1] == '\'' &&
		(s.pos == 0 || !pgscan.IsWordByte(s.src[s.pos-1])):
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
		end, ok, err := pgscan.SkipQuotedCheckedCancelable(s.src, s.pos, c, s.check)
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
		end, ok, _ := skipDollarQuotedCancelable(s.src, s.pos, nil)
		if !ok {
			return false, nil
		}
		if end < 0 {
			return false, newError(sqlstateSyntaxError, "unterminated dollar-quoted literal in "+what)
		}
		s.pos = end
		return true, nil
	case c == '-' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '-':
		end, err := pgscan.SkipLineCommentCancelable(s.src, s.pos, s.check)
		if err != nil {
			s.cancelErr = err
			return false, err
		}
		s.pos = end
		return true, nil
	case c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*':
		end, ok, err := pgscan.SkipBlockCommentCancelable(s.src, s.pos, s.check)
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
	text, err := pgscan.TrimSpaceCancelable(s.src[start:semanticEnd], s.check)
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
