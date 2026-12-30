package pgwire

import (
	"fmt"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/pgscan"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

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
			trimmed, err := pgscan.TrimSpaceCancelable(s.src[start:s.pos], s.check)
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
		if pgscan.IsWordByte(c) {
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
		end, ok, _ := skipDollarQuotedCancelable(s.src, s.pos, nil)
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
	case pgscan.IsWordByte(c):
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
