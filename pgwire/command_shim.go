package pgwire

import (
	"context"
	"fmt"
	"math"
	"strconv"
)

// A fixedResult is a result set this package produces itself rather than
// executing: SHOW, and the handful of niladic expressions a driver's handshake
// asks for.
type fixedResult struct {
	discovery *discoveryQuery
	liveJobs  *virtualCatalogQuery
	// eval, when non-nil, computes the result rows at Execute time rather than
	// Parse time. Side-effecting shim functions (pg_stat_statements_reset,
	// pg_cancel_backend, pg_terminate_backend) MUST use eval so Parse/Describe
	// and malformed queries never trigger side effects and repeated Executions
	// of a prepared statement re-run the function.
	eval func() [][]*string
	cols []column
	rows [][]*string
	// tag is the CommandComplete tag, which for a fixed result is always one of
	// PostgreSQL's own command tags so a client's tag parsing keeps working.
	tag string
}

// shimFunctions is the complete set of expressions the literal-SELECT shim
// evaluates. It is a fixed table and not an expression evaluator, and the
// distinction matters: this exists so a client's connect sequence and health
// check succeed, not so that arbitrary SQL scalar expressions work. Anything
// not in it falls through to the real SQL front end, which refuses it with a
// position.
//
// The values are computed per session because two of them depend on it.
type shimFunctions struct {
	session     *session
	database    string
	user        string
	currentUser func() string
	pid         int32
	server      *Server
}

// A shimColumn is one recognized select-list item.
type shimColumn struct {
	name  string
	value *string
	eval  func() *string
	typ   columnType
}

// parseFixedSelect recognizes a SELECT with no FROM whose every item is a
// literal or one of the niladic expressions above, and returns its result.
//
// The second result reports whether the statement was one of those. A false
// means "not mine", not "invalid": the caller hands it to the SQL front end,
// which is the thing that knows how to reject it accurately.
func (fn shimFunctions) parseFixedSelect(src string) (fixedResult, bool, error) {
	return fn.parseFixedSelectCancelable(src, nil)
}

func (fn shimFunctions) parseFixedSelectCancelable(
	src string,
	check func() error,
) (result fixedResult, recognized bool, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			result = fixedResult{}
			recognized = false
			err = s.cancelErr
		}
	}()
	if !eqUpperASCII(s.word(), "SELECT") {
		return fixedResult{}, false, nil
	}
	var cols []column
	var row []*string
	var evals []func() *string
	hasEval := false
	for {
		col, ok := fn.parseShimItem(&s)
		if !ok {
			return fixedResult{}, false, nil
		}
		// An explicit output name wins, exactly as AS does in real SQL.
		if alias, ok := s.parseAlias(); ok {
			col.name = alias
		}
		if len(cols) >= maxResultColumns {
			return fixedResult{}, true, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"a SELECT list may hold at most %d columns", maxResultColumns))
		}
		cols = append(cols, column{name: col.name, typ: col.typ})
		row = append(row, col.value)
		evals = append(evals, col.eval)
		if col.eval != nil {
			hasEval = true
		}
		if !s.symbol(',') {
			break
		}
	}
	if !s.atEnd() {
		return fixedResult{}, false, nil
	}
	if hasEval {
		baseRow := row
		colEvals := evals
		return fixedResult{
			cols: cols,
			eval: func() [][]*string {
				out := make([]*string, len(baseRow))
				copy(out, baseRow)
				for i, ev := range colEvals {
					if ev != nil {
						out[i] = ev()
					}
				}
				return [][]*string{out}
			},
			tag: "SELECT 1",
		}, true, nil
	}
	return fixedResult{
		cols: cols,
		rows: [][]*string{row},
		tag:  "SELECT 1",
	}, true, nil
}

// integerLiteral types a decimal integer constant the way PostgreSQL's
// lexer does: int4 when it fits, then int8, else numeric. Its text is the
// value's output form, without leading zeros.
func integerLiteral(digits string) (string, columnType) {
	i := 0
	for i < len(digits)-1 && digits[i] == '0' {
		i++
	}
	digits = digits[i:]
	n, err := strconv.ParseInt(digits, 10, 64)
	switch {
	case err != nil:
		return digits, typeNumeric
	case n <= math.MaxInt32:
		return digits, typeInt4
	default:
		return digits, typeInt8
	}
}

func (fn shimFunctions) userShimColumn(word string) (shimColumn, bool) {
	switch {
	case eqUpperASCII(word, "CURRENT_USER"):
		return fn.currentUserColumn("current_user"), true
	case eqUpperASCII(word, "USER"):
		return fn.currentUserColumn("user"), true
	case eqUpperASCII(word, "SESSION_USER"):
		v := fn.user
		return shimColumn{name: "session_user", value: &v, typ: typeText}, true
	}
	return shimColumn{}, false
}

func (fn shimFunctions) currentUserColumn(name string) shimColumn {
	if fn.currentUser != nil {
		get := fn.currentUser
		return shimColumn{
			name: name,
			typ:  typeText,
			eval: func() *string {
				v := get()
				return &v
			},
		}
	}
	v := fn.user
	return shimColumn{name: name, value: &v, typ: typeText}
}

// parseShimItem recognizes one select-list item.
func (fn shimFunctions) parseShimItem(s *scanner) (shimColumn, bool) {
	if n, ok := s.number(); ok {
		// Only a plain decimal integer is the shim's. A digit run that
		// continues as a word, a fraction or an exponent (0x10, 1_000, 1.5,
		// 1e3, 1abc) belongs to the SQL lexer, which spells it exactly as
		// PostgreSQL does.
		if s.pos < len(s.src) && (isWordByte(s.src[s.pos]) || s.src[s.pos] == '.') {
			return shimColumn{}, false
		}
		v, typ := integerLiteral(n)
		return shimColumn{name: "?column?", value: &v, typ: typ}, true
	}
	if str, ok := s.quoted(); ok {
		v := str
		return shimColumn{name: "?column?", value: &v, typ: typeText}, true
	}
	word := s.word()
	if word == "" {
		return shimColumn{}, false
	}
	// A pg_catalog qualifier is stripped, because pg_catalog is the implicit
	// schema of every built-in and clients write it both ways.
	if eqUpperASCII(word, "PG_CATALOG") && s.symbol('.') {
		word = s.word()
	}
	if col, ok := fn.userShimColumn(word); ok {
		return col, true
	}
	switch {
	case eqUpperASCII(word, "NULL"):
		return shimColumn{name: "?column?", value: nil, typ: typeText}, true
	case eqUpperASCII(word, "TRUE"), eqUpperASCII(word, "FALSE"):
		v := boolWord(eqUpperASCII(word, "TRUE"), "t", "f")
		return shimColumn{name: "?column?", value: &v, typ: typeBool}, true
	case eqUpperASCII(word, "CURRENT_CATALOG"):
		v := fn.database
		return shimColumn{name: "current_catalog", value: &v, typ: typeText}, true
	}
	if eqUpperASCII(word, "VIBEDB_CANCEL_JOB") && fn.session != nil && s.symbol('(') {
		lit, ok := s.number()
		id, err := strconv.ParseUint(lit, 10, 63)
		if !ok || err != nil || !s.symbol(')') {
			return shimColumn{}, false
		}
		return shimColumn{name: "vibedb_cancel_job", typ: typeBool, eval: func() *string {
			v := "f"
			if c, ok := fn.session.sql.(interface {
				CancelJob(context.Context, uint64) (bool, error)
			}); ok {
				if cancelled, _ := c.CancelJob(fn.session.operationContext(), id); cancelled {
					v = "t"
				}
			}
			return &v
		}}, true
	}
	// Single-argument backend control functions: pg_cancel_backend(pid) and
	// pg_terminate_backend(pid).
	if isTerminate := eqUpperASCII(word, "PG_TERMINATE_BACKEND"); isTerminate || eqUpperASCII(word, "PG_CANCEL_BACKEND") {
		if !s.symbol('(') {
			return shimColumn{}, false
		}
		pidLit, ok := s.number()
		if !ok || !s.symbol(')') {
			return shimColumn{}, false
		}
		pidVal, err := strconv.ParseInt(pidLit, 10, 32)
		if err != nil {
			return shimColumn{}, false
		}
		name := "pg_cancel_backend"
		if isTerminate {
			name = "pg_terminate_backend"
		}
		srv, user, targetPID := fn.server, fn.user, int32(pidVal)
		return shimColumn{
			name: name,
			typ:  typeBool,
			eval: func() *string {
				var signaled bool
				if isTerminate {
					signaled = srv.terminateBackendByPID(user, targetPID)
				} else {
					signaled = srv.cancelBackendByPID(user, targetPID)
				}
				v := "f"
				if signaled {
					v = "t"
				}
				return &v
			},
		}, true
	}
	if eqUpperASCII(word, "CURRENT_SCHEMAS") {
		if !s.symbol('(') {
			return shimColumn{}, false
		}
		arg := s.word()
		if !s.symbol(')') {
			return shimColumn{}, false
		}
		var v string
		switch {
		case eqUpperASCII(arg, "FALSE"):
			v = "{public}"
		case eqUpperASCII(arg, "TRUE"):
			v = "{pg_catalog,public}"
		default:
			return shimColumn{}, false
		}
		return shimColumn{name: "current_schemas", value: &v, typ: columnType{oid: 1009, size: -1}}, true
	}
	// The remaining forms are function calls and must be followed by "()".
	if !s.symbol('(') || !s.symbol(')') {
		return shimColumn{}, false
	}
	if col, ok := fn.userShimColumn(word); ok {
		return col, true
	}
	switch {
	case eqUpperASCII(word, "VERSION"):
		v := versionString
		return shimColumn{name: "version", value: &v, typ: typeText}, true
	case eqUpperASCII(word, "CURRENT_DATABASE"):
		v := fn.database
		return shimColumn{name: "current_database", value: &v, typ: typeText}, true
	case eqUpperASCII(word, "CURRENT_SCHEMA"):
		v := "public"
		return shimColumn{name: "current_schema", value: &v, typ: typeText}, true
	case eqUpperASCII(word, "PG_BACKEND_PID"):
		v := strconv.Itoa(int(fn.pid))
		return shimColumn{name: "pg_backend_pid", value: &v, typ: typeInt8}, true
	case eqUpperASCII(word, "PG_STAT_STATEMENTS_RESET"):
		srv := fn.server
		return shimColumn{
			name: "pg_stat_statements_reset",
			typ:  typeText,
			eval: func() *string {
				if srv != nil {
					srv.resetStatementStats()
				}
				return nil
			},
		}, true
	}
	return shimColumn{}, false
}

// parseAlias reads an optional output name, with or without AS.
func (s *scanner) parseAlias() (string, bool) {
	save := s.pos
	word := s.word()
	if word == "" {
		s.pos = save
		return "", false
	}
	if eqUpperASCII(word, "AS") {
		name := s.word()
		if name == "" {
			s.pos = save
			return "", false
		}
		return name, true
	}
	// A bare word here is an alias only if the item is complete; anything else
	// means this is not a statement the shim understands, and the caller's
	// atEnd check will reject it.
	return word, true
}
