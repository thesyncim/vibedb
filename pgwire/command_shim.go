package pgwire

import (
	"context"
	"fmt"
	"github.com/thesyncim/vibekit/pgscan"
	"math"
	"strconv"
)

// fixedRows stores a rectangular table of nullable text values in a flat
// contiguous []string buffer (16 bytes/cell, zero padding) plus a lazy
// occupancy bitset (1 bit/cell, nil when every cell is non-NULL).
type fixedRows struct {
	ncols int
	nrows int
	vals  []string
	valid []uint64 // nil means all cells non-NULL; bit (r*ncols+c)==1 means non-NULL
}

func (r fixedRows) len() int { return r.nrows }

func (r fixedRows) isValid(idx int) bool {
	return r.valid == nil || r.valid[idx>>6]&(uint64(1)<<(idx&63)) != 0
}

func (r fixedRows) at(row, col int) catalogCell {
	idx := row*r.ncols + col
	if !r.isValid(idx) {
		return catalogCell{}
	}
	return catalogCell{val: r.vals[idx], valid: true}
}

func (r *fixedRows) reserve(nrows int) {
	if nrows <= 0 || r.ncols <= 0 {
		return
	}
	need := nrows * r.ncols
	if need > cap(r.vals) {
		next := make([]string, len(r.vals), need)
		copy(next, r.vals)
		r.vals = next
	}
	words := (need + 63) >> 6
	if words > cap(r.valid) {
		next := make([]uint64, len(r.valid), words)
		copy(next, r.valid)
		r.valid = next
	}
}

// addBlankRow reserves one all-NULL row and returns its base index in vals.
func (r *fixedRows) addBlankRow() int {
	base := len(r.vals)
	need := base + r.ncols
	if need > cap(r.vals) {
		newCap := max(cap(r.vals)*2, need, r.ncols*16)
		next := make([]string, need, newCap)
		copy(next, r.vals)
		r.vals = next
	} else {
		r.vals = r.vals[:need]
	}
	words := (need + 63) >> 6
	if words > cap(r.valid) {
		newCap := max(cap(r.valid)*2, words)
		next := make([]uint64, words, newCap)
		copy(next, r.valid)
		r.valid = next
	} else if words > len(r.valid) {
		r.valid = r.valid[:words]
	}
	r.nrows++
	return base
}

func (r *fixedRows) discardLastRow() {
	if r.nrows <= 0 {
		return
	}
	r.nrows--
	base := r.nrows * r.ncols
	clear(r.vals[base:])
	r.vals = r.vals[:base]
	if r.valid != nil {
		for i := base; i < base+r.ncols; i++ {
			r.valid[i>>6] &^= uint64(1) << (i & 63)
		}
	}
}

func (r *fixedRows) set(base, col int, val string) {
	if col < 0 {
		return
	}
	idx := base + col
	r.vals[idx] = val
	r.valid[idx>>6] |= uint64(1) << (idx & 63)
}

func singleRowFixed(vals []string, valid []uint64) fixedRows {
	return fixedRows{ncols: len(vals), nrows: 1, vals: vals, valid: valid}
}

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
	eval    func() fixedRows
	cols    []column
	rows    fixedRows
	notices []string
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
	value catalogCell
	eval  func() catalogCell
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
		if s.CancelErr != nil {
			result = fixedResult{}
			recognized = false
			err = s.CancelErr
		}
	}()
	if !eqUpperASCII(s.word(), "SELECT") {
		return fixedResult{}, false, nil
	}
	var cols []column
	var vals []string
	var valid []uint64
	var evals []func() catalogCell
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
		idx := len(cols)
		cols = append(cols, column{name: col.name, typ: col.typ})
		vals = append(vals, col.value.val)
		if !col.value.valid {
			if valid == nil {
				valid = make([]uint64, (idx+64)>>6)
				for i := range idx {
					valid[i>>6] |= uint64(1) << (i & 63)
				}
			}
		} else if valid != nil {
			if (idx >> 6) >= len(valid) {
				valid = append(valid, 0)
			}
			valid[idx>>6] |= uint64(1) << (idx & 63)
		}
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
		baseVals := vals
		baseValid := valid
		colEvals := evals
		return fixedResult{
			cols: cols,
			eval: func() fixedRows {
				out := make([]string, len(baseVals))
				copy(out, baseVals)
				var outValid []uint64
				if baseValid != nil {
					outValid = make([]uint64, len(baseValid))
					copy(outValid, baseValid)
				}
				for i, ev := range colEvals {
					if ev != nil {
						c := ev()
						out[i] = c.val
						if !c.valid {
							if outValid == nil {
								outValid = make([]uint64, (len(out)+63)>>6)
								for j := range len(out) {
									outValid[j>>6] |= uint64(1) << (j & 63)
								}
							}
							outValid[i>>6] &^= uint64(1) << (i & 63)
						} else if outValid != nil {
							outValid[i>>6] |= uint64(1) << (i & 63)
						}
					}
				}
				return singleRowFixed(out, outValid)
			},
			tag: "SELECT 1",
		}, true, nil
	}
	return fixedResult{
		cols: cols,
		rows: singleRowFixed(vals, valid),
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
		return shimColumn{name: "session_user", value: cellVal(fn.user), typ: typeText}, true
	}
	return shimColumn{}, false
}

func (fn shimFunctions) currentUserColumn(name string) shimColumn {
	if fn.currentUser != nil {
		get := fn.currentUser
		return shimColumn{
			name: name,
			typ:  typeText,
			eval: func() catalogCell {
				return cellVal(get())
			},
		}
	}
	return shimColumn{name: name, value: cellVal(fn.user), typ: typeText}
}

// parseShimItem recognizes one select-list item.
func (fn shimFunctions) parseShimItem(s *scanner) (shimColumn, bool) {
	if n, ok := s.number(); ok {
		// Only a plain decimal integer is the shim's. A digit run that
		// continues as a word, a fraction or an exponent (0x10, 1_000, 1.5,
		// 1e3, 1abc) belongs to the SQL lexer, which spells it exactly as
		// PostgreSQL does.
		if s.Pos < len(s.Src) && (pgscan.IsWordByte(s.Src[s.Pos]) || s.Src[s.Pos] == '.') {
			return shimColumn{}, false
		}
		v, typ := integerLiteral(n)
		return shimColumn{name: "?column?", value: cellVal(v), typ: typ}, true
	}
	if str, ok := s.quoted(); ok {
		return shimColumn{name: "?column?", value: cellVal(str), typ: typeText}, true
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
	if eqUpperASCII(word, "NOT") && s.symbol('(') {
		inner, ok := fn.parseShimItem(s)
		if !ok || inner.typ.oid != oidBool || !s.symbol(')') {
			return shimColumn{}, false
		}
		if inner.eval != nil {
			ev := inner.eval
			return shimColumn{name: "?column?", typ: typeBool, eval: func() catalogCell {
				c := ev()
				if !c.valid {
					return c
				}
				return cellVal(boolWord(c.val != "t", "t", "f"))
			}}, true
		}
		if !inner.value.valid {
			return shimColumn{name: "?column?", typ: typeBool}, true
		}
		return shimColumn{name: "?column?", value: cellVal(boolWord(inner.value.val != "t", "t", "f")), typ: typeBool}, true
	}
	switch {
	case eqUpperASCII(word, "NULL"):
		return shimColumn{name: "?column?", typ: typeText}, true
	case eqUpperASCII(word, "TRUE"), eqUpperASCII(word, "FALSE"):
		v := boolWord(eqUpperASCII(word, "TRUE"), "t", "f")
		return shimColumn{name: "?column?", value: cellVal(v), typ: typeBool}, true
	case eqUpperASCII(word, "CURRENT_CATALOG"):
		return shimColumn{name: "current_catalog", value: cellVal(fn.database), typ: typeText}, true
	}
	if eqUpperASCII(word, "VIBEDB_CANCEL_JOB") && fn.session != nil && s.symbol('(') {
		lit, ok := s.number()
		id, err := strconv.ParseUint(lit, 10, 63)
		if !ok || err != nil || !s.symbol(')') {
			return shimColumn{}, false
		}
		return shimColumn{name: "vibedb_cancel_job", typ: typeBool, eval: func() catalogCell {
			v := "f"
			if c, ok := fn.session.sql.(interface {
				CancelJob(context.Context, uint64) (bool, error)
			}); ok {
				if cancelled, _ := c.CancelJob(fn.session.operationContext(), id); cancelled {
					v = "t"
				}
			}
			return cellVal(v)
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
			eval: func() catalogCell {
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
				return cellVal(v)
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
		return shimColumn{name: "current_schemas", value: cellVal(v), typ: columnType{oid: 1009, size: -1}}, true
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
		return shimColumn{name: "version", value: cellVal(fn.server.effectiveVersionString()), typ: typeText}, true
	case eqUpperASCII(word, "CURRENT_DATABASE"):
		return shimColumn{name: "current_database", value: cellVal(fn.database), typ: typeText}, true
	case eqUpperASCII(word, "CURRENT_SCHEMA"):
		return shimColumn{name: "current_schema", value: cellVal("public"), typ: typeText}, true
	case eqUpperASCII(word, "GETDATABASEENCODING"):
		return shimColumn{name: "getdatabaseencoding", value: cellVal("UTF8"), typ: typeText}, true
	case eqUpperASCII(word, "PG_NUMA_AVAILABLE"):
		return shimColumn{name: "pg_numa_available", value: cellVal("f"), typ: typeBool}, true
	case eqUpperASCII(word, "PG_BACKEND_PID"):
		return shimColumn{name: "pg_backend_pid", value: cellVal(strconv.Itoa(int(fn.pid))), typ: typeInt8}, true
	case eqUpperASCII(word, "PG_NOTIFICATION_QUEUE_USAGE"):
		srv := fn.server
		return shimColumn{
			name: "pg_notification_queue_usage",
			typ:  typeFloat8,
			eval: func() catalogCell {
				var usage float64
				if srv != nil && srv.notifyHub != nil {
					usage = srv.notifyHub.queueUsage()
				}
				return cellVal(strconv.FormatFloat(usage, 'g', -1, 64))
			},
		}, true
	case eqUpperASCII(word, "PG_STAT_STATEMENTS_RESET"):
		srv := fn.server
		return shimColumn{
			name: "pg_stat_statements_reset",
			typ:  typeText,
			eval: func() catalogCell {
				if srv != nil {
					srv.resetStatementStats()
				}
				return catalogCell{}
			},
		}, true
	}
	return shimColumn{}, false
}

// parseAlias reads an optional output name, with or without AS.
func (s *scanner) parseAlias() (string, bool) {
	save := s.Pos
	word := s.word()
	if word == "" {
		s.Pos = save
		return "", false
	}
	if eqUpperASCII(word, "AS") {
		name := s.word()
		if name == "" {
			s.Pos = save
			return "", false
		}
		return name, true
	}
	// A bare word here is an alias only if the item is complete; anything else
	// means this is not a statement the shim understands, and the caller's
	// atEnd check will reject it.
	return word, true
}
