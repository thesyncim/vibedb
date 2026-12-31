package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

const maxSQLPrepares = 256

type sqlPrepareCmdKind uint8

const (
	sqlPrepareCmdPrepare sqlPrepareCmdKind = iota + 1
	sqlPrepareCmdExecute
	sqlPrepareCmdDeallocate
)

type sqlPreparedEntry struct {
	name             string
	sql              string
	stmt             *stmt
	declaredTypes    []ParamType
	gen              uint64
	layoutEpoch      *catalogLayoutEpoch
	tempEpoch        uint64
	hasDeclaredTypes bool
}

type sqlPrepareRegistry struct {
	entries []sqlPreparedEntry
	nextGen uint64
}

func (r *sqlPrepareRegistry) find(name string) *sqlPreparedEntry {
	for i := range r.entries {
		if r.entries[i].name == name {
			return &r.entries[i]
		}
	}
	return nil
}

func (r *sqlPrepareRegistry) findGen(name string, gen uint64) *sqlPreparedEntry {
	for i := range r.entries {
		if r.entries[i].name == name && r.entries[i].gen == gen {
			return &r.entries[i]
		}
	}
	return nil
}

func (r *sqlPrepareRegistry) deallocate(name string, all bool) (bool, error) {
	if all {
		r.reset()
		return true, nil
	}
	for i := range r.entries {
		if r.entries[i].name == name {
			err := r.entries[i].stmt.Close()
			last := len(r.entries) - 1
			r.entries[i] = r.entries[last]
			r.entries[last] = sqlPreparedEntry{}
			r.entries = r.entries[:last]
			if len(r.entries) == 0 && cap(r.entries) > 8 {
				r.entries = nil
			}
			return true, err
		}
	}
	return false, nil
}

func (r *sqlPrepareRegistry) reset() {
	for i := range r.entries {
		if r.entries[i].stmt != nil {
			_ = r.entries[i].stmt.Close()
			r.entries[i].stmt = nil
		}
	}
	clear(r.entries)
	r.entries = nil
}

func (c *conn) resetSQLPrepares() {
	if c != nil {
		c.sqlPrepares.reset()
	}
}

// DeallocateSQL removes one or all session-scoped SQL-level prepared statements.
// It returns found=false when a named statement is absent so wire adapters can
// unify extended-protocol and SQL-level DEALLOCATE lookup.
func (s *Session) DeallocateSQL(name string, all bool) (bool, error) {
	if err := s.ready(context.Background()); err != nil {
		return false, err
	}
	return s.conn.sqlPrepares.deallocate(name, all)
}

type sqlPrepareCommand struct {
	name             string
	bodySQL          string
	target           *stmt
	declaredTypes    []ParamType
	args             []any
	argExprs         []string
	targetGen        uint64
	kind             sqlPrepareCmdKind
	all              bool
	hasDeclaredTypes bool
}

func (cmd *sqlPrepareCommand) returnsRows() bool {
	if cmd == nil || cmd.kind != sqlPrepareCmdExecute || cmd.target == nil {
		return false
	}
	t := cmd.target
	return t.query != nil || t.explain || t.mutationCTE || t.outputProcedure() != nil
}

func (cmd *sqlPrepareCommand) targetKind() sqlast.Kind {
	if cmd != nil && cmd.target != nil && cmd.target.tree != nil {
		if cmd.target.explain {
			return sqlast.KindSelect
		}
		return cmd.target.tree.Kind
	}
	switch cmd.kind {
	case sqlPrepareCmdPrepare:
		return sqlast.KindPrepare
	case sqlPrepareCmdExecute:
		return sqlast.KindExecute
	case sqlPrepareCmdDeallocate:
		return sqlast.KindDeallocate
	default:
		return sqlast.KindSelect
	}
}

// matchSQLPrepareLead performs a zero-alloc prefix check for PREPARE, EXECUTE,
// or DEALLOCATE (ignoring leading ASCII whitespace).
func matchSQLPrepareLead(src string) (sqlPrepareCmdKind, int) {
	i := skipASCIIWhitespace(src, 0)
	if i >= len(src) {
		return 0, 0
	}
	rem := src[i:]
	switch rem[0] {
	case 'p', 'P':
		if len(rem) >= 7 && eqFoldASCII(rem[:7], "prepare") && isWordBoundary(rem, 7) {
			return sqlPrepareCmdPrepare, i + 7
		}
	case 'e', 'E':
		if len(rem) >= 7 && eqFoldASCII(rem[:7], "execute") && isWordBoundary(rem, 7) {
			return sqlPrepareCmdExecute, i + 7
		}
	case 'd', 'D':
		if len(rem) >= 10 && eqFoldASCII(rem[:10], "deallocate") && isWordBoundary(rem, 10) {
			return sqlPrepareCmdDeallocate, i + 10
		}
	}
	return 0, 0
}

func (c *conn) prepareSQLPrepareStmt(_ context.Context, origSrc string) (*stmt, bool, error) {
	kind, pos := matchSQLPrepareLead(origSrc)
	if kind == 0 {
		return nil, false, nil
	}
	var (
		cmd      *sqlPrepareCommand
		stmtKind sqlast.Kind
		err      error
	)
	switch kind {
	case sqlPrepareCmdPrepare:
		cmd, err = parseSQLPrepare(origSrc, pos)
		stmtKind = sqlast.KindPrepare
	case sqlPrepareCmdDeallocate:
		cmd, err = parseSQLDeallocate(origSrc, pos)
		stmtKind = sqlast.KindDeallocate
	case sqlPrepareCmdExecute:
		cmd, err = c.parseSQLExecute(origSrc, pos)
		if err == nil {
			stmtKind = cmd.targetKind()
		}
	default:
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	return &stmt{
		conn:       c,
		text:       strings.Clone(origSrc),
		tree:       &sqlast.Statement{Kind: stmtKind},
		sqlPrepare: cmd,
	}, true, nil
}

func parseSQLPrepare(src string, pos int) (*sqlPrepareCommand, error) {
	name, next, err := readSQLIdentifier(src, pos, "prepared statement name")
	if err != nil {
		return nil, err
	}
	i := skipSQLWSAndComments(src, next)
	// Reject PREPARE TRANSACTION '...' explicitly while allowing a statement named "transaction".
	if w, after := readSQLBareWord(src, pos); eqFoldASCII(w, "transaction") {
		j := skipSQLWSAndComments(src, after)
		if j < len(src) && src[j] == '\'' {
			return nil, &wasmFuncError{"0A000", "prepared transactions are not supported"}
		}
	}
	var declaredTypes []ParamType
	var hasDeclaredTypes bool
	if i < len(src) && src[i] == '(' {
		items, closePos, err := splitSQLCommaList(src, i)
		if err != nil {
			return nil, err
		}
		if len(items) == 1 && items[0] == "" {
			return nil, &wasmFuncError{"42601", "PREPARE parameter type list cannot be empty"}
		}
		declaredTypes = make([]ParamType, len(items))
		for idx, item := range items {
			pt, err := parseSQLParamTypeName(item)
			if err != nil {
				return nil, err
			}
			declaredTypes[idx] = pt
		}
		hasDeclaredTypes = true
		i = skipSQLWSAndComments(src, closePos)
	}
	asWord, afterAs := readSQLBareWord(src, i)
	if !eqFoldASCII(asWord, "as") {
		return nil, &wasmFuncError{"42601", "PREPARE requires AS <statement>"}
	}
	body, err := trimTrailingSemicolon(src[afterAs:])
	if err != nil {
		return nil, err
	}
	if body == "" {
		return nil, &wasmFuncError{"42601", "PREPARE requires a statement after AS"}
	}
	// Disallow nested PREPARE / EXECUTE / DEALLOCATE / DECLARE / FETCH / MOVE / CLOSE.
	if k, _ := matchSQLPrepareLead(body); k != 0 {
		return nil, &wasmFuncError{"42601", "utility statements cannot be prepared with PREPARE"}
	}
	if matchSQLDeclareLead(body) != 0 {
		return nil, &wasmFuncError{"42601", "DECLARE CURSOR cannot be prepared with PREPARE"}
	}
	return &sqlPrepareCommand{
		kind:             sqlPrepareCmdPrepare,
		name:             name,
		bodySQL:          strings.Clone(body),
		declaredTypes:    declaredTypes,
		hasDeclaredTypes: hasDeclaredTypes,
	}, nil
}

func parseSQLDeallocate(src string, pos int) (*sqlPrepareCommand, error) {
	i := skipSQLWSAndComments(src, pos)
	if w, after := readSQLBareWord(src, i); eqFoldASCII(w, "prepare") {
		i = skipSQLWSAndComments(src, after)
	}
	if i >= len(src) {
		return nil, &wasmFuncError{"42601", "DEALLOCATE requires a prepared statement name or ALL"}
	}
	if src[i] != '"' {
		if w, after := readSQLBareWord(src, i); eqFoldASCII(w, "all") {
			if err := expectSQLEnd(src, after, "DEALLOCATE"); err != nil {
				return nil, err
			}
			return &sqlPrepareCommand{kind: sqlPrepareCmdDeallocate, all: true}, nil
		}
	}
	name, next, err := readSQLIdentifier(src, i, "prepared statement name")
	if err != nil {
		return nil, err
	}
	if err := expectSQLEnd(src, next, "DEALLOCATE"); err != nil {
		return nil, err
	}
	return &sqlPrepareCommand{kind: sqlPrepareCmdDeallocate, name: name}, nil
}

func (c *conn) parseSQLExecute(src string, pos int) (*sqlPrepareCommand, error) {
	name, next, err := readSQLIdentifier(src, pos, "prepared statement name")
	if err != nil {
		return nil, err
	}
	entry := c.sqlPrepares.find(name)
	if entry == nil {
		return nil, &wasmFuncError{"26000", fmt.Sprintf("prepared statement %q does not exist", name)}
	}
	i := skipSQLWSAndComments(src, next)
	var rawArgs []string
	if i < len(src) && src[i] == '(' {
		items, closePos, err := splitSQLCommaList(src, i)
		if err != nil {
			return nil, err
		}
		if len(items) == 1 && items[0] == "" {
			return nil, &wasmFuncError{"42601", "EXECUTE argument list cannot be empty"}
		}
		rawArgs = items
		i = closePos
	}
	if err := expectSQLEnd(src, i, "EXECUTE"); err != nil {
		return nil, err
	}
	expected := entry.stmt.NumInput()
	if entry.hasDeclaredTypes && len(entry.declaredTypes) > expected {
		expected = len(entry.declaredTypes)
	}
	if len(rawArgs) != expected {
		return nil, &wasmFuncError{"42601", fmt.Sprintf(
			"wrong number of parameters for prepared statement %q: expected %d, got %d",
			name, expected, len(rawArgs))}
	}
	var args []any
	var argExprs []string
	if len(rawArgs) > 0 {
		args = make([]any, len(rawArgs))
		for idx, expr := range rawArgs {
			val, ok, parseErr := parseSQLExecuteLiteral(expr)
			if parseErr != nil {
				return nil, parseErr
			}
			if ok {
				if idx < len(entry.declaredTypes) {
					val, err = coerceSQLPrepareArg(val, entry.declaredTypes[idx])
					if err != nil {
						return nil, err
					}
				}
				args[idx] = val
			} else {
				if argExprs == nil {
					argExprs = make([]string, len(rawArgs))
				}
				argExprs[idx] = strings.Clone(expr)
			}
		}
	}
	return &sqlPrepareCommand{
		kind:             sqlPrepareCmdExecute,
		name:             name,
		args:             args,
		argExprs:         argExprs,
		declaredTypes:    entry.declaredTypes,
		hasDeclaredTypes: entry.hasDeclaredTypes,
		target:           entry.stmt,
		targetGen:        entry.gen,
	}, nil
}

func (c *conn) evalSQLPrepareArgExpr(ctx context.Context, expr string) (any, error) {
	evalSQL := "SELECT " + expr
	st, err := c.prepareContextMode(ctx, evalSQL, false, nil)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	r, err := st.queryRows(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if !r.cursor.Next() {
		return nil, nil
	}
	val := r.value(r.cursor.Cell(0))
	if b, ok := val.([]byte); ok {
		val = string(b)
	}
	return val, nil
}

func (c *conn) resolveSQLPrepareArgs(ctx context.Context, cmd *sqlPrepareCommand) ([]any, error) {
	target := cmd.target
	userN := target.NumInput()
	if userN == 0 {
		return nil, nil
	}
	userArgs := make([]any, userN)
	for i := 0; i < userN && i < len(cmd.args); i++ {
		if cmd.argExprs != nil && cmd.argExprs[i] != "" {
			v, err := c.evalSQLPrepareArgExpr(ctx, cmd.argExprs[i])
			if err != nil {
				return nil, err
			}
			if i < len(cmd.declaredTypes) {
				v, err = coerceSQLPrepareArg(v, cmd.declaredTypes[i])
				if err != nil {
					return nil, err
				}
			}
			userArgs[i] = v
		} else {
			userArgs[i] = cmd.args[i]
		}
	}
	if len(target.paramOrder) == 0 {
		out := c.resetArgs(len(userArgs))
		copy(out, userArgs)
		return out, nil
	}
	out := c.resetArgs(len(target.paramOrder))
	for i, num := range target.paramOrder {
		if num < 1 || num > len(userArgs) {
			clear(out)
			return nil, fmt.Errorf("vibedb: invalid parameter index %d", num)
		}
		out[i] = userArgs[num-1]
	}
	return out, nil
}

func (c *conn) currentPrepareEpochs() (*catalogLayoutEpoch, uint64) {
	var layoutEpoch *catalogLayoutEpoch
	if c.tx != nil && c.tx.layoutEpoch != nil {
		layoutEpoch = c.tx.layoutEpoch
	} else if c.db != nil {
		layoutEpoch = c.db.layoutEpoch.Load()
	}
	var tempEpoch uint64
	if c.temps != nil {
		tempEpoch = c.temps.epoch
	}
	return layoutEpoch, tempEpoch
}

func (c *conn) prepareSQLPrepareExecute(ctx context.Context, cmd *sqlPrepareCommand) ([]any, error) {
	entry := c.sqlPrepares.findGen(cmd.name, cmd.targetGen)
	if entry == nil {
		return nil, &wasmFuncError{"26000", fmt.Sprintf("prepared statement %q does not exist", cmd.name)}
	}
	layoutEpoch, tempEpoch := c.currentPrepareEpochs()
	if entry.layoutEpoch != layoutEpoch || entry.tempEpoch != tempEpoch {
		paramHints := prepareParamHintsForBody(entry.sql, entry.declaredTypes)
		prevRetain := c.retainReadPreparation
		c.retainReadPreparation = true
		replanned, err := c.prepareContextMode(ctx, entry.sql, false, paramHints)
		c.retainReadPreparation = prevRetain
		if err != nil {
			return nil, err
		}
		if entry.stmt != nil {
			_ = entry.stmt.Close()
		}
		entry.stmt = replanned
		entry.layoutEpoch = layoutEpoch
		entry.tempEpoch = tempEpoch
		cmd.target = replanned
	}
	return c.resolveSQLPrepareArgs(ctx, cmd)
}

func (c *conn) execSQLPrepare(ctx context.Context, cmd *sqlPrepareCommand) (sqldriver.Result, error) {
	switch cmd.kind {
	case sqlPrepareCmdPrepare:
		if c.sqlPrepares.find(cmd.name) != nil {
			return nil, &wasmFuncError{"42P05", fmt.Sprintf("prepared statement %q already exists", cmd.name)}
		}
		if len(c.sqlPrepares.entries) >= maxSQLPrepares {
			return nil, &wasmFuncError{"54000", "too many prepared statements"}
		}
		paramHints := prepareParamHintsForBody(cmd.bodySQL, cmd.declaredTypes)
		prevRetain := c.retainReadPreparation
		c.retainReadPreparation = true
		inner, err := c.prepareContextMode(ctx, cmd.bodySQL, false, paramHints)
		c.retainReadPreparation = prevRetain
		if err != nil {
			return nil, err
		}
		layoutEpoch, tempEpoch := c.currentPrepareEpochs()
		c.sqlPrepares.nextGen++
		c.sqlPrepares.entries = append(c.sqlPrepares.entries, sqlPreparedEntry{
			name:             cmd.name,
			sql:              cmd.bodySQL,
			stmt:             inner,
			declaredTypes:    cmd.declaredTypes,
			hasDeclaredTypes: cmd.hasDeclaredTypes,
			gen:              c.sqlPrepares.nextGen,
			layoutEpoch:      layoutEpoch,
			tempEpoch:        tempEpoch,
		})
		return sqldriver.RowsAffected(0), nil

	case sqlPrepareCmdDeallocate:
		found, err := c.sqlPrepares.deallocate(cmd.name, cmd.all)
		if err != nil {
			return nil, err
		}
		if !cmd.all && !found {
			return nil, &wasmFuncError{"26000", fmt.Sprintf("prepared statement %q does not exist", cmd.name)}
		}
		return sqldriver.RowsAffected(0), nil

	case sqlPrepareCmdExecute:
		args, err := c.prepareSQLPrepareExecute(ctx, cmd)
		if err != nil {
			return nil, err
		}
		return cmd.target.exec(ctx, args)
	}
	return nil, errors.New("vibedb: invalid SQL prepare command")
}

func (c *conn) querySQLPrepare(ctx context.Context, cmd *sqlPrepareCommand) (*rows, error) {
	if cmd == nil || cmd.kind != sqlPrepareCmdExecute {
		return nil, errors.New("vibedb: invalid SQL execute query")
	}
	args, err := c.prepareSQLPrepareExecute(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return cmd.target.queryRows(ctx, args)
}

// prepareParamHintsForBody avoids passing trailing unused parameter type hints
// when the body SQL references fewer placeholders than declared in PREPARE.
func prepareParamHintsForBody(body string, declared []ParamType) []ParamType {
	if len(declared) == 0 {
		return nil
	}
	hasDollar := false
	qCount := 0
	for i := 0; i < len(body); i++ {
		if next, ok := skipSQLStringOrComment(body, i); ok {
			i = next - 1
			continue
		}
		switch body[i] {
		case '$':
			if i+1 < len(body) && body[i+1] >= '0' && body[i+1] <= '9' {
				hasDollar = true
			}
		case '?':
			qCount++
		}
	}
	if hasDollar {
		return declared
	}
	if qCount == 0 {
		return nil
	}
	if len(declared) > qCount {
		return declared[:qCount]
	}
	return declared
}
