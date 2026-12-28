package sqlfunc

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ExceptionTransaction isolates a protected block's writes. A failed
// rollback is fatal, even if an enclosing handler would match the error.
type ExceptionTransaction interface {
	BeginException(context.Context) error
	EndException(context.Context, bool) error
	ExceptionState(error) string
}

type exceptionClause struct {
	states []string
	body   []stmtNode
}

type exceptionTarget struct {
	states []string
	pc     int
}

type exceptionRegion struct {
	catchDepth             int
	stateSlot, messageSlot uint32
	parent                 int
	targets                []exceptionTarget
}

func conditionState(name string) string {
	var buf [32]byte
	if len(name) > len(buf) {
		return ""
	}
	switch string(appendLowerUTF8(buf[:0], []byte(name))) {
	case "assert_failure":
		return "P0004"
	case "case_not_found":
		return "20000"
	case "check_violation":
		return "23514"
	case "data_exception":
		return "22000"
	case "division_by_zero":
		return "22012"
	case "foreign_key_violation":
		return "23503"
	case "insufficient_privilege":
		return "42501"
	case "integrity_constraint_violation":
		return "23000"
	case "invalid_text_representation":
		return "22P02"
	case "no_data_found":
		return "P0002"
	case "not_null_violation":
		return "23502"
	case "numeric_value_out_of_range":
		return "22003"
	case "others":
		return "*"
	case "raise_exception":
		return "P0001"
	case "too_many_rows":
		return "P0003"
	case "undefined_table":
		return "42P01"
	case "unique_violation":
		return "23505"
	}
	return ""
}

func (p *parser) parseExceptionClauses() ([]exceptionClause, error) {
	tok, e := p.l.peek()
	if e != nil || !tok.isKeyword("EXCEPTION") {
		return nil, e
	}
	_, _ = p.l.next()
	var out []exceptionClause
	for {
		tok, e = p.l.peek()
		if e != nil {
			return nil, e
		}
		if !tok.isKeyword("WHEN") {
			if len(out) == 0 {
				return nil, fmt.Errorf("%w: expected WHEN after EXCEPTION", ErrCompile)
			}
			return out, nil
		}
		_, _ = p.l.next()
		var clause exceptionClause
		for {
			t, e := p.l.next()
			if e != nil {
				return nil, e
			}
			state := conditionState(t.lit)
			if t.isKeyword("SQLSTATE") {
				v, e := p.l.next()
				if e != nil || v.kind != tokString || len(v.lit) != 5 || strings.Trim(v.lit, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ") != "" {
					return nil, fmt.Errorf("%w: invalid SQLSTATE", ErrCompile)
				}
				state = v.lit
			}
			if state == "" || t.kind != tokIdent {
				return nil, &blockError{"42704", fmt.Errorf("%w: unknown exception condition %s", ErrCompile, t.raw)}
			}
			clause.states = append(clause.states, state)
			sep, e := p.l.next()
			if e != nil {
				return nil, e
			}
			if sep.isKeyword("THEN") {
				break
			}
			if !sep.isKeyword("OR") {
				return nil, fmt.Errorf("%w: expected OR or THEN", ErrCompile)
			}
		}
		clause.body, e = p.parseStmtList("WHEN", "END")
		if e != nil {
			return nil, e
		}
		out = append(out, clause)
	}
}

func (c *compiler) emitProtectedBlock(b *blockStmt) error {
	parent := c.protected
	i := len(c.fn.regions)
	c.fn.regions = append(c.fn.regions, exceptionRegion{parent: parent})
	c.protected = i + 1
	c.emit(opEnterBlock, uint32(i+1), 0)
	for _, st := range b.stmts {
		if err := c.emitStmt(st); err != nil {
			return err
		}
	}
	c.protected = parent
	exits := []int{c.emit(opLeaveBlock, 0, uint32(parent))}
	// The handler runs outside this savepoint. Rethrow still refers to
	// its original error, including from inside a nested protected body.
	outerHandler := c.handler
	c.handler = i + 1
	c.handlerDepth++
	c.pushScope()
	defer c.popScope()
	state, msg := c.allocLocal(), c.allocLocal()
	c.bindLocal("sqlstate", localBinding{slot: state, isConst: true})
	c.bindLocal("sqlerrm", localBinding{slot: msg, isConst: true})
	c.fn.regions[i].stateSlot, c.fn.regions[i].messageSlot = state, msg
	for _, cl := range b.handlers {
		c.fn.regions[i].targets = append(c.fn.regions[i].targets, exceptionTarget{cl.states, len(c.fn.code)})
		for _, st := range cl.body {
			if err := c.emitStmt(st); err != nil {
				return err
			}
		}
		exits = append(exits, c.emit(opJump, 0, 0))
	}
	c.handlerDepth--
	c.handler = outerHandler
	for _, pc := range exits {
		c.patchJump(pc, len(c.fn.code))
	}
	return nil
}

type exceptionFrame struct {
	// Keep the original error, including SQLSTATE, cause and detail. Lexical
	// slots let nested handlers complete without hiding the outer error.
	first  error
	nested []error
	active int
	tx     ExceptionTransaction
	fatal  bool
}

func (x *exceptionFrame) mark(s *EvalScratch, fn *CompiledFunc, in inst) error {
	if in.op == opEnterBlock {
		if x.tx != nil {
			if err := x.tx.BeginException(s.blockCtx); err != nil {
				x.fatal = true
				return err
			}
		}
		x.active = int(in.arg)
		return nil
	}
	for x.active != int(in.aux) {
		if x.tx != nil {
			if err := x.tx.EndException(s.blockCtx, false); err != nil {
				x.fatal = true
				return err
			}
		}
		x.active = fn.regions[x.active-1].parent
	}
	return nil
}

func (x *exceptionFrame) remember(depth int, err error) {
	if depth == 1 {
		x.first = err
		return
	}
	for len(x.nested) < depth-1 {
		x.nested = append(x.nested, nil)
	}
	x.nested[depth-2] = err
}

func (x *exceptionFrame) rethrow(depth uint32) error {
	switch depth {
	case 0:
		return &blockError{"0Z002", errors.New("RAISE without parameters cannot be used outside an exception handler")}
	case 1:
		return x.first
	default:
		return x.nested[depth-2]
	}
}

func (x *exceptionFrame) state(err error) string {

	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrMaxLoopIterations), errors.Is(err, ErrMaxRecursionDepth), errors.Is(err, ErrOutputLimit):
		return ""

	case errors.Is(err, ErrDivisionByZero):
		return "22012"
	case errors.Is(err, ErrTypeMismatch):
		return "42804"
	}
	if diag, ok := errors.AsType[interface {
		error
		SQLState() string
	}](err); ok {
		return diag.SQLState()
	}
	if x.tx != nil {
		return x.tx.ExceptionState(err)
	}
	return ""
}

func (r *exceptionRegion) match(state string) int {
	if len(state) != 5 {
		return 0
	}
	for _, target := range r.targets {
		for _, code := range target.states {
			if code == "*" && state != "57014" && state != "P0004" || code == state || len(code) == 5 && code[2:] == "000" && code[:2] == state[:2] {
				return target.pc
			}
		}
	}
	return 0
}

// runCode drops the evaluation stack and unlinks the frame on every exit.
// Reattach the same locals on a match. PostgreSQL rolls back writes but
// retains local variable values as of the failure.
func (fn *CompiledFunc) runProtected(s *EvalScratch, base int) (Value, error) {
	var x exceptionFrame
	if s.depth == 1 && s.mutation != nil {
		var ok bool
		x.tx, ok = s.mutation.(ExceptionTransaction)
		if !ok {
			s.depth--
			s.locals = s.locals[:base]
			return NullValue(), ErrUnsupportedBlock
		}
	}
	pc := 0
	for {
		v, err := fn.runCode(s, base, pc, &x)
		if x.fatal || x.active == 0 {
			return v, err
		}
		state := ""
		if err != nil {
			state = x.state(err)
		}
		pc = 0
		for x.active != 0 {
			r := &fn.regions[x.active-1]
			x.active = r.parent
			if x.tx != nil {
				cleanup := s.blockCtx
				if cleanup.Done() != nil {
					cleanup = context.WithoutCancel(cleanup)
				}
				if end := x.tx.EndException(cleanup, err != nil); end != nil {
					return NullValue(), errors.Join(err, end)
				}
			}
			if pc = r.match(state); pc != 0 {
				if r.catchDepth != 0 {
					x.remember(r.catchDepth, err)
				}
				var message []byte
				if diagnostic, ok := err.(interface{ SQLMessageBytes() []byte }); ok {
					message = diagnostic.SQLMessageBytes()
				} else {
					message = []byte(err.Error())
				}
				if len(message)+len(state) > MaxOutputBytes-len(s.arena) {
					return NullValue(), ErrOutputLimit
				}
				s.locals = s.locals[:base+fn.numLocals]
				s.locals[base+int(r.stateSlot)] = TextValue(s.AppendBytes([]byte(state)))
				s.locals[base+int(r.messageSlot)] = TextValue(s.AppendBytes(message))
				break
			}
		}
		if pc == 0 {
			return v, err
		}
		s.depth++
	}
}
