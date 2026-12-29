package sqlfunc

import (
	"context"
	"errors"
	"fmt"
)

// ErrUnsupportedBlock distinguishes an unsupported statement from a malformed
// block. The parser visits all branches, including those that cannot execute.
var ErrUnsupportedBlock = fmt.Errorf("%w: unsupported PL/pgSQL statement", ErrCompile)

type blockError struct {
	state string
	cause error
}

func (e *blockError) Error() string    { return e.cause.Error() }
func (e *blockError) Unwrap() error    { return e.cause }
func (e *blockError) SQLState() string { return e.state }

// CompileBlock compiles an already decoded DO body. Do not unwrap it as a
// second SQL literal or register the transient program under a function name.
func CompileBlock(body string, reg *Registry) (*CompiledFunc, error) {
	return CompileBlockWithDML(body, reg, nil)
}

// CompileBlockWithDML compiles an anonymous DO body with optional DML support
// via add. When add is nil, only scalar PL/pgSQL statements are permitted.
func CompileBlockWithDML(body string, reg *Registry, add func(string, []int) error) (*CompiledFunc, error) {
	spec := FuncSpec{
		Name: "inline_code_block", Schema: "pg_catalog", Language: "plpgsql",
		ReturnType: "void", Body: body,
	}
	var (
		fn  *CompiledFunc
		err error
	)
	if add == nil {
		fn, err = compileNormalized(spec)
	} else {
		fn, err = compileProgram(spec, add)
	}
	if err != nil {
		var classified *blockError
		if errors.Is(err, ErrUnsupportedBlock) || errors.As(err, &classified) {
			return nil, err
		}
		return nil, &blockError{"42601", err}
	}
	fn.reg = reg
	return fn, nil
}

// EvalBlock evaluates a parameterless program using the existing scalar VM.
// The session owns scratch. Never retain its current request after execution.
func (fn *CompiledFunc) EvalBlock(ctx context.Context, scratch *EvalScratch) error {
	return fn.EvalBlockArgs(ctx, nil, scratch)
}

// EvalBlockArgs executes a void program with the supplied procedure arguments.
func (fn *CompiledFunc) EvalBlockArgs(ctx context.Context, args []Value, scratch *EvalScratch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if scratch == nil {
		scratch = NewEvalScratch()
	}
	scratch.blockCtx = ctx
	_, err := fn.EvalInto(args, scratch)
	scratch.blockCtx = nil
	if err == nil {
		return nil
	}
	return mapBlockError(err)
}

func mapBlockError(err error) error {
	switch {
	case errors.Is(err, ErrDivisionByZero):
		return &blockError{"22012", err}
	case errors.Is(err, ErrUnknownFunction), errors.Is(err, ErrArityMismatch):
		return &blockError{"42883", err}
	case errors.Is(err, ErrMaxLoopIterations), errors.Is(err, ErrMaxRecursionDepth), errors.Is(err, ErrOutputLimit):
		return &blockError{"54000", err}
	case errors.Is(err, ErrTypeMismatch):
		return &blockError{"42804", err}
	}
	return err
}

type raiseStmt struct {
	code      string
	rethrow   bool
	assertion exprNode
	format    string
	args      []exprNode
}

func (*raiseStmt) stmtTag() {}

func (p *parser) parseRaise() (stmtNode, error) {
	_, _ = p.l.next() // RAISE
	message, err := p.l.next()
	if err == nil && message.kind == tokSemi {
		return &raiseStmt{rethrow: true}, nil
	}
	if err == nil && message.isKeyword("EXCEPTION") {
		message, err = p.l.next()
	}
	if err != nil {
		return nil, err
	}
	if message.kind != tokString {
		return nil, fmt.Errorf("%w: expected RAISE [EXCEPTION] 'message'", ErrUnsupportedBlock)
	}
	st := &raiseStmt{format: message.lit}
	for {
		t, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if t.kind != tokComma {
			break
		}
		_, _ = p.l.next()
		arg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		st.args = append(st.args, arg)
	}
	params := 0
	for i := 0; i < len(st.format); i++ {
		if st.format[i] == '%' {
			if i+1 < len(st.format) && st.format[i+1] == '%' {
				i++
			} else {
				params++
			}
		}
	}
	if params != len(st.args) {
		return nil, fmt.Errorf("%w: RAISE expects %d arguments, got %d", ErrCompile, params, len(st.args))
	}
	if t, err := p.l.peek(); err == nil && t.isKeyword("USING") {
		st.code, err = p.parseRaiseCode()
		if err != nil {
			return nil, err
		}
	}
	return st, p.expectSemi("RAISE")
}

func (p *parser) parseAssert() (stmtNode, error) {
	_, _ = p.l.next() // ASSERT
	condition, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	st := &raiseStmt{assertion: condition}
	t, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if t.kind == tokComma {
		_, _ = p.l.next()
		msg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		st.args = []exprNode{msg}
	}
	return st, p.expectSemi("ASSERT")
}

func (c *compiler) emitRaise(st *raiseStmt) error {
	if st.rethrow {
		if c.handler != 0 {
			c.fn.regions[c.handler-1].catchDepth = c.handlerDepth
		}
		c.emit(opRethrow, uint32(c.handlerDepth), 0)
		return nil
	}
	var skip int
	if st.assertion != nil {
		if err := c.emitExpr(st.assertion); err != nil {
			return err
		}
		// ASSERT evaluates its message only on false or NULL.
		failed := c.emit(opJumpIfFalseOrNull, 0, 0)
		skip = c.emit(opJump, 0, 0)
		c.patchJump(failed, len(c.fn.code))
	}
	for _, arg := range st.args {
		if err := c.emitExpr(arg); err != nil {
			return err
		}
	}
	if st.code != "" {
		// Store the five-byte code with its format, keeping the instruction compact.
		c.emit(opRaiseCode, c.addBytesConst(st.code+st.format), uint32(len(st.args)))
	} else if st.assertion == nil {
		c.emit(opRaise, c.addBytesConst(st.format), uint32(len(st.args)))
	} else {
		c.emit(opAssertFailed, 0, uint32(len(st.args)))
		c.patchJump(skip, len(c.fn.code))
	}
	return nil
}

func (fn *CompiledFunc) raiseError(in inst, args []Value) error {
	if in.op == opCaseNotFound {
		return &blockError{"20000", errors.New("case not found")}
	}
	if in.op == opAssertFailed {
		if len(args) == 0 || args[0].IsNull() {
			return &blockError{"P0004", errors.New("assertion failed")}
		}
		msg, err := appendRaiseValue(nil, args[0])
		if err != nil {
			return err
		}
		return &blockError{"P0004", errors.New(string(msg))}
	}
	format := fn.constBytes[in.arg]
	state := "P0001"
	if in.op == opRaiseCode {
		state = string(format[:5])
		format = format[5:]
	}
	var msg []byte
	for i := 0; i < len(format); i++ {
		if len(msg) >= MaxOutputBytes {
			return ErrOutputLimit
		}
		if format[i] != '%' {
			msg = append(msg, format[i])
		} else if i+1 < len(format) && format[i+1] == '%' {
			msg = append(msg, '%')
			i++
		} else {
			// The compiler checks arity, including escaped percent signs.
			var err error
			msg, err = appendRaiseValue(msg, args[0])
			if err != nil {
				return err
			}
			args = args[1:]
		}
	}
	return &blockError{state, errors.New(string(msg))}
}

func appendRaiseValue(dst []byte, v Value) ([]byte, error) {
	switch v.Kind {
	case KindNull:
		if len(dst)+len("<NULL>") > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, "<NULL>"...), nil
	case KindBool:
		if v.Bool {
			return append(dst, 't'), nil
		}
		return append(dst, 'f'), nil
	default:
		return appendValueAsTextBounded(dst, v, 0)
	}
}
