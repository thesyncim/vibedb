package sqlfunc

import (
	"fmt"
	"math"
	"strings"
)

// ---------------------------------------------------------------------------
// Bytecode Emitter
// ---------------------------------------------------------------------------

type localBinding struct {
	cursorArg bool
	cursor    *declVar
	record    *recordLayout
	slot      uint32
	isConst   bool
	notNull   bool
	typed     bool
	target    castTarget
}

type loopCtx struct {
	protected     int
	continueJumps []int
	exitJumps     []int
}

type namedBinding struct {
	name    string
	binding localBinding
}

type compiler struct {
	foundSlot    uint32
	handler      int
	handlerDepth int
	protected    int
	fn           *CompiledFunc
	addMutation  func(string, []int) error
	mutations    uint32
	bindings     []namedBinding
	scopeMarks   []int
	loops        []loopCtx
	numParam     int
}

// Compile parses and compiles a FuncSpec into an immutable, concurrency-safe
// CompiledFunc ready for zero-alloc VM evaluation.
func Compile(spec FuncSpec) (*CompiledFunc, error) {
	norm, err := spec.Normalized()
	if err != nil {
		return nil, err
	}
	return compileNormalized(norm)
}

func compileNormalized(norm FuncSpec) (*CompiledFunc, error) {
	return compileProgram(norm, nil)
}

func compileProgram(norm FuncSpec, addMutation func(string, []int) error) (*CompiledFunc, error) {
	minArgs := norm.MinArgs()
	maxArgs := len(norm.Params)
	strictUnaryArgc := -1
	if norm.Strict && minArgs <= 1 && maxArgs >= 1 {
		strictUnaryArgc = 1
	}
	fn := &CompiledFunc{
		spec:            norm,
		numLocals:       maxArgs,
		minArgs:         minArgs,
		maxArgs:         maxArgs,
		strictUnaryArgc: strictUnaryArgc,
		strict:          norm.Strict,
	}

	c := &compiler{
		fn:          fn,
		addMutation: addMutation,
		numParam:    len(norm.Params),
		bindings:    make([]namedBinding, 0, max(8, len(norm.Params)+4)),
		scopeMarks:  []int{0},
	}

	p := newParser(norm.Body)
	p.allowDML = addMutation != nil
	for i, param := range norm.Params {
		if param.Name != "" {
			b := localBinding{slot: uint32(i)}
			if p.allowDML && strings.EqualFold(param.Type, "refcursor") {
				p.hasCursor = true
				// OPEN and FETCH use slot+1 as the call-local cursor ID.
				// The scalar value at the slot is the external portal name.
				b.cursor = &declVar{name: param.Name, typeName: "refcursor"}
				b.typed, b.target = true, castText
			}
			c.bindLocal(param.Name, b)
		}
	}

	// Pre-compile any default parameter expressions.
	if fn.minArgs < fn.maxArgs {
		fn.defaults = make([]*CompiledFunc, len(norm.Params))
		for i, param := range norm.Params {
			if !param.HasDefault {
				continue
			}
			defSpec := FuncSpec{
				Schema:     norm.Schema,
				Name:       norm.Name + "$default",
				ReturnType: param.Type,
				Language:   "sql",
				Body:       "SELECT " + param.Default,
			}
			defFn, err := Compile(defSpec)
			if err != nil {
				return nil, fmt.Errorf("%w: parameter %d default expression: %v", ErrCompile, i+1, err)
			}
			fn.defaults[i] = defFn
		}
	}

	switch norm.Language {
	case "sql":
		exprs, err := p.parseSQLBody()
		if err != nil {
			return nil, err
		}
		for i, e := range exprs {
			if err := c.emitExpr(e); err != nil {
				return nil, err
			}
			if i < len(exprs)-1 {
				c.emit(opPop, 0, 0)
			}
		}
		c.emit(opReturn, 0, 0)

	case "plpgsql":
		blk, err := p.parsePLpgSQLBody()
		if err != nil {
			return nil, err
		}
		if p.hasCursor {
			c.foundSlot = c.allocLocal()
			c.bindLocal("found", localBinding{slot: c.foundSlot})
			c.emit(opPushBool, 0, 0)
			c.emit(opStoreLocal, c.foundSlot, 0)
		}
		if err := c.emitBlock(blk); err != nil {
			return nil, err
		}
		// Implicit trailing RETURN NULL if control reaches END without RETURN.
		c.emit(opPushNull, 0, 0)
		c.emit(opReturn, 0, 0)

	default:
		return nil, fmt.Errorf("%w: unsupported language %q", ErrCompile, norm.Language)
	}

	return fn, nil
}

func (c *compiler) emit(op opcode, arg, aux uint32) int {
	idx := len(c.fn.code)
	c.fn.code = append(c.fn.code, inst{op: op, arg: arg, aux: aux})
	return idx
}

func (c *compiler) patchJump(instIdx int, targetPC int) {
	c.fn.code[instIdx].arg = uint32(targetPC)
}

func (c *compiler) addIntConst(v int64) uint32 {
	idx := uint32(len(c.fn.constInts))
	c.fn.constInts = append(c.fn.constInts, v)
	return idx
}

func (c *compiler) addFloatConst(v float64) uint32 {
	idx := uint32(len(c.fn.constFloats))
	c.fn.constFloats = append(c.fn.constFloats, v)
	return idx
}

func (c *compiler) addBytesConst(s string) uint32 {
	idx := uint32(len(c.fn.constBytes))
	c.fn.constBytes = append(c.fn.constBytes, []byte(s))
	return idx
}

func (c *compiler) addRegexConst(re *compiledRegex) uint32 {
	idx := uint32(len(c.fn.regexes))
	c.fn.regexes = append(c.fn.regexes, re)
	return idx
}

func (c *compiler) addUserCall(schema, name string) uint32 {
	qual := name
	if schema != "" {
		qual = schema + "." + name
	}
	idx := uint32(len(c.fn.userCalls))
	c.fn.userCalls = append(c.fn.userCalls, userCallRef{
		schema:    schema,
		name:      name,
		qualified: qual,
	})
	return idx
}

func (c *compiler) allocLocal() uint32 {
	slot := uint32(c.fn.numLocals)
	c.fn.numLocals++
	return slot
}

func (c *compiler) pushScope() {
	c.scopeMarks = append(c.scopeMarks, len(c.bindings))
}

func (c *compiler) popScope() {
	last := len(c.scopeMarks) - 1
	mark := c.scopeMarks[last]
	c.scopeMarks = c.scopeMarks[:last]
	clear(c.bindings[mark:])
	c.bindings = c.bindings[:mark]
}

func (c *compiler) bindLocal(name string, b localBinding) {
	c.bindings = append(c.bindings, namedBinding{name: name, binding: b})
}

func (c *compiler) hasLocalInCurrentScope(name string) bool {
	mark := c.scopeMarks[len(c.scopeMarks)-1]
	for i := len(c.bindings) - 1; i >= mark; i-- {
		if c.bindings[i].name == name {
			return true
		}
	}
	return false
}

func (c *compiler) lookupLocal(name string) (localBinding, bool) {
	for i := len(c.bindings) - 1; i >= 0; i-- {
		if c.bindings[i].name == name {
			return c.bindings[i].binding, true
		}
	}
	return localBinding{}, false
}

func (c *compiler) emitBlock(blk *blockStmt) error {
	c.pushScope()
	defer c.popScope()

	for i := range blk.decls {
		d := &blk.decls[i]
		if c.hasLocalInCurrentScope(d.name) {
			return fmt.Errorf("%w: duplicate variable %q in DECLARE block", ErrCompile, d.name)
		}
		b := localBinding{slot: c.allocLocal(), isConst: d.isConst, notNull: d.notNull}
		if d.typeName == "refcursor" && c.addMutation != nil {
			b.cursor = d
			b.isConst = true
			c.bindLocal(d.name, b)
			continue
		}
		if strings.EqualFold(c.fn.spec.ReturnType, "void") {
			if strings.EqualFold(d.typeName, "record") {
				if d.notNull || d.initExpr != nil || d.isConst {
					return fmt.Errorf("%w: record declaration modifiers", ErrUnsupportedBlock)
				}
				b.record = &recordLayout{}
				c.emit(opPushNull, 0, 0)
				c.storeBinding(b)
				c.bindLocal(d.name, b)
				continue
			}
			if d.notNull && d.initExpr == nil {
				return &blockError{"22004", fmt.Errorf("%w: variable %q declared NOT NULL needs a default", ErrCompile, d.name)}
			}
			target, err := parseCastTarget(d.typeName)
			if err != nil {
				return fmt.Errorf("%w: declaration type %q", ErrUnsupportedBlock, d.typeName)
			}
			b.typed, b.target = true, target
		}
		if d.initExpr != nil {
			if err := c.emitExpr(d.initExpr); err != nil {
				return err
			}
		} else {
			c.emit(opPushNull, 0, 0)
		}
		c.storeBinding(b)
		c.bindLocal(d.name, b)
	}

	if len(blk.handlers) > 0 {
		return c.emitProtectedBlock(blk)
	}
	for _, st := range blk.stmts {
		if err := c.emitStmt(st); err != nil {
			return err
		}
	}
	return nil
}

func (c *compiler) storeBinding(b localBinding) {
	if b.typed {
		c.emit(opCast, uint32(b.target), 0)
	}
	var notNull uint32
	if b.notNull {
		notNull = 1
	}
	c.emit(opStoreLocal, b.slot, notNull)
}

func (c *compiler) emitStmt(st stmtNode) error {
	switch s := st.(type) {
	case *cursorStmt:
		return c.emitCursor(s)
	case *executeStmt:
		return c.emitExecute(s)
	case *mutationStmt:
		return c.emitMutation(s)
	case *blockStmt:
		return c.emitBlock(s)

	case *nullStmt:
		return nil
	case *stackedDiagnostics:
		return c.emitDiagnostics(*s)
	case *raiseStmt:
		return c.emitRaise(s)

	case *performStmt:
		if err := c.emitExpr(s.expr); err != nil {
			return err
		}
		c.emit(opPop, 0, 0)
		return nil

	case *returnStmt:
		if s.expr == nil {
			c.emit(opPushNull, 0, 0)
		} else if strings.EqualFold(c.fn.spec.ReturnType, "void") {
			return &blockError{"42804", fmt.Errorf("%w: RETURN cannot have a parameter in a void block", ErrCompile)}
		} else if err := c.emitExpr(s.expr); err != nil {
			return err
		}
		c.emit(opReturn, 0, 0)
		return nil

	case *assignStmt:
		b, ok := c.lookupLocal(s.varName)
		if !ok {
			return fmt.Errorf("%w: assignment to undeclared variable %q", ErrCompile, s.varName)
		}
		if b.record != nil {
			return fmt.Errorf("%w: record requires row assignment", ErrCompile)
		}
		if b.isConst {
			return fmt.Errorf("%w: cannot assign to CONSTANT variable %q", ErrCompile, s.varName)
		}
		if err := c.emitExpr(s.expr); err != nil {
			return err
		}
		c.storeBinding(b)
		return nil

	case *ifStmt:
		var endJumps []int
		for _, br := range s.branches {
			if err := c.emitExpr(br.cond); err != nil {
				return err
			}
			skipBranch := c.emit(opJumpIfFalseOrNull, 0, 0)
			for _, sub := range br.stmts {
				if err := c.emitStmt(sub); err != nil {
					return err
				}
			}
			endJumps = append(endJumps, c.emit(opJump, 0, 0))
			c.patchJump(skipBranch, len(c.fn.code))
		}
		for _, sub := range s.elseStmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		endPC := len(c.fn.code)
		for _, j := range endJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *whileStmt:
		c.loops = append(c.loops, loopCtx{protected: c.protected})
		loopStart := len(c.fn.code)
		if err := c.emitExpr(s.cond); err != nil {
			return err
		}
		exitJump := c.emit(opJumpIfFalseOrNull, 0, 0)
		c.emit(opLoopTick, 0, 0)
		for _, sub := range s.stmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		c.emit(opJump, uint32(loopStart), 0)
		endPC := len(c.fn.code)
		c.patchJump(exitJump, endPC)

		lc := c.loops[len(c.loops)-1]
		c.loops = c.loops[:len(c.loops)-1]
		for _, j := range lc.continueJumps {
			c.patchJump(j, loopStart)
		}
		for _, j := range lc.exitJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *loopStmt:
		c.loops = append(c.loops, loopCtx{protected: c.protected})
		loopStart := len(c.fn.code)
		c.emit(opLoopTick, 0, 0)
		for _, sub := range s.stmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		c.emit(opJump, uint32(loopStart), 0)
		endPC := len(c.fn.code)

		lc := c.loops[len(c.loops)-1]
		c.loops = c.loops[:len(c.loops)-1]
		for _, j := range lc.continueJumps {
			c.patchJump(j, loopStart)
		}
		for _, j := range lc.exitJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *forRangeStmt:
		// Evaluate bounds and step once before entering loop.
		// In PG: FOR i IN a..b LOOP iterates i = a, a+step, ... while i <= b.
		// FOR i IN REVERSE b..a LOOP iterates i = b, b-step, ... while i >= a.
		startSlot := c.allocLocal()
		endSlot := c.allocLocal()
		stepSlot := c.allocLocal()

		if err := c.emitExpr(s.startExpr); err != nil {
			return err
		}
		c.emit(opCast, uint32(castBigInt), 0)
		c.emit(opStoreLocal, startSlot, 1) // NOT NULL

		if err := c.emitExpr(s.endExpr); err != nil {
			return err
		}
		c.emit(opCast, uint32(castBigInt), 0)
		c.emit(opStoreLocal, endSlot, 1) // NOT NULL

		if s.stepExpr != nil {
			if err := c.emitExpr(s.stepExpr); err != nil {
				return err
			}
			c.emit(opCast, uint32(castBigInt), 0)
			c.emit(opStoreLocal, stepSlot, 1)
			c.emit(opCheckPositiveStep, stepSlot, 0)
		} else {
			c.emit(opPushInt, c.addIntConst(1), 0)
			c.emit(opStoreLocal, stepSlot, 0)
		}

		// Implicit loop variable scoped to FOR body (shadows outer var).
		c.pushScope()
		loopVarSlot := c.allocLocal()
		c.bindLocal(s.varName, localBinding{slot: loopVarSlot})
		c.loops = append(c.loops, loopCtx{protected: c.protected})

		// Initialize loopVar = startSlot (in PostgreSQL, FOR REVERSE 10..1 starts at 10 and counts down to 1).
		c.emit(opLoadLocal, startSlot, 0)
		c.emit(opStoreLocal, loopVarSlot, 0)

		condPC := len(c.fn.code)
		c.emit(opLoadLocal, loopVarSlot, 0)
		c.emit(opLoadLocal, endSlot, 0)
		if s.reverse {
			c.emit(opGte, 0, 0)
		} else {
			c.emit(opLte, 0, 0)
		}
		exitJump := c.emit(opJumpIfFalseOrNull, 0, 0)
		c.emit(opLoopTick, 0, 0)

		for _, sub := range s.stmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}

		stepPC := len(c.fn.code)
		c.emit(opLoadLocal, loopVarSlot, 0)
		c.emit(opLoadLocal, stepSlot, 0)
		if s.reverse {
			c.emit(opSub, 0, 0)
		} else {
			c.emit(opAdd, 0, 0)
		}
		c.emit(opStoreLocal, loopVarSlot, 0)
		c.emit(opJump, uint32(condPC), 0)

		endPC := len(c.fn.code)
		c.patchJump(exitJump, endPC)

		lc := c.loops[len(c.loops)-1]
		c.loops = c.loops[:len(c.loops)-1]
		c.popScope()

		for _, j := range lc.continueJumps {
			c.patchJump(j, stepPC)
		}
		for _, j := range lc.exitJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *caseStmt:
		var switchSlot uint32
		hasSwitch := s.switchExpr != nil
		if hasSwitch {
			switchSlot = c.allocLocal()
			if err := c.emitExpr(s.switchExpr); err != nil {
				return err
			}
			c.emit(opStoreLocal, switchSlot, 0)
		}

		var endJumps []int
		for _, br := range s.branches {
			var bodyJumps []int
			for _, cond := range br.conds {
				if hasSwitch {
					c.emit(opLoadLocal, switchSlot, 0)
					if err := c.emitExpr(cond); err != nil {
						return err
					}
					c.emit(opEq, 0, 0)
				} else {
					if err := c.emitExpr(cond); err != nil {
						return err
					}
				}
				// If true, jump to branch body.
				skipTry := c.emit(opJumpIfFalseOrNull, 0, 0)
				bodyJumps = append(bodyJumps, c.emit(opJump, 0, 0))
				c.patchJump(skipTry, len(c.fn.code))
			}
			skipBranch := c.emit(opJump, 0, 0)
			bodyPC := len(c.fn.code)
			for _, j := range bodyJumps {
				c.patchJump(j, bodyPC)
			}
			for _, sub := range br.stmts {
				if err := c.emitStmt(sub); err != nil {
					return err
				}
			}
			endJumps = append(endJumps, c.emit(opJump, 0, 0))
			c.patchJump(skipBranch, len(c.fn.code))
		}
		if !s.hasElse {
			c.emit(opCaseNotFound, 0, 0)
		}
		for _, sub := range s.elseStmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		endPC := len(c.fn.code)
		for _, j := range endJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *exitContinueStmt:
		if len(c.loops) == 0 {
			return fmt.Errorf("%w: EXIT/CONTINUE used outside of a loop", ErrCompile)
		}
		lc := &c.loops[len(c.loops)-1]
		skip := -1
		if s.whenExpr != nil {
			if err := c.emitExpr(s.whenExpr); err != nil {
				return err
			}
			skip = c.emit(opJumpIfFalseOrNull, 0, 0)
		}
		// The jump crosses exactly the protected regions entered after
		// the loop. Never release a savepoint surrounding the loop.
		jump := opJump
		if c.protected != lc.protected {
			jump = opLeaveBlock
		}
		j := c.emit(jump, 0, uint32(lc.protected))
		if s.isContinue {
			lc.continueJumps = append(lc.continueJumps, j)
		} else {
			lc.exitJumps = append(lc.exitJumps, j)
		}
		if skip >= 0 {
			c.patchJump(skip, len(c.fn.code))
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported statement node %T", ErrCompile, st)
	}
}

func (c *compiler) emitExpr(node exprNode) error {
	switch e := node.(type) {
	case *litExpr:
		switch e.kind {
		case KindNull:
			c.emit(opPushNull, 0, 0)
		case KindBool:
			v := uint32(0)
			if e.b {
				v = 1
			}
			c.emit(opPushBool, v, 0)
		case KindInt64:
			c.emit(opPushInt, c.addIntConst(e.i), 0)
		case KindFloat64:
			c.emit(opPushFloat, c.addFloatConst(e.f), 0)
		case KindText:
			c.emit(opPushText, c.addBytesConst(e.s), 0)
		}
		return nil

	case *paramExpr:
		if e.index < 1 || e.index > c.numParam {
			return &blockError{"42P02", fmt.Errorf("%w: parameter $%d out of range (function has %d parameters)", ErrCompile, e.index, c.numParam)}
		}
		c.emit(opLoadLocal, uint32(e.index-1), 0)
		return nil

	case *identExpr:
		if base, name, ok := strings.Cut(e.name, "."); ok {
			return c.emitRecordExpr(base, name)
		}
		b, ok := c.lookupLocal(e.name)
		if b.record != nil {
			return fmt.Errorf("%w: expected a record field", ErrCompile)
		}
		if !ok {
			return fmt.Errorf("%w: unknown identifier %q", ErrCompile, e.name)
		}
		c.emit(opLoadLocal, b.slot, 0)
		return nil

	case *unaryExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		if e.not {
			c.emit(opNot, 0, 0)
			return nil
		}
		if e.op == tokMinus {
			c.emit(opNeg, 0, 0)
		} else {
			c.emit(opPos, 0, 0)
		}
		return nil

	case *isExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		switch e.target {
		case "NULL":
			if e.not {
				c.emit(opIsNotNull, 0, 0)
			} else {
				c.emit(opIsNull, 0, 0)
			}
		case "TRUE":
			if e.not {
				c.emit(opIsNotTrue, 0, 0)
			} else {
				c.emit(opIsTrue, 0, 0)
			}
		case "FALSE":
			if e.not {
				c.emit(opIsNotFalse, 0, 0)
			} else {
				c.emit(opIsFalse, 0, 0)
			}
		}
		return nil

	case *castExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opCast, uint32(e.target), 0)
		return nil

	case *coalesceExpr:
		var doneJumps []int
		for i, arg := range e.args {
			if err := c.emitExpr(arg); err != nil {
				return err
			}
			if i < len(e.args)-1 {
				doneJumps = append(doneJumps, c.emit(opJumpIfNotNull, 0, 0))
				c.emit(opPop, 0, 0)
			}
		}
		endPC := len(c.fn.code)
		for _, j := range doneJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *caseExpr:
		var switchSlot uint32
		hasSwitch := e.switchExpr != nil
		if hasSwitch {
			switchSlot = c.allocLocal()
			if err := c.emitExpr(e.switchExpr); err != nil {
				return err
			}
			c.emit(opStoreLocal, switchSlot, 0)
		}
		var endJumps []int
		for _, w := range e.whens {
			if hasSwitch {
				c.emit(opLoadLocal, switchSlot, 0)
				if err := c.emitExpr(w.cond); err != nil {
					return err
				}
				c.emit(opEq, 0, 0)
			} else {
				if err := c.emitExpr(w.cond); err != nil {
					return err
				}
			}
			skip := c.emit(opJumpIfFalseOrNull, 0, 0)
			if err := c.emitExpr(w.then); err != nil {
				return err
			}
			endJumps = append(endJumps, c.emit(opJump, 0, 0))
			c.patchJump(skip, len(c.fn.code))
		}
		if e.elseExpr != nil {
			if err := c.emitExpr(e.elseExpr); err != nil {
				return err
			}
		} else {
			c.emit(opPushNull, 0, 0)
		}
		endPC := len(c.fn.code)
		for _, j := range endJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *betweenExpr:
		// Store val once so expr isn't evaluated twice.
		valSlot := c.allocLocal()
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opStoreLocal, valSlot, 0)

		c.emit(opLoadLocal, valSlot, 0)
		if err := c.emitExpr(e.low); err != nil {
			return err
		}
		c.emit(opGte, 0, 0)

		c.emit(opLoadLocal, valSlot, 0)
		if err := c.emitExpr(e.high); err != nil {
			return err
		}
		c.emit(opLte, 0, 0)

		c.emit(opAnd3VL, 0, 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil

	case *inExpr:
		valSlot := c.allocLocal()
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opStoreLocal, valSlot, 0)
		for i, item := range e.items {
			c.emit(opLoadLocal, valSlot, 0)
			if err := c.emitExpr(item); err != nil {
				return err
			}
			c.emit(opEq, 0, 0)
			if i > 0 {
				c.emit(opOr3VL, 0, 0)
			}
		}
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil

	case *binaryExpr:
		return c.emitBinaryExpr(e)

	case *callExpr:
		return c.emitCallExpr(e)

	default:
		return fmt.Errorf("%w: unsupported expression node %T", ErrCompile, node)
	}
}

func (c *compiler) emitBinaryExpr(e *binaryExpr) error {
	// Short-circuit 3VL AND / OR:
	// - FALSE AND rhs => FALSE (skip rhs)
	// - TRUE OR rhs => TRUE (skip rhs)
	if e.kwOp == "AND" {
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		shortFalse := c.emit(opJumpIfFalse, 0, 0)
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		c.emit(opAnd3VL, 0, 0)
		c.patchJump(shortFalse, len(c.fn.code))
		return nil
	}
	if e.kwOp == "OR" {
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		shortTrue := c.emit(opJumpIfTrue, 0, 0)
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		c.emit(opOr3VL, 0, 0)
		c.patchJump(shortTrue, len(c.fn.code))
		return nil
	}

	// Regex match operators: ~, ~*, !~, !~*
	if e.op == tokRegexMatch || e.op == tokRegexIMatch || e.op == tokRegexNotMatch || e.op == tokRegexNotIMat {
		foldCase := e.op == tokRegexIMatch || e.op == tokRegexNotIMat
		negate := e.op == tokRegexNotMatch || e.op == tokRegexNotIMat
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		if lit, ok := e.right.(*litExpr); ok && lit.kind == KindText {
			re, err := compilePGRegex(lit.s, "", foldCase)
			if err != nil {
				return err
			}
			negFlag := uint32(0)
			if negate {
				negFlag = 1
			}
			c.emit(opRegexpTestConst, c.addRegexConst(re), negFlag)
			return nil
		}
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		var flags uint32
		if foldCase {
			flags |= 1
		}
		if negate {
			flags |= 2
		}
		c.emit(opRegexpTestDyn, flags, 0)
		return nil
	}

	if err := c.emitExpr(e.left); err != nil {
		return err
	}
	if err := c.emitExpr(e.right); err != nil {
		return err
	}

	switch e.kwOp {
	case "LIKE":
		c.emit(opLike, uint32(e.esc), 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil
	case "ILIKE":
		c.emit(opILike, uint32(e.esc), 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil
	case "IS_DISTINCT":
		c.emit(opIsDistinct, 0, 0)
		return nil
	case "IS_NOT_DISTINCT":
		c.emit(opIsNotDistinct, 0, 0)
		return nil
	}

	switch e.op {
	case tokConcat:
		c.emit(opConcat, 0, 0)
	case tokPlus:
		c.emit(opAdd, 0, 0)
	case tokMinus:
		c.emit(opSub, 0, 0)
	case tokStar:
		c.emit(opMul, 0, 0)
	case tokSlash:
		c.emit(opDiv, 0, 0)
	case tokPercent:
		c.emit(opMod, 0, 0)
	case tokEq:
		c.emit(opEq, 0, 0)
	case tokNeq:
		c.emit(opNeq, 0, 0)
	case tokLt:
		c.emit(opLt, 0, 0)
	case tokLte:
		c.emit(opLte, 0, 0)
	case tokGt:
		c.emit(opGt, 0, 0)
	case tokGte:
		c.emit(opGte, 0, 0)
	default:
		return fmt.Errorf("%w: unsupported binary operator", ErrCompile)
	}
	return nil
}

func (c *compiler) emitCallExpr(e *callExpr) error {
	// Special compile-time pre-compilation for regexp_replace and regexp_match.
	if e.schema == "" || e.schema == "pg_catalog" || e.schema == "public" {
		if e.name == "regexp_replace" {
			return c.emitRegexpReplaceCall(e.args)
		}
		if e.name == "regexp_match" {
			return c.emitRegexpMatchCall(e.args)
		}
	}

	// Emit arguments left-to-right onto stack.
	if len(e.args) > math.MaxUint16 {
		return fmt.Errorf("%w: too many arguments in call to %s", ErrCompile, e.name)
	}
	for _, arg := range e.args {
		if err := c.emitExpr(arg); err != nil {
			return err
		}
	}

	if id, ok := lookupBuiltin(e.schema, e.name); ok {
		c.emit(opCallBuiltin, uint32(id), uint32(len(e.args)))
		return nil
	}

	refIdx := c.addUserCall(e.schema, e.name)
	c.emit(opCallUser, refIdx, uint32(len(e.args)))
	return nil
}

func (c *compiler) emitRegexpReplaceCall(args []exprNode) error {
	if len(args) < 3 || len(args) > 4 {
		return fmt.Errorf("%w: regexp_replace expects 3 or 4 arguments, got %d", ErrCompile, len(args))
	}
	patLit, patConst := args[1].(*litExpr)
	flagsConst := len(args) == 3
	flagsStr := ""
	if len(args) == 4 {
		if fl, ok := args[3].(*litExpr); ok && fl.kind == KindText {
			flagsConst = true
			flagsStr = fl.s
		}
	}
	if patConst && patLit.kind == KindText && flagsConst {
		re, err := compilePGRegex(patLit.s, flagsStr, false)
		if err != nil {
			return err
		}
		if err := c.emitExpr(args[0]); err != nil {
			return err
		}
		if err := c.emitExpr(args[2]); err != nil {
			return err
		}
		c.emit(opRegexpReplaceConst, c.addRegexConst(re), 0)
		return nil
	}

	for _, a := range args {
		if err := c.emitExpr(a); err != nil {
			return err
		}
	}
	c.emit(opRegexpReplaceDyn, uint32(len(args)), 0)
	return nil
}

func (c *compiler) emitRegexpMatchCall(args []exprNode) error {
	if len(args) < 2 || len(args) > 3 {
		return fmt.Errorf("%w: regexp_match expects 2 or 3 arguments, got %d", ErrCompile, len(args))
	}
	patLit, patConst := args[1].(*litExpr)
	flagsConst := len(args) == 2
	flagsStr := ""
	if len(args) == 3 {
		if fl, ok := args[2].(*litExpr); ok && fl.kind == KindText {
			flagsConst = true
			flagsStr = fl.s
		}
	}
	if patConst && patLit.kind == KindText && flagsConst {
		re, err := compilePGRegex(patLit.s, flagsStr, false)
		if err != nil {
			return err
		}
		if err := c.emitExpr(args[0]); err != nil {
			return err
		}
		c.emit(opRegexpMatchConst, c.addRegexConst(re), 0)
		return nil
	}

	for _, a := range args {
		if err := c.emitExpr(a); err != nil {
			return err
		}
	}
	c.emit(opRegexpMatchDyn, uint32(len(args)), 0)
	return nil
}
