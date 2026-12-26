package sqlfunc

import (
	"context"
	"fmt"
	"math"
)

type opcode uint8

const (
	opNop opcode = iota
	opPushNull
	opPushBool
	opPushInt
	opPushFloat
	opPushText
	opRecordApply
	opRecordLoad
	opLoadLocal
	opStoreLocal
	opPop

	opNeg
	opPos
	opNot
	opAdd
	opSub
	opMul
	opDiv
	opMod
	opConcat

	opEq
	opNeq
	opLt
	opLte
	opGt
	opGte
	opIsDistinct
	opIsNotDistinct
	opIsNull
	opIsNotNull
	opIsTrue
	opIsNotTrue
	opIsFalse
	opIsNotFalse
	opLike
	opILike
	opAnd3VL
	opOr3VL
	opCast

	opJump
	opJumpIfFalseOrNull
	opJumpIfFalse
	opJumpIfTrue
	opJumpIfNotNull
	opLoopTick
	opCheckPositiveStep
	opReturn
	opRaise
	opRaiseCode
	opRethrow
	opAssertFailed
	opCaseNotFound
	opMutation
	opCursor
	opEnterBlock
	opLeaveBlock

	opCallBuiltin
	opCallUser

	opRegexpTestConst
	opRegexpTestDyn
	opRegexpReplaceConst
	opRegexpReplaceDyn
	opRegexpMatchConst
	opRegexpMatchDyn
)

type inst struct {
	op  opcode
	arg uint32
	aux uint32
}

type userCallRef struct {
	schema    string
	name      string
	qualified string
}

// EvalScratch owns reusable VM stacks, local variable slots, regex NFA buffers,
// and the byte arena for text/array outputs. Reusing an EvalScratch across
// warm CompiledFunc.EvalInto calls achieves 0 B/op, 0 allocs/op.
//
// An EvalScratch is NOT safe for concurrent use by multiple goroutines; each
// worker goroutine should hold its own EvalScratch.
type EvalScratch struct {
	arena     []byte
	stack     []Value
	locals    []Value
	regex     pikeScratch
	extLookup ExtLookupFunc
	blockCtx  context.Context
	mutation  MutationExecutor
	loopIters int
	depth     int
}

// NewEvalScratch allocates a pre-sized EvalScratch suitable for immediate
// zero-alloc warm execution. Zero-value EvalScratch is also valid and warms up
// automatically on its first EvalInto call.
func NewEvalScratch() *EvalScratch {
	return &EvalScratch{
		arena:  make([]byte, 0, 512),
		stack:  make([]Value, 0, 32),
		locals: make([]Value, 0, 16),
	}
}

// Reset clears the arena and VM stacks while preserving allocated capacities.
func (s *EvalScratch) Reset() {
	s.arena = s.arena[:0]
	s.stack = s.stack[:0]
	s.locals = s.locals[:0]
	s.loopIters = 0
	s.depth = 0
}

// SetExtLookup configures an optional per-scratch external scalar callback hook
// that takes precedence over the Registry's ExtLookup hook.
func (s *EvalScratch) SetExtLookup(fn ExtLookupFunc) {
	s.extLookup = fn
}

// AppendBytes appends b into the scratch byte arena and returns the appended
// subslice without heap allocations on warm calls. External ExtLookup hooks
// can use this to return zero-alloc text/bytes/array Values.
func (s *EvalScratch) AppendBytes(b []byte) []byte {
	start := len(s.arena)
	s.arena = append(s.arena, b...)
	return s.arena[start:]
}

// Arena returns the current scratch byte arena slice. Callers that append to
// it must write the updated slice back via SetArena.
func (s *EvalScratch) Arena() []byte {
	return s.arena
}

// SetArena updates the scratch byte arena slice after caller appends.
func (s *EvalScratch) SetArena(arena []byte) {
	s.arena = arena
}

type intoEntry struct {
	index  uint32
	target IntoTargets
}

// CompiledFunc is an immutable, concurrency-safe compiled representation of a
// PostgreSQL LANGUAGE sql or LANGUAGE plpgsql stored function.
type CompiledFunc struct {
	outputs         []procedureOutput
	into            []intoEntry
	regions         []exceptionRegion
	spec            FuncSpec
	code            []inst
	constInts       []int64
	constFloats     []float64
	constBytes      [][]byte
	regexes         []*compiledRegex
	userCalls       []userCallRef
	defaults        []*CompiledFunc
	numLocals       int
	minArgs         int
	maxArgs         int
	strictUnaryArgc int // 1 if strict and accepts 1 arg, else -1
	strict          bool
	reg             *Registry
}

// Spec returns a copy of the normalized FuncSpec that produced fn.
func (fn *CompiledFunc) Spec() FuncSpec {
	out := fn.spec
	if len(fn.spec.Params) > 0 {
		out.Params = make([]ParamSpec, len(fn.spec.Params))
		copy(out.Params, fn.spec.Params)
	}
	return out
}

func (fn *CompiledFunc) lookupInto(index uint32) IntoTargets {
	for i := range fn.into {
		if fn.into[i].index == index {
			return fn.into[i].target
		}
	}
	return IntoTargets{}
}

func (fn *CompiledFunc) setInto(index uint32, target IntoTargets) {
	for i := range fn.into {
		if fn.into[i].index == index {
			fn.into[i].target = target
			return
		}
	}
	fn.into = append(fn.into, intoEntry{index: index, target: target})
}

// NumInstructions returns the number of compiled bytecode instructions.
func (fn *CompiledFunc) NumInstructions() int { return len(fn.code) }

// NumCompiledRegexes returns the number of literal regexes pre-compiled into fn.
func (fn *CompiledFunc) NumCompiledRegexes() int { return len(fn.regexes) }

// EvalInto executes fn with args using caller-owned scratch, returning the
// scalar result Value. Warm invocations execute at 0 B/op, 0 allocs/op.
//
// Any returned KindText, KindBytes, or KindArray Value may reference bytes in
// args, compiled literals, or scratch's byte arena, and remains valid until the
// next EvalInto or Reset call on the same scratch.
func (fn *CompiledFunc) EvalInto(args []Value, scratch *EvalScratch) (v Value, err error) {
	// Ultra-fast inlineable STRICT NULL fast path (<2 ns, 0 allocs/op).
	if len(args) == fn.strictUnaryArgc && args[0].Kind == KindNull {
		return
	}
	return fn.evalTop(args, scratch)
}

func (fn *CompiledFunc) arityErr(argc int) error {
	return fmt.Errorf("%w: function %s expects %d..%d arguments, got %d",
		ErrArityMismatch, fn.spec.QualifiedName(), fn.minArgs, fn.maxArgs, argc)
}

func (fn *CompiledFunc) evalTop(args []Value, scratch *EvalScratch) (Value, error) {
	argc := len(args)
	if argc < fn.minArgs || argc > fn.maxArgs {
		return NullValue(), fn.arityErr(argc)
	}
	if fn.strict {
		for i := 0; i < argc; i++ {
			if args[i].Kind == KindNull {
				return NullValue(), nil
			}
		}
	}
	if scratch == nil {
		scratch = NewEvalScratch()
	} else {
		scratch.arena = scratch.arena[:0]
		scratch.stack = scratch.stack[:0]
		scratch.locals = scratch.locals[:0]
		scratch.loopIters = 0
		scratch.depth = 0
	}
	return fn.evalFrame(args, scratch)
}

func (fn *CompiledFunc) evalFrame(args []Value, s *EvalScratch) (Value, error) {
	argc := len(args)
	if argc < fn.minArgs || argc > fn.maxArgs {
		return NullValue(), fn.arityErr(argc)
	}

	if fn.strict {
		for i := 0; i < argc; i++ {
			if args[i].Kind == KindNull {
				return NullValue(), nil
			}
		}
	}

	if s.depth >= MaxRecursionDepth {
		return NullValue(), ErrMaxRecursionDepth
	}
	s.depth++

	localBase := len(s.locals)
	needed := localBase + fn.numLocals
	if cap(s.locals) < needed {
		newCap := needed * 2
		if newCap < 16 {
			newCap = 16
		}
		grown := make([]Value, needed, newCap)
		copy(grown, s.locals)
		s.locals = grown
	} else {
		s.locals = s.locals[:needed]
	}

	locals := s.locals[localBase:needed]
	copy(locals[:argc], args)
	for _, out := range fn.outputs {
		if out.pure {
			locals[out.slot] = NullValue()
		}
	}
	for i := argc; i < fn.numLocals; i++ {
		locals[i] = Value{}
	}

	// Evaluate default expressions for omitted trailing arguments.
	if argc < fn.maxArgs {
		for i := argc; i < fn.maxArgs; i++ {
			defFn := fn.defaults[i]
			if defFn == nil {
				continue
			}
			val, err := defFn.evalFrame(nil, s)
			if err != nil {
				s.locals = s.locals[:localBase]
				s.depth--
				return NullValue(), err
			}
			locals = s.locals[localBase:needed]
			if fn.spec.Strict && val.Kind == KindNull {
				s.locals = s.locals[:localBase]
				s.depth--
				return NullValue(), nil
			}
			locals[i] = val
		}
	}

	if len(fn.regions) > 0 {
		return fn.runProtected(s, localBase)
	}
	return fn.runCode(s, localBase, 0, nil)
}

func (fn *CompiledFunc) runCode(s *EvalScratch, localBase, pc int, x *exceptionFrame) (Value, error) {
	needed := len(s.locals)
	locals := s.locals[localBase:needed]
	stackBase := len(s.stack)
	code := fn.code
	var retErr error

	for pc < len(code) {
		in := code[pc]
		pc++

		switch in.op {
		case opNop:

		case opPushNull:
			s.stack = append(s.stack, NullValue())

		case opPushBool:
			s.stack = append(s.stack, BoolValue(in.arg != 0))

		case opPushInt:
			s.stack = append(s.stack, Int64Value(fn.constInts[in.arg]))

		case opPushFloat:
			s.stack = append(s.stack, Float64Value(fn.constFloats[in.arg]))

		case opPushText:
			s.stack = append(s.stack, TextValue(fn.constBytes[in.arg]))

		case opRecordApply:
			for _, f := range fn.lookupInto(in.arg).record.fields {
				locals[f.slot] = locals[f.stage]
				locals[f.stage] = Value{}
			}
			locals[in.aux] = BoolValue(true)
		case opRecordLoad:
			if locals[in.aux].Kind == KindNull {
				retErr = &blockError{"55000", fmt.Errorf("%w: record is not assigned yet", ErrRuntime)}
				goto fail
			}
			if locals[in.arg].Kind == missingRecordField {
				retErr = &blockError{"42703", fmt.Errorf("%w: record has no such field", ErrRuntime)}
				goto fail
			}
			s.stack = append(s.stack, locals[in.arg])
		case opLoadLocal:
			s.stack = append(s.stack, locals[in.arg])

		case opStoreLocal:
			top := len(s.stack) - 1
			val := s.stack[top]
			s.stack = s.stack[:top]
			if in.aux != 0 && val.Kind == KindNull {
				retErr = &blockError{"22004", fmt.Errorf("%w: null value violates NOT NULL constraint", ErrRuntime)}
				goto fail
			}
			locals[in.arg] = val

		case opPop:
			s.stack = s.stack[:len(s.stack)-1]

		case opNeg:
			top := len(s.stack) - 1
			v := s.stack[top]
			switch v.Kind {
			case KindNull:
			case KindInt64:
				if v.Int64 == math.MinInt64 {
					retErr = fmt.Errorf("%w: int64 negation overflow", ErrRuntime)
					goto fail
				}
				s.stack[top] = Int64Value(-v.Int64)
			case KindFloat64:
				s.stack[top] = Float64Value(-v.Float)
			default:
				retErr = fmt.Errorf("%w: cannot negate %s", ErrTypeMismatch, v.Kind)
				goto fail
			}

		case opPos:
			top := len(s.stack) - 1
			v := s.stack[top]
			if v.Kind != KindNull && v.Kind != KindInt64 && v.Kind != KindFloat64 {
				retErr = fmt.Errorf("%w: unary + requires numeric operand, got %s", ErrTypeMismatch, v.Kind)
				goto fail
			}

		case opNot:
			top := len(s.stack) - 1
			v := s.stack[top]
			if v.Kind == KindNull {
				// SQL 3VL: NOT NULL is NULL.
			} else {
				b, err := valueAsBool(v)
				if err != nil {
					retErr = err
					goto fail
				}
				s.stack[top] = BoolValue(!b)
			}

		case opAdd, opSub, opMul, opDiv, opMod:
			top := len(s.stack) - 1
			rhs := s.stack[top]
			lhs := s.stack[top-1]
			s.stack = s.stack[:top]
			res, err := evalArith(in.op, lhs, rhs)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top-1] = res

		case opConcat:
			top := len(s.stack) - 1
			rhs := s.stack[top]
			lhs := s.stack[top-1]
			s.stack = s.stack[:top]
			if lhs.Kind == KindNull || rhs.Kind == KindNull {
				s.stack[top-1] = NullValue()
				continue
			}
			start := len(s.arena)
			var err error
			s.arena, err = appendValueAsTextBounded(s.arena, lhs, start)
			if err != nil {
				retErr = err
				goto fail
			}
			s.arena, err = appendValueAsTextBounded(s.arena, rhs, start)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top-1] = TextValue(s.arena[start:])

		case opEq, opNeq, opLt, opLte, opGt, opGte:
			top := len(s.stack) - 1
			rhs := s.stack[top]
			lhs := s.stack[top-1]
			s.stack = s.stack[:top]
			if lhs.Kind == KindNull || rhs.Kind == KindNull {
				s.stack[top-1] = NullValue()
				continue
			}
			cmp, err := compareValues(lhs, rhs)
			if err != nil {
				retErr = err
				goto fail
			}
			var ok bool
			switch in.op {
			case opEq:
				ok = cmp == 0
			case opNeq:
				ok = cmp != 0
			case opLt:
				ok = cmp < 0
			case opLte:
				ok = cmp <= 0
			case opGt:
				ok = cmp > 0
			case opGte:
				ok = cmp >= 0
			}
			s.stack[top-1] = BoolValue(ok)

		case opIsDistinct, opIsNotDistinct:
			top := len(s.stack) - 1
			rhs := s.stack[top]
			lhs := s.stack[top-1]
			s.stack = s.stack[:top]
			var distinct bool
			if lhs.Kind == KindNull && rhs.Kind == KindNull {
				distinct = false
			} else if lhs.Kind == KindNull || rhs.Kind == KindNull {
				distinct = true
			} else {
				cmp, err := compareValues(lhs, rhs)
				if err != nil {
					retErr = err
					goto fail
				}
				distinct = cmp != 0
			}
			if in.op == opIsNotDistinct {
				distinct = !distinct
			}
			s.stack[top-1] = BoolValue(distinct)

		case opIsNull:
			top := len(s.stack) - 1
			s.stack[top] = BoolValue(s.stack[top].Kind == KindNull)

		case opIsNotNull:
			top := len(s.stack) - 1
			s.stack[top] = BoolValue(s.stack[top].Kind != KindNull)

		case opIsTrue, opIsNotTrue, opIsFalse, opIsNotFalse:
			top := len(s.stack) - 1
			v := s.stack[top]
			var res bool
			if v.Kind == KindNull {
				res = in.op == opIsNotTrue || in.op == opIsNotFalse
			} else {
				b, err := valueAsBool(v)
				if err != nil {
					retErr = err
					goto fail
				}
				switch in.op {
				case opIsTrue:
					res = b
				case opIsNotTrue:
					res = !b
				case opIsFalse:
					res = !b
				case opIsNotFalse:
					res = b
				}
			}
			s.stack[top] = BoolValue(res)

		case opLike, opILike:
			top := len(s.stack) - 1
			pat := s.stack[top]
			txt := s.stack[top-1]
			s.stack = s.stack[:top]
			if txt.Kind == KindNull || pat.Kind == KindNull {
				s.stack[top-1] = NullValue()
				continue
			}
			tb, err := requireTextBytes(txt, s)
			if err != nil {
				retErr = err
				goto fail
			}
			pb, err := requireTextBytes(pat, s)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top-1] = BoolValue(matchLike(tb, pb, byte(in.arg), in.op == opILike))

		case opAnd3VL:
			top := len(s.stack) - 1
			rhs := s.stack[top]
			lhs := s.stack[top-1]
			s.stack = s.stack[:top]
			res, err := evalLogic3VL(lhs, rhs, false)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top-1] = res

		case opOr3VL:
			top := len(s.stack) - 1
			rhs := s.stack[top]
			lhs := s.stack[top-1]
			s.stack = s.stack[:top]
			res, err := evalLogic3VL(lhs, rhs, true)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top-1] = res

		case opCast:
			top := len(s.stack) - 1
			v, err := evalCast(s.stack[top], castTarget(in.arg), s)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top] = v

		case opJump:
			pc = int(in.arg)

		case opJumpIfFalseOrNull:
			top := len(s.stack) - 1
			v := s.stack[top]
			s.stack = s.stack[:top]
			if v.Kind == KindNull {
				pc = int(in.arg)
				continue
			}
			b, err := valueAsBool(v)
			if err != nil {
				retErr = err
				goto fail
			}
			if !b {
				pc = int(in.arg)
			}

		case opJumpIfFalse:
			// Peek top for short-circuit AND: jump only if explicitly FALSE.
			top := len(s.stack) - 1
			v := s.stack[top]
			if v.Kind != KindNull {
				b, err := valueAsBool(v)
				if err != nil {
					retErr = err
					goto fail
				}
				if !b {
					s.stack[top] = BoolValue(false)
					pc = int(in.arg)
				}
			}

		case opJumpIfTrue:
			// Peek top for short-circuit OR: jump only if explicitly TRUE.
			top := len(s.stack) - 1
			v := s.stack[top]
			if v.Kind != KindNull {
				b, err := valueAsBool(v)
				if err != nil {
					retErr = err
					goto fail
				}
				if b {
					s.stack[top] = BoolValue(true)
					pc = int(in.arg)
				}
			}

		case opJumpIfNotNull:
			// Peek top for short-circuit COALESCE.
			if s.stack[len(s.stack)-1].Kind != KindNull {
				pc = int(in.arg)
			}

		case opLoopTick:
			s.loopIters++
			if s.blockCtx != nil {
				err := s.blockCtx.Err()
				if len(s.arena) > MaxOutputBytes {
					err = ErrOutputLimit
				}
				if err != nil {
					retErr = err
					goto fail
				}
			}
			if s.loopIters > MaxLoopIterations {
				retErr = ErrMaxLoopIterations
				goto fail
			}

		case opCheckPositiveStep:
			v := locals[in.arg]
			if v.Kind != KindInt64 || v.Int64 <= 0 {
				retErr = fmt.Errorf("%w: FOR loop BY step must be greater than zero", ErrRuntime)
				goto fail
			}

		case opRethrow:
			retErr = x.rethrow(in.arg)
			goto fail
		case opRaise, opRaiseCode, opAssertFailed, opCaseNotFound:
			retErr = fn.raiseError(in, s.stack[len(s.stack)-int(in.aux):])
			goto fail

		case opEnterBlock, opLeaveBlock:
			if err := x.mark(s, fn, in); err != nil {
				retErr = err
				goto fail
			}
			if in.op == opLeaveBlock {
				pc = int(in.arg)
			}
		case opCursor:
			var target IntoTargets
			if in.aux != 0 {
				target = fn.lookupInto(in.aux)
			}
			found, err := s.execCursor(int(in.arg), target, locals)
			if err != nil {
				retErr = err
				goto fail
			}
			if in.aux != 0 {
				s.stack = append(s.stack, BoolValue(found))
			}
		case opMutation:
			if err := s.execMutation(in.arg, locals); err != nil {
				retErr = err
				goto fail
			}

		case opReturn:
			ret := s.stack[len(s.stack)-1]
			s.stack = s.stack[:stackBase]
			s.locals = s.locals[:localBase]
			s.depth--
			return ret, nil

		case opCallBuiltin:
			nArgs := int(in.aux)
			argStart := len(s.stack) - nArgs
			res, err := evalBuiltin(builtinID(in.arg), s.stack[argStart:], s)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack = append(s.stack[:argStart], res)

		case opCallUser:
			nArgs := int(in.aux)
			argStart := len(s.stack) - nArgs
			callArgs := s.stack[argStart:]
			ref := fn.userCalls[in.arg]

			var res Value
			var err error
			called := false

			if fn.reg != nil {
				if callee, ok := fn.reg.lookupNormalized(ref.schema, ref.name, nArgs); ok {
					res, err = callee.evalFrame(callArgs, s)
					called = true
					// Re-slice locals in case callee grew s.locals on a cold run.
					locals = s.locals[localBase:needed]
				}
			}

			if !called {
				extFn := s.extLookup
				if extFn == nil && fn.reg != nil {
					extFn = fn.reg.getExtLookup()
				}
				if extFn != nil {
					var found bool
					res, found, err = extFn(ref.qualified, callArgs, s)
					if !found && err == nil && ref.schema != "" {
						res, found, err = extFn(ref.name, callArgs, s)
					}
					called = found
				}
			}

			if !called {
				retErr = fmt.Errorf("%w: %s(%d args)", ErrUnknownFunction, ref.qualified, nArgs)
				goto fail
			}
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack = append(s.stack[:argStart], res)

		case opRegexpTestConst:
			top := len(s.stack) - 1
			v := s.stack[top]
			if v.Kind == KindNull {
				continue
			}
			src, err := requireTextBytes(v, s)
			if err != nil {
				retErr = err
				goto fail
			}
			m := fn.regexes[in.arg].match(src, &s.regex)
			if in.aux != 0 {
				m = !m
			}
			s.stack[top] = BoolValue(m)

		case opRegexpTestDyn:
			top := len(s.stack) - 1
			pat := s.stack[top]
			txt := s.stack[top-1]
			s.stack = s.stack[:top]
			if txt.Kind == KindNull || pat.Kind == KindNull {
				s.stack[top-1] = NullValue()
				continue
			}
			src, err := requireTextBytes(txt, s)
			if err != nil {
				retErr = err
				goto fail
			}
			pb, err := requireTextBytes(pat, s)
			if err != nil {
				retErr = err
				goto fail
			}
			re, err := compilePGRegex(string(pb), "", in.arg&1 != 0)
			if err != nil {
				retErr = err
				goto fail
			}
			m := re.match(src, &s.regex)
			if in.arg&2 != 0 {
				m = !m
			}
			s.stack[top-1] = BoolValue(m)

		case opRegexpReplaceConst:
			top := len(s.stack) - 1
			replVal := s.stack[top]
			srcVal := s.stack[top-1]
			s.stack = s.stack[:top]
			if srcVal.Kind == KindNull || replVal.Kind == KindNull {
				s.stack[top-1] = NullValue()
				continue
			}
			src, err := requireTextBytes(srcVal, s)
			if err != nil {
				retErr = err
				goto fail
			}
			repl, err := requireTextBytes(replVal, s)
			if err != nil {
				retErr = err
				goto fail
			}
			start := len(s.arena)
			s.arena, err = fn.regexes[in.arg].appendReplacePG(s.arena, src, repl, &s.regex)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top-1] = TextValue(s.arena[start:])

		case opRegexpReplaceDyn:
			nArgs := int(in.arg)
			argStart := len(s.stack) - nArgs
			rargs := s.stack[argStart:]
			if hasNullArg(rargs) {
				s.stack = append(s.stack[:argStart], NullValue())
				continue
			}
			src, err := requireTextBytes(rargs[0], s)
			if err != nil {
				retErr = err
				goto fail
			}
			pat, err := requireTextBytes(rargs[1], s)
			if err != nil {
				retErr = err
				goto fail
			}
			repl, err := requireTextBytes(rargs[2], s)
			if err != nil {
				retErr = err
				goto fail
			}
			flags := ""
			if nArgs == 4 {
				fb, err := requireTextBytes(rargs[3], s)
				if err != nil {
					retErr = err
					goto fail
				}
				flags = string(fb)
			}
			re, err := compilePGRegex(string(pat), flags, false)
			if err != nil {
				retErr = err
				goto fail
			}
			start := len(s.arena)
			s.arena, err = re.appendReplacePG(s.arena, src, repl, &s.regex)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack = append(s.stack[:argStart], TextValue(s.arena[start:]))

		case opRegexpMatchConst:
			top := len(s.stack) - 1
			v := s.stack[top]
			if v.Kind == KindNull {
				continue
			}
			src, err := requireTextBytes(v, s)
			if err != nil {
				retErr = err
				goto fail
			}
			start := len(s.arena)
			var matched bool
			s.arena, matched, err = fn.regexes[in.arg].appendMatchJSON(s.arena, src, &s.regex)
			if err != nil {
				retErr = err
				goto fail
			}
			if !matched {
				s.stack[top] = NullValue()
			} else {
				s.stack[top] = ArrayValue(s.arena[start:])
			}

		case opRegexpMatchDyn:
			nArgs := int(in.arg)
			argStart := len(s.stack) - nArgs
			rargs := s.stack[argStart:]
			if hasNullArg(rargs) {
				s.stack = append(s.stack[:argStart], NullValue())
				continue
			}
			src, err := requireTextBytes(rargs[0], s)
			if err != nil {
				retErr = err
				goto fail
			}
			pat, err := requireTextBytes(rargs[1], s)
			if err != nil {
				retErr = err
				goto fail
			}
			flags := ""
			if nArgs == 3 {
				fb, err := requireTextBytes(rargs[2], s)
				if err != nil {
					retErr = err
					goto fail
				}
				flags = string(fb)
			}
			re, err := compilePGRegex(string(pat), flags, false)
			if err != nil {
				retErr = err
				goto fail
			}
			start := len(s.arena)
			var matched bool
			s.arena, matched, err = re.appendMatchJSON(s.arena, src, &s.regex)
			if err != nil {
				retErr = err
				goto fail
			}
			if !matched {
				s.stack = append(s.stack[:argStart], NullValue())
			} else {
				s.stack = append(s.stack[:argStart], ArrayValue(s.arena[start:]))
			}
		}
	}

fail:
	s.stack = s.stack[:stackBase]
	s.locals = s.locals[:localBase]
	s.depth--
	return NullValue(), retErr
}

func evalArith(op opcode, lhs, rhs Value) (Value, error) {
	if lhs.Kind == KindNull || rhs.Kind == KindNull {
		return NullValue(), nil
	}
	if lhs.Kind == KindInt64 && rhs.Kind == KindInt64 {
		a, b := lhs.Int64, rhs.Int64
		switch op {
		case opAdd:
			return Int64Value(a + b), nil
		case opSub:
			return Int64Value(a - b), nil
		case opMul:
			return Int64Value(a * b), nil
		case opDiv:
			if b == 0 {
				return NullValue(), ErrDivisionByZero
			}
			if a == math.MinInt64 && b == -1 {
				return NullValue(), fmt.Errorf("%w: int64 division overflow", ErrRuntime)
			}
			return Int64Value(a / b), nil
		case opMod:
			if b == 0 {
				return NullValue(), ErrDivisionByZero
			}
			if a == math.MinInt64 && b == -1 {
				return Int64Value(0), nil
			}
			return Int64Value(a % b), nil
		}
	}
	if (lhs.Kind == KindInt64 || lhs.Kind == KindFloat64) && (rhs.Kind == KindInt64 || rhs.Kind == KindFloat64) {
		a := lhs.Float
		if lhs.Kind == KindInt64 {
			a = float64(lhs.Int64)
		}
		b := rhs.Float
		if rhs.Kind == KindInt64 {
			b = float64(rhs.Int64)
		}
		switch op {
		case opAdd:
			return Float64Value(a + b), nil
		case opSub:
			return Float64Value(a - b), nil
		case opMul:
			return Float64Value(a * b), nil
		case opDiv:
			if b == 0 {
				return NullValue(), ErrDivisionByZero
			}
			return Float64Value(a / b), nil
		case opMod:
			if b == 0 {
				return NullValue(), ErrDivisionByZero
			}
			return Float64Value(math.Mod(a, b)), nil
		}
	}
	return NullValue(), fmt.Errorf("%w: arithmetic operator requires numeric operands, got %s and %s", ErrTypeMismatch, lhs.Kind, rhs.Kind)
}

// evalLogic3VL evaluates SQL 3-valued AND (shortCircuit=false) or OR
// (shortCircuit=true).
func evalLogic3VL(lhs, rhs Value, shortCircuit bool) (Value, error) {
	if lhs.Kind != KindNull {
		lb, err := valueAsBool(lhs)
		if err != nil {
			return NullValue(), err
		}
		if lb == shortCircuit {
			return BoolValue(shortCircuit), nil
		}
		if rhs.Kind == KindNull {
			return NullValue(), nil
		}
		rb, err := valueAsBool(rhs)
		if err != nil {
			return NullValue(), err
		}
		return BoolValue(rb), nil
	}
	if rhs.Kind == KindNull {
		return NullValue(), nil
	}
	rb, err := valueAsBool(rhs)
	if err != nil {
		return NullValue(), err
	}
	if rb == shortCircuit {
		return BoolValue(shortCircuit), nil
	}
	return NullValue(), nil
}

// BindFrame installs caller-owned storage for a new VM execution. All
// prior views expire and the supplied storage must outlive the frame.
func (s *EvalScratch) BindFrame(stack, locals []Value, arena []byte) {
	*s = EvalScratch{stack: stack[:0], locals: locals[:0], arena: arena[:0]}
}
