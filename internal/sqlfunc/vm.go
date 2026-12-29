package sqlfunc

import (
	"context"
	"fmt"
	"math"
)

// EvalScratch owns reusable VM stacks, local variable slots, regex NFA buffers,
// and the byte arena for text/array outputs. Reusing an EvalScratch across
// warm CompiledFunc.EvalInto calls achieves 0 B/op, 0 allocs/op.
//
// An EvalScratch is NOT safe for concurrent use by multiple goroutines; each
// worker goroutine should hold its own EvalScratch.
type EvalScratch struct {
	arena       []byte
	stack       []Value
	locals      []Value
	regex       pikeScratch
	regexMaxCap int
	extLookup   ExtLookupFunc
	blockCtx    context.Context
	mutation    MutationExecutor
	loopIters   int
	depth       int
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
	if fn.strict && hasNullArg(args) {
		return NullValue(), nil
	}
	if scratch == nil {
		scratch = NewEvalScratch()
	} else {
		scratch.Reset()
	}
	return fn.evalFrame(args, scratch)
}

func (fn *CompiledFunc) evalFrame(args []Value, s *EvalScratch) (Value, error) {
	argc := len(args)
	if argc < fn.minArgs || argc > fn.maxArgs {
		return NullValue(), fn.arityErr(argc)
	}
	if fn.strict && hasNullArg(args) {
		return NullValue(), nil
	}
	if s.depth >= MaxRecursionDepth {
		return NullValue(), ErrMaxRecursionDepth
	}
	s.depth++

	localBase := len(s.locals)
	needed := localBase + fn.numLocals
	if cap(s.locals) < needed {
		newCap := max(needed*2, 16)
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
	for i := argc; i < fn.maxArgs; i++ {
		defFn := &fn.defaults[i]
		if defFn.spec.Name == "" {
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

	if len(fn.regions) > 0 {
		return fn.runProtected(s, localBase)
	}
	return fn.runCode(s, localBase, 0, nil)
}

func (s *EvalScratch) pop2() (lhs, rhs Value, top int) {
	top = len(s.stack) - 1
	rhs = s.stack[top]
	lhs = s.stack[top-1]
	s.stack = s.stack[:top]
	return lhs, rhs, top - 1
}

func (s *EvalScratch) runRegex(re *compiledRegex, srcVal Value, replVal *Value, replace bool) (Value, error) {
	if srcVal.Kind == KindNull || (replVal != nil && replVal.Kind == KindNull) {
		return NullValue(), nil
	}
	src, err := requireTextBytes(srcVal, s)
	if err != nil {
		return NullValue(), err
	}
	start := len(s.arena)
	if re.NumCap() > s.regexMaxCap {
		s.regexMaxCap = re.NumCap()
	}
	if replace {
		repl, err := requireTextBytes(*replVal, s)
		if err != nil {
			return NullValue(), err
		}
		s.arena, err = re.AppendReplacePG(s.arena, src, repl, &s.regex)
		if err != nil {
			return NullValue(), mapSQLRegexErr(err)
		}
		return TextValue(s.arena[start:]), nil
	}
	var matched bool
	s.arena, matched, err = re.AppendMatchJSON(s.arena, src, &s.regex)
	if err != nil {
		return NullValue(), mapSQLRegexErr(err)
	}
	if !matched {
		return NullValue(), nil
	}
	return ArrayValue(s.arena[start:]), nil
}

func (s *EvalScratch) compileDynRegex(pat Value, flagsVal *Value, foldCase bool) (*compiledRegex, error) {
	pb, err := requireTextBytes(pat, s)
	if err != nil {
		return nil, err
	}
	flags := ""
	if flagsVal != nil {
		fb, err := requireTextBytes(*flagsVal, s)
		if err != nil {
			return nil, err
		}
		flags = string(fb)
	}
	return compilePGRegex(string(pb), flags, foldCase)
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
		case opRecordStore:
			top := len(s.stack) - 1
			val := s.stack[top]
			s.stack = s.stack[:top]
			if locals[in.aux].Kind == KindNull {
				retErr = &blockError{"55000", fmt.Errorf("%w: record is not assigned yet", ErrRuntime)}
				goto fail
			}
			if locals[in.arg].Kind == missingRecordField {
				retErr = &blockError{"42703", fmt.Errorf("%w: record has no such field", ErrRuntime)}
				goto fail
			}
			locals[in.arg] = val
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
			v := s.stack[len(s.stack)-1]
			if v.Kind != KindNull && v.Kind != KindInt64 && v.Kind != KindFloat64 {
				retErr = fmt.Errorf("%w: unary + requires numeric operand, got %s", ErrTypeMismatch, v.Kind)
				goto fail
			}
		case opNot:
			top := len(s.stack) - 1
			if s.stack[top].Kind != KindNull {
				b, err := valueAsBool(s.stack[top])
				if err != nil {
					retErr = err
					goto fail
				}
				s.stack[top] = BoolValue(!b)
			}

		case opAdd, opSub, opMul, opDiv, opMod:
			lhs, rhs, idx := s.pop2()
			res, err := evalArith(in.op, lhs, rhs)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[idx] = res

		case opConcat:
			lhs, rhs, idx := s.pop2()
			if lhs.Kind == KindNull || rhs.Kind == KindNull {
				s.stack[idx] = NullValue()
				continue
			}
			start := len(s.arena)
			var err error
			if s.arena, err = appendValueAsTextBounded(s.arena, lhs, start); err != nil {
				retErr = err
				goto fail
			}
			if s.arena, err = appendValueAsTextBounded(s.arena, rhs, start); err != nil {
				retErr = err
				goto fail
			}
			s.stack[idx] = TextValue(s.arena[start:])

		case opEq, opNeq, opLt, opLte, opGt, opGte:
			lhs, rhs, idx := s.pop2()
			if lhs.Kind == KindNull || rhs.Kind == KindNull {
				s.stack[idx] = NullValue()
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
			s.stack[idx] = BoolValue(ok)

		case opIsDistinct, opIsNotDistinct:
			lhs, rhs, idx := s.pop2()
			var distinct bool
			if lhs.Kind == KindNull || rhs.Kind == KindNull {
				distinct = lhs.Kind != rhs.Kind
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
			s.stack[idx] = BoolValue(distinct)

		case opIsNull, opIsNotNull:
			top := len(s.stack) - 1
			isNull := s.stack[top].Kind == KindNull
			if in.op == opIsNotNull {
				isNull = !isNull
			}
			s.stack[top] = BoolValue(isNull)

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
				res = b == (in.op == opIsTrue || in.op == opIsNotFalse)
			}
			s.stack[top] = BoolValue(res)

		case opLike, opILike:
			txt, pat, idx := s.pop2()
			if txt.Kind == KindNull || pat.Kind == KindNull {
				s.stack[idx] = NullValue()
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
			s.stack[idx] = BoolValue(matchLike(tb, pb, byte(in.arg), in.op == opILike))

		case opAnd3VL, opOr3VL:
			lhs, rhs, idx := s.pop2()
			res, err := evalLogic3VL(lhs, rhs, in.op == opOr3VL)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[idx] = res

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

		case opJumpIfFalse, opJumpIfTrue:
			want := in.op == opJumpIfTrue
			top := len(s.stack) - 1
			v := s.stack[top]
			if v.Kind != KindNull {
				b, err := valueAsBool(v)
				if err != nil {
					retErr = err
					goto fail
				}
				if b == want {
					s.stack[top] = BoolValue(want)
					pc = int(in.arg)
				}
			}

		case opJumpIfNotNull:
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
			argStart := len(s.stack) - int(in.aux)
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

		case opRegexpTestConst, opRegexpTestDyn:
			var re *compiledRegex
			var txt Value
			var idx int
			var negate bool
			if in.op == opRegexpTestConst {
				idx = len(s.stack) - 1
				txt = s.stack[idx]
				re = &fn.regexes[in.arg]
				negate = in.aux != 0
			} else {
				var pat Value
				txt, pat, idx = s.pop2()
				if txt.Kind == KindNull || pat.Kind == KindNull {
					s.stack[idx] = NullValue()
					continue
				}
				var err error
				re, err = s.compileDynRegex(pat, nil, in.arg&1 != 0)
				if err != nil {
					retErr = err
					goto fail
				}
				negate = in.arg&2 != 0
			}
			if txt.Kind == KindNull {
				continue
			}
			src, err := requireTextBytes(txt, s)
			if err != nil {
				retErr = err
				goto fail
			}
			if re.NumCap() > s.regexMaxCap {
				s.regexMaxCap = re.NumCap()
			}
			m := re.Match(src, &s.regex)
			if negate {
				m = !m
			}
			s.stack[idx] = BoolValue(m)

		case opRegexpReplaceConst:
			srcVal, replVal, idx := s.pop2()
			res, err := s.runRegex(&fn.regexes[in.arg], srcVal, &replVal, true)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[idx] = res

		case opRegexpReplaceDyn, opRegexpMatchDyn:
			replace := in.op == opRegexpReplaceDyn
			argStart := len(s.stack) - int(in.arg)
			rargs := s.stack[argStart:]
			if hasNullArg(rargs) {
				s.stack = append(s.stack[:argStart], NullValue())
				continue
			}
			var replVal, flagsVal *Value
			if replace {
				replVal = &rargs[2]
				if len(rargs) > 3 {
					flagsVal = &rargs[3]
				}
			} else if len(rargs) > 2 {
				flagsVal = &rargs[2]
			}
			re, err := s.compileDynRegex(rargs[1], flagsVal, false)
			if err != nil {
				retErr = err
				goto fail
			}
			res, err := s.runRegex(re, rargs[0], replVal, replace)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack = append(s.stack[:argStart], res)

		case opRegexpMatchConst:
			top := len(s.stack) - 1
			res, err := s.runRegex(&fn.regexes[in.arg], s.stack[top], nil, false)
			if err != nil {
				retErr = err
				goto fail
			}
			s.stack[top] = res
		}
	}

fail:
	s.stack = s.stack[:stackBase]
	s.locals = s.locals[:localBase]
	s.depth--
	return NullValue(), retErr
}

// BindFrame installs caller-owned storage for a new VM execution. All
// prior views expire and the supplied storage must outlive the frame.
func (s *EvalScratch) BindFrame(stack, locals []Value, arena []byte) {
	*s = EvalScratch{stack: stack[:0], locals: locals[:0], arena: arena[:0]}
}
