package sqlfunc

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
	opRecordStore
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
	regexes         []compiledRegex
	userCalls       []userCallRef
	defaults        []CompiledFunc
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
