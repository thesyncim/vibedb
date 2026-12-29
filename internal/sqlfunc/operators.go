package sqlfunc

import (
	"fmt"

	"github.com/thesyncim/vibeexpr/sqlval"
)

func evalArith(op opcode, lhs, rhs Value) (Value, error) {
	var aop sqlval.ArithOp
	switch op {
	case opAdd:
		aop = sqlval.OpAdd
	case opSub:
		aop = sqlval.OpSub
	case opMul:
		aop = sqlval.OpMul
	case opDiv:
		aop = sqlval.OpDiv
	case opMod:
		aop = sqlval.OpMod
	default:
		return NullValue(), fmt.Errorf("%w: unsupported arithmetic opcode %d", ErrRuntime, op)
	}
	out, err := sqlval.EvalArith(aop, toSQLVal(lhs), toSQLVal(rhs))
	if err != nil {
		return NullValue(), mapSQLValErr(err)
	}
	return fromSQLVal(out), nil
}

// evalLogic3VL evaluates SQL 3-valued AND (shortCircuit=false) or OR
// (shortCircuit=true).
func evalLogic3VL(lhs, rhs Value, shortCircuit bool) (Value, error) {
	out, err := sqlval.EvalLogic3VL(toSQLVal(lhs), toSQLVal(rhs), shortCircuit)
	if err != nil {
		return NullValue(), mapSQLValErr(err)
	}
	return fromSQLVal(out), nil
}
