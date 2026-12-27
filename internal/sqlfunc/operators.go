package sqlfunc

import (
	"fmt"
	"math"
)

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
