package query

import (
	"errors"
	"fmt"
	"math"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibeexpr/sqldecimal"
)

func (r *statementScalar) evalMathFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
) (statementScalarValue, error) {
	finiteFloat := func(res float64) (statementScalarValue, error) {
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	}
	switch name {
	case "ceil", "ceiling", "floor":
		if argc == 1 {
			if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
		}
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if name == "floor" {
			return statementScalarValue{value: arenaFloatScalar(arena, math.Floor(n))}, nil
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Ceil(n))}, nil
	case "round", "trunc":
		doRound := name == "round"
		if argc == 1 {
			arg0 := r.values[argIdx[0]]
			if arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
			n, err := requireNumberArg(name, arg0)
			if err != nil {
				return statementScalarValue{}, err
			}
			if doRound {
				return statementScalarValue{value: arenaFloatScalar(arena, math.Round(n))}, nil
			}
			return statementScalarValue{value: arenaFloatScalar(arena, math.Trunc(n))}, nil
		}
		if argc == 2 {
			n, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			scale, err := requireNumberArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			res, err := roundOrTruncScale(n, scale, doRound)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	case "power", "pow":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
		}
		a, err := requireNumberArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		b, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		return finiteFloat(math.Pow(a, b))
	case "sqrt":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if n < 0 {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Sqrt(n))}, nil
	case "gcd", "lcm":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
		}
		a, okA := scalarInt64(r.values[argIdx[0]].value)
		b, okB := scalarInt64(r.values[argIdx[1]].value)
		if !okA || !okB {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires integer arguments", ErrScalarType, name)
		}
		isInt8 := r.nodes[argIdx[0]].sqlType == sqlast.SQLTypeInt8 || r.nodes[argIdx[1]].sqlType == sqlast.SQLTypeInt8
		errType := sqlast.SQLTypeInt4
		maxPos := uint64(math.MaxInt32)
		minNeg := int64(math.MinInt32)
		if isInt8 {
			errType = sqlast.SQLTypeInt8
			maxPos = math.MaxInt64
			minNeg = math.MinInt64
		}
		absU64 := func(x int64) uint64 {
			if x < 0 {
				return uint64(-(x + 1)) + 1
			}
			return uint64(x)
		}
		if name == "gcd" {
			if (a == minNeg && (b == 0 || b == minNeg)) || (b == minNeg && a == 0) {
				return statementScalarValue{}, &ScalarIntegerRangeError{Type: errType}
			}
			u, v := absU64(a), absU64(b)
			for v != 0 {
				u, v = v, u%v
			}
			if u > maxPos {
				return statementScalarValue{}, &ScalarIntegerRangeError{Type: errType}
			}
			return statementScalarValue{value: arenaIntScalar(arena, int64(u))}, nil
		}
		if a == 0 || b == 0 {
			return statementScalarValue{value: arenaIntScalar(arena, 0)}, nil
		}
		ua, ub := absU64(a), absU64(b)
		u, v := ua, ub
		for v != 0 {
			u, v = v, u%v
		}
		q := ua / u
		if q > maxPos/ub {
			return statementScalarValue{}, &ScalarIntegerRangeError{Type: errType}
		}
		return statementScalarValue{value: arenaIntScalar(arena, int64(q*ub))}, nil
	case "mod":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: mod requires 2 arguments", ErrScalarType)
		}
		arg0, arg1 := r.values[argIdx[0]], r.values[argIdx[1]]
		if arg0.value.kind == kindNumber && arg0.value.isInt && arg1.value.kind == kindNumber && arg1.value.isInt {
			if arg1.value.ival == 0 {
				return statementScalarValue{}, ErrScalarDivisionByZero
			}
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival % arg1.value.ival}}, nil
		}
		a, err := requireNumberArg(name, arg0)
		if err != nil {
			return statementScalarValue{}, err
		}
		b, err := requireNumberArg(name, arg1)
		if err != nil {
			return statementScalarValue{}, err
		}
		if b == 0 {
			return statementScalarValue{}, ErrScalarDivisionByZero
		}
		return finiteFloat(math.Mod(a, b))
	case "sign":
		if argc == 1 {
			if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
				var out int64
				if arg0.value.ival > 0 {
					out = 1
				} else if arg0.value.ival < 0 {
					out = -1
				}
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: out}}, nil
			}
		}
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		var out int64
		if n > 0 {
			out = 1
		} else if n < 0 {
			out = -1
		}
		return statementScalarValue{value: arenaIntScalar(arena, out)}, nil
	case "ln":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if n <= 0 {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return finiteFloat(math.Log(n))
	case "log", "log10":
		if argc == 1 {
			n, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if n <= 0 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			return finiteFloat(math.Log10(n))
		}
		if argc == 2 && name == "log" {
			base, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			val, err := requireNumberArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if base <= 0 || base == 1 || val <= 0 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			return finiteFloat(math.Log(val) / math.Log(base))
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s invalid argument count", ErrScalarType, name)
	case "exp":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		return finiteFloat(math.Exp(n))
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func roundOrTruncScale(n, scale float64, doRound bool) (float64, error) {
	res, err := sqldecimal.RoundOrTruncScale(n, scale, doRound)
	if err != nil {
		if errors.Is(err, sqldecimal.ErrNumericRange) {
			return 0, ErrScalarNumericRange
		}
		return 0, err
	}
	return res, nil
}

func parseLeadingSign(raw []byte) (int, bool, bool) {
	return sqldecimal.ParseLeadingSign(raw)
}

func parseASCIIInt64(raw []byte) (int64, bool) {
	return sqldecimal.ParseASCIIInt64(raw)
}

func parseASCIIInt(s string) (int, bool) {
	return sqldecimal.ParseASCIIInt(s)
}

func parseScalarFloat64(raw []byte) (float64, bool) {
	return sqldecimal.ParseScalarFloat64(raw)
}
