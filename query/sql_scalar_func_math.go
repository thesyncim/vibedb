package query

import (
	"errors"
	"fmt"
	"math"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldecimal"
)

func (r *statementScalar) requireNumberPair(name string, argIdx []int32) (float64, float64, error) {
	if len(argIdx) != 2 {
		return 0, 0, fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
	}
	a, err := requireNumberArg(name, r.values[argIdx[0]])
	if err != nil {
		return 0, 0, err
	}
	b, err := requireNumberArg(name, r.values[argIdx[1]])
	return a, b, err
}

func finiteFloatResult(arena *[]byte, res float64) (statementScalarValue, error) {
	if math.IsNaN(res) || math.IsInf(res, 0) {
		return statementScalarValue{}, ErrScalarNumericRange
	}
	return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
}

type scalarMathDomainError struct {
	code string
	msg  string
}

func (e *scalarMathDomainError) Error() string    { return e.msg }
func (e *scalarMathDomainError) SQLState() string { return e.code }
func (e *scalarMathDomainError) Unwrap() error    { return ErrScalarNumericRange }

var (
	errZeroNegPower    = &scalarMathDomainError{code: "2201F", msg: "zero raised to a negative power is undefined"}
	errLogOfZero       = &scalarMathDomainError{code: "2201E", msg: "cannot take logarithm of zero"}
	errLogOfNegative   = &scalarMathDomainError{code: "2201E", msg: "cannot take logarithm of a negative number"}
	errInputOutOfRange = &scalarMathDomainError{code: "22003", msg: "input is out of range"}
	errValueOverflow   = &scalarMathDomainError{code: "22003", msg: "value out of range: overflow"}
	errValueUnderflow  = &scalarMathDomainError{code: "22003", msg: "value out of range: underflow"}
)

func (r *statementScalar) requireFloatArg(name string, argIdx []int32) (float64, error) {
	if len(argIdx) != 1 {
		return 0, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
	}
	v := r.values[argIdx[0]].value
	f, ok := scalarFloat64(v)
	if !ok {
		return 0, &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(v), Right: TypeAny}
	}
	return f, nil
}

func pgFloatResult(arena *[]byte, res float64) statementScalarValue {
	start := len(*arena)
	*arena = pginput.AppendFloat8(*arena, res)
	raw := (*arena)[start:len(*arena):len(*arena)]
	return statementScalarValue{value: scalar{kind: kindNumber, num: raw, raw: raw}}
}

func (r *statementScalar) evalMathFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
) (statementScalarValue, error) {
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
			n, scale, err := r.requireNumberPair(name, argIdx)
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
		a, okA := scalarFloat64(r.values[argIdx[0]].value)
		b, okB := scalarFloat64(r.values[argIdx[1]].value)
		if !okA || !okB {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires numeric arguments", ErrScalarType, name)
		}
		if a == 1 || b == 0 {
			return pgFloatResult(arena, 1), nil
		}
		if math.IsNaN(a) || math.IsNaN(b) {
			return pgFloatResult(arena, math.NaN()), nil
		}
		if a == 0 && b < 0 {
			return statementScalarValue{}, errZeroNegPower
		}
		if math.IsInf(b, 0) {
			if a == -1 {
				return pgFloatResult(arena, 1), nil
			}
			absA := math.Abs(a)
			if math.IsInf(b, 1) {
				if absA < 1 {
					return pgFloatResult(arena, 0), nil
				}
				return pgFloatResult(arena, math.Inf(1)), nil
			}
			if absA < 1 {
				return pgFloatResult(arena, math.Inf(1)), nil
			}
			return pgFloatResult(arena, 0), nil
		}
		res := math.Pow(a, b)
		if math.IsNaN(res) || (math.IsInf(res, 0) && !math.IsInf(a, 0)) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return pgFloatResult(arena, res), nil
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
		a, b, err := r.requireNumberPair(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if b == 0 {
			return statementScalarValue{}, ErrScalarDivisionByZero
		}
		return finiteFloatResult(arena, math.Mod(a, b))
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
		if n == 0 {
			return statementScalarValue{}, errLogOfZero
		}
		if n < 0 {
			return statementScalarValue{}, errLogOfNegative
		}
		return finiteFloatResult(arena, math.Log(n))
	case "log", "log10":
		if argc == 1 {
			n, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if n == 0 {
				return statementScalarValue{}, errLogOfZero
			}
			if n < 0 {
				return statementScalarValue{}, errLogOfNegative
			}
			return finiteFloatResult(arena, math.Log10(n))
		}
		if argc == 2 && name == "log" {
			base, val, err := r.requireNumberPair(name, argIdx)
			if err != nil {
				return statementScalarValue{}, err
			}
			if base == 0 || val == 0 {
				return statementScalarValue{}, errLogOfZero
			}
			if base < 0 || val < 0 {
				return statementScalarValue{}, errLogOfNegative
			}
			if base == 1 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			return finiteFloatResult(arena, math.Log(val)/math.Log(base))
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s invalid argument count", ErrScalarType, name)
	case "exp":
		n, err := r.requireFloatArg(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if math.IsNaN(n) {
			return pgFloatResult(arena, math.NaN()), nil
		}
		if math.IsInf(n, 1) {
			return pgFloatResult(arena, math.Inf(1)), nil
		}
		if math.IsInf(n, -1) {
			return pgFloatResult(arena, 0), nil
		}
		res := math.Exp(n)
		if res == 0 {
			return statementScalarValue{}, errValueUnderflow
		}
		if math.IsInf(res, 0) {
			return statementScalarValue{}, errValueOverflow
		}
		return pgFloatResult(arena, res), nil
	case "sinh", "cosh", "tanh", "asinh", "acosh", "atanh",
		"gamma", "lgamma", "erf", "erfc",
		"sind", "cosd", "tand", "asind", "acosd", "atand":
		n, err := r.requireFloatArg(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if math.IsNaN(n) {
			return pgFloatResult(arena, math.NaN()), nil
		}
		var res float64
		switch name {
		case "sinh":
			if math.IsInf(n, 0) {
				return pgFloatResult(arena, n), nil
			}
			res = math.Sinh(n)
		case "cosh":
			if math.IsInf(n, 0) {
				return pgFloatResult(arena, math.Inf(1)), nil
			}
			res = math.Cosh(n)
		case "tanh":
			res = math.Tanh(n)
			return pgFloatResult(arena, res), nil
		case "asinh":
			if math.IsInf(n, 0) {
				return pgFloatResult(arena, n), nil
			}
			res = math.Asinh(n)
		case "acosh":
			if n < 1 {
				return statementScalarValue{}, errInputOutOfRange
			}
			if math.IsInf(n, 1) {
				return pgFloatResult(arena, math.Inf(1)), nil
			}
			res = math.Acosh(n)
		case "atanh":
			if math.Abs(n) > 1 {
				return statementScalarValue{}, errInputOutOfRange
			}
			if n == 1 {
				return pgFloatResult(arena, math.Inf(1)), nil
			}
			if n == -1 {
				return pgFloatResult(arena, math.Inf(-1)), nil
			}
			res = math.Atanh(n)
		case "gamma":
			if math.IsInf(n, 1) {
				return pgFloatResult(arena, math.Inf(1)), nil
			}
			if math.IsInf(n, -1) {
				return statementScalarValue{}, errValueOverflow
			}
			if n == 0 {
				return pgFloatResult(arena, math.Copysign(math.Inf(1), n)), nil
			}
			res = math.Gamma(n)
			if math.IsNaN(res) {
				return statementScalarValue{}, errValueOverflow
			}
			if math.IsInf(res, 0) {
				return pgFloatResult(arena, res), nil
			}
		case "lgamma":
			if math.IsInf(n, 0) {
				return pgFloatResult(arena, math.Inf(1)), nil
			}
			res, _ = math.Lgamma(n)
			if math.IsInf(res, 0) {
				return statementScalarValue{}, errValueOverflow
			}
		case "erf":
			return pgFloatResult(arena, math.Erf(n)), nil
		case "erfc":
			return pgFloatResult(arena, math.Erfc(n)), nil
		case "sind":
			if math.IsInf(n, 0) {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			rem := math.Mod(n, 360)
			if rem < 0 {
				rem += 360
			}
			switch rem {
			case 0, 180:
				return pgFloatResult(arena, 0), nil
			case 30, 150:
				return pgFloatResult(arena, 0.5), nil
			case 90:
				return pgFloatResult(arena, 1), nil
			case 210, 330:
				return pgFloatResult(arena, -0.5), nil
			case 270:
				return pgFloatResult(arena, -1), nil
			}
			return pgFloatResult(arena, math.Sin(rem*math.Pi/180)), nil
		case "cosd":
			if math.IsInf(n, 0) {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			rem := math.Mod(n, 360)
			if rem < 0 {
				rem += 360
			}
			switch rem {
			case 0:
				return pgFloatResult(arena, 1), nil
			case 60, 300:
				return pgFloatResult(arena, 0.5), nil
			case 90, 270:
				return pgFloatResult(arena, 0), nil
			case 120, 240:
				return pgFloatResult(arena, -0.5), nil
			case 180:
				return pgFloatResult(arena, -1), nil
			}
			return pgFloatResult(arena, math.Cos(rem*math.Pi/180)), nil
		case "tand":
			if math.IsInf(n, 0) {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			rem := math.Mod(n, 360)
			if rem < 0 {
				rem += 360
			}
			switch rem {
			case 0, 180:
				return pgFloatResult(arena, 0), nil
			case 45, 225:
				return pgFloatResult(arena, 1), nil
			case 90, 270:
				return pgFloatResult(arena, math.Inf(1)), nil
			case 135, 315:
				return pgFloatResult(arena, -1), nil
			}
			return pgFloatResult(arena, math.Tan(rem*math.Pi/180)), nil
		case "asind":
			if math.Abs(n) > 1 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			switch n {
			case -1:
				return pgFloatResult(arena, -90), nil
			case -0.5:
				return pgFloatResult(arena, -30), nil
			case 0:
				return pgFloatResult(arena, 0), nil
			case 0.5:
				return pgFloatResult(arena, 30), nil
			case 1:
				return pgFloatResult(arena, 90), nil
			}
			return pgFloatResult(arena, math.Asin(n)*180/math.Pi), nil
		case "acosd":
			if math.Abs(n) > 1 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			switch n {
			case -1:
				return pgFloatResult(arena, 180), nil
			case -0.5:
				return pgFloatResult(arena, 120), nil
			case 0:
				return pgFloatResult(arena, 90), nil
			case 0.5:
				return pgFloatResult(arena, 60), nil
			case 1:
				return pgFloatResult(arena, 0), nil
			}
			return pgFloatResult(arena, math.Acos(n)*180/math.Pi), nil
		case "atand":
			return pgFloatResult(arena, math.Atan(n)*180/math.Pi), nil
		}
		return finiteFloatResult(arena, res)
	case "atan2d":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: atan2d requires 2 arguments", ErrScalarType)
		}
		y, okY := scalarFloat64(r.values[argIdx[0]].value)
		x, okX := scalarFloat64(r.values[argIdx[1]].value)
		if !okY || !okX {
			return statementScalarValue{}, fmt.Errorf("%w: atan2d requires numeric arguments", ErrScalarType)
		}
		return pgFloatResult(arena, math.Atan2(y, x)*180/math.Pi), nil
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

func parseASCIIInt64(raw []byte) (int64, bool) {
	return sqldecimal.ParseASCIIInt64(raw)
}

func parseASCIIInt(s string) (int, bool) {
	return sqldecimal.ParseASCIIInt(s)
}

func parseScalarFloat64(raw []byte) (float64, bool) {
	return sqldecimal.ParseScalarFloat64(raw)
}
