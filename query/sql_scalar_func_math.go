package query

import (
	"cmp"
	"errors"
	"fmt"
	"math"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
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
	return pgFloatTypedResult(arena, res, false)
}

func pgFloatTypedResult(arena *[]byte, res float64, isFloat4 bool) statementScalarValue {
	start := len(*arena)
	if isFloat4 {
		*arena = pginput.AppendFloat4(*arena, float32(res))
	} else {
		*arena = pginput.AppendFloat8(*arena, res)
	}
	raw := (*arena)[start:len(*arena):len(*arena)]
	return statementScalarValue{value: scalar{kind: kindNumber, num: raw, raw: raw}}
}

func (r *statementScalar) isFloatScalarArg(idx int32) bool {
	return r.nodes[idx].sqlType.IsFloat() || isNonFiniteFloat(r.values[idx].value)
}

func (r *statementScalar) requireMathScalarArg(name string, argIdx []int32) (float64, bool, error) {
	if r.isFloatScalarArg(argIdx[0]) {
		n, err := r.requireFloatArg(name, argIdx)
		return n, true, err
	}
	n, err := r.requireOneNumber(name, argIdx)
	return n, false, err
}

func (r *statementScalar) evalMathFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
) (statementScalarValue, error) {
	switch name {
	case "ceil", "ceiling", "floor", "round", "trunc":
		return r.evalMathRounding(name, argIdx, argc, arena)
	case "power", "pow":
		return r.evalMathPower(name, argIdx, argc, arena)
	case "sqrt":
		n, isFloat, err := r.requireMathScalarArg(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if isFloat && math.IsNaN(n) {
			return pgFloatResult(arena, math.NaN()), nil
		}
		if n < 0 {
			return statementScalarValue{}, errInputOutOfRange
		}
		if isFloat && math.IsInf(n, 1) {
			return pgFloatResult(arena, math.Inf(1)), nil
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Sqrt(n))}, nil
	case "gcd", "lcm":
		return r.evalMathGCDLCM(name, argIdx, argc, arena)
	case "mod":
		return r.evalMathMod(name, argIdx, argc, arena)
	case "sign":
		return r.evalMathSign(name, argIdx, argc, arena)
	case "ln", "log", "log10":
		return r.evalMathLog(name, argIdx, argc, arena)
	case "exp", "sinh", "cosh", "tanh", "asinh", "acosh", "atanh",
		"gamma", "lgamma", "erf", "erfc":
		return r.evalMathHyperbolicSpecial(name, argIdx, arena)
	case "sind", "cosd", "tand", "asind", "acosd", "atand":
		return r.evalMathDegTrig(name, argIdx, arena)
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

func (r *statementScalar) evalMathRounding(name string, argIdx []int32, argc int, arena *[]byte) (statementScalarValue, error) {
	hasScale := name == "round" || name == "trunc"
	if hasScale && argc == 2 {
		n, scale, err := r.requireNumberPair(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		res, err := roundOrTruncScale(n, scale, name == "round")
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	}
	if argc == 1 {
		if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
			return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
		}
	} else if hasScale {
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	}
	n, isFloat, err := r.requireMathScalarArg(name, argIdx)
	if err != nil {
		return statementScalarValue{}, err
	}
	if isFloat && (math.IsNaN(n) || math.IsInf(n, 0)) {
		return pgFloatResult(arena, n), nil
	}
	switch name {
	case "floor":
		n = math.Floor(n)
	case "round":
		n = math.Round(n)
	case "trunc":
		n = math.Trunc(n)
	default:
		n = math.Ceil(n)
	}
	return statementScalarValue{value: arenaFloatScalar(arena, n)}, nil
}

func (r *statementScalar) evalMathPower(name string, argIdx []int32, argc int, arena *[]byte) (statementScalarValue, error) {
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
		if (math.Abs(a) < 1) == math.IsInf(b, 1) {
			return pgFloatResult(arena, 0), nil
		}
		return pgFloatResult(arena, math.Inf(1)), nil
	}
	res := math.Pow(a, b)
	if math.IsNaN(res) || (math.IsInf(res, 0) && !math.IsInf(a, 0)) {
		return statementScalarValue{}, ErrScalarNumericRange
	}
	return pgFloatResult(arena, res), nil
}

func (r *statementScalar) evalMathGCDLCM(name string, argIdx []int32, argc int, arena *[]byte) (statementScalarValue, error) {
	if argc != 2 {
		return statementScalarValue{}, fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
	}
	a, okA := scalarInt64(r.values[argIdx[0]].value)
	b, okB := scalarInt64(r.values[argIdx[1]].value)
	if !okA || !okB {
		return statementScalarValue{}, fmt.Errorf("%w: %s requires integer arguments", ErrScalarType, name)
	}
	isInt8 := r.nodes[argIdx[0]].sqlType == sqlast.SQLTypeInt8 || r.nodes[argIdx[1]].sqlType == sqlast.SQLTypeInt8 ||
		a > math.MaxInt32 || a < math.MinInt32 || b > math.MaxInt32 || b < math.MinInt32
	errType, maxPos, minNeg := sqlast.SQLTypeInt4, uint64(math.MaxInt32), int64(math.MinInt32)
	if isInt8 {
		errType, maxPos, minNeg = sqlast.SQLTypeInt8, math.MaxInt64, math.MinInt64
	}
	absU64 := func(x int64) uint64 {
		if x < 0 {
			return uint64(-(x + 1)) + 1
		}
		return uint64(x)
	}
	if name == "gcd" && ((a == minNeg && (b == 0 || b == minNeg)) || (b == minNeg && a == 0)) {
		return statementScalarValue{}, &ScalarIntegerRangeError{Type: errType}
	}
	if name == "lcm" && (a == 0 || b == 0) {
		return statementScalarValue{value: arenaIntScalar(arena, 0)}, nil
	}
	ua, ub := absU64(a), absU64(b)
	u, v := ua, ub
	for v != 0 {
		u, v = v, u%v
	}
	if name == "gcd" {
		if u > maxPos {
			return statementScalarValue{}, &ScalarIntegerRangeError{Type: errType}
		}
		return statementScalarValue{value: arenaIntScalar(arena, int64(u))}, nil
	}
	q := ua / u
	if q > maxPos/ub {
		return statementScalarValue{}, &ScalarIntegerRangeError{Type: errType}
	}
	return statementScalarValue{value: arenaIntScalar(arena, int64(q*ub))}, nil
}

func (r *statementScalar) evalMathMod(name string, argIdx []int32, argc int, arena *[]byte) (statementScalarValue, error) {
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
}

func (r *statementScalar) evalMathSign(name string, argIdx []int32, argc int, arena *[]byte) (statementScalarValue, error) {
	if argc == 1 {
		if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
			return statementScalarValue{value: arenaIntScalar(arena, int64(cmp.Compare(arg0.value.ival, 0)))}, nil
		}
	}
	n, isFloat, err := r.requireMathScalarArg(name, argIdx)
	if err != nil {
		return statementScalarValue{}, err
	}
	if isFloat && math.IsNaN(n) {
		return pgFloatResult(arena, math.NaN()), nil
	}
	return statementScalarValue{value: arenaIntScalar(arena, int64(cmp.Compare(n, 0)))}, nil
}

func (r *statementScalar) evalMathLog(name string, argIdx []int32, argc int, arena *[]byte) (statementScalarValue, error) {
	if argc == 1 {
		n, isFloat, err := r.requireMathScalarArg(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if isFloat && math.IsNaN(n) {
			return pgFloatResult(arena, math.NaN()), nil
		}
		if n == 0 {
			return statementScalarValue{}, errLogOfZero
		}
		if n < 0 {
			return statementScalarValue{}, errLogOfNegative
		}
		if isFloat && math.IsInf(n, 1) {
			return pgFloatResult(arena, math.Inf(1)), nil
		}
		if name == "ln" {
			return finiteFloatResult(arena, math.Log(n))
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
}

func (r *statementScalar) evalMathHyperbolicSpecial(name string, argIdx []int32, arena *[]byte) (statementScalarValue, error) {
	n, err := r.requireFloatArg(name, argIdx)
	if err != nil {
		return statementScalarValue{}, err
	}
	if math.IsNaN(n) {
		return pgFloatResult(arena, math.NaN()), nil
	}
	var res float64
	switch name {
	case "exp":
		if math.IsInf(n, 1) {
			return pgFloatResult(arena, math.Inf(1)), nil
		}
		if math.IsInf(n, -1) {
			return pgFloatResult(arena, 0), nil
		}
		if res = math.Exp(n); res == 0 {
			return statementScalarValue{}, errValueUnderflow
		}
	case "sinh", "asinh":
		if math.IsInf(n, 0) {
			return pgFloatResult(arena, n), nil
		}
		if name == "sinh" {
			res = math.Sinh(n)
		} else {
			res = math.Asinh(n)
		}
	case "cosh":
		if math.IsInf(n, 0) {
			return pgFloatResult(arena, math.Inf(1)), nil
		}
		res = math.Cosh(n)
	case "tanh":
		return pgFloatResult(arena, math.Tanh(n)), nil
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
		if math.Abs(n) == 1 {
			return pgFloatResult(arena, math.Copysign(math.Inf(1), n)), nil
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
	case "erf":
		return pgFloatResult(arena, math.Erf(n)), nil
	case "erfc":
		return pgFloatResult(arena, math.Erfc(n)), nil
	}
	if math.IsInf(res, 0) {
		return statementScalarValue{}, errValueOverflow
	}
	return finiteFloatResult(arena, res)
}

func (r *statementScalar) evalMathDegTrig(name string, argIdx []int32, arena *[]byte) (statementScalarValue, error) {
	n, err := r.requireFloatArg(name, argIdx)
	if err != nil {
		return statementScalarValue{}, err
	}
	if math.IsNaN(n) {
		return pgFloatResult(arena, math.NaN()), nil
	}
	if name == "atand" {
		return pgFloatResult(arena, math.Atan(n)*180/math.Pi), nil
	}
	if name == "asind" || name == "acosd" {
		if math.Abs(n) > 1 {
			return statementScalarValue{}, errInputOutOfRange
		}
		if n == -1 || n == -0.5 || n == 0 || n == 0.5 || n == 1 {
			deg := 90 * n
			if n == -0.5 || n == 0.5 {
				deg = 60 * n
			}
			if name == "acosd" {
				deg = 90 - deg
			}
			return pgFloatResult(arena, deg), nil
		}
		if name == "asind" {
			return pgFloatResult(arena, math.Asin(n)*180/math.Pi), nil
		}
		return pgFloatResult(arena, math.Acos(n)*180/math.Pi), nil
	}
	if math.IsInf(n, 0) {
		return statementScalarValue{}, errInputOutOfRange
	}
	rem := math.Mod(n, 360)
	if rem < 0 {
		rem += 360
	}
	if name == "cosd" {
		rem = math.Mod(rem+90, 360)
		name = "sind"
	}
	if name == "sind" {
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
