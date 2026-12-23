package query

import (
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
)

func (r *statementScalar) evalMathFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
) (statementScalarValue, error) {
	switch name {
	case "ceil", "ceiling":
		if argc == 1 {
			if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
		}
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Ceil(n))}, nil
	case "floor":
		if argc == 1 {
			if arg0 := r.values[argIdx[0]]; arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
		}
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Floor(n))}, nil
	case "round":
		if argc == 1 {
			arg0 := r.values[argIdx[0]]
			if arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
			n, err := requireNumberArg(name, arg0)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, math.Round(n))}, nil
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
			res, err := roundOrTruncScale(n, scale, true)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: round takes 1 or 2 arguments", ErrScalarType)
	case "trunc":
		if argc == 1 {
			arg0 := r.values[argIdx[0]]
			if arg0.value.kind == kindNumber && arg0.value.isInt {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: arg0.value.ival}}, nil
			}
			n, err := requireNumberArg(name, arg0)
			if err != nil {
				return statementScalarValue{}, err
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
			res, err := roundOrTruncScale(n, scale, false)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: trunc takes 1 or 2 arguments", ErrScalarType)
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
		res := math.Pow(a, b)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	case "sqrt":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if n < 0 {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, math.Sqrt(n))}, nil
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
		res := math.Mod(a, b)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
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
		res := math.Log(n)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	case "log", "log10":
		if argc == 1 {
			n, err := requireNumberArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if n <= 0 {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			res := math.Log10(n)
			if math.IsNaN(res) || math.IsInf(res, 0) {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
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
			res := math.Log(val) / math.Log(base)
			if math.IsNaN(res) || math.IsInf(res, 0) {
				return statementScalarValue{}, ErrScalarNumericRange
			}
			return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s invalid argument count", ErrScalarType, name)
	case "exp":
		n, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		res := math.Exp(n)
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		return statementScalarValue{value: arenaFloatScalar(arena, res)}, nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func roundOrTruncScale(n, scale float64, doRound bool) (float64, error) {
	sc := math.Trunc(scale)
	if sc == 0 {
		if doRound {
			return math.Round(n), nil
		}
		return math.Trunc(n), nil
	}
	if sc < 0 {
		neg := -sc
		var pow float64
		if neg < float64(len(pow10Exact)) {
			pow = pow10Exact[int(neg)]
		} else {
			pow = math.Pow(10, neg)
		}
		if math.IsInf(pow, 0) {
			// Huge negative scale: rounds/truncates to 0.
			return 0, nil
		}
		scaled := n / pow
		var res float64
		if doRound {
			res = math.Round(scaled) * pow
		} else {
			res = math.Trunc(scaled) * pow
		}
		if math.IsNaN(res) || math.IsInf(res, 0) {
			return 0, ErrScalarNumericRange
		}
		return res, nil
	}
	var pow float64
	if sc < float64(len(pow10Exact)) {
		pow = pow10Exact[int(sc)]
	} else {
		pow = math.Pow(10, sc)
	}
	if math.IsInf(pow, 0) {
		// Huge positive scale: float64 already has fewer fractional digits.
		return n, nil
	}
	scaled := n * pow
	if math.IsInf(scaled, 0) {
		return n, nil
	}
	var res float64
	if doRound {
		res = math.Round(scaled) / pow
	} else {
		res = math.Trunc(scaled) / pow
	}
	if math.IsNaN(res) || math.IsInf(res, 0) {
		return 0, ErrScalarNumericRange
	}
	return res, nil
}

func parseASCIIInt64(raw []byte) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	i := 0
	neg := false
	switch raw[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i == len(raw) {
		return 0, false
	}
	const maxPos = uint64(math.MaxInt64)
	limit := maxPos
	if neg {
		limit = maxPos + 1
	}
	var acc uint64
	for ; i < len(raw); i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		if acc > (limit-uint64(d))/10 {
			return 0, false
		}
		acc = acc*10 + uint64(d)
	}
	if neg {
		return int64(-acc), true
	}
	return int64(acc), true
}

func parseASCIIInt(s string) (int, bool) {
	n, ok := parseASCIIInt64(byteview.Bytes(s))
	if !ok || n < math.MinInt || n > math.MaxInt {
		return 0, false
	}
	return int(n), true
}

var pow10Exact = [23]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
	1e20, 1e21, 1e22,
}

func parseScalarFloat64(raw []byte) (float64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	i := 0
	neg := false
	switch raw[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i == len(raw) {
		return 0, false
	}
	const maxExactMant = uint64(1) << 53
	var mant uint64
	fracDigits := 0
	seenDot := false
	digits := 0
	fast := true
	for ; i < len(raw); i++ {
		c := raw[i]
		d := c - '0'
		if d <= 9 {
			digits++
			if seenDot {
				fracDigits++
			}
			if mant > (maxExactMant-uint64(d))/10 {
				fast = false
				break
			}
			mant = mant*10 + uint64(d)
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			continue
		}
		fast = false
		break
	}
	if fast && digits > 0 && fracDigits < len(pow10Exact) {
		f := float64(mant)
		if fracDigits != 0 {
			f /= pow10Exact[fracDigits]
		}
		if neg {
			f = -f
		}
		return f, true
	}
	f, err := strconv.ParseFloat(byteview.String(raw), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}
