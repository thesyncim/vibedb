package query

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
)

var (
	ErrScalarDivisionByZero = errors.New("query: scalar division by zero")
	ErrScalarNumericRange   = errors.New("query: scalar numeric range exceeded")
)

// ScalarDivisionByZeroError is the exact runtime error for / and % with a
// numeric zero divisor. Pos is the UTF-8 source byte position of the authored
// operator, retained for database/sql and pgwire SQLSTATE/position mapping.
type ScalarDivisionByZeroError struct{ Pos int }

func (e *ScalarDivisionByZeroError) Error() string {
	return fmt.Sprintf("query: division or modulo by zero at byte %d: %v", e.Pos, ErrScalarDivisionByZero)
}
func (e *ScalarDivisionByZeroError) Unwrap() error { return ErrScalarDivisionByZero }
func (e *ScalarDivisionByZeroError) Position() int { return e.Pos }

// ScalarNumericRangeError reports an exact decimal operation whose required
// coefficient/exponent workspace cannot be represented or admitted under the
// execution's exact-decimal budget. It never substitutes float64 or infinity.
type ScalarNumericRangeError struct {
	Pos       int
	Operation string
	Requested int64
	Limit     int64
}

func (e *ScalarNumericRangeError) Error() string {
	return fmt.Sprintf(
		"query: scalar %s at byte %d needs %d exact-decimal bytes with limit %d: %v",
		e.Operation, e.Pos, e.Requested, e.Limit, ErrScalarNumericRange,
	)
}
func (e *ScalarNumericRangeError) Unwrap() error { return ErrScalarNumericRange }
func (e *ScalarNumericRangeError) Position() int { return e.Pos }

// ScalarAggregateBudgetError positions an exact-decimal resource failure at
// the scalar operator that requested the storage. It deliberately unwraps the
// existing AggregateBudgetError: a caller-configured execution bound is a
// program/resource limit, not mathematical numeric overflow.
type ScalarAggregateBudgetError struct {
	Pos       int
	Operation string
	Err       error
}

func (e *ScalarAggregateBudgetError) Error() string {
	if e == nil {
		return ErrAggregateBudget.Error()
	}
	return fmt.Sprintf("query: scalar %s at byte %d: %v", e.Operation, e.Pos, e.Err)
}

func (e *ScalarAggregateBudgetError) Unwrap() error {
	if e == nil {
		return ErrAggregateBudget
	}
	return e.Err
}

func (e *ScalarAggregateBudgetError) Position() int {
	if e == nil {
		return 0
	}
	return e.Pos
}

const scalarDecimalBaseBytes = int64(768)

// sqlScalarDecimal is retained per prepared operation and execution state.
// Every big.Int receiver is reused, including quotient/remainder and power
// temporaries, so a warmed operation whose magnitude stays within its high
// water mark performs no heap allocation.
type sqlScalarDecimal struct {
	a, b       big.Int
	left       big.Int
	right      big.Int
	result     big.Int
	den        big.Int
	rem        big.Int
	aux        big.Int
	tmp        big.Int
	pow        big.Int
	chunk      big.Int
	digits     []byte
	parse      []byte
	chunks     []uint64
	lease      aggregateLease
	leftScale  int64
	rightScale int64
}

func (d *sqlScalarDecimal) binary(
	op sqlScalarArithmeticOp,
	left, right []byte,
	pos int,
	dst []byte,
	budget *aggregateBudget,
) ([]byte, int, error) {
	need := scalarDecimalBaseBytes + 12*int64(len(left)+len(right)+64)
	if err := d.reserve(need, pos, op.String(), budget); err != nil {
		return dst, 0, err
	}
	var err error
	d.leftScale, err = d.parseNumber(&d.a, left)
	if err != nil {
		return dst, 0, d.rangeError(pos, op.String(), math.MaxInt64, budget)
	}
	d.rightScale, err = d.parseNumber(&d.b, right)
	if err != nil {
		return dst, 0, d.rangeError(pos, op.String(), math.MaxInt64, budget)
	}

	var scale int64
	switch op {
	case sqlScalarAdd, sqlScalarSubtract:
		scale, err = d.addSub(op == sqlScalarSubtract, pos, budget)
	case sqlScalarMultiply:
		scale, err = d.multiply(pos, budget)
	case sqlScalarDivide:
		if d.b.Sign() == 0 {
			return dst, 0, &ScalarDivisionByZeroError{Pos: pos}
		}
		scale, err = d.divide(pos, budget)
	case sqlScalarModulo:
		if d.b.Sign() == 0 {
			return dst, 0, &ScalarDivisionByZeroError{Pos: pos}
		}
		scale, err = d.modulo(pos, budget)
	case sqlScalarIntegerDivide:
		if d.b.Sign() == 0 {
			return dst, 0, &ScalarDivisionByZeroError{Pos: pos}
		}
		scale, err = d.integerDivide(pos, budget)
	default:
		err = fmt.Errorf("query: invalid scalar arithmetic operation %d", op)
	}
	if err != nil {
		return dst, 0, err
	}
	// PostgreSQL's display scale: + - and % keep the larger operand scale and
	// * the sum of both. Division chose its own scale above. A result whose
	// exponent sits above that scale (a positive-exponent operand, or trailing
	// zeros the operation produced) is padded so it prints those zeros.
	var dscale int64
	switch op {
	case sqlScalarAdd, sqlScalarSubtract, sqlScalarModulo:
		dscale = max(-min(d.leftScale, 0), -min(d.rightScale, 0))
	case sqlScalarMultiply:
		dscale, err = checkedScalarScale(-min(d.leftScale, 0), -min(d.rightScale, 0))
		if err != nil {
			return dst, 0, d.rangeError(pos, op.String(), math.MaxInt64, budget)
		}
	}
	if scale > -dscale {
		shift := scale + dscale
		if err := d.reserve(scalarDecimalBaseBytes+8*(scalarDecimalDigitsUpper(&d.result)+shift+64), pos, op.String(), budget); err != nil {
			return dst, 0, err
		}
		if err := d.mulPow10(&d.result, shift); err != nil {
			return dst, 0, d.rangeError(pos, op.String(), math.MaxInt64, budget)
		}
		scale = -dscale
	}
	start := len(dst)
	dst, err = d.appendNumber(dst, &d.result, scale, pos, op.String(), budget)
	if err != nil {
		return dst[:start], 0, err
	}
	return dst, start, nil
}

// parseNumber reads an exact JSON number spelling into dst × 10^scale,
// keeping every spelled digit: 1.50 is 150 × 10^-2, so its display scale (the
// count of fraction digits PostgreSQL's numeric prints) survives arithmetic.
func (d *sqlScalarDecimal) parseNumber(dst *big.Int, raw []byte) (int64, error) {
	i := 0
	neg := i < len(raw) && raw[i] == '-'
	if neg {
		i++
	}
	d.parse = d.parse[:0]
	for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
		d.parse = append(d.parse, raw[i])
		i++
	}
	frac := int64(0)
	if i < len(raw) && raw[i] == '.' {
		i++
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			d.parse = append(d.parse, raw[i])
			frac++
			i++
		}
	}
	if len(d.parse) == 0 {
		return 0, ErrScalarNumericRange
	}
	lead := 0
	for lead < len(d.parse)-1 && d.parse[lead] == '0' {
		lead++
	}
	digits := d.parse[lead:]
	zero := len(digits) == 1 && digits[0] == '0'
	var exp int64
	if i < len(raw) && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		expNeg := false
		if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
			expNeg = raw[i] == '-'
			i++
		}
		for i < len(raw) && raw[i] == '0' {
			i++
		}
		if len(raw)-i > 18 {
			if zero && !expNeg {
				dst.SetInt64(0)
				return 0, nil
			}
			return 0, ErrScalarNumericRange
		}
		for ; i < len(raw); i++ {
			exp = exp*10 + int64(raw[i]-'0')
		}
		if expNeg {
			exp = -exp
		}
	}
	if zero {
		dst.SetInt64(0)
	} else {
		d.parseBigDigits(dst, digits)
		if neg {
			dst.Neg(dst)
		}
	}
	return checkedScalarScale(exp, -frac)
}

func (d *sqlScalarDecimal) parseBigDigits(dst *big.Int, digits []byte) {
	first := true
	for len(digits) != 0 {
		width := min(len(digits), 18)
		var value, base uint64
		base = 1
		for _, digit := range digits[:width] {
			value = value*10 + uint64(digit-'0')
			base *= 10
		}
		if first {
			dst.SetUint64(value)
			first = false
		} else {
			d.chunk.SetUint64(base)
			dst.Mul(dst, &d.chunk)
			d.chunk.SetUint64(value)
			dst.Add(dst, &d.chunk)
		}
		digits = digits[width:]
	}
}

func checkedScalarScale(a, b int64) (int64, error) {
	value, ok := checkedAddInt64(a, b)
	if !ok {
		return 0, ErrScalarNumericRange
	}
	return value, nil
}

func (d *sqlScalarDecimal) addSub(
	subtract bool,
	pos int,
	budget *aggregateBudget,
) (int64, error) {
	scale := min(d.leftScale, d.rightScale)
	leftShift := d.leftScale - scale
	rightShift := d.rightScale - scale
	need, ok := scalarAlignedNeed(&d.a, &d.b, leftShift, rightShift)
	if !ok {
		return 0, d.rangeError(pos, "addition", math.MaxInt64, budget)
	}
	if err := d.reserve(need, pos, "addition", budget); err != nil {
		return 0, err
	}
	d.left.Set(&d.a)
	d.right.Set(&d.b)
	if err := d.mulPow10(&d.left, leftShift); err != nil {
		return 0, d.rangeError(pos, "addition", need, budget)
	}
	if err := d.mulPow10(&d.right, rightShift); err != nil {
		return 0, d.rangeError(pos, "addition", need, budget)
	}
	if subtract {
		d.result.Sub(&d.left, &d.right)
	} else {
		d.result.Add(&d.left, &d.right)
	}
	return scale, nil
}

func scalarAlignedNeed(a, b *big.Int, leftShift, rightShift int64) (int64, bool) {
	if leftShift < 0 || rightShift < 0 || leftShift > math.MaxInt32 || rightShift > math.MaxInt32 {
		return 0, false
	}
	digits := scalarDecimalDigitsUpper(a) + scalarDecimalDigitsUpper(b)
	if digits > math.MaxInt64-leftShift-rightShift-256 {
		return 0, false
	}
	return scalarDecimalBaseBytes + 8*(digits+leftShift+rightShift+256), true
}

// scalarDecimalDigitsUpper is an allocation-free conservative decimal width
// from a binary width. 1233/4096 is just above log10(2), so it never
// underestimates and overcharges by at most one digit.
func scalarDecimalDigitsUpper(value *big.Int) int64 {
	bits := int64(value.BitLen())
	if bits == 0 {
		return 1
	}
	return (bits*1233)/4096 + 1
}

func (d *sqlScalarDecimal) multiply(pos int, budget *aggregateBudget) (int64, error) {
	scale, err := checkedScalarScale(d.leftScale, d.rightScale)
	if err != nil {
		return 0, d.rangeError(pos, "multiplication", math.MaxInt64, budget)
	}
	need := scalarDecimalBaseBytes + 8*int64((d.a.BitLen()+d.b.BitLen())/3+256)
	if err := d.reserve(need, pos, "multiplication", budget); err != nil {
		return 0, err
	}
	d.result.Mul(&d.a, &d.b)
	return scale, nil
}

func (d *sqlScalarDecimal) modulo(pos int, budget *aggregateBudget) (int64, error) {
	scale := min(d.leftScale, d.rightScale)
	leftShift, rightShift := d.leftScale-scale, d.rightScale-scale
	need, ok := scalarAlignedNeed(&d.a, &d.b, leftShift, rightShift)
	if !ok {
		return 0, d.rangeError(pos, "modulo", math.MaxInt64, budget)
	}
	if err := d.reserve(need, pos, "modulo", budget); err != nil {
		return 0, err
	}
	d.left.Set(&d.a)
	d.right.Set(&d.b)
	if err := d.mulPow10(&d.left, leftShift); err != nil {
		return 0, d.rangeError(pos, "modulo", need, budget)
	}
	if err := d.mulPow10(&d.right, rightShift); err != nil {
		return 0, d.rangeError(pos, "modulo", need, budget)
	}
	d.result.Rem(&d.left, &d.right)
	return scale, nil
}

// integerDivide is / over two arbitrary-width integers: the exact quotient
// truncated toward zero, as every PostgreSQL integer division operator does.
// Both operands are aligned to a common exponent, which cancels.
func (d *sqlScalarDecimal) integerDivide(pos int, budget *aggregateBudget) (int64, error) {
	scale := min(d.leftScale, d.rightScale)
	leftShift, rightShift := d.leftScale-scale, d.rightScale-scale
	need, ok := scalarAlignedNeed(&d.a, &d.b, leftShift, rightShift)
	if !ok {
		return 0, d.rangeError(pos, "division", math.MaxInt64, budget)
	}
	if err := d.reserve(need, pos, "division", budget); err != nil {
		return 0, err
	}
	d.left.Set(&d.a)
	d.right.Set(&d.b)
	if err := d.mulPow10(&d.left, leftShift); err != nil {
		return 0, d.rangeError(pos, "division", need, budget)
	}
	if err := d.mulPow10(&d.right, rightShift); err != nil {
		return 0, d.rangeError(pos, "division", need, budget)
	}
	d.result.QuoRem(&d.left, &d.right, &d.rem)
	return 0, nil
}

// PostgreSQL numeric division constants (src/backend/utils/adt/numeric.c).
const (
	numericMinSigDigits    = 16
	numericMaxDisplayScale = 1000
	numericDecDigits       = 4
)

// divide is numeric / numeric exactly as PostgreSQL's numeric_div computes
// it: select_div_scale picks the result scale so the quotient carries at
// least NUMERIC_MIN_SIG_DIGITS significant digits and never less than either
// operand's display scale, and the quotient is rounded half away from zero at
// that scale (div_var with round = true).
func (d *sqlScalarDecimal) divide(pos int, budget *aggregateBudget) (int64, error) {
	rscale := d.selectDivScale()
	// a·10^sa / b·10^sb rounded at 10^-rscale is round(a·10^k / b) with
	// k = sa - sb + rscale.
	k, err := checkedScalarScale(d.leftScale, -d.rightScale)
	if err == nil {
		k, err = checkedScalarScale(k, rscale)
	}
	if err != nil || k > math.MaxInt32 || k < -math.MaxInt32 {
		return 0, d.rangeError(pos, "division", math.MaxInt64, budget)
	}
	need := scalarDecimalBaseBytes + 8*(scalarDecimalDigitsUpper(&d.a)+scalarDecimalDigitsUpper(&d.b)+int64(absInt64(k))+256)
	if err := d.reserve(need, pos, "division", budget); err != nil {
		return 0, err
	}
	sign := d.a.Sign() * d.b.Sign()
	d.left.Abs(&d.a)
	d.den.Abs(&d.b)
	if k >= 0 {
		if err := d.mulPow10(&d.left, k); err != nil {
			return 0, d.rangeError(pos, "division", need, budget)
		}
	} else if err := d.mulPow10(&d.den, -k); err != nil {
		return 0, d.rangeError(pos, "division", need, budget)
	}
	d.result.QuoRem(&d.left, &d.den, &d.rem)
	d.aux.Lsh(&d.rem, 1)
	if d.aux.Cmp(&d.den) >= 0 {
		d.result.Add(&d.result, aggregateBigOne)
	}
	if sign < 0 {
		d.result.Neg(&d.result)
	}
	return -rscale, nil
}

// selectDivScale is PostgreSQL's select_div_scale over the parsed operands
// a × 10^leftScale and b × 10^rightScale. Weights and first digits are in
// numeric's base-10000 digits, which is what makes 10/4 carry 16 fraction
// digits and 5/6 carry 20.
func (d *sqlScalarDecimal) selectDivScale() int64 {
	weight1, first1 := d.nbaseLead(&d.a, d.leftScale)
	weight2, first2 := d.nbaseLead(&d.b, d.rightScale)
	qweight := weight1 - weight2
	if first1 <= first2 {
		qweight--
	}
	rscale := numericMinSigDigits - qweight*numericDecDigits
	rscale = max(rscale, -min(d.leftScale, 0), -min(d.rightScale, 0), 0)
	return min(rscale, numericMaxDisplayScale)
}

// nbaseLead returns the base-10000 weight and the value of the first nonzero
// base-10000 digit of v × 10^scale; zero has weight 0 and first digit 0.
func (d *sqlScalarDecimal) nbaseLead(v *big.Int, scale int64) (int64, int64) {
	if v.Sign() == 0 {
		return 0, 0
	}
	d.digits = d.appendBigDecimal(d.digits[:0], v)
	mag := d.digits
	if mag[0] == '-' {
		mag = mag[1:]
	}
	// Decimal exponent of the leading digit, and its base-10000 group.
	e := scale + int64(len(mag)) - 1
	weight := e / numericDecDigits
	if e < 0 && e%numericDecDigits != 0 {
		weight--
	}
	width := e - weight*numericDecDigits + 1 // 1..4 leading digits in the group
	var first int64
	for i := int64(0); i < width; i++ {
		first *= 10
		if i < int64(len(mag)) {
			first += int64(mag[i] - '0')
		}
	}
	return weight, first
}

var scalarBigDecimalBase = big.NewInt(1_000_000_000_000_000_000)

func (d *sqlScalarDecimal) splitBigDecimal(value *big.Int) []uint64 {
	d.chunks = d.chunks[:0]
	d.tmp.Abs(value)
	for d.tmp.Sign() != 0 {
		d.tmp.QuoRem(&d.tmp, scalarBigDecimalBase, &d.rem)
		d.chunks = append(d.chunks, d.rem.Uint64())
	}
	return d.chunks
}

func (d *sqlScalarDecimal) mulPow10(value *big.Int, shift int64) error {
	if shift < 0 || shift > math.MaxInt32 {
		return ErrScalarNumericRange
	}
	if shift == 0 || value.Sign() == 0 {
		return nil
	}
	// Multiply by table powers into a retained product: big.Int.Exp and an
	// aliased Mul both allocate, and this runs on every warmed rescale.
	for shift > 0 {
		step := min(shift, int64(len(aggregateBigPow10)-1))
		d.pow.Mul(value, &aggregateBigPow10[step])
		value.Set(&d.pow)
		shift -= step
	}
	return nil
}

func (d *sqlScalarDecimal) appendNumber(
	dst []byte,
	coefficient *big.Int,
	scale int64,
	pos int,
	operation string,
	budget *aggregateBudget,
) ([]byte, error) {
	if coefficient.Sign() == 0 {
		// Zero keeps its display scale: 1.50 - 1.50 is 0.00.
		dst = append(dst, '0')
		if scale < 0 && scale >= -numericMaxDisplayScale-1 {
			dst = append(dst, '.')
			for i := int64(0); i < -scale; i++ {
				dst = append(dst, '0')
			}
		}
		return dst, nil
	}
	d.digits = d.appendBigDecimal(d.digits[:0], coefficient)
	negative := d.digits[0] == '-'
	magnitude := d.digits
	if negative {
		magnitude = magnitude[1:]
	}
	exponent, ok := checkedAddInt64(scale, int64(len(magnitude)-1))
	if !ok {
		return dst, d.rangeError(pos, operation, math.MaxInt64, budget)
	}
	if negative {
		dst = append(dst, '-')
	}
	dst = append(dst, magnitude[0])
	if len(magnitude) > 1 {
		dst = append(dst, '.')
		dst = append(dst, magnitude[1:]...)
	}
	if exponent != 0 {
		dst = append(dst, 'e')
		dst = strconv.AppendInt(dst, exponent, 10)
	}
	return dst, nil
}

func (d *sqlScalarDecimal) appendBigDecimal(dst []byte, value *big.Int) []byte {
	negative := value.Sign() < 0
	chunks := d.splitBigDecimal(value)
	if negative {
		dst = append(dst, '-')
	}
	if len(chunks) == 0 {
		return append(dst, '0')
	}
	dst = strconv.AppendUint(dst, chunks[len(chunks)-1], 10)
	for index := len(chunks) - 2; index >= 0; index-- {
		value := chunks[index]
		start := len(dst)
		dst = append(dst, "000000000000000000"...)
		for pos := start + 17; pos >= start; pos-- {
			dst[pos] = byte(value%10) + '0'
			value /= 10
		}
	}
	return dst
}

func (d *sqlScalarDecimal) reserve(
	need int64,
	pos int,
	operation string,
	budget *aggregateBudget,
) error {
	if need < 0 {
		return d.rangeError(pos, operation, math.MaxInt64, budget)
	}
	if err := d.lease.reserve(budget, need); err != nil {
		return &ScalarAggregateBudgetError{
			Pos: pos, Operation: operation, Err: err,
		}
	}
	return nil
}

func (d *sqlScalarDecimal) rangeError(
	pos int,
	operation string,
	requested int64,
	budget *aggregateBudget,
) error {
	limit := int64(0)
	if budget != nil {
		limit = budget.limit
	}
	return &ScalarNumericRangeError{
		Pos: pos, Operation: operation, Requested: requested, Limit: limit,
	}
}

type sqlScalarArithmeticOp uint8

const (
	sqlScalarAdd sqlScalarArithmeticOp = iota
	sqlScalarSubtract
	sqlScalarMultiply
	sqlScalarDivide
	sqlScalarModulo
	sqlScalarIntegerDivide
)

func (o sqlScalarArithmeticOp) String() string {
	switch o {
	case sqlScalarAdd:
		return "addition"
	case sqlScalarSubtract:
		return "subtraction"
	case sqlScalarMultiply:
		return "multiplication"
	case sqlScalarDivide, sqlScalarIntegerDivide:
		return "division"
	default:
		return "modulo"
	}
}
