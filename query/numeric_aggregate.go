package query

import (
	"math"
	"math/big"
	"math/bits"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

// Exact SUM and AVG follow PostgreSQL's numeric aggregates. The running sum
// is exact; alongside it each accumulator keeps the largest display scale
// (fraction digits) of any input, because PostgreSQL's sum carries that
// scale: SUM of 1.50 and 2.250 is 3.750. AVG is numeric_div of that sum by
// the count, so its scale comes from select_div_scale: AVG of 1, 2 and 3 is
// 2.0000000000000000. Both outputs are produced by one numeric unit, the
// workspace's retained sqlScalarDecimal, so every execution path (serial,
// parallel, spilled, columnar, windowed, grouped) prints identical bytes.

// numericDisplayScale is the display scale of an exact JSON number spelling.
func numericDisplayScale(raw []byte) int32 { return pginput.NumericScale(raw) }

// noteScale records one input's display scale.
func (a *aggAcc) noteScale(scale int32) {
	if scale > a.dscale {
		a.dscale = scale
	}
}

// loadAggregateSum places an accumulated sum in d.a × 10^d.leftScale,
// rescaled so its exponent is at most -dscale: the operand's display scale is
// then exactly the sum's PostgreSQL scale. sum is nil for a compact sum.
func (d *sqlScalarDecimal) loadAggregateSum(
	smallCoeff, smallScale int64,
	sum *decimalSum,
	dscale int32,
	lease *aggregateLease,
	budget *aggregateBudget,
) error {
	scale := smallScale
	switch {
	case sum == nil:
		d.inner.A().SetInt64(smallCoeff)
	case !sum.big:
		d.inner.A().SetInt64(sum.smallCoeff)
		scale = sum.smallScale
	default:
		if !sum.scale.IsInt64() {
			return budget.budgetError(math.MaxInt64)
		}
		d.inner.A().Set(&sum.coeff)
		scale = sum.scale.Int64()
	}
	// An integral sum (dscale 0) keeps its exponent: 3e400 needs no
	// materialized zeros to print exactly.
	if dscale > 0 && scale > -int64(dscale) {
		shift := scale + int64(dscale)
		need := aggregateAccBaseBytes + 8*(scalarDecimalDigitsUpper(d.inner.A())+shift+64)
		if err := lease.reserve(budget, need); err != nil {
			return err
		}
		if err := d.mulPow10(d.inner.A(), shift); err != nil {
			return budget.budgetError(math.MaxInt64)
		}
		scale = -int64(dscale)
	}
	// A frame that lost its widest-scale inputs can hold trailing zeros
	// below its display scale (1.50 + 20 - 1.50); PostgreSQL's sum is exact
	// at dscale, so drop them.
	for scale < -int64(dscale) && d.inner.A().Sign() != 0 {
		step := min(-int64(dscale)-scale, int64(len(aggregateBigPow10)-1))
		d.inner.Pow().QuoRem(d.inner.A(), &aggregateBigPow10[step], d.inner.Rem())
		if d.inner.Rem().Sign() != 0 {
			break
		}
		d.inner.A().Set(d.inner.Pow())
		scale += step
	}
	if d.inner.A().Sign() == 0 && scale < -int64(dscale) {
		scale = -int64(dscale)
	}
	d.inner.SetLeftScale(scale)
	return nil
}

// average divides the loaded sum by count as numeric_div does, leaving the
// quotient in d.inner.Result() and returning its scale.
func (d *sqlScalarDecimal) average(count int, budget *aggregateBudget) (int64, error) {
	d.inner.B().SetInt64(int64(count))
	d.inner.SetRightScale(0)
	return d.divide(0, budget)
}

// aggregateNumberLen bounds appendAggregateNumber's output for coefficient ×
// 10^scale and reports whether it is positional.
func (d *sqlScalarDecimal) aggregateNumberLen(coefficient *big.Int, scale int64) (int64, bool) {
	digitsBuf := d.appendBigDecimal(d.inner.Digits()[:0], coefficient)
	d.inner.SetDigits(digitsBuf)
	negative := digitsBuf[0] == '-'
	digits := len(digitsBuf)
	if negative {
		digits--
	}
	if width, fixed := fixedJSONWidth(digits, negative, scale); fixed {
		return width, true
	}
	return int64(len(digitsBuf) + 24), false
}

// appendAggregateNumber writes the coefficient digits last measured by
// aggregateNumberLen at scale, keeping every digit so the display scale
// survives: positional when fixed, exponent form otherwise.
func (d *sqlScalarDecimal) appendAggregateNumber(dst []byte, scale int64, fixed bool) []byte {
	start := len(dst)
	dst = append(dst, d.inner.Digits()...)
	if fixed {
		return finishFixedJSON(dst, start, scale)
	}
	magnitude := start
	if dst[magnitude] == '-' {
		magnitude++
	}
	// An integral value drops its trailing zeros into the exponent; a
	// fractional one keeps every digit, since they carry its display scale.
	for scale >= 0 && len(dst)-magnitude > 1 && dst[len(dst)-1] == '0' {
		dst = dst[:len(dst)-1]
		scale++
	}
	if scale != 0 {
		dst = append(dst, 'e')
		dst = strconv.AppendInt(dst, scale, 10)
	}
	return dst
}

// appendWideExponentSum writes an integral sum whose exponent does not fit in
// int64, such as 3e10^96, as coefficient digits and its exact exponent.
func (d *sqlScalarDecimal) appendWideExponentSum(dst []byte, sum *decimalSum, lease *aggregateLease, budget *aggregateBudget) ([]byte, error) {
	digitsBuf := d.appendBigDecimal(d.inner.Digits()[:0], &sum.coeff)
	d.inner.SetDigits(digitsBuf)
	trailing := 0
	for len(digitsBuf)-trailing > 1 && digitsBuf[len(digitsBuf)-1-trailing] == '0' {
		trailing++
	}
	digits := digitsBuf[:len(digitsBuf)-trailing]
	d.inner.Aux().SetInt64(int64(trailing))
	d.inner.Aux().Add(d.inner.Aux(), &sum.scale)
	width := int64(len(digits)) + 2 + int64(d.inner.Aux().BitLen()/3) + 2
	if err := lease.reserve(budget, int64(len(dst))+width); err != nil {
		return dst, err
	}
	dst = append(dst, digits...)
	dst = append(dst, 'e')
	return d.inner.Aux().Append(dst, 10), nil
}

func aggregateNumberInt64(coefficient *big.Int, scale int64) (int64, bool) {
	if scale < 0 || !coefficient.IsInt64() {
		return 0, false
	}
	return multiplyPow10Int64(coefficient.Int64(), scale)
}

// loadAcc loads an accumulator's sum into d.
func (d *sqlScalarDecimal) loadAcc(a *aggAcc, budget *aggregateBudget) error {
	var sum *decimalSum
	if a.flags&aggFlagOverflow != 0 {
		sum = &a.num.sum
	}
	return d.loadAggregateSum(a.smallCoeff, a.smallScale, sum, a.dscale, &a.lease, budget)
}

// aggregateCell appends an accumulator's SUM or AVG to dst and returns
// a cell viewing it. The arena growth is reserved on lease.
func (d *sqlScalarDecimal) aggregateCell(
	a *aggAcc,
	average bool,
	dst []byte,
	lease *aggregateLease,
	budget *aggregateBudget,
) ([]byte, Cell, error) {
	if !a.hasNumber() {
		return dst, nullCell(), nil
	}
	if !average && a.flags&aggFlagOverflow != 0 && a.num.sum.big &&
		!a.num.sum.scale.IsInt64() && a.num.sum.scale.Sign() > 0 {
		sum := &a.num.sum
		start := len(dst)
		dst, err := d.appendWideExponentSum(dst, sum, lease, budget)
		if err != nil {
			return dst, Cell{}, err
		}
		return dst, Cell{kind: TypeNumber, flag: cellNumberRaw, raw: dst[start:len(dst):len(dst)]}, nil
	}
	if average && a.flags == aggFlagInlineSum && a.smallScale == 0 && a.dscale == 0 {
		if err := lease.reserve(budget, int64(len(dst))+averageInt64Bytes); err != nil {
			return dst, Cell{}, err
		}
		start := len(dst)
		if out, ok := appendAverageInt64(dst, a.smallCoeff, int64(a.inputCount())); ok {
			return out, Cell{kind: TypeNumber, flag: cellNumberRaw, raw: out[start:len(out):len(out)]}, nil
		}
	}
	if err := d.loadAcc(a, budget); err != nil {
		return dst, Cell{}, err
	}
	coefficient, scale := d.inner.A(), d.inner.LeftScale()
	if average {
		var err error
		if scale, err = d.average(a.inputCount(), budget); err != nil {
			return dst, Cell{}, err
		}
		coefficient = d.inner.Result()
	}
	width, fixed := d.aggregateNumberLen(coefficient, scale)
	if err := lease.reserve(budget, int64(len(dst))+width); err != nil {
		return dst, Cell{}, err
	}
	start := len(dst)
	dst = d.appendAggregateNumber(dst, scale, fixed)
	raw := dst[start:len(dst):len(dst)]
	cell := Cell{kind: TypeNumber, flag: cellNumberRaw, raw: raw}
	if value, ok := aggregateNumberInt64(coefficient, scale); ok {
		cell.flag |= cellInteger
		cell.word = uint64(value)
	}
	return dst, cell, nil
}

func (w *Workspace) exactSumCell(a *aggAcc) (Cell, error) {
	var cell Cell
	var err error
	w.aggregateOut, cell, err = w.decimal().aggregateCell(a, false, w.aggregateOut, &w.aggregateLease, &w.aggregateBudget)
	return cell, err
}

func (w *Workspace) exactAverageCell(a *aggAcc) (Cell, error) {
	var cell Cell
	var err error
	w.aggregateOut, cell, err = w.decimal().aggregateCell(a, true, w.aggregateOut, &w.aggregateLease, &w.aggregateBudget)
	return cell, err
}

// scalarDisplayScale is a scalar number's display scale.
func scalarDisplayScale(value scalar) int32 {
	if len(value.num) == 0 {
		return 0
	}
	return numericDisplayScale(value.num)
}

// accumulateFloat adds one float8 SUM or AVG input as PostgreSQL's float8pl
// and float8_accum do: in double precision, in input order, so
// sum(0.1, 0.2) is 0.30000000000000004. A finite sum that rounds to
// infinity is 22003, as float8pl reports it.
func (a *aggAcc) accumulateFloat(value scalar) error {
	f, err := scalarFloat8(value)
	if err != nil {
		return err
	}
	return a.addFloat(f, 1)
}

// addFloat folds n inputs summing to f into a float8 SUM or AVG state.
func (a *aggAcc) addFloat(f float64, n int) error {
	if a.flags&aggFlagFloat8 != 0 {
		prev := math.Float64frombits(uint64(a.smallCoeff))
		sum := prev + f
		if math.IsInf(sum, 0) && !math.IsInf(prev, 0) && !math.IsInf(f, 0) {
			return ErrFloat8Overflow
		}
		f = sum
	}
	a.flags |= aggFlagFloat8
	a.smallCoeff = int64(math.Float64bits(f))
	a.numN += n
	return nil
}

// ErrFloat8Overflow is float8 arithmetic past the double range: PostgreSQL's
// float_overflow_error, 22003.
var ErrFloat8Overflow error = float8OverflowError{}

type float8OverflowError struct{}

func (float8OverflowError) Error() string { return "value out of range: overflow" }
func (float8OverflowError) Unwrap() error { return ErrScalarNumericRange }

// scalarFloat8 is a number input as a double: float8in of its spelling.
func scalarFloat8(value scalar) (float64, error) {
	if value.isInt {
		return float64(value.ival), nil
	}
	f, err := strconv.ParseFloat(byteview.String(value.num), 64)
	if err != nil && !math.IsInf(f, 0) {
		return 0, err
	}
	return f, nil
}

// floatSumCell is sum(float8) or avg(float8): the double sum, divided by the
// count for AVG, so the answer is a float8 with float8's shortest output, as
// PostgreSQL's float8 aggregates answer.
func (w *Workspace) floatSumCell(a *aggAcc, average bool) (Cell, error) {
	if a.flags&aggFlagFloat8 == 0 || a.numN == 0 {
		return nullCell(), nil
	}
	sum := math.Float64frombits(uint64(a.smallCoeff))
	if average {
		sum /= float64(a.numN)
	}
	return Cell{kind: TypeNumber, word: math.Float64bits(sum)}, nil
}

// float64Value rounds coefficient × 10^scale to the nearest double.
func (d *sqlScalarDecimal) float64Value(coefficient *big.Int, scale int64) (float64, error) {
	digitsBuf := d.appendBigDecimal(d.inner.Digits()[:0], coefficient)
	if scale != 0 {
		digitsBuf = append(digitsBuf, 'e')
		digitsBuf = strconv.AppendInt(digitsBuf, scale, 10)
	}
	d.inner.SetDigits(digitsBuf)
	f, err := strconv.ParseFloat(byteview.String(digitsBuf), 64)
	if err != nil && !math.IsInf(f, 0) && f != 0 {
		return 0, err
	}
	return f, nil
}

var numericAverageUnits = memlife.NewPool(nil, (*sqlScalarDecimal).resetAverage)

func (d *sqlScalarDecimal) resetAverage() bool {
	const maxBytes = 256 << 10
	total := int64(cap(d.inner.Digits()))
	for _, v := range [...]*big.Int{d.inner.A(), d.inner.B(), d.inner.Result(), d.inner.Pow(), d.inner.Rem(), d.inner.Aux()} {
		total += readReuseStatementSliceBytes(v.Bits())
		if total > maxBytes {
			return false
		}
		v.SetInt64(0)
	}
	d.inner.SetLeftScale(0)
	d.inner.SetRightScale(0)
	d.inner.SetDigits(memlife.ReuseBytes(d.inner.Digits(), maxBytes))
	return true
}

// AppendNumericAverage appends PostgreSQL's avg(numeric) result for an exact
// SUM spelling and a COUNT spelling: numeric_div of the sum, at the display
// scale its spelling carries, by the count. It lets a distributed merge of
// per-shard SUM and COUNT states print exactly what one node prints. budget
// bounds the arithmetic's retained bytes.
func AppendNumericAverage(dst, sum, count []byte, budget int64) ([]byte, error) {
	d := numericAverageUnits.Get()
	defer numericAverageUnits.Put(d)
	var b aggregateBudget
	b.begin(budget)
	ls, err := d.parseNumber(d.inner.A(), sum)
	if err != nil {
		return dst, err
	}
	d.inner.SetLeftScale(ls)
	rs, err := d.parseNumber(d.inner.B(), count)
	if err != nil {
		return dst, err
	}
	d.inner.SetRightScale(rs)
	if d.inner.B().Sign() == 0 {
		return dst, &ScalarDivisionByZeroError{}
	}
	scale, err := d.divide(0, &b)
	if err != nil {
		return dst, err
	}
	width, fixed := d.aggregateNumberLen(d.inner.Result(), scale)
	if width > budget {
		return dst, b.budgetError(width)
	}
	return d.appendAggregateNumber(dst, scale, fixed), nil
}

func pathSQLType(path *sqlast.PathExpr) sqlast.SQLType {
	if path == nil {
		return sqlast.SQLTypeUnknown
	}
	return path.Type
}

// aggregateRepresentation publishes SUM (average false) or AVG with
// PostgreSQL's result type for the argument's static type; an untyped
// argument is numeric.
func aggregateRepresentation(average bool, arg sqlast.SQLType) OutputRepresentation {
	kind := sqlast.AggSum
	if average {
		kind = sqlast.AggAvg
	}
	t := sqlast.AggregateType(kind, arg)
	if t.IsFloat() {
		return OutputSQLFloat8
	}
	if t == sqlast.SQLTypeUnknown {
		return OutputSQLNumeric
	}
	return numericRepresentation(t)
}

// extremeRepresentation publishes MIN or MAX with its argument's type, as
// PostgreSQL's min and max return it. A schemaless argument stays JSON.
func extremeRepresentation(arg sqlast.SQLType) OutputRepresentation {
	switch arg {
	case sqlast.SQLTypeUnknown:
		return OutputJSON
	case sqlast.SQLTypeFloat4, sqlast.SQLTypeFloat8:
		return OutputSQLFloat8
	case sqlast.SQLTypeText:
		return OutputSQLText
	case sqlast.SQLTypeBool:
		return OutputSQLBool
	case sqlast.SQLTypeTimestamp:
		return OutputSQLTimestamp
	case sqlast.SQLTypeTimestampTZ:
		return OutputSQLTimestampTZ
	case sqlast.SQLTypeDate:
		return OutputSQLDate
	case sqlast.SQLTypeTime:
		return OutputSQLTime
	case sqlast.SQLTypeTimeTZ:
		return OutputSQLTimeTZ
	case sqlast.SQLTypeInterval:
		return OutputSQLInterval
	}
	if arg.IsNumeric() {
		return numericRepresentation(arg)
	}
	return OutputJSON
}

// extremeValueType is the cell kind MIN or MAX produces over arg.
func extremeValueType(arg sqlast.SQLType) ValueType {
	switch {
	case arg == sqlast.SQLTypeUnknown:
		return TypeNumber
	case ExtremeOrderOf(arg).Textual():
		return TypeString
	}
	return TypeNumber
}

// inputCount is the number of SUM or AVG inputs an accumulator holds.
func (a *aggAcc) inputCount() int {
	if a.flags&aggFlagOverflow != 0 {
		return a.num.n
	}
	return a.numN
}

// decimal returns the workspace's decimal scratch, allocating it once.
func (w *Workspace) decimal() *sqlScalarDecimal {
	if w.numeric == nil {
		w.numeric = new(sqlScalarDecimal)
	}
	return w.numeric
}

// averageInt64Bytes bounds what appendAverageInt64 appends: a sign, 19 digits,
// a point and 34 fraction digits.
const averageInt64Bytes = 55

// appendAverageInt64 appends sum/count, rounded at the scale selectDivScale
// gives it. It declines a quotient without fraction digits and one with more
// than two 64-bit divisions produce.
func appendAverageInt64(dst []byte, sum, count int64) ([]byte, bool) {
	if count <= 0 {
		return dst, false
	}
	mag, by := uint64(sum), uint64(count)
	if sum < 0 {
		mag = -mag
	}
	sumWeight, sumFirst := nbaseLead64(mag)
	countWeight, countFirst := nbaseLead64(by)
	qweight := sumWeight - countWeight
	if sumFirst <= countFirst {
		qweight--
	}
	scale := numericMinSigDigits - qweight*numericDecDigits
	if scale <= 0 || scale > 16+18 {
		return dst, false
	}
	// Each remainder is below by, so neither quotient exceeds its power of ten.
	head := min(scale, 16)
	tail := scale - head
	whole, rem := mag/by, mag%by
	hi, lo := bits.Mul64(rem, joinPow10Uint64[head])
	high, rem := bits.Div64(hi, lo, by)
	hi, lo = bits.Mul64(rem, joinPow10Uint64[tail])
	low, rem := bits.Div64(hi, lo, by)
	if rem >= by-rem {
		if low++; low == joinPow10Uint64[tail] {
			low = 0
			if high++; high == joinPow10Uint64[head] {
				high = 0
				whole++
			}
		}
	}
	if sum < 0 && whole|high|low != 0 {
		dst = append(dst, '-')
	}
	dst = strconv.AppendUint(dst, whole, 10)
	// A leading 1 keeps the zeros; its place takes the point.
	point := len(dst)
	dst = strconv.AppendUint(dst, high+joinPow10Uint64[head], 10)
	dst[point] = '.'
	if tail != 0 {
		end := len(dst)
		last := dst[end-1]
		dst = strconv.AppendUint(dst[:end-1], low+joinPow10Uint64[tail], 10)
		dst[end-1] = last
	}
	return dst, true
}

// nbaseLead64 is nbaseLead for an integer.
func nbaseLead64(v uint64) (weight, first int64) {
	for v >= 10_000 {
		v /= 10_000
		weight++
	}
	return weight, int64(v)
}
