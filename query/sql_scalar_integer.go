package query

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// ScalarIntegerRangeError is PostgreSQL's "integer out of range" family
// (SQLSTATE 22003): an integer-typed operation whose exact result does not fit
// the static result type. PostgreSQL's int2/int4/int8 operators never widen
// silently; neither does an integer-typed expression here.
type ScalarIntegerRangeError struct {
	Pos  int
	Type sqlast.SQLType
}

func (e *ScalarIntegerRangeError) Error() string {
	return fmt.Sprintf("query: %s out of range at byte %d: %v", e.Type, e.Pos, ErrScalarNumericRange)
}
func (e *ScalarIntegerRangeError) Unwrap() error { return ErrScalarNumericRange }
func (e *ScalarIntegerRangeError) Position() int { return e.Pos }

// literalType is the static type of a literal operand. A placeholder takes
// the type its client declared; an undeclared placeholder stays unknown.
func (r *statementScalar) literalType(s *Statement, v sqlast.Operand) sqlast.SQLType {
	if v.Kind == sqlast.OperandParam {
		if s == nil {
			return sqlast.SQLTypeUnknown
		}
		return s.ParameterType(v.Ordinal).SQLType()
	}
	return sqlast.OperandType(v)
}

// scalarInt64 returns an integer-typed operand's value. Every integer-typed
// value is a whole number by construction (an integer literal, an INTEGER
// column, an integer cast, or integer arithmetic); one outside int64 cannot
// be an int2, int4, or int8 value and is out of range.
func scalarInt64(value scalar) (int64, bool) {
	if value.isInt {
		return value.ival, true
	}
	if value.kind != kindNumber {
		return 0, false
	}
	return parseExactInt64(value.num)
}

// parseExactInt64 reads a JSON number spelling whose value is a whole number
// within int64, in any exact spelling (12, 1.2e1, 12.0).
func parseExactInt64(raw []byte) (int64, bool) {
	d := filterterm.ParseDecimal(raw)
	if d.Zero {
		return 0, true
	}
	if d.Weight.Wide {
		return 0, false
	}
	digits := len(d.IntDigits) + len(d.FracDigits)
	// value = 0.d0d1...dk × 10^(weight+1); it is whole when every digit sits
	// at or above the units position.
	if d.Weight.Compact < int64(digits-1) || d.Weight.Compact > 18 {
		return 0, false
	}
	var v uint64
	for _, c := range d.IntDigits {
		v = v*10 + uint64(c-'0')
	}
	for _, c := range d.FracDigits {
		v = v*10 + uint64(c-'0')
	}
	for i := int64(digits - 1); i < d.Weight.Compact; i++ {
		if v > math.MaxUint64/10 {
			return 0, false
		}
		v *= 10
	}
	if d.Neg {
		if v > 1<<63 {
			return 0, false
		}
		return int64(-v), true
	}
	if v > math.MaxInt64 {
		return 0, false
	}
	return int64(v), true
}

// evalIntegerBinary applies an integer-typed + - * / % with PostgreSQL's
// int2/int4/int8 operator semantics: / truncates toward zero, % takes the
// dividend's sign, a zero divisor is 22012, and a bounded result outside the
// static result type is 22003.
func (node *statementScalarNode) evalIntegerBinary(left, right scalar) (int64, error) {
	a, okA := scalarInt64(left)
	b, okB := scalarInt64(right)
	if !okA || !okB {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	v, ok := int64(0), true
	switch node.op {
	case sqlast.ScalarAdd:
		v, ok = checkedAddInt64(a, b)
	case sqlast.ScalarSubtract:
		v, ok = checkedSubInt64(a, b)
	case sqlast.ScalarMultiply:
		v, ok = checkedMulInt64(a, b)
	case sqlast.ScalarDivide:
		if b == 0 {
			return 0, &ScalarDivisionByZeroError{Pos: node.pos}
		}
		if b == -1 {
			v, ok = checkedSubInt64(0, a)
		} else {
			v = a / b
		}
	case sqlast.ScalarModulo:
		if b == 0 {
			return 0, &ScalarDivisionByZeroError{Pos: node.pos}
		}
		if b != -1 {
			v = a % b
		}
	default:
		return 0, fmt.Errorf("query: invalid integer operation %d", node.op)
	}
	if !ok {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	return node.checkIntegerRange(v)
}

// evalIntegerNegate is unary minus/plus over a bounded integer type.
func (node *statementScalarNode) evalIntegerNegate(operand scalar) (int64, error) {
	a, ok := scalarInt64(operand)
	if !ok {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	if node.op == sqlast.ScalarPositive {
		return node.checkIntegerRange(a)
	}
	v, ok := checkedSubInt64(0, a)
	if !ok {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	return node.checkIntegerRange(v)
}

func (node *statementScalarNode) checkIntegerRange(v int64) (int64, error) {
	if !node.sqlType.IsInteger() {
		return v, nil
	}
	lo, hi := node.sqlType.IntegerBounds()
	if v < lo || v > hi {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	return v, nil
}

// castScalarInteger converts to int2, int4, or int8 as PostgreSQL does: text
// goes through the integer input function (no fraction, no exponent), a
// numeric rounds half away from zero, a float rounds half to even (rint),
// and the result must fit the target width.
func (r *statementScalar) castScalarInteger(
	node *statementScalarNode,
	left statementScalarValue,
	source sqlast.SQLType,
) (statementScalarValue, error) {
	target := node.sqlType
	var v int64
	switch left.value.kind {
	case kindString:
		bits := 64
		switch target {
		case sqlast.SQLTypeInt2:
			bits = 16
		case sqlast.SQLTypeInt4:
			bits = 32
		}
		n, err := pginput.Integer(left.value.sval, bits, nil)
		switch err {
		case nil:
			v = n
		case pginput.ErrIntegerRange:
			return statementScalarValue{}, &ScalarIntegerRangeError{Pos: node.pos, Type: target}
		default:
			return statementScalarValue{}, &ScalarInvalidTextError{Pos: node.pos, Target: upperTypeName(target)}
		}
	case kindNumber:
		if left.value.isInt {
			v = left.value.ival
			break
		}
		n, ok := r.decimal.roundToInt64(left.value.num, source.IsFloat())
		if !ok {
			return statementScalarValue{}, &ScalarIntegerRangeError{Pos: node.pos, Type: target}
		}
		v = n
	default:
		return statementScalarValue{}, &ScalarTypeError{
			Pos: node.pos, Operation: "cast to " + target.String(), Left: valueTypeOfScalar(left.value), Right: TypeAny,
		}
	}
	v, err := node.checkIntegerRange(v)
	if err != nil {
		return statementScalarValue{}, err
	}
	return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: v}}, nil
}

func upperTypeName(t sqlast.SQLType) string {
	switch t {
	case sqlast.SQLTypeInt2:
		return "SMALLINT"
	case sqlast.SQLTypeInt4:
		return "INTEGER"
	case sqlast.SQLTypeInt8:
		return "BIGINT"
	default:
		return "NUMERIC"
	}
}

// roundToInt64 rounds an exact JSON number to the nearest integer, ties away
// from zero (numeric) or to even (float), reporting false outside int64.
func (d *sqlScalarDecimal) roundToInt64(raw []byte, halfEven bool) (int64, bool) {
	if v, ok := parseExactInt64(raw); ok {
		return v, true
	}
	parsed := filterterm.ParseDecimal(raw)
	if parsed.Zero {
		return 0, true
	}
	if parsed.Weight.Wide || parsed.Weight.Compact > 18 {
		return 0, false
	}
	if parsed.Weight.Compact < -1 {
		// |value| < 0.1 rounds to zero.
		return 0, true
	}
	scale, err := d.parseNumber(&d.a, raw)
	if err != nil || scale >= 0 {
		return 0, false
	}
	if -scale > math.MaxInt32 {
		return 0, true
	}
	d.den.SetInt64(1)
	if err := d.mulPow10(&d.den, -scale); err != nil {
		return 0, false
	}
	neg := d.a.Sign() < 0
	d.left.Abs(&d.a)
	d.result.QuoRem(&d.left, &d.den, &d.rem)
	d.aux.Lsh(&d.rem, 1)
	cmp := d.aux.Cmp(&d.den)
	if cmp > 0 || cmp == 0 && (!halfEven || d.result.Bit(0) != 0) {
		d.result.Add(&d.result, aggregateBigOne)
	}
	if neg {
		d.result.Neg(&d.result)
	}
	if !d.result.IsInt64() {
		return 0, false
	}
	return d.result.Int64(), true
}

// inferParameterOperand gives an untyped parameter operand of arithmetic the
// other operand's integer type, as PostgreSQL's operator resolution does for
// an unknown argument: intcol / $1 resolves $1 as the column's integer type
// and divides as integers. A parameter beside a numeric, float, or untyped
// operand keeps numeric semantics.
func (r *statementScalar) inferParameterOperand(param, other int32) {
	node := &r.nodes[param]
	if node.kind != statementScalarLiteral || node.operand.Kind != sqlast.OperandParam ||
		node.sqlType != sqlast.SQLTypeUnknown {
		return
	}
	if t := r.nodes[other].sqlType; t.IsInteger() {
		node.sqlType = t
	}
}

// coerceIntegerParameter binds a parameter value to the integer type
// inferred for it: text goes through PostgreSQL's integer input, a number
// must be a whole number, and a bounded type must hold it.
func (node *statementScalarNode) coerceIntegerParameter() error {
	value := node.bound
	switch value.kind {
	case kindString:
		bits := 64
		switch node.sqlType {
		case sqlast.SQLTypeInt2:
			bits = 16
		case sqlast.SQLTypeInt4:
			bits = 32
		}
		n, err := pginput.Integer(value.sval, bits, nil)
		switch err {
		case nil:
		case pginput.ErrIntegerRange:
			return &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
		default:
			return &ScalarInvalidTextError{Pos: node.pos, Target: upperTypeName(node.sqlType)}
		}
		node.bound = scalar{kind: kindNumber, isInt: true, ival: n}
	case kindNumber:
		n, ok := scalarInt64(value)
		if !ok {
			if !isWholeNumber(value.num) {
				return &ScalarInvalidTextError{Pos: node.pos, Target: upperTypeName(node.sqlType)}
			}
			return &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
		}
		if _, err := node.checkIntegerRange(n); err != nil {
			return err
		}
		node.bound = scalar{kind: kindNumber, isInt: true, ival: n}
	}
	return nil
}

// isWholeNumber reports whether an exact JSON number spelling has no
// fractional part.
func isWholeNumber(raw []byte) bool {
	d := filterterm.ParseDecimal(raw)
	if d.Zero {
		return true
	}
	if d.Weight.Wide {
		return !d.Weight.Neg
	}
	return d.Weight.Compact >= int64(len(d.IntDigits)+len(d.FracDigits)-1)
}

// RoundNumberToInt64 is PostgreSQL's numeric-to-integer assignment cast over
// an exact JSON number: an integer-valued number is exact, a fraction rounds
// to the nearest integer with ties away from zero. ok is false outside int64.
// Only a number with a fraction or an exponent reaches the decimal path.
func RoundNumberToInt64(raw []byte) (int64, bool) {
	if v, ok := parseExactInt64JSON(raw); ok {
		return v, true
	}
	var d sqlScalarDecimal
	return d.roundToInt64(raw, false)
}
