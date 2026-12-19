package query

import (
	"fmt"
	"math"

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
		return s.ParameterType(v.Ordinal).sqlType()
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
	d := parseDecimal(raw)
	if d.zero {
		return 0, true
	}
	if d.weight.wide {
		return 0, false
	}
	digits := len(d.intDigits) + len(d.fracDigits)
	// value = 0.d0d1...dk × 10^(weight+1); it is whole when every digit sits
	// at or above the units position.
	if d.weight.compact < int64(digits-1) || d.weight.compact > 18 {
		return 0, false
	}
	var v uint64
	for _, c := range d.intDigits {
		v = v*10 + uint64(c-'0')
	}
	for _, c := range d.fracDigits {
		v = v*10 + uint64(c-'0')
	}
	for i := int64(digits - 1); i < d.weight.compact; i++ {
		if v > math.MaxUint64/10 {
			return 0, false
		}
		v *= 10
	}
	if d.neg {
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
// static result type is 22003. ok is false only for the unbounded INTEGER
// domain when an operand or the result leaves int64; the caller then takes
// the exact arbitrary-width integer path.
func evalIntegerBinary(node *statementScalarNode, left, right scalar) (v int64, ok bool, err error) {
	bounded := node.sqlType.IsBoundedInteger()
	a, okA := scalarInt64(left)
	b, okB := scalarInt64(right)
	if !okA || !okB {
		if !bounded {
			if okB && b == 0 && (node.op == sqlast.ScalarDivide || node.op == sqlast.ScalarModulo) {
				return 0, false, &ScalarDivisionByZeroError{Pos: node.pos}
			}
			return 0, false, nil
		}
		return 0, false, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	ok = true
	switch node.op {
	case sqlast.ScalarAdd:
		v, ok = checkedAddInt64(a, b)
	case sqlast.ScalarSubtract:
		v, ok = checkedSubInt64(a, b)
	case sqlast.ScalarMultiply:
		v, ok = checkedMulInt64(a, b)
	case sqlast.ScalarDivide:
		if b == 0 {
			return 0, false, &ScalarDivisionByZeroError{Pos: node.pos}
		}
		if b == -1 {
			v, ok = checkedSubInt64(0, a)
		} else {
			v = a / b
		}
	case sqlast.ScalarModulo:
		if b == 0 {
			return 0, false, &ScalarDivisionByZeroError{Pos: node.pos}
		}
		if b != -1 {
			v = a % b
		}
	default:
		return 0, false, fmt.Errorf("query: invalid integer operation %d", node.op)
	}
	if !ok {
		if !bounded {
			return 0, false, nil
		}
		return 0, false, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	v, err = checkIntegerRange(node, v)
	return v, err == nil, err
}

// evalIntegerNegate is unary minus/plus over a bounded integer type.
func evalIntegerNegate(node *statementScalarNode, operand scalar) (int64, error) {
	a, ok := scalarInt64(operand)
	if !ok {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	if node.op == sqlast.ScalarPositive {
		return checkIntegerRange(node, a)
	}
	v, ok := checkedSubInt64(0, a)
	if !ok {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	return checkIntegerRange(node, v)
}

func checkIntegerRange(node *statementScalarNode, v int64) (int64, error) {
	if !node.sqlType.IsBoundedInteger() {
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
	v, err := checkIntegerRange(node, v)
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
	parsed := parseDecimal(raw)
	if parsed.zero {
		return 0, true
	}
	if parsed.weight.wide || parsed.weight.compact > 18 {
		return 0, false
	}
	if parsed.weight.compact < -1 {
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
func coerceIntegerParameter(node *statementScalarNode) error {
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
			if node.sqlType == sqlast.SQLTypeInteger && isWholeNumber(value.num) {
				return nil
			}
			if !isWholeNumber(value.num) {
				return &ScalarInvalidTextError{Pos: node.pos, Target: upperTypeName(node.sqlType)}
			}
			return &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
		}
		if _, err := checkIntegerRange(node, n); err != nil {
			return err
		}
		node.bound = scalar{kind: kindNumber, isInt: true, ival: n}
	}
	return nil
}

// isWholeNumber reports whether an exact JSON number spelling has no
// fractional part.
func isWholeNumber(raw []byte) bool {
	d := parseDecimal(raw)
	if d.zero {
		return true
	}
	if d.weight.wide {
		return !d.weight.neg
	}
	return d.weight.compact >= int64(len(d.intDigits)+len(d.fracDigits)-1)
}
