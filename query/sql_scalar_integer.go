package query

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb-ext/filterterm"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldecimal"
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
	return sqldecimal.ParseExactInt64JSON(raw)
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
	case sqlast.ScalarShiftLeft:
		return evalIntShiftLeft(a, b, node.sqlType), nil
	case sqlast.ScalarShiftRight:
		return evalIntShiftRight(a, b, node.sqlType), nil
	case sqlast.ScalarBitAnd:
		return a & b, nil
	case sqlast.ScalarBitOr:
		return a | b, nil
	case sqlast.ScalarBitXor:
		return a ^ b, nil
	default:
		return 0, fmt.Errorf("query: invalid integer operation %d", node.op)
	}
	if !ok {
		return 0, &ScalarIntegerRangeError{Pos: node.pos, Type: node.sqlType}
	}
	return node.checkIntegerRange(v)
}

func evalIntShiftLeft(a, b int64, t sqlast.SQLType) int64 {
	switch t {
	case sqlast.SQLTypeInt2:
		if b < 0 || b >= 16 {
			return 0
		}
		return int64(int16(uint16(a) << uint(b)))
	case sqlast.SQLTypeInt4:
		if b < 0 || b >= 32 {
			return 0
		}
		return int64(int32(uint32(a) << uint(b)))
	default:
		if b < 0 || b >= 64 {
			return 0
		}
		return int64(uint64(a) << uint(b))
	}
}

func evalIntShiftRight(a, b int64, t sqlast.SQLType) int64 {
	switch t {
	case sqlast.SQLTypeInt2:
		if b < 0 {
			return 0
		}
		if b >= 16 {
			b = 15
		}
		return int64(int16(a) >> uint(b))
	case sqlast.SQLTypeInt4:
		if b < 0 {
			return 0
		}
		if b >= 32 {
			b = 31
		}
		return int64(int32(a) >> uint(b))
	default:
		if b < 0 {
			return 0
		}
		if b >= 64 {
			b = 63
		}
		return a >> uint(b)
	}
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
	if node.op == sqlast.ScalarBitNot {
		return node.checkIntegerRange(^a)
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
		if source == sqlast.SQLTypeFloat4 {
			f, ok := scalarNumberToFloat64(left.value)
			if !ok {
				return statementScalarValue{}, &ScalarIntegerRangeError{Pos: node.pos, Type: target}
			}
			f32 := float32(f)
			r32 := math.RoundToEven(float64(f32))
			if math.IsNaN(r32) || math.IsInf(r32, 0) || r32 < -9223372036854775808.0 || r32 >= 9223372036854775808.0 {
				return statementScalarValue{}, &ScalarIntegerRangeError{Pos: node.pos, Type: target}
			}
			v = int64(r32)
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
	a := d.inner.A()
	den := d.inner.B()
	left := d.inner.Pow()
	result := d.inner.Result()
	rem := d.inner.Rem()
	aux := d.inner.Aux()
	scale, err := d.parseNumber(a, raw)
	if err != nil || scale >= 0 {
		return 0, false
	}
	if -scale > math.MaxInt32 {
		return 0, true
	}
	den.SetInt64(1)
	if err := d.mulPow10(den, -scale); err != nil {
		return 0, false
	}
	neg := a.Sign() < 0
	left.Abs(a)
	result.QuoRem(left, den, rem)
	aux.Lsh(rem, 1)
	cmp := aux.Cmp(den)
	if cmp > 0 || cmp == 0 && (!halfEven || result.Bit(0) != 0) {
		result.Add(result, aggregateBigOne)
	}
	if neg {
		result.Neg(result)
	}
	if !result.IsInt64() {
		return 0, false
	}
	return result.Int64(), true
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
	return sqldecimal.IsWholeNumber(raw)
}

// RoundNumberToInt64 is PostgreSQL's numeric-to-integer assignment cast over
// an exact JSON number: an integer-valued number is exact, a fraction rounds
// to the nearest integer with ties away from zero. ok is false outside int64.
// Only a number with a fraction or an exponent reaches the decimal path.
func RoundNumberToInt64(raw []byte) (int64, bool) {
	return sqldecimal.RoundNumberToInt64(raw)
}
