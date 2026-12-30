package query

import (
	"math/big"

	"github.com/thesyncim/vibedb-ext/scalardec"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
)

var (
	ErrScalarDivisionByZero = sqlscalar.ErrScalarDivisionByZero
	ErrScalarNumericRange   = sqlscalar.ErrScalarNumericRange
)

type (
	ScalarDivisionByZeroError  = sqlscalar.ScalarDivisionByZeroError
	ScalarNumericRangeError    = sqlscalar.ScalarNumericRangeError
	ScalarAggregateBudgetError = sqlscalar.ScalarAggregateBudgetError
	sqlScalarArithmeticOp      = sqlscalar.ArithmeticOp
)

const (
	scalarDecimalBaseBytes = scalardec.BaseBytes
	numericMinSigDigits    = 16
	numericDecDigits       = 4

	sqlScalarAdd           = scalardec.Add
	sqlScalarSubtract      = scalardec.Subtract
	sqlScalarMultiply      = scalardec.Multiply
	sqlScalarDivide        = scalardec.Divide
	sqlScalarModulo        = scalardec.Modulo
	sqlScalarIntegerDivide = scalardec.IntegerDivide
)

func scalarDecimalDigitsUpper(value *big.Int) int64 {
	return sqlscalar.ScalarDecimalDigitsUpper(value)
}

// sqlScalarDecimal wraps github.com/thesyncim/vibedb-ext/scalardec.Decimal so
// numeric aggregates reuse all math/big.Int receivers and scratch buffers with
// zero heap allocations.
type sqlScalarDecimal struct {
	inner scalardec.Decimal
}

func (d *sqlScalarDecimal) binary(
	op sqlScalarArithmeticOp,
	left, right []byte,
	pos int,
	dst []byte,
	budget *aggregateBudget,
) ([]byte, int, error) {
	var sb scalardec.Budget
	var qb qAggBuf
	var sd sqlscalar.Decimal
	if b := qb.init(budget); b != nil {
		sb.Begin(b.Limit())
		out, start, err := d.inner.Binary(op, left, right, pos, dst, &sb)
		_ = sd
		return out, start, mapScalarDecErr(err, budget)
	}
	out, start, err := d.inner.Binary(op, left, right, pos, dst, nil)
	return out, start, mapScalarDecErr(err, budget)
}

func mapScalarDecErr(err error, budget *aggregateBudget) error {
	if err == nil {
		return nil
	}
	if divErr, ok := err.(*scalardec.DivisionByZeroError); ok {
		return &ScalarDivisionByZeroError{Pos: divErr.Pos}
	}
	if rangeErr, ok := err.(*scalardec.NumericRangeError); ok {
		return &ScalarNumericRangeError{
			Pos:       rangeErr.Pos,
			Operation: rangeErr.Operation,
			Requested: rangeErr.Requested,
			Limit:     rangeErr.Limit,
		}
	}
	if budgetErr, ok := err.(*scalardec.BudgetError); ok {
		inner := ErrAggregateBudget
		if budget != nil {
			inner = budget.budgetError(budget.limit + 1)
		}
		return &ScalarAggregateBudgetError{Pos: budgetErr.Pos, Operation: budgetErr.Operation, Err: inner}
	}
	return err
}

func (d *sqlScalarDecimal) reserve(need int64, pos int, operation string, budget *aggregateBudget) error {
	var qb qAggBuf
	var sb scalardec.Budget
	if b := qb.init(budget); b != nil {
		sb.Begin(b.Limit())
		return mapScalarDecErr(d.inner.Reserve(need, pos, operation, &sb), budget)
	}
	return mapScalarDecErr(d.inner.Reserve(need, pos, operation, nil), budget)
}

func (d *sqlScalarDecimal) divide(pos int, budget *aggregateBudget) (int64, error) {
	var sb scalardec.Budget
	var qb qAggBuf
	if b := qb.init(budget); b != nil {
		sb.Begin(b.Limit())
		s, err := d.inner.Divide(pos, &sb)
		return s, mapScalarDecErr(err, budget)
	}
	s, err := d.inner.Divide(pos, nil)
	return s, mapScalarDecErr(err, budget)
}

func (d *sqlScalarDecimal) parseNumber(dst *big.Int, raw []byte) (int64, error) {
	return d.inner.ParseNumber(dst, raw)
}

func (d *sqlScalarDecimal) appendBigDecimal(dst []byte, value *big.Int) []byte {
	return d.inner.AppendBigDecimal(dst, value)
}

func (d *sqlScalarDecimal) mulPow10(value *big.Int, shift int64) error {
	return d.inner.MulPow10(value, shift)
}

// roundToInt64 implements PostgreSQL's numeric-to-integer rounding via
// scalardec scratch receivers.
func (d *sqlScalarDecimal) roundToInt64(raw []byte, halfEven bool) (int64, bool) {
	return sqlscalar.RoundNumberToInt64(raw)
}
