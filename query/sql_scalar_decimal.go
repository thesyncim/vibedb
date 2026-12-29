package query

import (
	"errors"
	"fmt"
	"math/big"

	"github.com/thesyncim/vibedb-ext/scalardec"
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

const (
	scalarDecimalBaseBytes = scalardec.BaseBytes
	numericMinSigDigits    = 16
	numericDecDigits       = 4
)

type sqlScalarArithmeticOp = scalardec.Op

const (
	sqlScalarAdd           = scalardec.Add
	sqlScalarSubtract      = scalardec.Subtract
	sqlScalarMultiply      = scalardec.Multiply
	sqlScalarDivide        = scalardec.Divide
	sqlScalarModulo        = scalardec.Modulo
	sqlScalarIntegerDivide = scalardec.IntegerDivide
)

func scalarDecimalDigitsUpper(value *big.Int) int64 {
	return scalardec.DigitsUpper(value)
}

// sqlScalarDecimal wraps github.com/thesyncim/vibedb-ext/scalardec.Decimal so
// warmed operations reuse all math/big.Int receivers and scratch buffers with
// zero heap allocations.
type sqlScalarDecimal struct {
	inner scalardec.Decimal
}

func initScalarDecBudget(sb *scalardec.Budget, budget *aggregateBudget) *scalardec.Budget {
	if budget == nil {
		sb.Begin(-1)
		return sb
	}
	rem := budget.limit
	if rem >= 0 {
		rem = max(rem-budget.used.Load(), 0)
	}
	sb.Begin(rem)
	return sb
}

func mapScalarDecErr(err error, budget *aggregateBudget) error {
	if err == nil {
		return nil
	}
	var divErr *scalardec.DivisionByZeroError
	if errors.As(err, &divErr) {
		return &ScalarDivisionByZeroError{Pos: divErr.Pos}
	}
	var rangeErr *scalardec.NumericRangeError
	if errors.As(err, &rangeErr) {
		return &ScalarNumericRangeError{
			Pos:       rangeErr.Pos,
			Operation: rangeErr.Operation,
			Requested: rangeErr.Requested,
			Limit:     rangeErr.Limit,
		}
	}
	var budgetErr *scalardec.BudgetError
	if errors.As(err, &budgetErr) {
		var inner error
		if budget != nil {
			inner = budget.budgetError(budget.limit + 1)
		} else {
			inner = ErrAggregateBudget
		}
		return &ScalarAggregateBudgetError{
			Pos:       budgetErr.Pos,
			Operation: budgetErr.Operation,
			Err:       inner,
		}
	}
	if errors.Is(err, scalardec.ErrBudget) {
		if budget != nil {
			return budget.budgetError(budget.limit + 1)
		}
		return ErrAggregateBudget
	}
	if errors.Is(err, scalardec.ErrNumericRange) {
		return ErrScalarNumericRange
	}
	if errors.Is(err, scalardec.ErrDivisionByZero) {
		return ErrScalarDivisionByZero
	}
	return err
}

func (d *sqlScalarDecimal) binary(
	op sqlScalarArithmeticOp,
	left, right []byte,
	pos int,
	dst []byte,
	budget *aggregateBudget,
) ([]byte, int, error) {
	var sb scalardec.Budget
	out, start, err := d.inner.Binary(op, left, right, pos, dst, initScalarDecBudget(&sb, budget))
	return out, start, mapScalarDecErr(err, budget)
}

func (d *sqlScalarDecimal) reserve(
	need int64,
	pos int,
	operation string,
	budget *aggregateBudget,
) error {
	var sb scalardec.Budget
	return mapScalarDecErr(d.inner.Reserve(need, pos, operation, initScalarDecBudget(&sb, budget)), budget)
}

func (d *sqlScalarDecimal) divide(pos int, budget *aggregateBudget) (int64, error) {
	var sb scalardec.Budget
	scale, err := d.inner.Divide(pos, initScalarDecBudget(&sb, budget))
	return scale, mapScalarDecErr(err, budget)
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
