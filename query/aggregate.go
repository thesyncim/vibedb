package query

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"sync/atomic"

	"github.com/thesyncim/vibedb-ext/qcell"
)

const (
	defaultAggregateBytes = NoByteLimit
	averageDigits         = 34
	aggregateAccBaseBytes = int64(512)
	maxFixedAggregateJSON = int64(4096)
)

var (
	aggregateBigTen   = big.NewInt(10)
	aggregateBigOne   = big.NewInt(1)
	aggregateBigPow10 [65]big.Int
)

func init() {
	aggregateBigPow10[0].SetInt64(1)
	for i := 1; i < len(aggregateBigPow10); i++ {
		aggregateBigPow10[i].Mul(&aggregateBigPow10[i-1], aggregateBigTen)
	}
}

func normalizeAggregateBytes(opts ExecOptions) (int64, error) {
	n := opts.AggregateBytes
	if n == 0 {
		n = defaultAggregateBytes
	}
	if n < aggregateAccBaseBytes {
		return 0, fmt.Errorf(
			"query: AggregateBytes must be at least %d bytes", aggregateAccBaseBytes,
		)
	}
	return n, nil
}

// ErrAggregateBudget is matched by [AggregateBudgetError]. Exact decimal
// reduction returns this error instead of allocating a coefficient whose
// retained representation would exceed ExecOptions.AggregateBytes.
var ErrAggregateBudget = qcell.ErrAggregateBudget

// AggregateBudgetError reports a bounded exact-decimal reduction that could
// not reserve enough of the caller's whole-execution aggregate budget.
type AggregateBudgetError struct {
	Limit     int64
	Used      int64
	Requested int64
}

func (e *AggregateBudgetError) Error() string {
	return fmt.Sprintf(
		"query: exact aggregate needs %d additional bytes with %d of %d already retained: %v",
		e.Requested, e.Used, e.Limit, ErrAggregateBudget,
	)
}

func (e *AggregateBudgetError) Unwrap() error { return ErrAggregateBudget }

type aggregateBudget struct {
	limit int64
	epoch uint64
	used  atomic.Int64
	// node charges used to the statement's node reservation.
	node nodeAccount
}

func (b *aggregateBudget) begin(limit int64) {
	b.limit = limit
	b.epoch++
	if b.epoch == 0 {
		b.epoch = 1
	}
	b.used.Store(0)
}

type aggregateLease struct {
	epoch    uint64
	reserved int64
}

// reserveSum charges the same inline numeric storage whether the input
// arrives as a projected cell, a scalar or an already reduced integer batch.
func (l *aggregateLease) reserveSum(b *aggregateBudget, digits int) error {
	return l.reserve(b, aggregateAccBaseBytes+8*int64(digits+32))
}

func (l *aggregateLease) reserve(b *aggregateBudget, need int64) error {
	if need < 0 {
		// A negative need is an upstream size overflow. Do not turn a
		// MaxInt64 budget into MinInt64 with limit+1 and accidentally admit it.
		return b.budgetError(math.MaxInt64)
	}
	if l.epoch != b.epoch {
		l.epoch = b.epoch
		l.reserved = 0
	}
	if need <= l.reserved {
		return nil
	}
	delta := need - l.reserved
	for {
		used := b.used.Load()
		if delta > b.limit-used {
			return &AggregateBudgetError{
				Limit: b.limit, Used: used, Requested: delta,
			}
		}
		if b.used.CompareAndSwap(used, used+delta) {
			if err := b.node.charge(used + delta); err != nil {
				b.used.Add(-delta)
				return err
			}
			l.reserved = need
			return nil
		}
	}
}

const (
	aggFlagInlineSum uint8 = 1 << iota
	aggFlagOverflow
	aggFlagInlineExtreme
	// aggFlagFloat8 marks a float8 SUM or AVG: smallCoeff holds the
	// running double's bits and numN the input count.
	aggFlagFloat8
)

// isCanonicalInlineInt64 reports whether value is an exact int64 whose JSON
// spelling equals its canonical base-10 integer representation (excluding "-0",
// fractional spellings like "1.0", and exponents so MIN/MAX preserve authored
// JSON spelling).
func isCanonicalInlineInt64(value scalar) bool {
	if !value.isInt {
		return false
	}
	if len(value.num) == 0 {
		return true
	}
	if value.ival == 0 && len(value.num) > 1 {
		return false
	}
	start := 0
	if value.num[0] == '-' {
		start = 1
	}
	for i := start; i < len(value.num); i++ {
		if value.num[i] < '0' || value.num[i] > '9' {
			return false
		}
	}
	return true
}

// aggAcc stores common int64 and fixed-scale small decimal SUM/AVG state inline
// without allocating a heap numberAcc. Only overflow to big.Int or MIN/MAX
// extreme tracking lazily allocates num.
type aggAcc struct {
	count      int
	numN       int
	smallCoeff int64
	smallScale int64
	// dscale is the largest display scale of any SUM or AVG input: the
	// scale PostgreSQL's numeric sum carries and AVG divides at.
	dscale int32
	flags  uint8
	num    *numberAcc
	lease  aggregateLease
}

func (a *aggAcc) hasNumber() bool {
	if a.flags&aggFlagOverflow != 0 {
		return a.num != nil && a.num.n > 0
	}
	return a.numN > 0 || (a.num != nil && a.num.n > 0)
}

func (a *aggAcc) extremeCell() Cell {
	if a.flags&aggFlagOverflow == 0 {
		if a.flags&aggFlagInlineExtreme == 0 || a.numN == 0 {
			return nullCell()
		}
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(a.smallCoeff)}
	}
	if a.num == nil || a.num.n == 0 {
		return nullCell()
	}
	return cellFromScalar(a.num.extreme)
}

type numberAcc struct {
	n       int
	sum     decimalSum
	average decimalSum
	// extreme is the MIN or MAX so far. Its bytes live in owned, never in
	// the batch or spill page it came from (see numberAcc.copyExtreme).
	extreme scalar
	owned   []byte
	// key caches the parsed ordering key of a timetz or interval extreme.
	key   extremeKey
	keyOK bool
}

// decimalSum is coefficient × 10^scale. The compact form covers the ordinary
// int64 and common fixed-decimal path without allocation. The big form is
// entered only when coefficient arithmetic or an exponent leaves int64.
// Coefficients are always normalized: nonzero coefficients have no trailing
// decimal zero.
type decimalSum struct {
	set bool
	big bool

	smallCoeff int64
	smallScale int64

	coeff big.Int
	scale big.Int

	termCoeff big.Int
	termScale big.Int
	pow       big.Int
	tmp       big.Int
	rem       big.Int
	aux       big.Int
	exp       big.Int

	parse  []byte
	digits int
}

func resetAggs(accs []aggAcc) {
	for i := range accs {
		accs[i].count = 0
		accs[i].numN = 0
		accs[i].smallCoeff = 0
		accs[i].smallScale = 0
		accs[i].dscale = 0
		accs[i].flags = 0
		if accs[i].num != nil {
			accs[i].num.reset()
		}
	}
}

func (a *numberAcc) reset() {
	a.n = 0
	a.extreme = scalar{}
	a.owned = a.owned[:0]
	a.keyOK = false
	a.sum.reset()
	a.average.reset()
}

func (s *decimalSum) reset() {
	s.set = false
	s.big = false
	s.smallCoeff = 0
	s.smallScale = 0
	s.coeff.SetInt64(0)
	s.scale.SetInt64(0)
	s.termCoeff.SetInt64(0)
	s.termScale.SetInt64(0)
	s.pow.SetInt64(0)
	s.tmp.SetInt64(0)
	s.rem.SetInt64(0)
	s.aux.SetInt64(0)
	s.exp.SetInt64(0)
	s.parse = s.parse[:0]
	s.digits = 0
}

func (a *aggAcc) number(b *aggregateBudget) (*numberAcc, error) {
	if err := a.lease.reserve(b, aggregateAccBaseBytes); err != nil {
		return nil, err
	}
	if a.num == nil {
		a.num = new(numberAcc)
	}
	if a.flags&aggFlagOverflow == 0 {
		if a.flags&aggFlagInlineSum != 0 {
			a.num.n = a.numN
			a.num.sum.set = true
			a.num.sum.big = false
			a.num.sum.smallCoeff = a.smallCoeff
			a.num.sum.smallScale = a.smallScale
			a.num.sum.digits = intDigits64(a.smallCoeff)
		} else if a.flags&aggFlagInlineExtreme != 0 {
			a.num.n = a.numN
			a.num.owned = strconv.AppendInt(a.num.owned[:0], a.smallCoeff, 10)
			a.num.extreme = scalar{
				kind:  kindNumber,
				isInt: true,
				ival:  a.smallCoeff,
				num:   a.num.owned,
				raw:   a.num.owned,
			}
		}
		a.flags = aggFlagOverflow
	}
	return a.num, nil
}

func (a *aggAcc) addBigSum(value scalar, b *aggregateBudget) error {
	n, err := a.number(b)
	if err != nil {
		return err
	}
	if err := n.sum.add(value, &a.lease, b); err != nil {
		return err
	}
	n.n++
	return nil
}

func (a *aggAcc) tryInlineSum(value scalar) bool {
	if value.isInt {
		if a.flags&aggFlagInlineSum == 0 {
			a.flags |= aggFlagInlineSum
			a.smallCoeff, a.smallScale = value.ival, 0
			a.numN++
			return true
		}
		switch {
		case a.smallScale == 0:
			if sum, ok := checkedAddInt64(a.smallCoeff, value.ival); ok {
				a.smallCoeff = sum
				a.numN++
				return true
			}
		case a.smallScale > 0:
			if cur, ok := multiplyPow10Int64(a.smallCoeff, a.smallScale); ok {
				if sum, ok := checkedAddInt64(cur, value.ival); ok {
					a.smallCoeff, a.smallScale = sum, 0
					a.numN++
					return true
				}
			}
		default:
			if sum, scale, ok := addSmallDecimals(a.smallCoeff, a.smallScale, value.ival, 0); ok {
				a.smallCoeff, a.smallScale = sum, scale
				a.numN++
				return true
			}
		}
		return false
	}
	_, _, termCoeff, termScale, termSmall := parseCompactDecimal(value.num)
	if !termSmall {
		return false
	}
	if a.flags&aggFlagInlineSum == 0 {
		a.flags |= aggFlagInlineSum
		a.smallCoeff, a.smallScale = termCoeff, termScale
		a.numN++
		return true
	}
	if sum, scale, ok := addSmallDecimals(a.smallCoeff, a.smallScale, termCoeff, termScale); ok {
		a.smallCoeff, a.smallScale = sum, scale
		a.numN++
		return true
	}
	return false
}

func (a *aggAcc) accumulateNumber(kind aggKind, value scalar, b *aggregateBudget) error {
	switch kind {
	case aggSum, aggAvg:
		if len(value.num) != 0 {
			a.noteScale(numericDisplayScale(value.num))
		}
		if a.flags&aggFlagOverflow == 0 {
			if err := a.lease.reserveSum(b, len(value.num)); err != nil {
				return err
			}
			if a.tryInlineSum(value) {
				return nil
			}
			if value.isInt && len(value.num) == 0 {
				var intBuf [24]byte
				value.num = strconv.AppendInt(intBuf[:0], value.ival, 10)
			}
		}
		return a.addBigSum(value, b)
	case aggMin, aggMax:
		isMax := kind == aggMax
		if a.flags&aggFlagOverflow == 0 && isCanonicalInlineInt64(value) {
			if err := a.lease.reserve(b, aggregateAccBaseBytes+int64(len(value.num))); err != nil {
				return err
			}
			if a.flags&aggFlagInlineExtreme == 0 || (value.ival > a.smallCoeff) == isMax && value.ival != a.smallCoeff {
				a.smallCoeff = value.ival
				a.flags |= aggFlagInlineExtreme
			}
			a.numN++
			return nil
		}
		n, err := a.number(b)
		if err != nil {
			return err
		}
		// Compare in place: this is the per-row path of every non-int64
		// numeric MIN/MAX; only a replacement leaves it.
		if n.n != 0 {
			c := compareScalar(value, n.extreme)
			if isMax {
				c = -c
			}
			if c > 0 || c == 0 && sameExtremeSpelling(value, n.extreme) {
				n.n++
				return nil
			}
		}
		return a.replaceExtreme(n, value, 1, b)
	}
	return nil
}
