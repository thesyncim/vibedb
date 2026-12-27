package query

import (
	"errors"
	"math/bits"
)

// Compressed-Domain Execution (CDE) runs analytical filters, aggregations,
// GROUP BY, and equijoins directly over RLE, dictionary, FSST, FOR, and
// FOR-delta encoded columns without decompressing row vectors.
//
// All structures use pure safe Go (zero unsafe), pointer-free flat backing
// slices (noscan), and caller-owned scratch for 0 B/op, 0 allocs/op warm
// execution.

var (
	ErrCDEInvalidInput = errors.New("query: cde invalid encoded input")
	ErrCDEOverflow     = errors.New("query: cde integer overflow")
)

// CDEInt128 is an exact two's-complement 128-bit signed integer used for
// overflow-free SUM accumulation over int64 columns and run lengths.
type CDEInt128 struct {
	Hi int64
	Lo uint64
}

// CDEInt128FromInt64 sign-extends v to CDEInt128.
func CDEInt128FromInt64(v int64) CDEInt128 {
	return CDEInt128{Hi: v >> 63, Lo: uint64(v)}
}

// Add returns a + b in two's-complement 128-bit arithmetic.
func (a CDEInt128) Add(b CDEInt128) CDEInt128 {
	lo, carry := bits.Add64(a.Lo, b.Lo, 0)
	hi := a.Hi + b.Hi + int64(carry)
	return CDEInt128{Hi: hi, Lo: lo}
}

// AddInt64 returns a + v.
func (a CDEInt128) AddInt64(v int64) CDEInt128 {
	return a.Add(CDEInt128FromInt64(v))
}

// AddU128 returns a + (hi<<64 | lo) treating (hi, lo) as unsigned 128-bit.
func (a CDEInt128) AddU128(hi, lo uint64) CDEInt128 {
	newLo, carry := bits.Add64(a.Lo, lo, 0)
	newHi := uint64(a.Hi) + hi + carry
	return CDEInt128{Hi: int64(newHi), Lo: newLo}
}

// SubU128 returns a - (hi<<64 | lo) treating (hi, lo) as unsigned 128-bit.
func (a CDEInt128) SubU128(hi, lo uint64) CDEInt128 {
	newLo, borrow := bits.Sub64(a.Lo, lo, 0)
	newHi := uint64(a.Hi) - hi - borrow
	return CDEInt128{Hi: int64(newHi), Lo: newLo}
}

// AddMulI64U64 returns a + d*w with exact 128-bit precision, including MinInt64.
func (a CDEInt128) AddMulI64U64(d int64, w uint64) CDEInt128 {
	if d >= 0 {
		hi, lo := bits.Mul64(uint64(d), w)
		return a.AddU128(hi, lo)
	}
	hi, lo := bits.Mul64(uint64(-d), w)
	return a.SubU128(hi, lo)
}

// Int64 converts a to int64, returning ErrCDEOverflow if out of range.
func (a CDEInt128) Int64() (int64, error) {
	v := int64(a.Lo)
	if a.Hi != v>>63 {
		return 0, ErrCDEOverflow
	}
	return v, nil
}

// Equal reports exact 128-bit equality.
func (a CDEInt128) Equal(b CDEInt128) bool {
	return a.Hi == b.Hi && a.Lo == b.Lo
}

// cdeMulI64U64Signed returns the exact signed product of d and w.
func cdeMulI64U64Signed(d int64, w uint64) CDEInt128 {
	if d >= 0 {
		hi, lo := bits.Mul64(uint64(d), w)
		return CDEInt128{Hi: int64(hi), Lo: lo}
	}
	hi, lo := bits.Mul64(uint64(-d), w)
	return (CDEInt128{}).SubU128(hi, lo)
}

// CDEAggI64 holds exact aggregate results for an int64 column.
type CDEAggI64 struct {
	Sum       CDEInt128
	Count     uint64
	NullCount uint64
	Min       int64
	Max       int64
	HasValue  bool
}
