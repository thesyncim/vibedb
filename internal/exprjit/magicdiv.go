package exprjit

import (
	"math"
	"math/bits"
)

// MagicDiv64 holds Granlund-Montgomery parameters for exact signed 64-bit
// division by a compile-time constant d (truncated toward zero, matching Go's
// `/` operator across all 2^64 int64 values including MinInt64 and MaxInt64).
//
// For d == 1, d == -1, and d == math.MinInt64, emitters use a direct 1-3 op
// sequence. For all other d != 0, parameters are computed for ad = |d| >= 2
// and Negate is set when d < 0:
//
//	q = mulhi(x, m)
//	if addSub == +1 { q += x }
//	q >>= shift          // arithmetic right shift
//	q += uint64(q) >> 63 // round negative quotients toward zero
//	if negate { q = -q }
type MagicDiv64 struct {
	Divisor int64
	Magic   int64
	AddSub  int8 // 0 or +1
	Shift   uint8
	Negate  bool
}

// ComputeMagicDiv64 computes exact Granlund-Montgomery parameters for d != 0.
// Special cases d == 1, d == -1, and d == math.MinInt64 are handled directly by
// emitters without calling mulhi.
func ComputeMagicDiv64(d int64) MagicDiv64 {
	if d == 1 || d == -1 || d == 0 || d == math.MinInt64 {
		return MagicDiv64{Divisor: d}
	}
	const two63 = uint64(1) << 63
	neg := d < 0
	ad := uint64(d)
	if neg {
		ad = uint64(-d)
	}
	t := two63
	anc := t - 1 - (t % ad)
	p := uint(63)
	q1, r1 := bits.Div64(0, two63, anc)
	q2, r2 := bits.Div64(0, two63, ad)

	for {
		p++
		if r1 >= anc-r1 {
			q1 = q1*2 + 1
			r1 = r1 - (anc - r1)
		} else {
			q1 *= 2
			r1 *= 2
		}
		if r2 >= ad-r2 {
			q2 = q2*2 + 1
			r2 = r2 - (ad - r2)
		} else {
			q2 *= 2
			r2 *= 2
		}
		delta := ad - 1 - r2
		if q1 > delta || (q1 == delta && r1 != 0) {
			break
		}
	}

	m := int64(q2 + 1)
	var addSub int8
	if m < 0 {
		addSub = 1
	}
	return MagicDiv64{
		Divisor: d,
		Magic:   m,
		AddSub:  addSub,
		Shift:   uint8(p - 64),
		Negate:  neg,
	}
}

func mulHiSigned64(a, b int64) int64 {
	hi, _ := bits.Mul64(uint64(a), uint64(b))
	if a < 0 {
		hi -= uint64(b)
	}
	if b < 0 {
		hi -= uint64(a)
	}
	return int64(hi)
}

// Eval applies the magic division to x (pure Go reference helper for tests).
func (md MagicDiv64) Eval(x int64) int64 {
	switch md.Divisor {
	case 1:
		return x
	case -1:
		return -x
	case math.MinInt64:
		if x == math.MinInt64 {
			return 1
		}
		return 0
	}
	q := mulHiSigned64(x, md.Magic)
	if md.AddSub == 1 {
		q += x
	}
	q >>= md.Shift
	q += int64(uint64(q) >> 63)
	if md.Negate {
		q = -q
	}
	return q
}
