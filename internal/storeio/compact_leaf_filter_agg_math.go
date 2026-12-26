package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
)

func checkedAddInt64(a, b int64) (int64, bool) {
	c := a + b
	if (c^a)&(c^b) < 0 {
		return 0, false
	}
	return c, true
}

func checkedMulAddInt64(acc, val int64, count int) (int64, bool) {
	if count == 0 || val == 0 {
		return acc, true
	}
	hi, lo := bits.Mul64(uint64(val), uint64(count))
	// Signed check via sign-extended high word.
	sign := uint64(0)
	if val < 0 {
		sign = ^uint64(0)
		// unsigned Mul64 gave (val + 2^64) * count = val*count + count*2^64
		hi -= uint64(count)
	}
	if hi != sign || (val < 0 && lo < uint64(1<<63)) || (val >= 0 && lo >= uint64(1<<63)) {
		return 0, false
	}
	return checkedAddInt64(acc, int64(lo))
}

func aggAddInt(acc *LeafAggAcc, val int64, op LeafAggOp) bool {
	switch op {
	case LeafAggCount:
		acc.Count++
		return true
	case LeafAggSumInt, LeafAggSumDecimal:
		if !acc.HasValue {
			acc.HasValue = true
			acc.IntVal = val
			return true
		}
		sum, ok := checkedAddInt64(acc.IntVal, val)
		if !ok {
			return false
		}
		acc.IntVal = sum
		return true
	case LeafAggMinInt, LeafAggMinDecimal:
		if !acc.HasValue || val < acc.IntVal {
			acc.HasValue = true
			acc.IntVal = val
		}
		return true
	case LeafAggMaxInt, LeafAggMaxDecimal:
		if !acc.HasValue || val > acc.IntVal {
			acc.HasValue = true
			acc.IntVal = val
		}
		return true
	default:
		return false
	}
}

func aggConstantValue(sp *LeafAggSpec, raw []byte, count int, acc *LeafAggAcc) bool {
	if count == 0 || bytes.Equal(raw, []byte("null")) {
		return true
	}
	switch sp.Op {
	case LeafAggCount:
		acc.Count += int64(count)
		return true
	case LeafAggSumInt:
		iv, ok := CanonicalIntValue(raw)
		if !ok {
			return false
		}
		cur := int64(0)
		if acc.HasValue {
			cur = acc.IntVal
		}
		sum, ok := checkedMulAddInt64(cur, iv, count)
		if !ok {
			return false
		}
		acc.HasValue = true
		acc.IntVal = sum
		return true
	case LeafAggMinInt, LeafAggMaxInt:
		iv, ok := CanonicalIntValue(raw)
		if !ok {
			return false
		}
		return aggAddInt(acc, iv, sp.Op)
	case LeafAggSumDecimal:
		m, ok := parseDecimalAtScale(raw, sp.Scale)
		if !ok {
			return false
		}
		acc.Scale = sp.Scale
		cur := int64(0)
		if acc.HasValue {
			cur = acc.IntVal
		}
		sum, ok := checkedMulAddInt64(cur, m, count)
		if !ok {
			return false
		}
		acc.HasValue = true
		acc.IntVal = sum
		return true
	case LeafAggMinDecimal, LeafAggMaxDecimal:
		m, ok := parseDecimalAtScale(raw, sp.Scale)
		if !ok {
			return false
		}
		acc.Scale = sp.Scale
		return aggAddInt(acc, m, sp.Op)
	default:
		return false
	}
}

func aggRawValue(sp *LeafAggSpec, raw []byte, acc *LeafAggAcc) bool {
	return aggConstantValue(sp, raw, 1, acc)
}

func sumMinMaxPacked32Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || count > math.MaxInt/4 || len(data) < count*4 {
		return 0, 0, 0
	}
	mn = math.MaxUint32
	for i := range count {
		v := uint64(binary.LittleEndian.Uint32(data[i*4 : i*4+4]))
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// fusedFORPredAgg evaluates a single non-negated int equality/range predicate
// and accumulates all int aggs in groupMask on the exact same bare FOR column
// in one branch-lean pass with zero intermediate bitmasks.
func fusedFORPredAgg(
	st *compactStreamView,
	p *LeafPredicate,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
) (matched int, handled bool, ok bool) {
	fBase := int64(binary.LittleEndian.Uint64(st.data))
	width := int(st.width)
	packed := st.data[8:]
	n := st.count
	if width >= 64 {
		return 0, false, false
	}
	var lo, hi int64
	if p.Op == LeafPredEqInt {
		lo, hi = p.IntLo, p.IntLo
	} else {
		lo, hi = p.IntLo, p.IntHi
		if !p.LoIncl {
			if lo == math.MaxInt64 {
				return 0, true, true
			}
			lo++
		}
		if !p.HiIncl {
			if hi == math.MinInt64 {
				return 0, true, true
			}
			hi--
		}
		if lo > hi {
			return 0, true, true
		}
	}
	var maxD uint64
	if width > 0 {
		maxD = (uint64(1) << uint(width)) - 1
	}
	// Translate [lo, hi] into unsigned delta range [loD, hiD] relative to fBase.
	var loD, hiD uint64
	if lo <= fBase {
		loD = 0
	} else {
		d := uint64(lo) - uint64(fBase)
		if d > maxD {
			return 0, true, true
		}
		loD = d
	}
	if hi < fBase {
		return 0, true, true
	}
	dHi := uint64(hi) - uint64(fBase)
	if dHi >= maxD {
		hiD = maxD
	} else {
		hiD = dHi
	}
	if loD > hiD {
		return 0, true, true
	}
	span := hiD - loD

	var needSum, needMin, needMax bool
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		switch specs[idx].Op {
		case LeafAggSumInt:
			needSum = true
		case LeafAggMinInt:
			needMin = true
		case LeafAggMaxInt:
			needMax = true
		}
	}
	// Only accumulate delta sums without per-row overflow checks when max sum fits in uint64 safely.
	safeBatchSum := width <= 32 && uint64(n) <= (1<<24)
	var sumD uint64
	minD := uint64(math.MaxUint64)
	var maxHit uint64
	var checkedSum int64
	hasVal := false

	switch width {
	case 0:
		matched = n
		sumD = 0
		minD = 0
		maxHit = 0
		hasVal = n > 0
	case 8:
		src := packed[:n]
		for i := range n {
			d := uint64(src[i])
			if d-loD <= span {
				matched++
				sumD += d
				if d < minD {
					minD = d
				}
				if d > maxHit {
					maxHit = d
				}
			}
		}
		hasVal = matched > 0
	case 16:
		for i := range n {
			d := uint64(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
			if d-loD <= span {
				matched++
				sumD += d
				if d < minD {
					minD = d
				}
				if d > maxHit {
					maxHit = d
				}
			}
		}
		hasVal = matched > 0
	case 32:
		for i := range n {
			d := uint64(binary.LittleEndian.Uint32(packed[i*4 : i*4+4]))
			if d-loD <= span {
				matched++
				sumD += d
				if d < minD {
					minD = d
				}
				if d > maxHit {
					maxHit = d
				}
			}
		}
		hasVal = matched > 0
	default:
		for i := range n {
			d := compactReadBits(packed, i*width, width)
			if d-loD <= span {
				matched++
				if needSum {
					if safeBatchSum {
						sumD += d
					} else {
						iv := int64(uint64(fBase) + d)
						if !hasVal {
							checkedSum = iv
						} else {
							var good bool
							checkedSum, good = checkedAddInt64(checkedSum, iv)
							if !good {
								return 0, true, false
							}
						}
					}
				}
				if needMin && d < minD {
					minD = d
				}
				if needMax && d > maxHit {
					maxHit = d
				}
				hasVal = true
			}
		}
	}

	if !hasVal {
		return 0, true, true
	}
	var finalSum int64
	if needSum {
		if safeBatchSum || width == 0 {
			if sumD > math.MaxInt64 {
				return 0, true, false
			}
			var good bool
			finalSum, good = checkedMulAddInt64(0, fBase, matched)
			if !good {
				return 0, true, false
			}
			finalSum, good = checkedAddInt64(finalSum, int64(sumD))
			if !good {
				return 0, true, false
			}
		} else {
			finalSum = checkedSum
		}
	}
	minVal := int64(uint64(fBase) + minD)
	maxVal := int64(uint64(fBase) + maxHit)
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		switch specs[idx].Op {
		case LeafAggCount:
			acc[idx].Count += int64(matched)
		case LeafAggSumInt:
			if !acc[idx].HasValue {
				acc[idx].HasValue = true
				acc[idx].IntVal = finalSum
			} else {
				s, good := checkedAddInt64(acc[idx].IntVal, finalSum)
				if !good {
					return 0, true, false
				}
				acc[idx].IntVal = s
			}
		case LeafAggMinInt:
			if !acc[idx].HasValue || minVal < acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = minVal
			}
		case LeafAggMaxInt:
			if !acc[idx].HasValue || maxVal > acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = maxVal
			}
		}
	}
	return matched, true, true
}

func commitFORGroupAggs(
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
	surv int,
	minVal, maxVal, finalSum int64,
	needSum bool,
) bool {
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		switch specs[idx].Op {
		case LeafAggCount:
			acc[idx].Count += int64(surv)
		case LeafAggSumInt:
			if needSum {
				if !acc[idx].HasValue {
					acc[idx].HasValue = true
					acc[idx].IntVal = finalSum
				} else {
					s, good := checkedAddInt64(acc[idx].IntVal, finalSum)
					if !good {
						return false
					}
					acc[idx].IntVal = s
				}
			}
		case LeafAggMinInt:
			if !acc[idx].HasValue || minVal < acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = minVal
			}
		case LeafAggMaxInt:
			if !acc[idx].HasValue || maxVal > acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = maxVal
			}
		}
	}
	return true
}

// aggALPDecimalGroupOnChunk evaluates one or more decimal aggregates over an
// ALP DecimalFOR or DecimalDelta stream in a single O(chunk) pass using block
// unpacking, an advancing exception cursor, and zero ASCII formatting for
// non-exception rows. Returns false only to signal fallback (e.g., raw mode or
// scale mismatch / overflow).

func closedFormLinearSum(first, step, n int64) (int64, bool) {
	if n <= 0 {
		return 0, true
	}
	// Exact sum = first*n + step*(n*(n-1)/2) with overflow check via float-free 128-bit math.
	t1, ok := checkedMulAddInt64(0, first, int(n))
	if !ok {
		return 0, false
	}
	var pairs uint64
	if n&1 == 0 {
		pairs = uint64(n/2) * uint64(n-1)
	} else {
		pairs = uint64(n) * uint64((n-1)/2)
	}
	if n > math.MaxUint32 {
		hiP, _ := bits.Mul64(uint64(n), uint64(n-1))
		if hiP != 0 {
			return 0, false
		}
	}
	if step == 0 || pairs == 0 {
		return t1, true
	}
	neg := step < 0
	absStep := uint64(step)
	if neg {
		absStep = uint64(-step)
	}
	hi, lo := bits.Mul64(absStep, pairs)
	if hi != 0 || lo > math.MaxInt64 {
		if neg && hi == 0 && lo == uint64(1)<<63 {
			return checkedAddInt64(t1, math.MinInt64)
		}
		return 0, false
	}
	t2 := int64(lo)
	if neg {
		t2 = -t2
	}
	return checkedAddInt64(t1, t2)
}

func pow10Int64(exp int) (int64, bool) {
	if exp < 0 || exp > 18 {
		return 0, false
	}
	v := int64(1)
	for range exp {
		v *= 10
	}
	return v, true
}

func checkedScaleInt64(v, factor int64) (int64, bool) {
	if factor == 1 || v == 0 {
		return v, true
	}
	hi, lo := bits.Mul64(uint64(v), uint64(factor))
	sign := uint64(0)
	if v < 0 {
		sign = ^uint64(0)
		hi -= uint64(factor)
	}
	if hi != sign || (v < 0 && lo < uint64(1<<63)) || (v >= 0 && lo >= uint64(1<<63)) {
		return 0, false
	}
	return int64(lo), true
}

func parseDecimalAtScale(raw []byte, targetScale uint8) (int64, bool) {
	if len(raw) == 0 || targetScale > 18 {
		return 0, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
	} else if raw[0] == '+' {
		i = 1
	}
	if i >= len(raw) {
		return 0, false
	}
	var mant uint64
	const limit uint64 = math.MaxInt64
	seenDigit := false
	seenDot := false
	frac := uint8(0)
	for i < len(raw) {
		ch := raw[i]
		if ch == '.' && !seenDot {
			seenDot = true
			i++
			continue
		}
		if ch < '0' || ch > '9' {
			// Scientific notation / non-decimal spelling declines cleanly.
			return 0, false
		}
		seenDigit = true
		if seenDot {
			frac++
			if frac > targetScale {
				if ch != '0' {
					return 0, false
				}
				i++
				continue
			}
		}
		if mant > (limit-uint64(ch-'0'))/10 {
			return 0, false
		}
		mant = mant*10 + uint64(ch-'0')
		i++
	}
	if !seenDigit {
		return 0, false
	}
	for frac < targetScale {
		if mant > limit/10 {
			return 0, false
		}
		mant *= 10
		frac++
	}
	if neg {
		return -int64(mant), true
	}
	return int64(mant), true
}

func popcountBytesMasked(data []byte, bitCount int) uint64 {
	if bitCount <= 0 {
		return 0
	}
	fullBytes := bitCount >> 3
	remBits := bitCount & 7
	if fullBytes > len(data) {
		fullBytes = len(data)
		remBits = 0
	}
	total := popcountBytesSIMD(data[:fullBytes])
	if remBits != 0 && fullBytes < len(data) {
		m := byte((1 << uint(remBits)) - 1)
		total += uint64(bits.OnesCount8(data[fullBytes] & m))
	}
	return total
}
