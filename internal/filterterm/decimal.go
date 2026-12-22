package filterterm

import "bytes"

// Exact decimal ordering over JSON number spellings.
//
// CompareValidatedJSONNumbers decides the sign of a - b for two validated JSON numbers
// without rounding through float64. The decomposition is:
//
//	value = ± 0.d0 d1 … dk × 10^(weight+1)
//
// where d0…dk are the significant digits with leading and trailing zeros
// stripped and weight is the decimal exponent of d0. JSON does not bound an
// exponent literal, so weight cannot in general fit any machine integer. A
// DecimalWeight therefore has an int64 fast path and an exact wide form.
//
// The wide form represents:
//
//	signed exponent literal + signed mantissa-position adjustment
//
// as a small sequence of views: an unchanged prefix of the exponent, at most
// one changed digit, a run produced by carry or borrow, and a fixed-size tail.
// The adjustment comes from byte-slice positions and is at most int64-wide, so
// only its final 19 decimal positions need materializing. Carry and borrow may
// cross an arbitrarily long exponent, but those crossed digits form a run of
// zeroes or nines. This keeps comparison exact and allocation-free without
// constructing a math/big integer or a second exponent-sized buffer.

const decimalWeightTailDigits = 20

// Decimal is the exact decomposition of one validated JSON number spelling.
// All slices alias the source bytes; nothing is copied.
type Decimal struct {
	Neg  bool // significand sign of a nonzero value
	Zero bool // every digit is zero; sign and weight are then irrelevant

	// digits are the significant digits (no decimal point, no leading or
	// trailing zeros), aliasing the two source runs the integer and fraction
	// parts occupy. A number's digits may span both runs, so they are held as
	// up to two slices compared in sequence.
	IntDigits  []byte
	FracDigits []byte

	Weight DecimalWeight
}

// DecimalWeight is a signed arbitrary-precision decimal integer. compact is
// the common int64 representation. The exact wide magnitude is the canonical
// concatenation:
//
//	prefix, optional middle, fill repeated fillLen times, tail
//
// A wide zero has no magnitude digits and is normalized back to compact zero.
type DecimalWeight struct {
	Compact int64
	Wide    bool
	Neg     bool

	Prefix    []byte
	Middle    byte
	HasMiddle bool
	Fill      byte
	FillLen   int

	Tail      [decimalWeightTailDigits]byte
	TailStart uint8
	TailLen   uint8
}

// CompareValidatedJSONNumbers returns the sign of a - b for two strict JSON
// number spellings. It is exact for arbitrary-length mantissas and exponents,
// performs no allocation, and never rounds through float64. Callers must first
// validate externally sourced bytes as JSON numbers.
func CompareValidatedJSONNumbers(a, b []byte) int {
	if bytes.Equal(a, b) {
		return 0
	}
	da := ParseDecimal(a)
	db := ParseDecimal(b)
	return compareDecimals(&da, &db)
}

// ParseDecimal decomposes src, which must be exactly one validated JSON number
// spelling (the invariant every caller holds: cells come from validated
// documents, literals from strconv formatting).
func ParseDecimal(src []byte) Decimal {
	var d Decimal
	i := 0
	if i < len(src) && src[i] == '-' {
		d.Neg = true
		i++
	}
	intStart := i
	for i < len(src) && src[i] >= '0' && src[i] <= '9' {
		i++
	}
	intEnd := i

	fracStart, fracEnd := 0, 0
	if i < len(src) && src[i] == '.' {
		i++
		fracStart = i
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
		fracEnd = i
	}

	var (
		exp       int64
		expDigits []byte
		expNeg    bool
		expFits   = true
	)
	if i < len(src) { // e or E
		i++
		if i < len(src) && src[i] == '+' {
			i++
		} else if i < len(src) && src[i] == '-' {
			expNeg = true
			i++
		}
		for i < len(src) && src[i] == '0' {
			i++
		}
		expDigits = src[i:]
		// Eighteen digits always fit int64, including the sign. Keeping the
		// common test branch this simple makes ordinary decimal parsing cheap;
		// the exact wide path handles every longer spelling, even when its
		// eventual adjusted weight would happen to fit int64.
		if len(expDigits) <= 18 {
			for _, c := range expDigits {
				exp = exp*10 + int64(c-'0')
			}
			if expNeg {
				exp = -exp
			}
		} else {
			expFits = false
		}
	}

	// The leading significant digit fixes the weight adjustment, and the last
	// nonzero digit bounds the significant sequence. JSON forbids leading
	// zeros, so the integer part is either the single digit 0 or opens with a
	// nonzero digit; a nonzero integer part therefore holds the leading
	// significant digit, otherwise it is the first nonzero fraction digit.
	//
	// Trailing zeros are non-significant wherever they fall — the exponent, not
	// the mantissa, carries a value's scale — so 10e-1, 1.0, and 1 share the
	// digit sequence "1". Zeros *between* the leading and trailing significant
	// digits stay (100.5 is "1005"); only the trailing run is dropped.
	var adj int64
	intSignificant := intEnd > intStart && src[intStart] != '0'
	if intSignificant {
		adj = int64(intEnd-intStart) - 1
	} else {
		lead := -1
		for j := fracStart; j < fracEnd; j++ {
			if src[j] != '0' {
				lead = j
				break
			}
		}
		if lead < 0 {
			d.Zero = true
			return d
		}
		adj = -int64(lead-fracStart) - 1
		fracStart = lead
	}

	if expFits {
		if weight, ok := AddInt64(exp, adj); ok {
			d.Weight.Compact = weight
		} else {
			d.Weight = makeWideWeight(expNeg, expDigits, adj)
		}
	} else {
		d.Weight = makeWideWeight(expNeg, expDigits, adj)
	}

	// Locate the last nonzero fraction digit. If one exists the significant
	// sequence ends there and every integer digit in front of it — zeros
	// included — stays significant; otherwise the sequence is integer-only and
	// its own trailing zeros drop away. A value with no significant integer
	// digits always has a significant fraction digit, since the zero case
	// returned above.
	fracLast := fracEnd
	for fracLast > fracStart && src[fracLast-1] == '0' {
		fracLast--
	}
	if fracLast > fracStart {
		if intSignificant {
			d.IntDigits = src[intStart:intEnd]
		}
		d.FracDigits = src[fracStart:fracLast]
	} else {
		intLast := intEnd
		for intLast > intStart && src[intLast-1] == '0' {
			intLast--
		}
		d.IntDigits = src[intStart:intLast]
	}
	return d
}

// AddInt64 returns a + b, and false on overflow.
func AddInt64(a, b int64) (int64, bool) {
	const (
		maxInt64 = int64(^uint64(0) >> 1)
		minInt64 = -maxInt64 - 1
	)
	if b > 0 && a > maxInt64-b {
		return 0, false
	}
	if b < 0 && a < minInt64-b {
		return 0, false
	}
	return a + b, true
}

// makeWideWeight adds the signed adjustment to an arbitrary-length signed
// exponent magnitude. expDigits has no leading zeroes.
func makeWideWeight(expNeg bool, expDigits []byte, adjustment int64) DecimalWeight {
	if len(expDigits) == 0 {
		if adjustment == 0 {
			return DecimalWeight{}
		}
		w := DecimalWeight{Wide: true, Neg: adjustment < 0}
		setWeightUint(&w, AbsInt64(adjustment))
		return w
	}
	if adjustment == 0 {
		return DecimalWeight{Wide: true, Neg: expNeg, Prefix: expDigits}
	}

	adjustmentNeg := adjustment < 0
	small := AbsInt64(adjustment)
	if expNeg == adjustmentNeg {
		w := DecimalWeight{Wide: true, Neg: expNeg}
		addWeightUint(&w, expDigits, small)
		return w
	}

	switch compareDigitsToUint(expDigits, small) {
	case 0:
		return DecimalWeight{}
	case 1:
		w := DecimalWeight{Wide: true, Neg: expNeg}
		subtractWeightUint(&w, expDigits, small)
		return w
	default:
		w := DecimalWeight{Wide: true, Neg: adjustmentNeg}
		setWeightUint(&w, small-uintFromDigits(expDigits))
		return w
	}
}

// AbsInt64 returns the magnitude of v.
func AbsInt64(v int64) uint64 {
	if v >= 0 {
		return uint64(v)
	}
	// -(MinInt64) is not representable as int64.
	return uint64(-(v + 1)) + 1
}

// UintDigits returns the number of decimal digits of v.
func UintDigits(v uint64) int {
	n := 1
	for v >= 10 {
		v /= 10
		n++
	}
	return n
}

func uintFromDigits(digits []byte) uint64 {
	var v uint64
	for _, c := range digits {
		v = v*10 + uint64(c-'0')
	}
	return v
}

// compareDigitsToUint compares a canonical decimal magnitude with v. Every
// path that parses digits into uint64 first proves they have at most 19
// digits; any 19-digit decimal value fits uint64.
func compareDigitsToUint(digits []byte, v uint64) int {
	n := UintDigits(v)
	if len(digits) != n {
		if len(digits) < n {
			return -1
		}
		return 1
	}
	dv := uintFromDigits(digits)
	switch {
	case dv < v:
		return -1
	case dv > v:
		return 1
	default:
		return 0
	}
}

func setWeightUint(w *DecimalWeight, v uint64) {
	if v == 0 {
		return
	}
	i := len(w.Tail)
	for v != 0 {
		i--
		w.Tail[i] = byte(v%10) + '0'
		v /= 10
	}
	w.TailStart = uint8(i)
	w.TailLen = uint8(len(w.Tail) - i)
}

// addWeightUint materializes only the exponent positions aligned with small.
// A carry through the untouched prefix becomes one changed digit and a run of
// zeroes, regardless of how long that prefix is.
func addWeightUint(w *DecimalWeight, magnitude []byte, small uint64) {
	k := UintDigits(small)
	prefixEnd := len(magnitude) - k
	if prefixEnd < 0 {
		prefixEnd = 0
	}
	tailStart := len(w.Tail) - k
	rest := small
	carry := 0
	for pos := k - 1; pos >= 0; pos-- {
		sourcePos := len(magnitude) - k + pos
		sourceDigit := 0
		if sourcePos >= 0 {
			sourceDigit = int(magnitude[sourcePos] - '0')
		}
		sum := sourceDigit + int(rest%10) + carry
		rest /= 10
		w.Tail[tailStart+pos] = byte(sum%10) + '0'
		carry = sum / 10
	}
	w.TailStart = uint8(tailStart)
	w.TailLen = uint8(k)
	if carry == 0 {
		w.Prefix = magnitude[:prefixEnd]
		return
	}

	p := prefixEnd - 1
	for p >= 0 && magnitude[p] == '9' {
		p--
	}
	if p >= 0 {
		w.Prefix = magnitude[:p]
		w.Middle = magnitude[p] + 1
		w.HasMiddle = true
		w.FillLen = prefixEnd - p - 1
	} else {
		w.Middle = '1'
		w.HasMiddle = true
		w.FillLen = prefixEnd
	}
	w.Fill = '0'
}

// subtractWeightUint requires magnitude > small. A borrow through the
// untouched prefix becomes one changed digit and a run of nines.
func subtractWeightUint(w *DecimalWeight, magnitude []byte, small uint64) {
	k := UintDigits(small)
	prefixEnd := len(magnitude) - k
	tailStart := len(w.Tail) - k
	rest := small
	borrow := 0
	for pos := k - 1; pos >= 0; pos-- {
		sourceDigit := int(magnitude[prefixEnd+pos] - '0')
		diff := sourceDigit - int(rest%10) - borrow
		rest /= 10
		if diff < 0 {
			diff += 10
			borrow = 1
		} else {
			borrow = 0
		}
		w.Tail[tailStart+pos] = byte(diff) + '0'
	}
	w.TailStart = uint8(tailStart)
	w.TailLen = uint8(k)
	if borrow == 0 {
		w.Prefix = magnitude[:prefixEnd]
		trimWeightTail(w)
		return
	}

	p := prefixEnd - 1
	for p >= 0 && magnitude[p] == '0' {
		p--
	}
	// magnitude starts nonzero and is larger than small, so a lender exists.
	w.Prefix = magnitude[:p]
	w.Middle = magnitude[p] - 1
	if p > 0 || w.Middle != '0' {
		w.HasMiddle = true
	}
	w.Fill = '9'
	w.FillLen = prefixEnd - p - 1
	trimWeightTail(w)
}

// trimWeightTail removes leading zeroes only when no earlier segment makes
// those zeroes positional.
func trimWeightTail(w *DecimalWeight) {
	if len(w.Prefix) != 0 || w.HasMiddle || w.FillLen != 0 {
		return
	}
	start := int(w.TailStart)
	end := start + int(w.TailLen)
	for start < end && w.Tail[start] == '0' {
		start++
	}
	w.TailStart = uint8(start)
	w.TailLen = uint8(end - start)
}

// compareDecimals returns the sign of a - b.
func compareDecimals(a, b *Decimal) int {
	switch {
	case a.Zero && b.Zero:
		return 0
	case a.Zero:
		if b.Neg {
			return 1
		}
		return -1
	case b.Zero:
		if a.Neg {
			return -1
		}
		return 1
	}
	if a.Neg != b.Neg {
		if a.Neg {
			return -1
		}
		return 1
	}
	mag := compareMagnitude(a, b)
	if a.Neg {
		return -mag
	}
	return mag
}

// compareMagnitude compares the absolute values of two nonzero decompositions:
// larger magnitude returns +1.
func compareMagnitude(a, b *Decimal) int {
	if weight := compareDecimalWeights(&a.Weight, &b.Weight); weight != 0 {
		return weight
	}
	return compareSignificantDigits(a, b)
}

func compareDecimalWeights(a, b *DecimalWeight) int {
	if !a.Wide && !b.Wide {
		switch {
		case a.Compact < b.Compact:
			return -1
		case a.Compact > b.Compact:
			return 1
		default:
			return 0
		}
	}
	var (
		aw DecimalWeight
		bw DecimalWeight
	)
	if !a.Wide {
		aw = wideWeightFromInt64(a.Compact)
		a = &aw
	}
	if !b.Wide {
		bw = wideWeightFromInt64(b.Compact)
		b = &bw
	}

	an := WeightLen(a)
	bn := WeightLen(b)
	switch {
	case an == 0 && bn == 0:
		return 0
	case an == 0:
		if b.Neg {
			return 1
		}
		return -1
	case bn == 0:
		if a.Neg {
			return -1
		}
		return 1
	}
	if a.Neg != b.Neg {
		if a.Neg {
			return -1
		}
		return 1
	}

	cmp := 0
	if an != bn {
		if an < bn {
			cmp = -1
		} else {
			cmp = 1
		}
	} else {
		for i := 0; i < an; i++ {
			ad := WeightDigit(a, i)
			bd := WeightDigit(b, i)
			if ad == bd {
				continue
			}
			if ad < bd {
				cmp = -1
			} else {
				cmp = 1
			}
			break
		}
	}
	if a.Neg {
		return -cmp
	}
	return cmp
}

func wideWeightFromInt64(v int64) DecimalWeight {
	w := DecimalWeight{Wide: true, Neg: v < 0}
	setWeightUint(&w, AbsInt64(v))
	return w
}

// WeightLen returns the number of digits of w's magnitude.
func WeightLen(w *DecimalWeight) int {
	return len(w.Prefix) + boolInt(w.HasMiddle) + w.FillLen + int(w.TailLen)
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// WeightDigit returns the i-th digit of w's magnitude.
func WeightDigit(w *DecimalWeight, i int) byte {
	if i < len(w.Prefix) {
		return w.Prefix[i]
	}
	i -= len(w.Prefix)
	if w.HasMiddle {
		if i == 0 {
			return w.Middle
		}
		i--
	}
	if i < w.FillLen {
		return w.Fill
	}
	i -= w.FillLen
	return w.Tail[int(w.TailStart)+i]
}

// compareSignificantDigits compares two aligned significant-digit sequences
// (same weight): digit by digit, and when one is a prefix of the other the
// longer sequence is the larger magnitude, since trailing significant digits
// only add value.
func compareSignificantDigits(a, b *Decimal) int {
	i := 0
	for {
		ad, aok := SignificantDigit(a, i)
		bd, bok := SignificantDigit(b, i)
		if !aok || !bok {
			switch {
			case aok == bok:
				return 0
			case aok:
				return 1
			default:
				return -1
			}
		}
		if ad != bd {
			if ad < bd {
				return -1
			}
			return 1
		}
		i++
	}
}

// SignificantDigit returns the ith significant digit of d, spanning the
// integer then the fraction run, and false once the digits are exhausted.
func SignificantDigit(d *Decimal, i int) (byte, bool) {
	if i < len(d.IntDigits) {
		return d.IntDigits[i], true
	}
	i -= len(d.IntDigits)
	if i < len(d.FracDigits) {
		return d.FracDigits[i], true
	}
	return 0, false
}
