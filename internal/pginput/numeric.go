package pginput

import (
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/textscan"
)

// Numeric checks a PostgreSQL numeric input without expanding its exponent.
// Precision zero selects unconstrained NUMERIC. Otherwise the caller has
// validated the declared precision and scale, including negative scales.
func Numeric(text string, precision, scale int, check func() error) (bool, error) {
	s := trimSpace(text)
	if len(s) == 0 {
		return false, nil
	}
	if s[0]-'0' > 9 {
		if equalFoldASCII(s, "nan") {
			return true, nil
		}
		s = unsigned(s)
		if equalFoldASCII(s, "inf") || equalFoldASCII(s, "infinity") {
			return precision == 0, nil
		}
	}
	if len(s) > 2 && s[0] == '0' {
		switch s[1] {
		case 'x', 'X':
			return radixNumeric(s[2:], 4, precision, scale, check)
		case 'o', 'O':
			return radixNumeric(s[2:], 3, precision, scale, check)
		case 'b', 'B':
			return radixNumeric(s[2:], 1, precision, scale, check)
		}
	}
	if len(s) > 0 && len(s) < 4096 {
		if check != nil {
			if err := check(); err != nil {
				return false, err
			}
		}
		if d, ok := scanDecimalFast(s, precision); ok {
			if precision == 0 {
				return d.scale <= 16383 && (d.zero || d.weight <= 131072), nil
			}
			maxDigits := precision - scale
			return d.zero || d.weight < maxDigits || d.weight == maxDigits && !d.carry, nil
		}
	}
	d, ok, err := scanDecimal(s, precision, true, check)
	if !ok || err != nil {
		return false, err
	}
	if precision == 0 {
		return d.scale <= 16383 && (d.zero || d.weight <= 131072), nil
	}
	// The target rounds before checking for overflow. A carry out of the
	// retained digits is possible only for a prefix of p nines followed by >=5.
	maxDigits := precision - scale
	return d.zero || d.weight < maxDigits || d.weight == maxDigits && !d.carry, nil
}

// numericJSON validates an already-sliced JSON number token (leading '-' or
// '0'..'9', no whitespace, no NaN/Inf/radix prefixes) as unconstrained numeric.
func numericJSON(s string, check func() error) (bool, error) {
	if len(s) == 0 {
		return false, nil
	}
	if s[0] == '-' {
		s = s[1:]
		if len(s) == 0 {
			return false, nil
		}
	}
	if len(s) < 4096 {
		if check != nil {
			if err := check(); err != nil {
				return false, err
			}
		}
		if d, ok := scanDecimalFast(s, 0); ok {
			return d.scale <= 16383 && (d.zero || d.weight <= 131072), nil
		}
	}
	d, ok, err := scanDecimal(s, 0, true, check)
	if !ok || err != nil {
		return false, err
	}
	return d.scale <= 16383 && (d.zero || d.weight <= 131072), nil
}

func unsigned(s string) string {
	if len(s) > 0 && (s[0] == '+' || s[0] == '-') {
		return s[1:]
	}
	return s
}

type decimalShape struct {
	weight      int // decimal digits before the point after skipping leading zeros
	scale       int
	zero, carry bool
}

// scanDecimal retains only the decimal point position and rounding boundary.
// Leading and trailing zeros have different effects on weight and scale.
func scanDecimal(s string, p int, separators bool, check func() error) (decimalShape, bool, error) {
	var d decimalShape
	var digits, leading, fraction, exp int
	dot, allNines := false, true
	i := 0
	for ; i < len(s); i++ {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return d, false, err
			}
		}
		c := s[i]
		if c == '.' && !dot {
			dot = true
			continue
		}
		if c == '_' && separators && digitSeparator(s, i) {
			continue
		}
		if c < '0' || c > '9' {
			break
		}
		if dot {
			fraction++
		}
		if digits == leading && c == '0' {
			leading++
		}
		digits++
		n := digits - leading
		if n > 0 && n <= p && c != '9' {
			allNines = false
		}
		if n == p+1 {
			d.carry = allNines && c >= '5'
		}
	}
	if digits == 0 {
		return d, false, nil
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		neg := i < len(s) && s[i] == '-'
		if neg || i < len(s) && s[i] == '+' {
			i++
		}
		if i == len(s) {
			return d, false, nil
		}
		for ; i < len(s); i++ {
			if check != nil && i%4096 == 0 {
				if err := check(); err != nil {
					return d, false, err
				}
			}
			c := s[i]
			if c == '_' && separators && digitSeparator(s, i) {
				continue
			}
			if c < '0' || c > '9' {
				return d, false, nil
			}
			next := int64(exp)*10 + int64(c-'0')
			if next > 1<<30-1 {
				if separators { // PostgreSQL numeric bounds the exponent at INT_MAX/2.
					return d, false, nil
				}
				// For floats the mantissa may still be zero.
				next = 1<<30 - 1
			}
			exp = int(next)
		}
		if neg {
			exp = -exp
		}
	}
	d.weight = digits - leading - fraction + exp
	d.scale = fraction - exp
	d.zero = digits == leading
	return d, i == len(s), nil
}

func scanDecimalFast(s string, p int) (decimalShape, bool) {
	var d decimalShape
	n := len(s)
	i := 0
	for i < n && s[i] == '0' {
		i++
	}
	firstNZ := -1
	dotIdx := -1
	hasDigit := i > 0
	if i < n && s[i]-'0' <= 9 {
		firstNZ = i
		hasDigit = true
		i++
		for n-i >= 8 && swarAllDigits8(loadU64LE(s, i)) {
			i += 8
		}
		for i < n && s[i]-'0' <= 9 {
			i++
		}
	}
	if i < n && s[i] == '.' {
		dotIdx = i
		i++
		if firstNZ < 0 {
			fracStart := i
			for i < n && s[i] == '0' {
				i++
			}
			if i > fracStart {
				hasDigit = true
			}
			if i < n && s[i]-'0' <= 9 {
				firstNZ = i
				hasDigit = true
				i++
			}
		}
		for n-i >= 8 && swarAllDigits8(loadU64LE(s, i)) {
			i += 8
		}
		for i < n && s[i]-'0' <= 9 {
			i++
		}
	}
	if i != n || !hasDigit {
		return d, false
	}
	fraction := 0
	if dotIdx >= 0 {
		fraction = n - 1 - dotIdx
	}
	d.scale = fraction
	if firstNZ < 0 {
		d.zero = true
		return d, true
	}
	sigDigits := n - firstNZ
	if dotIdx > firstNZ {
		sigDigits--
	}
	d.weight = sigDigits - fraction
	if p > 0 && sigDigits > p {
		d.carry = decimalRoundsUp(s, firstNZ, p)
	}
	return d, true
}

func decimalRoundsUp(s string, firstNZ, p int) bool {
	seen := 0
	for i := firstNZ; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			continue
		}
		seen++
		if seen <= p {
			if c != '9' {
				return false
			}
			continue
		}
		return c >= '5'
	}
	return false
}

func digitSeparator(s string, i int) bool {
	return i > 0 && i+1 < len(s) && s[i-1] >= '0' && s[i-1] <= '9' && s[i+1] >= '0' && s[i+1] <= '9'
}

// Binary, octal and hex integers have an exact bit length. Most cases
// resolve by length alone. Compare with the exact rounding threshold only
// near the decimal boundary, without allocating a copy of the input.
func radixNumeric(s string, shift, p, scale int, check func() error) (bool, error) {
	s = strings.TrimPrefix(s, "_")
	if len(s) == 0 || s[0] == '_' || s[len(s)-1] == '_' {
		return false, nil
	}
	width := 0
	first := 0
	var small uint64
	for i := 0; i < len(s); i++ {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return false, err
			}
		}
		if s[i] == '_' && i > 0 && s[i-1] != '_' {
			continue
		}
		v := textscan.HexDigit(s[i])
		if v >= 1<<shift {
			return false, nil
		}
		if width == 0 {
			first = i
			width = bits.Len8(v)
		} else {
			width += shift
		}
		small = small<<shift | uint64(v)
		if width > 435412 {
			return false, nil
		}
	}
	if width == 0 {
		return true, nil
	}
	places := p - scale
	if p == 0 {
		// 10^131072 has exactly 435412 bits.
		if width < 435412 {
			return true, nil
		}
		places = 131072
	}
	if width <= 3*places {
		return true, nil
	}
	if width > 4*places {
		return false, nil
	}
	// A 19-place cutoff and the entire input fit in one word here.
	if places <= 19 && width <= 64 {
		threshold := uint64(1)
		for range places {
			threshold *= 10
		}
		if scale < 0 {
			half := uint64(5)
			for i := 1; i < -scale; i++ {
				half *= 10
			}
			threshold -= half
		}
		return small < threshold, nil
	}
	// PostgreSQL bounds a declared precision to 1000 digits and scale
	// to [-1000,1000]. The largest cutoff is below 10^2000 (6644 bits).
	var words [(6644 + bits.UintSize - 1) / bits.UintSize]big.Word
	var limit []big.Word
	if p == 0 {
		limit = unconstrainedLimit().Bits()
	} else {
		limit = decimalCutoff(words[:], places, scale)
	}
	limitBits := (len(limit)-1)*bits.UintSize + bits.Len(uint(limit[len(limit)-1]))
	if width != limitBits {
		return width < limitBits, nil
	}
	for i := first; i < len(s); i++ {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return false, err
			}
		}
		if s[i] == '_' {
			continue
		}
		v := textscan.HexDigit(s[i])
		for bit := shift - 1; bit >= 0; bit-- {
			if i == first && bit >= bits.Len8(v) {
				continue
			}
			width--
			limitBit := uint(limit[width/bits.UintSize]>>(width%bits.UintSize)) & 1
			if b := uint(v>>bit) & 1; b != limitBit {
				return b == 0, nil
			}
		}
	}
	return false, nil
}

// Only inputs exactly 435412 bits wide need this immutable threshold.
// Construct it once on demand, outside the common decimal path.
var unconstrainedLimit = sync.OnceValue(func() *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(131072), nil)
})

// decimalCutoff builds the smallest overflowing integer in native words.
// For numeric(2,-3), rounding makes the cutoff 99500 instead of 100000.
// Append decimal chunks that fit in a word, multiplying by 10^k and
// adding the next chunk in one pass over the existing words.
func decimalCutoff(buf []big.Word, places, scale int) []big.Word {
	n := 0
	var factor, chunk uint = 1, 0
	for pos := places; pos >= 0; pos-- {
		factor *= 10
		chunk *= 10
		if scale >= 0 {
			if pos == places {
				chunk++
			}
		} else if pos < places {
			if pos >= -scale {
				chunk += 9
			} else if pos == -scale-1 {
				chunk += 5
			}
		}
		if factor <= ^uint(0)/10 && pos != 0 {
			continue
		}
		carry := chunk
		for i := 0; i < n; i++ {
			hi, lo := bits.Mul(uint(buf[i]), factor)
			val, c := bits.Add(lo, carry, 0)
			buf[i] = big.Word(val)
			carry = hi + c
		}
		if carry != 0 {
			buf[n] = big.Word(carry)
			n++
		}
		factor, chunk = 1, 0
	}
	return buf[:n]
}

// Float checks the PostgreSQL decimal float input grammar. Only the edge
// decades need IEEE rounding to distinguish finite subnormals and overflow.
func Float(text string, bits int, check func() error) (bool, error) {
	s := unsigned(trimSpace(text))
	if equalFoldASCII(s, "nan") || equalFoldASCII(s, "inf") || equalFoldASCII(s, "infinity") {
		return true, nil
	}
	if len(s) > 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X') {
		if strings.Contains(s, "_") {
			return false, nil
		}
		if !strings.ContainsAny(s, "pP") {
			if len(s) <= 126 {
				var buf [128]byte
				copy(buf[:], s)
				buf[len(s)] = 'p'
				buf[len(s)+1] = '0'
				s = string(buf[:len(s)+2])
			} else {
				s += "p0"
			}
		}
		n, err := strconv.ParseFloat(s, bits)
		if err != nil {
			return false, nil
		}
		mantissa, _, _ := strings.Cut(s[2:], "p")
		mantissa, _, _ = strings.Cut(mantissa, "P")
		return n != 0 || strings.Trim(mantissa, "0.") == "", nil
	}
	if len(s) > 0 && len(s) < 4096 {
		if check != nil {
			if err := check(); err != nil {
				return false, err
			}
		}
		if d, ok := scanDecimalFast(s, 0); ok {
			return checkFloatWeight(s, d, bits)
		}
	}
	d, ok, err := scanDecimal(s, 0, false, check)
	if !ok || err != nil {
		return false, err
	}
	return checkFloatWeight(s, d, bits)
}

func checkFloatWeight(s string, d decimalShape, bits int) (bool, error) {
	if d.zero {
		return true, nil
	}
	low, high := -323, 309
	if bits == 32 {
		low, high = -45, 39
	}
	if d.weight < low || d.weight > high {
		return false, nil
	}
	if d.weight > low && d.weight < high {
		return true, nil
	}
	n, err := strconv.ParseFloat(s, bits)
	return n != 0 && err == nil, nil
}
