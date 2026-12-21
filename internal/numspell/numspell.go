// Package numspell decides, without formatting, whether a number's source
// spelling is exactly the canonical spelling Go's strconv prints for its
// value (FormatFloat(f, 'g', -1, 64)), and parses such spellings faster than
// strconv.ParseFloat. Query cells and the columnar wire codec use it to keep
// numbers native while preserving byte-exact JSON.
package numspell

import (
	"bytes"
	"math"
	"math/bits"
	"strconv"
)

// exactPow10 holds the powers of ten that float64 represents exactly.
var exactPow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

// ScaleNone marks a float whose spelling gives no exact decimal scale
// usable by ALP.
const ScaleNone = -1

// CanonicalFloat reports whether raw == strconv.FormatFloat(f, 'g', -1, 64)
// for f = Float64frombits(word), and when it is, the number of fraction digits
// of the spelling if it is an exact decimal (at most 15 significant
// digits and 0..18 fraction digits), else ScaleNone.
//
// It parses raw once, checks that the layout is exactly the one 'g' shortest
// formatting produces for those digits, and then proves the digits are the
// shortest round-trip digits without formatting:
//
//   - up to 15 significant digits: any such decimal that rounds to f is f's
//     unique shortest spelling (15-digit decimals are spaced more than two
//     ulps apart), and Clinger's fast path checks the rounding exactly;
//   - 16 or 17 digits: with D*10^q the spelling and v the exact value of f,
//     strconv's shortest algorithm yields D*10^q iff D*10^q lies inside f's
//     rounding interval, D is the unique nearest integer to v/10^q, and no
//     decimal with scale 10^(q+1) lies inside the interval. These are three
//     exact 128-bit comparisons.
//
// Boundary cases of any comparison (ties, power-of-two significands, values
// out of the 128-bit range) fall back to FormatFloat, so the answer is exact.
func CanonicalFloat(raw []byte, word uint64) (bool, int) {
	neg, d, nd, q, ok := gLayout(raw)
	if !ok {
		return false, 0
	}
	if neg != (word>>63 != 0) {
		return false, 0
	}
	if nd == 0 { // "0" or "-0"
		return word&^(1<<63) == 0, 0
	}
	scale := ScaleNone
	if nd <= 15 && q <= 0 && q >= -18 {
		scale = -q
	}
	if nd <= 15 && q >= -22 && q <= 22 {
		return math.Float64bits(clinger(d, q)) == word&^(1<<63), scale
	}
	if res, decided := shortestExact(d, q, word); decided {
		return res, scale
	}
	var buf [32]byte
	return bytes.Equal(strconv.AppendFloat(buf[:0], math.Float64frombits(word), 'g', -1, 64), raw), scale
}

// Status is ParseCanonical's verdict on a spelling.
type Status uint8

const (
	// Undecided: the spelling may or may not be canonical (it is a plain
	// integer, or out of the fast path's range).
	Undecided Status = iota
	// Canonical: the spelling is exactly strconv.FormatFloat(f, 'g', -1, 64)
	// of the returned value.
	Canonical
	// NotCanonical: no float64 value prints as this spelling.
	NotCanonical
)

// ParseCanonical returns the float64 value of raw with status Canonical when
// raw has a fraction or an exponent and is exactly strconv.FormatFloat(f,
// 'g', -1, 64) of that value; the value then equals strconv.ParseFloat's.
// NotCanonical means no float64 prints as raw (raw may still be a valid
// number: parse it with strconv.ParseFloat). Plain integer spellings are
// Undecided so callers keep JSON's integer classification.
func ParseCanonical(raw []byte) (float64, Status) {
	neg, d, nd, q, integer, ok := layout(raw)
	if !ok {
		return 0, NotCanonical
	}
	if integer {
		return 0, Undecided
	}
	sign := uint64(0)
	if neg {
		sign = 1 << 63
	}
	if nd == 0 {
		return math.Float64frombits(sign), Canonical
	}
	if nd <= 15 && q >= -22 && q <= 22 {
		return math.Float64frombits(math.Float64bits(clinger(d, q)) | sign), Canonical
	}
	if q < -22 || q > 22 {
		return 0, Undecided
	}
	// float64(d) and the scaling each round once, so the nearest double is
	// at most one step away; the exact check accepts only the double whose
	// rounding interval strictly contains d*10^q.
	w := math.Float64bits(clinger(d, q))
	for _, c := range [3]uint64{w, w + 1, w - 1} {
		if res, decided := shortestExact(d, q, c); decided && res {
			return math.Float64frombits(c | sign), Canonical
		}
	}
	return 0, Undecided
}

// clinger returns float64(d) scaled by 10^q, |q| <= 22: correctly rounded
// when d < 2^53.
func clinger(d uint64, q int) float64 {
	f := float64(d)
	if q < 0 {
		return f / exactPow10[-q]
	}
	return f * exactPow10[q]
}

// gLayout parses a number spelling and checks that it is laid out exactly as
// strconv.FormatFloat(_, 'g', -1, 64) lays out its digits: optional '-',
// fixed notation for decimal exponents in [-4, 6) and otherwise d[.ddd]e±XX
// (at least two exponent digits), no redundant leading or trailing zeros. It
// returns the significant digits as d (nd of them, at most 17; nd = 0 only
// for "0" and "-0") and the scale q (value = d*10^q).
//
// The spelling is copied into a zero-padded buffer so the digit/non-digit
// classification and the digit values come from word-at-a-time (SWAR)
// operations instead of per-byte loops.
func gLayout(raw []byte) (neg bool, d uint64, nd, q int, ok bool) {
	neg, d, nd, q, _, ok = layout(raw)
	return
}

// layout is gLayout that also reports whether the spelling is a plain
// integer (no fraction, no exponent).
func layout(raw []byte) (neg bool, d uint64, nd, q int, integer, ok bool) {
	n := len(raw)
	if n == 0 || n > 32 {
		return
	}
	// Load raw as zero-padded little-endian words straight from its bytes
	// (no staging copy: a byte copy followed by word loads would stall on
	// store forwarding).
	var words [5]uint64
	if n >= 8 {
		full := n >> 3
		for w := 0; w < full; w++ {
			words[w] = leUint64(raw[w*8:])
		}
		if r := n & 7; r != 0 {
			words[full] = leUint64(raw[n-8:]) >> (uint(8-r) * 8)
		}
	} else {
		for i := n - 1; i >= 0; i-- {
			words[0] = words[0]<<8 | uint64(raw[i])
		}
	}
	at := func(i int) byte { return byte(words[i>>3] >> (uint(i&7) * 8)) }
	// Bit i of nonDigit is set when byte i is not an ASCII digit (bytes past
	// the end are zero, hence non-digits).
	var nonDigit uint64 = 0xFFFFFFFF00000000
	for w := 0; w < 4; w++ {
		m := nonzeroBytes(nonDigitBytes(words[w])) >> 7
		nonDigit |= ((m * 0x0102040810204080) >> 56) << (w * 8)
	}
	s := 0
	if raw[0] == '-' {
		neg = true
		s = 1
	}
	e1 := s + bits.TrailingZeros64(nonDigit>>s)
	intLen := e1 - s
	lead0 := at(s) == '0'
	if intLen == 0 || (intLen > 1 && lead0) {
		return
	}
	pos := e1
	fracLen := 0
	hasDot := at(pos) == '.'
	if hasDot {
		pos++
		e2 := pos + bits.TrailingZeros64(nonDigit>>pos)
		fracLen = e2 - pos
		if fracLen == 0 || at(e2-1) == '0' {
			return // empty fraction or trailing zero
		}
		pos = e2
	}
	exp := 0
	hasExp := at(pos) == 'e'
	if hasExp {
		sign := at(pos + 1)
		if sign != '+' && sign != '-' {
			return
		}
		es := pos + 2
		ee := es + bits.TrailingZeros64(nonDigit>>es)
		switch ee - es {
		case 2:
			exp = int(at(es)-'0')*10 + int(at(es+1)-'0')
		case 3:
			if at(es) == '0' {
				return
			}
			exp = int(at(es)-'0')*100 + int(at(es+1)-'0')*10 + int(at(es+2)-'0')
		default:
			return
		}
		if sign == '-' {
			exp = -exp
		}
		pos = ee
	}
	if pos != n {
		return
	}
	q = exp - fracLen
	if L := intLen + fracLen; L <= 19 {
		// Gather the digits into one contiguous run (drop the sign and the
		// dot), right-align it in 24 bytes behind '0' fill, and convert
		// three eight-digit words: no per-digit or per-run loops.
		y0, y1, y2 := words[0], words[1], words[2]
		if s != 0 {
			y0, y1, y2 = y0>>8|y1<<56, y1>>8|y2<<56, y2>>8|words[3]<<56
		}
		if hasDot {
			j := intLen // byte index of the dot within y
			z0, z1, z2 := y0>>8|y1<<56, y1>>8|y2<<56, y2>>8
			m0, m1, m2 := lowBytes(j), lowBytes(j-8), lowBytes(j-16)
			y0, y1, y2 = y0&m0|z0&^m0, y1&m1|z1&^m1, y2&m2|z2&^m2
		}
		B := 24 - L // 5..23
		W, b := B>>3, uint(B&7)*8
		arr := [6]uint64{0, 0, 0, y0, y1, y2}
		var z [3]uint64
		for i := range z {
			z[i] = arr[3+i-W]<<b | arr[2+i-W]>>(64-b)
		}
		const zeros = 0x3030303030303030
		z[0] |= zeros & lowBytes(B)
		z[1] |= zeros & lowBytes(B-8)
		z[2] |= zeros & lowBytes(B-16)
		d = swar8u(z[0])*1e16 + swar8u(z[1])*1e8 + swar8u(z[2])
	} else {
		fs, fl := e1+1, fracLen
		if lead0 {
			for fl > 0 && at(fs) == '0' { // "0.000ddd": leading zeros carry no digits
				fs++
				fl--
			}
		}
		if intLen+fl > 19 {
			return
		}
		d = digitsValue(&words, s, intLen)
		if hasDot {
			d = d*pow10u[fl] + digitsValue(&words, fs, fl)
		}
	}
	if d == 0 {
		return neg, 0, 0, 0, !hasDot && !hasExp, intLen == 1 && !hasDot && !hasExp
	}
	if !hasDot {
		for d%10 == 0 { // integer-valued fixed spellings like "120"
			d /= 10
			q++
		}
	}
	nd = decimalDigits(d)
	if nd > 17 {
		return
	}
	x := q + nd - 1 // decimal exponent of the leading digit
	switch {
	case x < -4 || x >= 6:
		ok = hasExp && intLen == 1 && !lead0
	case x >= 0:
		ok = !hasExp && !lead0
	default:
		ok = !hasExp && intLen == 1 && lead0 && hasDot
	}
	return neg, d, nd, q, !hasDot && !hasExp, ok
}

// lowBytes returns a mask of the low clamp(n, 0, 8) bytes of a word.
func lowBytes(n int) uint64 {
	n = min(max(n, 0), 8)
	return 1<<(uint(n)*8) - 1
}

// digitsValue parses n (<= 19) ASCII digits starting at byte p of the
// little-endian word array, with eight-digit SWAR steps.
func digitsValue(words *[5]uint64, p, n int) uint64 {
	var v uint64
	for n > 0 {
		sh := uint(p&7) * 8
		x := words[p>>3] >> sh
		if sh != 0 {
			x |= words[p>>3+1] << (64 - sh)
		}
		k := min(n, 8)
		x = x<<(uint(8-k)*8) | 0x3030303030303030>>(uint(k)*8)
		v = v*pow10u[k] + swar8u(x)
		p += k
		n -= k
	}
	return v
}

func leUint64(b []byte) uint64 {
	_ = b[7]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}

// swar8u converts eight ASCII digits (first digit in the low byte) to their
// value.
func swar8u(x uint64) uint64 {
	x = (x & 0x0F0F0F0F0F0F0F0F) * 2561 >> 8
	x = (x & 0x00FF00FF00FF00FF) * 6553601 >> 16
	return (x & 0x0000FFFF0000FFFF) * 42949672960001 >> 32
}

// shortestExact decides whether d*10^q (16 or 17 digits) is the shortest
// 'g' spelling of the float with bits word (sign ignored), by exact
// integer comparisons; decided is false when an operand leaves the supported
// range or a comparison hits a boundary.
func shortestExact(d uint64, q int, word uint64) (res, decided bool) {
	mant := word & (1<<52 - 1)
	be := int(word >> 52 & 0x7ff)
	if be == 0 || be == 0x7ff || mant == 0 {
		return false, false // subnormal, special, or asymmetric interval
	}
	k := uint(1075 - be) // v = M * 2^-k
	if 1075-be < 1 || k > 64 || q > -1 || q < -19 {
		return false, false
	}
	M := mant | 1<<52
	// Scale by 2^(k+1) * 10^-q: v -> 2M*T, half-ulp -> T, half of 10^q -> 2^k.
	// The comparisons are branch-free: their outcomes vary value to value.
	T := pow10u[-q]
	vh, vl := bits.Mul64(M<<1, T)
	dh, dl := shl128(d, k+1)
	ah, al := absDiff128(dh, dl, vh, vl)
	rh, rl := shl128(1, k)
	f := d / 10
	fh, fl := shl128(f*20, k)
	gh, gl := shl128((f+1)*20, k)
	bh, bl := absDiff128(fh, fl, vh, vl)
	ch, cl := absDiff128(gh, gl, vh, vl)
	// nearest: |D-v| < 1/2 at scale q; inside: |D-v| < half-ulp; the two
	// scale-(q+1) candidates must lie strictly outside the interval.
	good := less128(ah, al, rh, rl) & less128(ah, al, 0, T) &
		less128(0, T, bh, bl) & less128(0, T, ch, cl)
	tie := eq128(ah, al, rh, rl) | eq128(ah, al, 0, T) | eq128(bh, bl, 0, T) | eq128(ch, cl, 0, T)
	return good != 0, tie == 0
}

func shl128(x uint64, s uint) (hi, lo uint64) {
	switch {
	case s == 0:
		return 0, x
	case s < 64:
		return x >> (64 - s), x << s
	case s < 128:
		return x << (s - 64), 0
	}
	return 0, 0
}

func absDiff128(ah, al, bh, bl uint64) (uint64, uint64) {
	l1, b1 := bits.Sub64(al, bl, 0)
	h1, neg := bits.Sub64(ah, bh, b1)
	l2, b2 := bits.Sub64(bl, al, 0)
	h2, _ := bits.Sub64(bh, ah, b2)
	m := -neg
	return h1&^m | h2&m, l1&^m | l2&m
}

// less128 returns 1 when a < b, else 0.
func less128(ah, al, bh, bl uint64) uint64 {
	_, b := bits.Sub64(al, bl, 0)
	_, b = bits.Sub64(ah, bh, b)
	return b
}

// eq128 returns 1 when a == b, else 0.
func eq128(ah, al, bh, bl uint64) uint64 {
	x := (ah ^ bh) | (al ^ bl)
	return 1 ^ (x|-x)>>63
}

var pow10u = [...]uint64{1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19}

// decimalDigits returns the number of decimal digits of u (1 for 0).
func decimalDigits(u uint64) int {
	t := (bits.Len64(u) * 1233) >> 12
	d := t + 1
	if u < pow10u[t] {
		d--
	}
	return max(d, 1)
}

// nonDigitBytes returns a word whose bytes are nonzero exactly where x's
// bytes are not ASCII digits.
func nonDigitBytes(x uint64) uint64 {
	const lo, hi = 0x0F0F0F0F0F0F0F0F, 0xF0F0F0F0F0F0F0F0
	return (x&hi ^ 0x3030303030303030) | ((x&lo + 0x0606060606060606) & hi)
}

// nonzeroBytes sets the top bit of every nonzero byte of x (and clears the
// rest).
func nonzeroBytes(x uint64) uint64 {
	const low7 = 0x7F7F7F7F7F7F7F7F
	return ((x&low7 + low7) | x) &^ low7
}
