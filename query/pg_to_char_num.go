package query

import (
	"math"
	"math/big"
	"strconv"
	"strings"
)

// appendPGToCharNumber formats a PostgreSQL numeric value (integer, numeric,
// float) using a PostgreSQL to_char() numeric template (formatting.c parity).
// It matches the C locale (grouping separator ',', decimal point '.', local
// currency symbol ' ').
func appendPGToCharNumber(dst []byte, num statementScalarValue, fmtStr string) ([]byte, error) {
	// Handle Roman numeral formats (RN / rn, optionally with FM).
	isFM := false
	rest := fmtStr
	if len(rest) >= 2 && (rest[0] == 'F' || rest[0] == 'f') && (rest[1] == 'M' || rest[1] == 'm') {
		isFM = true
		rest = rest[2:]
	}
	if len(rest) == 2 && (rest[0] == 'R' || rest[0] == 'r') && (rest[1] == 'N' || rest[1] == 'n') {
		return appendPGToCharRoman(dst, num, isFM, rest[0] == 'r' || rest[1] == 'n'), nil
	}

	tmpl := parsePGNumTemplate(fmtStr)

	// Extract sign and decimal digits string without sign/decimal/exponent.
	neg, intDigits, fracDigits, isZero := extractPGNumDigits(num)

	if tmpl.hasV {
		// V shifts the decimal point right by tmpl.vScale digits (multiplies value by 10^vScale).
		for len(fracDigits) < tmpl.vScale {
			fracDigits = append(fracDigits, '0')
		}
		intDigits = append(intDigits, fracDigits[:tmpl.vScale]...)
		fracDigits = fracDigits[tmpl.vScale:]
		// Trim leading zeros from intDigits
		for len(intDigits) > 1 && intDigits[0] == '0' {
			intDigits = intDigits[1:]
		}
	}

	if tmpl.isEEEE {
		return appendPGToCharEEEE(dst, neg, intDigits, fracDigits, isZero, tmpl), nil
	}

	// Round fractional digits to tmpl.fracDigits (round half away from zero).
	intDigits, fracDigits = roundPGNumDigits(intDigits, fracDigits, tmpl.fracDigits)
	// Recompute isZero after rounding.
	isZero = allZeroDigits(intDigits) && allZeroDigits(fracDigits)
	if isZero {
		neg = false
	}

	// Determine whether value overflows integer digit slots.
	intLen := len(intDigits)
	if intLen == 1 && intDigits[0] == '0' && tmpl.zeroStart < 0 && !tmpl.isFM {
		intLen = 0
	}
	overflow := intLen > tmpl.preDigits

	// Build formatted output.
	return renderPGNumTemplate(dst, neg, intDigits, fracDigits, overflow, tmpl), nil
}

type pgNumTokKind uint8

const (
	pgNumDigit9 pgNumTokKind = iota
	pgNumDigit0
	pgNumDecimal     // . or D
	pgNumGroup       // , or G
	pgNumSignS       // S
	pgNumSignSG      // SG
	pgNumSignMI      // MI
	pgNumSignPL      // PL
	pgNumSignPR      // PR
	pgNumCurrencyL   // L
	pgNumOrdinal     // TH / th
	pgNumV           // V
	pgNumLiteralByte // literal character (space, quoted text, etc.)
)

type pgNumTok struct {
	kind  pgNumTokKind
	ch    byte
	upper bool // for TH vs th
	isDot bool // for . vs D, , vs G
}

type pgNumTemplate struct {
	tokens        []pgNumTok
	preDigits     int // count of 9/0 before decimal point
	fracDigits    int // count of 9/0 after decimal point
	hasDecimal    bool
	isFM          bool
	isEEEE        bool
	hasV          bool
	vScale        int
	zeroStart     int // index among integer digit slots (0..preDigits-1) of first '0', or -1
	hasPR         bool
	hasS          bool
	sLeading      bool
	hasSG         bool
	sgPos         int // token index
	hasMI         bool
	miLeading     bool
	hasPL         bool
	plLeading     bool
	hasTH         bool
	thUpper       bool
	thPos         int
	hasL          bool
	hasExplicitSG bool
	explicitSign  bool // any of S/SG/MI/PL/PR present
	firstDigitPos int  // token index of first 9/0
	lastDigitPos  int
	decTokPos     int
}

func parsePGNumTemplate(fmtStr string) pgNumTemplate {
	t := pgNumTemplate{
		zeroStart:     -1,
		firstDigitPos: -1,
		lastDigitPos:  -1,
		decTokPos:     -1,
		sgPos:         -1,
		thPos:         -1,
	}
	inFrac := false
	inV := false
	intSlot := 0

	for i := 0; i < len(fmtStr); {
		c := fmtStr[i]
		// Double-quoted literal text.
		if c == '"' {
			i++
			for i < len(fmtStr) {
				if fmtStr[i] == '\\' && i+1 < len(fmtStr) {
					i++
					t.tokens = append(t.tokens, pgNumTok{kind: pgNumLiteralByte, ch: fmtStr[i]})
					i++
					continue
				}
				if fmtStr[i] == '"' {
					i++
					break
				}
				t.tokens = append(t.tokens, pgNumTok{kind: pgNumLiteralByte, ch: fmtStr[i]})
				i++
			}
			continue
		}
		// Backslash escape outside quotes.
		if c == '\\' && i+1 < len(fmtStr) {
			i++
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumLiteralByte, ch: fmtStr[i]})
			i++
			continue
		}
		// Two-letter keywords (case-insensitive).
		if i+1 < len(fmtStr) {
			c0, c1 := toUpperASCII(c), toUpperASCII(fmtStr[i+1])
			switch {
			case c0 == 'F' && c1 == 'M':
				t.isFM = true
				i += 2
				continue
			case c0 == 'S' && c1 == 'G':
				t.hasSG = true
				t.explicitSign = true
				t.sgPos = len(t.tokens)
				t.tokens = append(t.tokens, pgNumTok{kind: pgNumSignSG})
				i += 2
				continue
			case c0 == 'M' && c1 == 'I':
				t.hasMI = true
				t.explicitSign = true
				if t.firstDigitPos < 0 {
					t.miLeading = true
				}
				t.tokens = append(t.tokens, pgNumTok{kind: pgNumSignMI})
				i += 2
				continue
			case c0 == 'P' && c1 == 'L':
				t.hasPL = true
				t.explicitSign = true
				if t.firstDigitPos < 0 {
					t.plLeading = true
				}
				t.tokens = append(t.tokens, pgNumTok{kind: pgNumSignPL})
				i += 2
				continue
			case c0 == 'P' && c1 == 'R':
				t.hasPR = true
				t.explicitSign = true
				t.tokens = append(t.tokens, pgNumTok{kind: pgNumSignPR})
				i += 2
				continue
			case c0 == 'T' && c1 == 'H':
				t.hasTH = true
				t.thUpper = (c == 'T' && fmtStr[i+1] == 'H')
				t.thPos = len(t.tokens)
				t.tokens = append(t.tokens, pgNumTok{kind: pgNumOrdinal, upper: t.thUpper})
				i += 2
				continue
			case c0 == 'E' && c1 == 'E' && i+3 < len(fmtStr) && toUpperASCII(fmtStr[i+2]) == 'E' && toUpperASCII(fmtStr[i+3]) == 'E':
				t.isEEEE = true
				i += 4
				continue
			}
		}
		switch toUpperASCII(c) {
		case '9':
			if t.firstDigitPos < 0 {
				t.firstDigitPos = len(t.tokens)
			}
			t.lastDigitPos = len(t.tokens)
			if inFrac {
				t.fracDigits++
			} else {
				if inV {
					t.vScale++
				}
				t.preDigits++
				intSlot++
			}
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumDigit9})
		case '0':
			if t.firstDigitPos < 0 {
				t.firstDigitPos = len(t.tokens)
			}
			t.lastDigitPos = len(t.tokens)
			if inFrac {
				t.fracDigits++
			} else {
				if t.zeroStart < 0 {
					t.zeroStart = intSlot
				}
				if inV {
					t.vScale++
				}
				t.preDigits++
				intSlot++
			}
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumDigit0})
		case '.', 'D':
			t.hasDecimal = true
			inFrac = true
			t.decTokPos = len(t.tokens)
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumDecimal, ch: '.', isDot: c == '.'})
		case ',', 'G':
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumGroup, ch: ',', isDot: c == ','})
		case 'S':
			t.hasS = true
			t.explicitSign = true
			if t.firstDigitPos < 0 {
				t.sLeading = true
			}
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumSignS})
		case 'L':
			t.hasL = true
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumCurrencyL, ch: ' '})
		case 'V':
			t.hasV = true
			inV = true
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumV})
		default:
			t.tokens = append(t.tokens, pgNumTok{kind: pgNumLiteralByte, ch: c})
		}
		i++
	}
	return t
}

func appendPGToCharRoman(dst []byte, num statementScalarValue, isFM, lower bool) []byte {
	v, ok := scalarNumberToFloat64(num.value)
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		return append(dst, "###############"...)
	}
	n := int64(math.Round(v))
	if n < 1 || n > 3999 {
		return append(dst, "###############"...)
	}
	var buf [15]byte
	pos := 0
	vals := [...]int64{1000, 900, 500, 400, 100, 90, 50, 40, 10, 9, 5, 4, 1}
	symsU := [...]string{"M", "CM", "D", "CD", "C", "XC", "L", "XL", "X", "IX", "V", "IV", "I"}
	symsL := [...]string{"m", "cm", "d", "cd", "c", "xc", "l", "xl", "x", "ix", "v", "iv", "i"}
	syms := symsU
	if lower {
		syms = symsL
	}
	for i, val := range vals {
		for n >= val {
			pos += copy(buf[pos:], syms[i])
			n -= val
		}
	}
	if !isFM {
		for i := pos; i < 15; i++ {
			dst = append(dst, ' ')
		}
	}
	return append(dst, buf[:pos]...)
}

func appendPGToCharEEEE(dst []byte, neg bool, intDigits, fracDigits []byte, isZero bool, tmpl pgNumTemplate) []byte {
	// Combine digits into a normalized mantissa d0.d1...dk * 10^exp.
	all := make([]byte, 0, len(intDigits)+len(fracDigits))
	all = append(all, intDigits...)
	all = append(all, fracDigits...)
	firstNZ := -1
	for i, b := range all {
		if b != '0' {
			firstNZ = i
			break
		}
	}
	exp := 0
	var mant []byte
	if firstNZ < 0 {
		neg = false
		mant = []byte{'0'}
	} else {
		exp = len(intDigits) - 1 - firstNZ
		mant = all[firstNZ:]
	}
	// Round mantissa to 1 + tmpl.fracDigits significant digits.
	want := 1 + tmpl.fracDigits
	if len(mant) > want {
		carry := mant[want] >= '5'
		mant = append([]byte(nil), mant[:want]...)
		for i := len(mant) - 1; i >= 0 && carry; i-- {
			if mant[i] == '9' {
				mant[i] = '0'
			} else {
				mant[i]++
				carry = false
			}
		}
		if carry {
			mant = append([]byte{'1'}, mant[:len(mant)-1]...)
			exp++
		}
	} else {
		for len(mant) < want {
			mant = append(mant, '0')
		}
	}
	if isZero {
		exp = 0
		neg = false
	}
	// Sign prefix (unless FM and non-negative, or explicit sign handled).
	if neg {
		dst = append(dst, '-')
	} else if !tmpl.isFM {
		dst = append(dst, ' ')
	}
	dst = append(dst, mant[0])
	if tmpl.hasDecimal {
		dst = append(dst, '.')
		if len(mant) > 1 {
			dst = append(dst, mant[1:]...)
		}
	}
	dst = append(dst, 'e')
	if exp < 0 {
		dst = append(dst, '-')
		exp = -exp
	} else {
		dst = append(dst, '+')
	}
	if exp < 10 {
		dst = append(dst, '0')
	}
	dst = strconv.AppendInt(dst, int64(exp), 10)
	return dst
}

func renderPGNumTemplate(dst []byte, neg bool, intDigits, fracDigits []byte, overflow bool, tmpl pgNumTemplate) []byte {
	// If integer part overflows slots, PG outputs '#' for every slot.
	if overflow {
		if !tmpl.explicitSign && !tmpl.isFM {
			dst = append(dst, ' ')
		}
		for _, tok := range tmpl.tokens {
			switch tok.kind {
			case pgNumDigit9, pgNumDigit0, pgNumDecimal, pgNumGroup:
				dst = append(dst, '#')
			case pgNumCurrencyL:
				dst = append(dst, ' ')
			case pgNumLiteralByte:
				dst = append(dst, tok.ch)
			case pgNumSignS, pgNumSignSG, pgNumSignMI, pgNumSignPL:
				dst = append(dst, '#')
			}
		}
		return dst
	}

	// Build integer slot digits aligned to the right of tmpl.preDigits.
	// intSlots[i] == 0 means blank (suppressed leading zero).
	intSlots := make([]byte, tmpl.preDigits)
	pad := tmpl.preDigits - len(intDigits)
	for i, d := range intDigits {
		intSlots[pad+i] = d
	}
	// If value is "0" and there are no '0' markers, PG prints '0' at the last int slot.
	if len(intDigits) == 1 && intDigits[0] == '0' && tmpl.preDigits > 0 && tmpl.zeroStart < 0 {
		intSlots[tmpl.preDigits-1] = '0'
		pad = tmpl.preDigits - 1
	}
	// Apply '0' pattern markers (force zero from zeroStart onward).
	if tmpl.zeroStart >= 0 && tmpl.zeroStart < pad {
		for i := tmpl.zeroStart; i < pad; i++ {
			intSlots[i] = '0'
		}
		pad = tmpl.zeroStart
	}

	// Build fractional slot digits.
	fracSlots := make([]byte, tmpl.fracDigits)
	for i := 0; i < tmpl.fracDigits; i++ {
		if i < len(fracDigits) {
			fracSlots[i] = fracDigits[i]
		} else {
			fracSlots[i] = '0'
		}
	}
	// Under FM mode, trailing zeros in fractional '9' slots are stripped.
	fracEmit := tmpl.fracDigits
	if tmpl.isFM && tmpl.hasDecimal {
		// Find last '0' slot in fraction; cannot strip past it.
		minFrac := 0
		seen := 0
		for _, tok := range tmpl.tokens {
			if tok.kind == pgNumDigit0 && seen >= tmpl.preDigits {
				minFrac = seen - tmpl.preDigits + 1
			}
			if tok.kind == pgNumDigit9 || tok.kind == pgNumDigit0 {
				seen++
			}
		}
		for fracEmit > minFrac && fracSlots[fracEmit-1] == '0' {
			fracEmit--
		}
	}

	// Compute sign character for floating sign (implicit sign, leading S, leading MI, leading PL).
	floatSign := byte(0)
	floatSignEnabled := false
	hasImplicitLeadingSpace := false
	switch {
	case !tmpl.explicitSign:
		if neg {
			floatSign = '-'
			floatSignEnabled = true
		} else if !tmpl.isFM {
			floatSign = ' '
			floatSignEnabled = true
			hasImplicitLeadingSpace = true
		}
	case tmpl.hasS && tmpl.sLeading:
		floatSignEnabled = true
		if neg {
			floatSign = '-'
		} else {
			floatSign = '+'
		}
	case tmpl.hasMI && tmpl.miLeading:
		floatSignEnabled = true
		if neg {
			floatSign = '-'
		} else if !tmpl.isFM {
			floatSign = ' '
		}
	case tmpl.hasPL && tmpl.plLeading:
		floatSignEnabled = true
		if neg {
			floatSign = '-'
		} else {
			floatSign = '+'
		}
	case tmpl.hasPL && !tmpl.plLeading:
		if neg {
			floatSignEnabled = true
			floatSign = '-'
		} else if !tmpl.isFM {
			floatSignEnabled = true
			floatSign = ' '
		}
	case tmpl.hasPR:
		if neg {
			floatSignEnabled = true
			floatSign = '<'
		} else if !tmpl.isFM {
			floatSignEnabled = true
			floatSign = ' '
		}
	}

	// Special case: implicit sign with NO floating slot yet and L at start: emit L before sign.
	_ = hasImplicitLeadingSpace
	signWritten := false
	intIdx := 0
	fracIdx := 0
	startedNumber := false
	inFrac := false

	// Check if there is a literal space or currency symbol immediately before digits
	// where floating sign should be placed RIGHT BEFORE the first printed digit!
	// We emit floating sign right before the first printed integer digit (or decimal point).
	// If any non-blank token appears before the first digit, emit leading spaces for blank
	// slots (unless FM), keeping the sign attached to the first digit (PG behavior).
	for i := 0; i < len(tmpl.tokens); i++ {
		tok := tmpl.tokens[i]
		switch tok.kind {
		case pgNumCurrencyL:
			dst = append(dst, ' ')
		case pgNumSignSG:
			if neg {
				dst = append(dst, '-')
			} else {
				dst = append(dst, '+')
			}
			signWritten = true
		case pgNumSignS:
			if !tmpl.sLeading {
				if neg {
					dst = append(dst, '-')
				} else {
					dst = append(dst, '+')
				}
				signWritten = true
			}
		case pgNumSignMI:
			if !tmpl.miLeading {
				if neg {
					dst = append(dst, '-')
				} else if !tmpl.isFM {
					dst = append(dst, ' ')
				}
				signWritten = true
			}
		case pgNumSignPL:
			if !tmpl.plLeading {
				if !neg {
					dst = append(dst, '+')
				} else if !tmpl.isFM {
					dst = append(dst, ' ')
				}
				signWritten = true
			}
		case pgNumSignPR:
			if neg {
				dst = append(dst, '>')
			} else if !tmpl.isFM {
				dst = append(dst, ' ')
			}
			signWritten = true
		case pgNumOrdinal:
			if !neg {
				dst = append(dst, pgOrdinalSuffix(intDigits, tok.upper)...)
			}
		case pgNumDecimal:
			inFrac = true
			if floatSignEnabled && !signWritten {
				if floatSign != 0 {
					dst = append(dst, floatSign)
				}
				signWritten = true
			}
			startedNumber = true
			dst = append(dst, tok.ch)
		case pgNumGroup:
			if inFrac {
				if fracIdx < fracEmit {
					dst = append(dst, tok.ch)
				}
			} else if startedNumber {
				dst = append(dst, tok.ch)
			} else if !tmpl.isFM {
				dst = append(dst, ' ')
			}
		case pgNumDigit9, pgNumDigit0:
			if !inFrac {
				d := intSlots[intIdx]
				intIdx++
				if d == 0 {
					if !tmpl.isFM {
						dst = append(dst, ' ')
					}
					continue
				}
				if !startedNumber {
					if floatSignEnabled && !signWritten {
						if floatSign != 0 {
							dst = append(dst, floatSign)
						}
						signWritten = true
					}
					startedNumber = true
				}
				dst = append(dst, d)
			} else {
				if fracIdx < fracEmit {
					dst = append(dst, fracSlots[fracIdx])
				}
				fracIdx++
			}
		case pgNumLiteralByte:
			// Emit literal bytes (spaces, quoted text).
			// Note: if literal appears between leading suppressed digits, PG still emits it.
			dst = append(dst, tok.ch)
		case pgNumV:
			// V emits no characters.
		}
	}

	// If no digits were printed (unlikely since 0 fills last slot), flush sign.
	if floatSignEnabled && !signWritten && floatSign != 0 {
		dst = append(dst, floatSign)
	}

	// Wait: in non-FM mode with an implicit sign (or leading S/MI/PL/PR), PG reserves
	// ONE sign position before the first token when the sign floats past leading blanks.
	// Check: above we emitted ` ` for each suppressed digit slot, then `floatSign`, then digits.
	// If `pad == 0` (number fills ALL slots), we emitted `floatSign` directly before the first digit,
	// so total width = 1 + preDigits (exact PG match!).
	// Wait: if `pad > 0` and there's NO leading literal (e.g. `'9G999...'` with `123`),
	// we emitted `pad` spaces + `floatSign` + `123` = `pad + 1 + len(123)` = `1 + preDigits` (exact PG match!).
	// EXCEPT for `'9999999999999999PR'` with `-123`: we want `             <123>`, which IS `pad` spaces + `<` + `123` + `>` (exact PG match!).
	// EXCEPT for `'S 9 9 9 ...'` with `456`: we emitted ` ` for blanks, then `+` right before `4` -> `                            +4 5 6 . 0 0 0` (exact PG match!).
	// What if `tmpl.isFM && !tmpl.explicitSign && neg`? `floatSign` is `-`, emitted right before first digit -> `-456` (exact!).
	// What if `tmpl.isFM && !tmpl.explicitSign && !neg`? `floatSign` is `0`, nothing emitted -> `456` (exact!).
	return dst
}

func pgOrdinalSuffix(intDigits []byte, upper bool) string {
	last := byte('0')
	prev := byte('0')
	if len(intDigits) > 0 {
		last = intDigits[len(intDigits)-1]
	}
	if len(intDigits) > 1 {
		prev = intDigits[len(intDigits)-2]
	}
	if prev == '1' {
		if upper {
			return "TH"
		}
		return "th"
	}
	switch last {
	case '1':
		if upper {
			return "ST"
		}
		return "st"
	case '2':
		if upper {
			return "ND"
		}
		return "nd"
	case '3':
		if upper {
			return "RD"
		}
		return "rd"
	default:
		if upper {
			return "TH"
		}
		return "th"
	}
}

func extractPGNumDigits(num statementScalarValue) (neg bool, intDigits, fracDigits []byte, isZero bool) {
	if num.value.isInt {
		v := num.value.ival
		if v == 0 {
			return false, []byte{'0'}, nil, true
		}
		if v < 0 {
			neg = true
			if v == math.MinInt64 {
				return true, []byte("9223372036854775808"), nil, false
			}
			v = -v
		}
		var buf [24]byte
		s := strconv.AppendInt(buf[:0], v, 10)
		out := make([]byte, len(s))
		copy(out, s)
		return neg, out, nil, false
	}
	if num.value.kind == kindNumber && len(num.value.num) > 0 {
		raw := string(num.value.num)
		s := strings.TrimSpace(raw)
		if strings.HasPrefix(s, "-") {
			neg = true
			s = s[1:]
		} else if strings.HasPrefix(s, "+") {
			s = s[1:]
		}
		// Handle exponent if present via big.Rat / string expansion.
		if idx := strings.IndexAny(s, "eE"); idx >= 0 {
			exp, err := strconv.Atoi(s[idx+1:])
			if err == nil {
				mant := s[:idx]
				intPart, fracPart, _ := strings.Cut(mant, ".")
				digits := intPart + fracPart
				dotPos := len(intPart) + exp
				if dotPos <= 0 {
					intDigits = []byte{'0'}
					fracDigits = append(make([]byte, 0, -dotPos+len(digits)), strings.Repeat("0", -dotPos)...)
					fracDigits = append(fracDigits, digits...)
				} else if dotPos >= len(digits) {
					intDigits = append(make([]byte, 0, dotPos), digits...)
					intDigits = append(intDigits, strings.Repeat("0", dotPos-len(digits))...)
				} else {
					intDigits = []byte(digits[:dotPos])
					fracDigits = []byte(digits[dotPos:])
				}
				for len(intDigits) > 1 && intDigits[0] == '0' {
					intDigits = intDigits[1:]
				}
				return neg, intDigits, fracDigits, allZeroDigits(intDigits) && allZeroDigits(fracDigits)
			}
		}
		intPart, fracPart, _ := strings.Cut(s, ".")
		if intPart == "" {
			intPart = "0"
		}
		intDigits = []byte(intPart)
		for len(intDigits) > 1 && intDigits[0] == '0' {
			intDigits = intDigits[1:]
		}
		fracDigits = []byte(fracPart)
		return neg, intDigits, fracDigits, allZeroDigits(intDigits) && allZeroDigits(fracDigits)
	}
	if num.value.kind == kindString {
		// Fallback for numeric passed as string.
		var rat big.Rat
		if _, ok := rat.SetString(strings.TrimSpace(num.value.sval)); ok {
			if rat.Sign() == 0 {
				return false, []byte{'0'}, nil, true
			}
			neg = rat.Sign() < 0
			rat.Abs(&rat)
			f := rat.FloatString(20)
			intPart, fracPart, _ := strings.Cut(f, ".")
			fracPart = strings.TrimRight(fracPart, "0")
			return neg, []byte(intPart), []byte(fracPart), false
		}
	}
	return false, []byte{'0'}, nil, true
}

func roundPGNumDigits(intDigits, fracDigits []byte, wantFrac int) ([]byte, []byte) {
	if len(fracDigits) <= wantFrac {
		return intDigits, fracDigits
	}
	carry := fracDigits[wantFrac] >= '5'
	frac := append([]byte(nil), fracDigits[:wantFrac]...)
	intOut := append([]byte(nil), intDigits...)
	for i := len(frac) - 1; i >= 0 && carry; i-- {
		if frac[i] == '9' {
			frac[i] = '0'
		} else {
			frac[i]++
			carry = false
		}
	}
	for i := len(intOut) - 1; i >= 0 && carry; i-- {
		if intOut[i] == '9' {
			intOut[i] = '0'
		} else {
			intOut[i]++
			carry = false
		}
	}
	if carry {
		intOut = append([]byte{'1'}, intOut...)
	}
	return intOut, frac
}

func allZeroDigits(b []byte) bool {
	for _, c := range b {
		if c != '0' {
			return false
		}
	}
	return true
}

func toUpperASCII(b byte) byte {
	if b >= 'a' && b <= 'z' {
		return b - ('a' - 'A')
	}
	return b
}
