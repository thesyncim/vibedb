package query

// AppendPositionalNumber appends the SQL text spelling of a JSON number:
// plain positional digits, as PostgreSQL prints integer and numeric values.
// The engine keeps computed numbers in a canonical exponent form
// (1.2e1, 3e1, 1.25e-3) so serial, parallel and spilled evaluation produce
// byte-identical encodings; that form is an internal encoding, not a client
// spelling. A number without an exponent is appended unchanged. Input that is
// not a well-formed JSON number is appended unchanged too.
func AppendPositionalNumber(dst, raw []byte) []byte {
	dst, _ = positionalNumber(dst, raw, false)
	return dst
}

// PositionalNumberLen is the number of bytes AppendPositionalNumber appends
// for raw, computed without writing them.
func PositionalNumberLen(raw []byte) int {
	_, n := positionalNumber(nil, raw, true)
	return n
}

func positionalNumber(dst, raw []byte, count bool) ([]byte, int) {
	n := 0
	put := func(c byte) {
		n++
		if !count {
			dst = append(dst, c)
		}
	}
	verbatim := func() ([]byte, int) {
		if count {
			return dst, len(raw)
		}
		return append(dst, raw...), len(raw)
	}
	e := -1
	for i, c := range raw {
		if c == 'e' || c == 'E' {
			e = i
			break
		}
	}
	if e < 0 {
		return verbatim()
	}
	mant, exp := raw[:e], raw[e+1:]
	negExp := false
	if len(exp) > 0 && (exp[0] == '+' || exp[0] == '-') {
		negExp = exp[0] == '-'
		exp = exp[1:]
	}
	if len(exp) == 0 || len(exp) > 9 {
		// An exponent beyond nine digits would expand to more than a
		// billion characters; keep the exact encoding.
		return verbatim()
	}
	shift := 0
	for _, c := range exp {
		if c < '0' || c > '9' {
			return verbatim()
		}
		shift = shift*10 + int(c-'0')
	}
	if negExp {
		shift = -shift
	}
	neg := false
	if len(mant) > 0 && mant[0] == '-' {
		neg = true
		mant = mant[1:]
	}
	intPart, fracPart := mant, mant[:0]
	for i, c := range mant {
		if c == '.' {
			intPart, fracPart = mant[:i], mant[i+1:]
			break
		}
	}
	if len(intPart) == 0 {
		return verbatim()
	}
	for _, c := range intPart {
		if c < '0' || c > '9' {
			return verbatim()
		}
	}
	for _, c := range fracPart {
		if c < '0' || c > '9' {
			return verbatim()
		}
	}
	// Digits d = intPart+fracPart with the decimal point after
	// len(intPart)+shift digits.
	nd := len(intPart) + len(fracPart)
	point := len(intPart) + shift
	digit := func(i int) byte {
		if i < len(intPart) {
			return intPart[i]
		}
		return fracPart[i-len(intPart)]
	}
	// Strip leading zeros of the integer part (keep one before a point).
	start := 0
	for start < nd-1 && start < point-1 && digit(start) == '0' {
		start++
	}
	allZero := true
	for i := 0; i < nd; i++ {
		if digit(i) != '0' {
			allZero = false
			break
		}
	}
	if allZero {
		put('0')
		return dst, n
	}
	if neg {
		put('-')
	}
	switch {
	case point <= 0:
		put('0')
		put('.')
		for i := 0; i < -point; i++ {
			put('0')
		}
		for i := 0; i < nd; i++ {
			put(digit(i))
		}
	case point >= nd:
		for i := start; i < nd; i++ {
			put(digit(i))
		}
		for i := nd; i < point; i++ {
			put('0')
		}
	default:
		for i := start; i < point; i++ {
			put(digit(i))
		}
		put('.')
		for i := point; i < nd; i++ {
			put(digit(i))
		}
	}
	return dst, n
}
