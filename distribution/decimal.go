package distribution

// isASCIIDigit reports whether c is '0'..'9'. The single unsigned comparison
// folds the two range bounds into one branch, which matters on the digit-scan
// loops that walk every character of a long spelling.
func isASCIIDigit(c byte) bool {
	return c-'0' <= 9
}

// validNumberSpelling checks syntax for NewNumber. The tuple codec uses
// internal/orderedkey for canonical decimal encoding.
func validNumberSpelling(s string) bool {
	n := len(s)
	i := 0
	if i < n && s[i] == '-' {
		i++
	}
	if i >= n || !isASCIIDigit(s[i]) {
		return false
	}
	i++
	if s[i-1] != '0' {
		for i < n && isASCIIDigit(s[i]) {
			i++
		}
	}
	if i < n && s[i] == '.' {
		i++
		fracStart := i
		for i < n && isASCIIDigit(s[i]) {
			i++
		}
		if i == fracStart {
			return false
		}
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expStart := i
		for i < n && isASCIIDigit(s[i]) {
			i++
		}
		if i == expStart {
			return false
		}
	}
	return i == n
}
