package textscan

func IsDigit(c byte) bool { return c-'0' <= 9 }
func IsAlpha(c byte) bool { return (c|0x20)-'a' <= 'z'-'a' }

// IsSpace includes form feed and vertical tab, as in SQL input.
func IsSpace(c byte) bool { return c == ' ' || c-'\t' <= '\r'-'\t' }

func Lower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

func Upper(c byte) byte {
	if c >= 'a' && c <= 'z' {
		return c - ('a' - 'A')
	}
	return c
}

// EqualFoldUpper compares b with an already uppercased ASCII literal.
func EqualFoldUpper(b []byte, upper string) bool {
	if len(b) != len(upper) {
		return false
	}
	for i, c := range b {
		if Upper(c) != upper[i] {
			return false
		}
	}
	return true
}

// Store digit + 1 so the zero value denotes an invalid byte.
var hexValue = [256]byte{
	'0': 1, '1': 2, '2': 3, '3': 4, '4': 5, '5': 6, '6': 7, '7': 8, '8': 9, '9': 10,
	'a': 11, 'b': 12, 'c': 13, 'd': 14, 'e': 15, 'f': 16,
	'A': 11, 'B': 12, 'C': 13, 'D': 14, 'E': 15, 'F': 16,
}

// HexDigit returns 0..15 for a hex digit and 0xff otherwise. ORing the
// results of several lookups allows a single validity check.
func HexDigit(c byte) byte { return hexValue[c] - 1 }

// Hex4 decodes four hex digits, returning -1 for an invalid escape.
func Hex4(a, b, c, d byte) int {
	x, y, z, w := HexDigit(a), HexDigit(b), HexDigit(c), HexDigit(d)
	if x|y|z|w > 15 {
		return -1
	}
	return int(x)<<12 | int(y)<<8 | int(z)<<4 | int(w)
}
