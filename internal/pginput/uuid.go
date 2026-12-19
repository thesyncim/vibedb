package pginput

// UUID accepts PostgreSQL's 32 hex digits, optional surrounding braces and
// optional hyphens between any two groups of four digits.
func UUID(text string, out *[16]byte) bool {
	if len(text) >= 2 && text[0] == '{' && text[len(text)-1] == '}' {
		text = text[1 : len(text)-1]
	}
	if len(text) < 32 || len(text) > 39 {
		return false
	}
	for group := range 8 {
		if len(text) < 4 {
			return false
		}
		a, b, c, d := hexValue[text[0]]-1, hexValue[text[1]]-1, hexValue[text[2]]-1, hexValue[text[3]]-1
		if a|b|c|d > 15 {
			return false
		}
		out[group*2] = a<<4 | b
		out[group*2+1] = c<<4 | d
		text = text[4:]
		if group < 7 && len(text) > 0 && text[0] == '-' {
			text = text[1:]
		}
	}
	return len(text) == 0
}

// Store digit + 1 so the zero value denotes an invalid byte.
var hexValue = [256]byte{
	'0': 1, '1': 2, '2': 3, '3': 4, '4': 5, '5': 6, '6': 7, '7': 8, '8': 9, '9': 10,
	'a': 11, 'b': 12, 'c': 13, 'd': 14, 'e': 15, 'f': 16,
	'A': 11, 'B': 12, 'C': 13, 'D': 14, 'E': 15, 'F': 16,
}

// AppendUUID appends u in PostgreSQL's output form: lowercase, hyphenated
// 8-4-4-4-12.
func AppendUUID(dst []byte, u *[16]byte) []byte {
	for i, b := range u {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			dst = append(dst, '-')
		}
		dst = append(dst, lowerHex[b>>4], lowerHex[b&0x0f])
	}
	return dst
}
