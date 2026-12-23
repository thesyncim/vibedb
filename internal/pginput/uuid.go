package pginput

// UUID accepts PostgreSQL's 32 hex digits, optional surrounding braces and
// optional hyphens between any two groups of four digits.
func UUID(text string, out *[16]byte) bool {
	if len(text) == 36 && text[8] == '-' && text[13] == '-' && text[18] == '-' && text[23] == '-' {
		d0, d1 := hexValue[text[0]]-1, hexValue[text[1]]-1
		d2, d3 := hexValue[text[2]]-1, hexValue[text[3]]-1
		d4, d5 := hexValue[text[4]]-1, hexValue[text[5]]-1
		d6, d7 := hexValue[text[6]]-1, hexValue[text[7]]-1
		d8, d9 := hexValue[text[9]]-1, hexValue[text[10]]-1
		d10, d11 := hexValue[text[11]]-1, hexValue[text[12]]-1
		d12, d13 := hexValue[text[14]]-1, hexValue[text[15]]-1
		d14, d15 := hexValue[text[16]]-1, hexValue[text[17]]-1
		d16, d17 := hexValue[text[19]]-1, hexValue[text[20]]-1
		d18, d19 := hexValue[text[21]]-1, hexValue[text[22]]-1
		d20, d21 := hexValue[text[24]]-1, hexValue[text[25]]-1
		d22, d23 := hexValue[text[26]]-1, hexValue[text[27]]-1
		d24, d25 := hexValue[text[28]]-1, hexValue[text[29]]-1
		d26, d27 := hexValue[text[30]]-1, hexValue[text[31]]-1
		d28, d29 := hexValue[text[32]]-1, hexValue[text[33]]-1
		d30, d31 := hexValue[text[34]]-1, hexValue[text[35]]-1
		if (d0 | d1 | d2 | d3 | d4 | d5 | d6 | d7 | d8 | d9 | d10 | d11 | d12 | d13 | d14 | d15 |
			d16 | d17 | d18 | d19 | d20 | d21 | d22 | d23 | d24 | d25 | d26 | d27 | d28 | d29 | d30 | d31) > 15 {
			return false
		}
		out[0], out[1] = d0<<4|d1, d2<<4|d3
		out[2], out[3] = d4<<4|d5, d6<<4|d7
		out[4], out[5] = d8<<4|d9, d10<<4|d11
		out[6], out[7] = d12<<4|d13, d14<<4|d15
		out[8], out[9] = d16<<4|d17, d18<<4|d19
		out[10], out[11] = d20<<4|d21, d22<<4|d23
		out[12], out[13] = d24<<4|d25, d26<<4|d27
		out[14], out[15] = d28<<4|d29, d30<<4|d31
		return true
	}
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
	var buf [36]byte
	buf[0], buf[1] = lowerHex[u[0]>>4], lowerHex[u[0]&0x0f]
	buf[2], buf[3] = lowerHex[u[1]>>4], lowerHex[u[1]&0x0f]
	buf[4], buf[5] = lowerHex[u[2]>>4], lowerHex[u[2]&0x0f]
	buf[6], buf[7] = lowerHex[u[3]>>4], lowerHex[u[3]&0x0f]
	buf[8] = '-'
	buf[9], buf[10] = lowerHex[u[4]>>4], lowerHex[u[4]&0x0f]
	buf[11], buf[12] = lowerHex[u[5]>>4], lowerHex[u[5]&0x0f]
	buf[13] = '-'
	buf[14], buf[15] = lowerHex[u[6]>>4], lowerHex[u[6]&0x0f]
	buf[16], buf[17] = lowerHex[u[7]>>4], lowerHex[u[7]&0x0f]
	buf[18] = '-'
	buf[19], buf[20] = lowerHex[u[8]>>4], lowerHex[u[8]&0x0f]
	buf[21], buf[22] = lowerHex[u[9]>>4], lowerHex[u[9]&0x0f]
	buf[23] = '-'
	buf[24], buf[25] = lowerHex[u[10]>>4], lowerHex[u[10]&0x0f]
	buf[26], buf[27] = lowerHex[u[11]>>4], lowerHex[u[11]&0x0f]
	buf[28], buf[29] = lowerHex[u[12]>>4], lowerHex[u[12]&0x0f]
	buf[30], buf[31] = lowerHex[u[13]>>4], lowerHex[u[13]&0x0f]
	buf[32], buf[33] = lowerHex[u[14]>>4], lowerHex[u[14]&0x0f]
	buf[34], buf[35] = lowerHex[u[15]>>4], lowerHex[u[15]&0x0f]
	return append(dst, buf[:]...)
}
