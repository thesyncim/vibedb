package pginput

// UUID accepts PostgreSQL's 32 hex digits, optional surrounding braces and
// optional hyphens between any two groups of four digits.
func UUID(text string, out *[16]byte) bool {
	if len(text) == 36 && text[8] == '-' && text[13] == '-' && text[18] == '-' && text[23] == '-' {
		_ = text[35]
		_ = out[15]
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
	if len(text) == 32 {
		_ = text[31]
		_ = out[15]
		d0, d1 := hexValue[text[0]]-1, hexValue[text[1]]-1
		d2, d3 := hexValue[text[2]]-1, hexValue[text[3]]-1
		d4, d5 := hexValue[text[4]]-1, hexValue[text[5]]-1
		d6, d7 := hexValue[text[6]]-1, hexValue[text[7]]-1
		d8, d9 := hexValue[text[8]]-1, hexValue[text[9]]-1
		d10, d11 := hexValue[text[10]]-1, hexValue[text[11]]-1
		d12, d13 := hexValue[text[12]]-1, hexValue[text[13]]-1
		d14, d15 := hexValue[text[14]]-1, hexValue[text[15]]-1
		d16, d17 := hexValue[text[16]]-1, hexValue[text[17]]-1
		d18, d19 := hexValue[text[18]]-1, hexValue[text[19]]-1
		d20, d21 := hexValue[text[20]]-1, hexValue[text[21]]-1
		d22, d23 := hexValue[text[22]]-1, hexValue[text[23]]-1
		d24, d25 := hexValue[text[24]]-1, hexValue[text[25]]-1
		d26, d27 := hexValue[text[26]]-1, hexValue[text[27]]-1
		d28, d29 := hexValue[text[28]]-1, hexValue[text[29]]-1
		d30, d31 := hexValue[text[30]]-1, hexValue[text[31]]-1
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
	_ = u[15]
	var buf [36]byte
	p0, p1, p2, p3 := int(u[0])*2, int(u[1])*2, int(u[2])*2, int(u[3])*2
	buf[0], buf[1] = hexPairTable[p0], hexPairTable[p0+1]
	buf[2], buf[3] = hexPairTable[p1], hexPairTable[p1+1]
	buf[4], buf[5] = hexPairTable[p2], hexPairTable[p2+1]
	buf[6], buf[7] = hexPairTable[p3], hexPairTable[p3+1]
	buf[8] = '-'
	p4, p5 := int(u[4])*2, int(u[5])*2
	buf[9], buf[10] = hexPairTable[p4], hexPairTable[p4+1]
	buf[11], buf[12] = hexPairTable[p5], hexPairTable[p5+1]
	buf[13] = '-'
	p6, p7 := int(u[6])*2, int(u[7])*2
	buf[14], buf[15] = hexPairTable[p6], hexPairTable[p6+1]
	buf[16], buf[17] = hexPairTable[p7], hexPairTable[p7+1]
	buf[18] = '-'
	p8, p9 := int(u[8])*2, int(u[9])*2
	buf[19], buf[20] = hexPairTable[p8], hexPairTable[p8+1]
	buf[21], buf[22] = hexPairTable[p9], hexPairTable[p9+1]
	buf[23] = '-'
	p10, p11, p12, p13, p14, p15 := int(u[10])*2, int(u[11])*2, int(u[12])*2, int(u[13])*2, int(u[14])*2, int(u[15])*2
	buf[24], buf[25] = hexPairTable[p10], hexPairTable[p10+1]
	buf[26], buf[27] = hexPairTable[p11], hexPairTable[p11+1]
	buf[28], buf[29] = hexPairTable[p12], hexPairTable[p12+1]
	buf[30], buf[31] = hexPairTable[p13], hexPairTable[p13+1]
	buf[32], buf[33] = hexPairTable[p14], hexPairTable[p14+1]
	buf[34], buf[35] = hexPairTable[p15], hexPairTable[p15+1]
	return append(dst, buf[:]...)
}
