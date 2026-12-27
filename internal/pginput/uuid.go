package pginput

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/textscan"
)

// UUID accepts PostgreSQL's 32 hex digits, optional surrounding braces and
// optional hyphens between any two groups of four digits.
func UUID(text string, out *[16]byte) bool {
	if len(text) == 36 && text[8] == '-' && text[13] == '-' && text[18] == '-' && text[23] == '-' {
		_ = text[35]
		_ = out[15]
		d0, d1 := textscan.HexDigit(text[0]), textscan.HexDigit(text[1])
		d2, d3 := textscan.HexDigit(text[2]), textscan.HexDigit(text[3])
		d4, d5 := textscan.HexDigit(text[4]), textscan.HexDigit(text[5])
		d6, d7 := textscan.HexDigit(text[6]), textscan.HexDigit(text[7])
		d8, d9 := textscan.HexDigit(text[9]), textscan.HexDigit(text[10])
		d10, d11 := textscan.HexDigit(text[11]), textscan.HexDigit(text[12])
		d12, d13 := textscan.HexDigit(text[14]), textscan.HexDigit(text[15])
		d14, d15 := textscan.HexDigit(text[16]), textscan.HexDigit(text[17])
		d16, d17 := textscan.HexDigit(text[19]), textscan.HexDigit(text[20])
		d18, d19 := textscan.HexDigit(text[21]), textscan.HexDigit(text[22])
		d20, d21 := textscan.HexDigit(text[24]), textscan.HexDigit(text[25])
		d22, d23 := textscan.HexDigit(text[26]), textscan.HexDigit(text[27])
		d24, d25 := textscan.HexDigit(text[28]), textscan.HexDigit(text[29])
		d26, d27 := textscan.HexDigit(text[30]), textscan.HexDigit(text[31])
		d28, d29 := textscan.HexDigit(text[32]), textscan.HexDigit(text[33])
		d30, d31 := textscan.HexDigit(text[34]), textscan.HexDigit(text[35])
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
		d0, d1 := textscan.HexDigit(text[0]), textscan.HexDigit(text[1])
		d2, d3 := textscan.HexDigit(text[2]), textscan.HexDigit(text[3])
		d4, d5 := textscan.HexDigit(text[4]), textscan.HexDigit(text[5])
		d6, d7 := textscan.HexDigit(text[6]), textscan.HexDigit(text[7])
		d8, d9 := textscan.HexDigit(text[8]), textscan.HexDigit(text[9])
		d10, d11 := textscan.HexDigit(text[10]), textscan.HexDigit(text[11])
		d12, d13 := textscan.HexDigit(text[12]), textscan.HexDigit(text[13])
		d14, d15 := textscan.HexDigit(text[14]), textscan.HexDigit(text[15])
		d16, d17 := textscan.HexDigit(text[16]), textscan.HexDigit(text[17])
		d18, d19 := textscan.HexDigit(text[18]), textscan.HexDigit(text[19])
		d20, d21 := textscan.HexDigit(text[20]), textscan.HexDigit(text[21])
		d22, d23 := textscan.HexDigit(text[22]), textscan.HexDigit(text[23])
		d24, d25 := textscan.HexDigit(text[24]), textscan.HexDigit(text[25])
		d26, d27 := textscan.HexDigit(text[26]), textscan.HexDigit(text[27])
		d28, d29 := textscan.HexDigit(text[28]), textscan.HexDigit(text[29])
		d30, d31 := textscan.HexDigit(text[30]), textscan.HexDigit(text[31])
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
		a, b, c, d := textscan.HexDigit(text[0]), textscan.HexDigit(text[1]), textscan.HexDigit(text[2]), textscan.HexDigit(text[3])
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

// AppendUUID appends u in PostgreSQL's output form: lowercase, hyphenated
// 8-4-4-4-12.
func AppendUUID(dst []byte, u *[16]byte) []byte {
	_ = u[15]
	var buf [36]byte
	binary.LittleEndian.PutUint16(buf[0:2], hexPairU16[u[0]])
	binary.LittleEndian.PutUint16(buf[2:4], hexPairU16[u[1]])
	binary.LittleEndian.PutUint16(buf[4:6], hexPairU16[u[2]])
	binary.LittleEndian.PutUint16(buf[6:8], hexPairU16[u[3]])
	buf[8] = '-'
	binary.LittleEndian.PutUint16(buf[9:11], hexPairU16[u[4]])
	binary.LittleEndian.PutUint16(buf[11:13], hexPairU16[u[5]])
	buf[13] = '-'
	binary.LittleEndian.PutUint16(buf[14:16], hexPairU16[u[6]])
	binary.LittleEndian.PutUint16(buf[16:18], hexPairU16[u[7]])
	buf[18] = '-'
	binary.LittleEndian.PutUint16(buf[19:21], hexPairU16[u[8]])
	binary.LittleEndian.PutUint16(buf[21:23], hexPairU16[u[9]])
	buf[23] = '-'
	binary.LittleEndian.PutUint16(buf[24:26], hexPairU16[u[10]])
	binary.LittleEndian.PutUint16(buf[26:28], hexPairU16[u[11]])
	binary.LittleEndian.PutUint16(buf[28:30], hexPairU16[u[12]])
	binary.LittleEndian.PutUint16(buf[30:32], hexPairU16[u[13]])
	binary.LittleEndian.PutUint16(buf[32:34], hexPairU16[u[14]])
	binary.LittleEndian.PutUint16(buf[34:36], hexPairU16[u[15]])
	return append(dst, buf[:]...)
}
