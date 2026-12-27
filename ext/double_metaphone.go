package ext

import "unicode/utf8"

// Double Metaphone (Lawrence Philips / PostgreSQL fuzzystrmatch).
const dmetaphoneMaxCode = 4

type dmBuilder struct {
	pri    [dmetaphoneMaxCode]byte
	alt    [dmetaphoneMaxCode]byte
	priLen int
	altLen int
}

func (b *dmBuilder) add(p, a string) {
	b.addPrimaryOnly(p)
	if a == "" {
		a = p
	}
	for i := 0; i < len(a) && b.altLen < dmetaphoneMaxCode; i++ {
		b.alt[b.altLen] = a[i]
		b.altLen++
	}
}

func (b *dmBuilder) addPrimaryOnly(p string) {
	for i := 0; i < len(p) && b.priLen < dmetaphoneMaxCode; i++ {
		b.pri[b.priLen] = p[i]
		b.priLen++
	}
}

func dmIsVowel(c byte) bool {
	return c == 'A' || c == 'E' || c == 'I' || c == 'O' || c == 'U' || c == 'Y'
}

func dmAt(s []byte, pos int) byte {
	if pos < 0 || pos >= len(s) {
		return 0
	}
	return s[pos]
}

func dmMatch1(s []byte, pos int, t string) bool {
	if pos < 0 || pos+len(t) > len(s) {
		return false
	}
	for i := 0; i < len(t); i++ {
		if s[pos+i] != t[i] {
			return false
		}
	}
	return true
}

func dmMatch2(s []byte, pos int, t1, t2 string) bool {
	return dmMatch1(s, pos, t1) || dmMatch1(s, pos, t2)
}

func dmMatch3(s []byte, pos int, t1, t2, t3 string) bool {
	return dmMatch1(s, pos, t1) || dmMatch1(s, pos, t2) || dmMatch1(s, pos, t3)
}

func dmMatch4(s []byte, pos int, t1, t2, t3, t4 string) bool {
	return dmMatch1(s, pos, t1) || dmMatch1(s, pos, t2) || dmMatch1(s, pos, t3) || dmMatch1(s, pos, t4)
}

func dmIsSlavoGermanic(s []byte) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 'W' || s[i] == 'K' {
			return true
		}
		if s[i] == 'C' && i+1 < len(s) && s[i+1] == 'Z' {
			return true
		}
	}
	return false
}

// normalizeDMInput uppercases src into a stack buffer while handling Latin
// diacritics and preserving 'Ç' (as 0xC7 sentinel -> S) and 'Ñ' (-> N).
func normalizeDMInput(dst []byte, src []byte) []byte {
	for i := 0; i < len(src) && len(dst) < cap(dst); {
		c := src[i]
		if c < utf8.RuneSelf {
			if c >= 'a' && c <= 'z' {
				c -= 'a' - 'A'
			}
			if (c >= 'A' && c <= 'Z') || c == ' ' {
				dst = append(dst, c)
			}
			i++
			continue
		}
		r, sz := utf8.DecodeRune(src[i:])
		i += sz
		if r == 'Ç' || r == 'ç' {
			dst = append(dst, 0xC7) // sentinel for cedilla -> S
			continue
		}
		if r >= 0x00C0 && r < 0x0180 {
			entry := latinUnaccentTable[r-0x00C0]
			for k := 0; k < 2 && entry[k] != 0 && len(dst) < cap(dst); k++ {
				ch := entry[k]
				if ch >= 'a' && ch <= 'z' {
					ch -= 'a' - 'A'
				}
				dst = append(dst, ch)
			}
		}
	}
	return dst
}

func computeDoubleMetaphone(src []byte) dmBuilder {
	var buf [256]byte
	s := normalizeDMInput(buf[:0], src)
	n := len(s)
	var b dmBuilder
	if n == 0 {
		return b
	}
	last := n - 1
	slavo := dmIsSlavoGermanic(s)
	cur := 0

	// Skip silent leading prefixes GN, KN, PN, WR, PS.
	if dmMatch4(s, 0, "GN", "KN", "PN", "WR") || dmMatch1(s, 0, "PS") {
		cur++
	}
	// Initial X pronounced as S.
	if s[0] == 'X' {
		b.add("S", "S")
		cur++
	}

	for cur < n && (b.priLen < dmetaphoneMaxCode || b.altLen < dmetaphoneMaxCode) {
		switch s[cur] {
		case 'A', 'E', 'I', 'O', 'U', 'Y':
			if cur == 0 {
				b.add("A", "A")
			}
			cur++
		case 'B':
			b.add("P", "P")
			if dmAt(s, cur+1) == 'B' {
				cur += 2
			} else {
				cur++
			}
		case 0xC7: // Ç
			b.add("S", "S")
			cur++
		case 'C':
			switch {
			case dmMatch1(s, cur, "CH"):
				if cur > 0 && dmMatch1(s, cur, "CHAE") {
					b.add("K", "X")
				} else if cur == 0 && (dmMatch2(s, cur+1, "HARAC", "HARIS") || dmMatch4(s, cur+1, "HOR", "HYM", "HIA", "HEM")) && !dmMatch1(s, 0, "CHORE") {
					b.add("K", "K")
				} else if dmMatch2(s, 0, "VAN ", "VON ") || dmMatch1(s, 0, "SCH") ||
					dmMatch3(s, cur-2, "ORCHES", "ARCHIT", "ORCHID") ||
					dmMatch2(s, cur+2, "T", "S") ||
					((dmMatch4(s, cur-1, "A", "O", "U", "E") || cur == 0) &&
						(dmMatch4(s, cur+2, "L", "R", "N", "M") || dmMatch4(s, cur+2, "B", "H", "F", "V") || dmMatch2(s, cur+2, "W", " "))) {
					b.add("K", "K")
				} else if cur > 0 {
					if dmMatch1(s, 0, "MC") {
						b.add("K", "K")
					} else {
						b.add("X", "K")
					}
				} else {
					b.add("X", "X")
				}
				cur += 2
			case dmMatch1(s, cur, "CZ") && !dmMatch1(s, cur-2, "WICZ"):
				b.add("S", "X")
				cur += 2
			case dmMatch1(s, cur+1, "CIA"):
				b.add("X", "X")
				cur += 3
			case dmMatch1(s, cur, "CC") && !(cur == 1 && s[0] == 'M'):
				if dmMatch3(s, cur+2, "I", "E", "H") && !dmMatch1(s, cur+2, "HU") {
					if (cur == 1 && s[cur-1] == 'A') || dmMatch2(s, cur-1, "UCCEE", "UCCES") {
						b.add("KS", "KS")
					} else {
						b.add("X", "X")
					}
					cur += 3
				} else {
					b.add("K", "K")
					cur += 2
				}
			case dmMatch3(s, cur, "CK", "CG", "CQ"):
				b.add("K", "K")
				cur += 2
			case dmMatch3(s, cur, "CI", "CE", "CY"):
				if dmMatch3(s, cur, "CIO", "CIE", "CIA") {
					b.add("S", "X")
				} else {
					b.add("S", "S")
				}
				cur += 2
			default:
				b.add("K", "K")
				if dmMatch3(s, cur+1, " C", " Q", " G") {
					cur += 3
				} else if dmMatch3(s, cur+1, "C", "K", "Q") && !dmMatch2(s, cur+1, "CE", "CI") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'D':
			if dmMatch1(s, cur, "DG") {
				if dmMatch3(s, cur+2, "I", "E", "Y") {
					b.add("J", "J")
					cur += 3
				} else {
					b.add("TK", "TK")
					cur += 2
				}
			} else if dmMatch2(s, cur, "DT", "DD") {
				b.add("T", "T")
				cur += 2
			} else {
				b.add("T", "T")
				cur++
			}
		case 'F':
			b.add("F", "F")
			if dmAt(s, cur+1) == 'F' {
				cur += 2
			} else {
				cur++
			}
		case 'G':
			switch {
			case dmAt(s, cur+1) == 'H':
				if cur > 0 && !dmIsVowel(dmAt(s, cur-1)) {
					b.add("K", "K")
				} else if cur == 0 {
					if dmAt(s, cur+2) == 'I' {
						b.add("J", "J")
					} else {
						b.add("K", "K")
					}
				} else if (cur > 1 && dmMatch3(s, cur-2, "B", "H", "D")) ||
					(cur > 2 && dmMatch3(s, cur-3, "B", "H", "D")) ||
					(cur > 3 && dmMatch2(s, cur-4, "B", "H")) {
					// silent GH (e.g. Hugh, bough)
				} else if cur > 2 && dmAt(s, cur-1) == 'U' && dmMatch4(s, cur-3, "C", "G", "L", "R") || (cur > 2 && dmAt(s, cur-1) == 'U' && dmAt(s, cur-3) == 'T') {
					b.add("F", "F")
				} else if cur > 0 && dmAt(s, cur-1) != 'I' {
					b.add("K", "K")
				}
				cur += 2
			case dmAt(s, cur+1) == 'N':
				if cur == 1 && dmIsVowel(s[0]) && !slavo {
					b.add("KN", "N")
				} else if !dmMatch1(s, cur+2, "EY") && dmAt(s, cur+1) != 'Y' && !slavo {
					b.add("N", "KN")
				} else {
					b.add("KN", "KN")
				}
				cur += 2
			case dmMatch1(s, cur+1, "LI") && !slavo:
				b.add("KL", "L")
				cur += 2
			case cur == 0 && (dmAt(s, cur+1) == 'Y' || dmMatch4(s, cur+1, "ES", "EP", "EB", "EL") || dmMatch4(s, cur+1, "EY", "IB", "IL", "IN") || dmMatch3(s, cur+1, "IE", "EI", "ER")):
				b.add("K", "J")
				cur += 2
			case (dmMatch1(s, cur+1, "ER") || dmAt(s, cur+1) == 'Y') && !dmMatch3(s, 0, "DANGER", "RANGER", "MANGER") && !dmMatch2(s, cur-1, "E", "I") && !dmMatch2(s, cur-1, "RGY", "OGY"):
				b.add("K", "J")
				cur += 2
			case dmMatch3(s, cur+1, "E", "I", "Y") || dmMatch2(s, cur-1, "AGGI", "OGGI"):
				if dmMatch2(s, 0, "VAN ", "VON ") || dmMatch1(s, 0, "SCH") || dmMatch1(s, cur+1, "ET") {
					b.add("K", "K")
				} else if dmMatch1(s, cur+1, "IER") {
					b.add("J", "J")
				} else {
					b.add("J", "K")
				}
				cur += 2
			default:
				b.add("K", "K")
				if dmAt(s, cur+1) == 'G' {
					cur += 2
				} else {
					cur++
				}
			}
		case 'H':
			if (cur == 0 || dmIsVowel(dmAt(s, cur-1))) && dmIsVowel(dmAt(s, cur+1)) {
				b.add("H", "H")
				cur += 2
			} else {
				cur++
			}
		case 'J':
			if dmMatch1(s, cur, "JOSE") || dmMatch1(s, 0, "SAN ") {
				if (cur == 0 && dmAt(s, cur+4) == ' ') || dmMatch1(s, 0, "SAN ") {
					b.add("H", "H")
				} else {
					b.add("J", "H")
				}
				cur++
			} else {
				if cur == 0 && !dmMatch1(s, cur, "JOSE") {
					b.add("J", "A")
				} else if dmIsVowel(dmAt(s, cur-1)) && !slavo && (dmAt(s, cur+1) == 'A' || dmAt(s, cur+1) == 'O') {
					b.add("J", "H")
				} else if cur == last {
					b.addPrimaryOnly("J")
				} else if !dmMatch4(s, cur+1, "L", "T", "K", "S") && !dmMatch4(s, cur+1, "N", "M", "B", "Z") && !dmMatch3(s, cur-1, "S", "K", "L") {
					b.add("J", "J")
				}
				if dmAt(s, cur+1) == 'J' {
					cur += 2
				} else {
					cur++
				}
			}
		case 'K':
			b.add("K", "K")
			if dmAt(s, cur+1) == 'K' {
				cur += 2
			} else {
				cur++
			}
		case 'L':
			if dmAt(s, cur+1) == 'L' {
				if (cur == n-3 && dmMatch3(s, cur-1, "ILLO", "ILLA", "ALLE")) ||
					((dmMatch2(s, last-1, "AS", "OS") || dmMatch2(s, last, "A", "O")) && dmMatch1(s, cur-1, "ALLE")) {
					b.addPrimaryOnly("L")
					cur += 2
					continue
				}
				cur += 2
			} else {
				cur++
			}
			b.add("L", "L")
		case 'M':
			b.add("M", "M")
			if (dmMatch1(s, cur-1, "UMB") && (cur+1 == last || dmMatch1(s, cur+2, "ER"))) || dmAt(s, cur+1) == 'M' {
				cur += 2
			} else {
				cur++
			}
		case 'N':
			b.add("N", "N")
			if dmAt(s, cur+1) == 'N' {
				cur += 2
			} else {
				cur++
			}
		case 'P':
			if dmAt(s, cur+1) == 'H' {
				b.add("F", "F")
				cur += 2
			} else {
				b.add("P", "P")
				if dmMatch2(s, cur+1, "P", "B") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'Q':
			b.add("K", "K")
			if dmAt(s, cur+1) == 'Q' {
				cur += 2
			} else {
				cur++
			}
		case 'R':
			if cur == last && !slavo && dmMatch1(s, cur-2, "IE") && !dmMatch2(s, cur-4, "ME", "MA") {
				b.add("", "R")
			} else {
				b.add("R", "R")
			}
			if dmAt(s, cur+1) == 'R' {
				cur += 2
			} else {
				cur++
			}
		case 'S':
			switch {
			case dmMatch2(s, cur-1, "ISL", "YSL"):
				cur++
			case cur == 0 && dmMatch1(s, cur, "SUGAR"):
				b.add("X", "S")
				cur++
			case dmMatch1(s, cur, "SH"):
				if dmMatch4(s, cur+1, "HEIM", "HOEK", "HOLM", "HOLZ") {
					b.add("S", "S")
				} else {
					b.add("X", "X")
				}
				cur += 2
			case dmMatch2(s, cur, "SIO", "SIA") || dmMatch1(s, cur, "SIAN"):
				if !slavo {
					b.add("S", "X")
				} else {
					b.add("S", "S")
				}
				cur += 3
			case (cur == 0 && dmMatch4(s, cur+1, "M", "N", "L", "W")) || dmAt(s, cur+1) == 'Z':
				b.add("S", "X")
				if dmAt(s, cur+1) == 'Z' {
					cur += 2
				} else {
					cur++
				}
			case dmMatch1(s, cur, "SC"):
				if dmAt(s, cur+2) == 'H' {
					if dmMatch4(s, cur+3, "OO", "ER", "EN", "UY") || dmMatch2(s, cur+3, "ED", "EM") {
						if dmMatch2(s, cur+3, "ER", "EN") {
							b.add("X", "SK")
						} else {
							b.add("SK", "SK")
						}
					} else if cur == 0 && !dmIsVowel(dmAt(s, 3)) && dmAt(s, 3) != 'W' {
						b.add("X", "S")
					} else {
						b.add("X", "X")
					}
				} else if dmMatch3(s, cur+2, "I", "E", "Y") {
					b.add("S", "S")
				} else {
					b.add("SK", "SK")
				}
				cur += 3
			default:
				if cur == last && cur >= 2 && s[cur-1] == 'I' && (s[cur-2] == 'A' || s[cur-2] == 'O') {
					b.add("", "S")
				} else {
					b.add("S", "S")
				}
				if dmMatch2(s, cur+1, "S", "Z") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'T':
			switch {
			case dmMatch1(s, cur, "TION") || dmMatch2(s, cur, "TIA", "TCH"):
				b.add("X", "X")
				cur += 3
			case dmMatch2(s, cur, "TH", "TTH"):
				if dmMatch2(s, cur+2, "OM", "AM") || dmMatch2(s, 0, "VAN ", "VON ") || dmMatch1(s, 0, "SCH") {
					b.add("T", "T")
				} else {
					b.add("0", "T")
				}
				cur += 2
			default:
				b.add("T", "T")
				if dmMatch2(s, cur+1, "T", "D") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'V':
			b.add("F", "F")
			if dmAt(s, cur+1) == 'V' {
				cur += 2
			} else {
				cur++
			}
		case 'W':
			if dmMatch1(s, cur, "WR") {
				b.add("R", "R")
				cur += 2
			} else if cur == 0 && (dmIsVowel(dmAt(s, cur+1)) || dmMatch1(s, cur, "WH")) {
				if dmIsVowel(dmAt(s, cur+1)) {
					b.add("A", "F")
				} else {
					b.add("A", "A")
				}
				cur++
			} else if (cur == last && dmIsVowel(dmAt(s, cur-1))) ||
				dmMatch4(s, cur-1, "EWSKI", "EWSKY", "OWSKI", "OWSKY") ||
				dmMatch1(s, 0, "SCH") {
				b.add("", "F")
				cur++
			} else if dmMatch2(s, cur, "WICZ", "WITZ") {
				b.add("TS", "FX")
				cur += 4
			} else {
				cur++
			}
		case 'X':
			if !(cur == last && (dmMatch2(s, cur-3, "IAU", "EAU") || dmMatch2(s, cur-2, "AU", "OU"))) {
				b.add("KS", "KS")
			}
			if dmMatch2(s, cur+1, "C", "X") {
				cur += 2
			} else {
				cur++
			}
		case 'Z':
			if dmAt(s, cur+1) == 'H' {
				b.add("J", "J")
				cur += 2
			} else {
				if dmMatch3(s, cur+1, "ZO", "ZI", "ZA") || (slavo && cur > 0 && dmAt(s, cur-1) != 'T') {
					b.add("S", "TS")
				} else {
					b.add("S", "S")
				}
				if dmAt(s, cur+1) == 'Z' {
					cur += 2
				} else {
					cur++
				}
			}
		default:
			cur++
		}
	}
	return b
}

// AppendDMetaphone appends the primary Double Metaphone code (up to 4 chars)
// for src directly into dst with 0 B/op, 0 allocs/op.
func AppendDMetaphone(dst, src []byte) []byte {
	b := computeDoubleMetaphone(src)
	return append(dst, b.pri[:b.priLen]...)
}

// AppendDMetaphoneAlt appends the alternate Double Metaphone code (up to 4 chars)
// for src directly into dst with 0 B/op, 0 allocs/op.
func AppendDMetaphoneAlt(dst, src []byte) []byte {
	b := computeDoubleMetaphone(src)
	return append(dst, b.alt[:b.altLen]...)
}
