package pginput

import "strings"

// Network checks PostgreSQL inet and cidr input. Short addresses are
// zero-filled. Only cidr requires every bit outside the prefix to be zero.
func Network(text string, cidr bool, check func() error) (bool, error) {
	// Decimal IPv4 permits arbitrarily long leading zeroes. Keep the
	// initial delimiter scan interruptible even for oversized inputs.
	slash, v6 := len(text), false
	for i := 0; i < len(text); i++ {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return false, err
			}
		}
		if text[i] == '/' {
			slash = i
			break
		}
		if text[i] == ':' {
			v6 = true
		}
	}
	addr := text[:slash]
	if addr == "" {
		return false, nil
	}
	var raw [16]byte
	bits := 32
	if v6 {
		bits = 128
	}
	if slash < len(text) {
		suffix := text[slash+1:]
		if suffix == "" || v6 && len(suffix) > 1 && suffix[0] == '0' {
			return false, nil
		}
		limit := bits
		bits = 0
		for i := 0; i < len(suffix); i++ {
			if check != nil && i%4096 == 0 {
				if err := check(); err != nil {
					return false, err
				}
			}
			if suffix[i]-'0' > 9 {
				return false, nil
			}
			bits = 10*bits + int(suffix[i]-'0')
			if bits > limit {
				return false, nil
			}
		}
	}
	if v6 {
		if !ipv6(addr, raw[:], slash < len(text)) {
			return false, nil
		}
	} else if cidr && len(addr) > 2 && addr[0] == '0' && (addr[1] == 'x' || addr[1] == 'X') {
		digits := addr[2:]
		if len(digits) > 8 {
			return false, nil
		}
		for i := range digits {
			d := hexValue[digits[i]]
			if d == 0 {
				return false, nil
			}
			raw[i/2] |= (d - 1) << (4 - 4*(i%2))
		}
	} else {
		if !cidr {
			addr = strings.TrimSuffix(addr, ".")
		}
		count := 0
		for {
			if count == 4 || len(addr) == 0 || addr[0]-'0' > 9 {
				return false, nil
			}
			v := 0
			i := 0
			for ; i < len(addr) && addr[i]-'0' <= 9; i++ {
				if check != nil && i > 0 && i%4096 == 0 {
					if err := check(); err != nil {
						return false, err
					}
				}
				v = v*10 + int(addr[i]-'0')
				if v > 255 {
					return false, nil
				}
			}
			raw[count] = byte(v)
			count++
			if i == len(addr) {
				break
			}
			if addr[i] != '.' {
				return false, nil
			}
			addr = addr[i+1:]
		}
		// inet requires a supplied octet for each complete prefix byte.
		if !cidr && count < bits/8 {
			return false, nil
		}
	}
	if cidr && bits < 128 {
		if raw[bits/8]<<(bits%8) != 0 {
			return false, nil
		}
		for _, b := range raw[bits/8+1:] {
			if b != 0 {
				return false, nil
			}
		}
	}
	return true, nil
}

// ipv6 expands a single :: gap in place. A dotted suffix always occupies
// the last two words, including when PostgreSQL accepts a shortened suffix.
func ipv6(s string, dst []byte, hasPrefix bool) bool {
	n, gap := 0, -1
	if strings.HasPrefix(s, "::") {
		gap = 0
		s = s[2:]
	}
	for len(s) > 0 {
		if n >= 16 {
			return false
		}
		part, rest, sep := strings.Cut(s, ":")
		if part == "" {
			return false
		}
		if !sep && strings.IndexByte(part, '.') >= 0 {
			if n > 12 || !ipv6Dotted(part, dst[n:n+4], hasPrefix) {
				return false
			}
			n += 4
			break
		}
		if len(part) > 4 {
			return false
		}
		var word uint16
		for i := range part {
			digit := hexValue[part[i]]
			if digit == 0 {
				return false
			}
			word = word<<4 | uint16(digit-1)
		}
		dst[n], dst[n+1] = byte(word>>8), byte(word)
		n += 2
		if !sep {
			break
		}
		if rest == "" {
			if hasPrefix {
				break
			}
			return false
		}
		if rest[0] == ':' {
			if gap >= 0 {
				return false
			}
			gap = n
			rest = rest[1:]
		}
		s = rest
	}
	if gap < 0 {
		return n == 16
	}
	if n == 16 {
		return false
	}
	copy(dst[16-n+gap:], dst[gap:n])
	clear(dst[gap : 16-n+gap])
	return true
}

func ipv6Dotted(s string, dst []byte, hasPrefix bool) bool {
	for i := 0; i < 4; i++ {
		octet, rest, sep := strings.Cut(s, ".")
		if len(octet) > 3 || len(octet) > 1 && octet[0] == '0' {
			return false
		}
		v := 0
		for j := range octet {
			if octet[j]-'0' > 9 {
				return false
			}
			v = v*10 + int(octet[j]-'0')
		}
		if v > 255 {
			return false
		}
		dst[i] = byte(v)
		if !sep {
			return octet != "" || hasPrefix
		}
		s = rest
	}
	return false
}
