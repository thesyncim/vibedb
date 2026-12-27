package pginput

import "github.com/thesyncim/vibedb/internal/textscan"

// MAC checks PostgreSQL macaddr and macaddr8 input. macaddr8 also accepts
// six bytes, expanding them to an EUI-64 when stored.
func MAC(s string, extended bool, check func() error) (bool, error) {
	var err error
	if s, err = macSkipSpace(s, check); err != nil {
		return false, err
	}
	if extended {
		if check == nil && len(s) == 23 {
			sep := s[2]
			if (sep == ':' || sep == '-' || sep == '.') && s[5] == sep && s[8] == sep && s[11] == sep && s[14] == sep && s[17] == sep && s[20] == sep {
				if (textscan.HexDigit(s[0]) | textscan.HexDigit(s[1]) | textscan.HexDigit(s[3]) | textscan.HexDigit(s[4]) |
					textscan.HexDigit(s[6]) | textscan.HexDigit(s[7]) | textscan.HexDigit(s[9]) | textscan.HexDigit(s[10]) |
					textscan.HexDigit(s[12]) | textscan.HexDigit(s[13]) | textscan.HexDigit(s[15]) | textscan.HexDigit(s[16]) |
					textscan.HexDigit(s[18]) | textscan.HexDigit(s[19]) | textscan.HexDigit(s[21]) | textscan.HexDigit(s[22])) <= 15 {
					return true, nil
				}
			}
		}
		return mac8(s, check)
	}
	if check == nil && len(s) == 17 {
		sep := s[2]
		if (sep == ':' || sep == '-') && s[5] == sep && s[8] == sep && s[11] == sep && s[14] == sep {
			if (textscan.HexDigit(s[0]) | textscan.HexDigit(s[1]) | textscan.HexDigit(s[3]) | textscan.HexDigit(s[4]) |
				textscan.HexDigit(s[6]) | textscan.HexDigit(s[7]) | textscan.HexDigit(s[9]) | textscan.HexDigit(s[10]) |
				textscan.HexDigit(s[12]) | textscan.HexDigit(s[13]) | textscan.HexDigit(s[15]) | textscan.HexDigit(s[16])) <= 15 {
				return true, nil
			}
		}
	}
	// The colon and dash formats accept unpadded hexadecimal fields.
	// In grouped and unseparated forms, each field consumes at most
	// two characters. All six conversions skip leading whitespace.
	for _, format := range [...]struct {
		sep   byte
		group int
	}{
		{':', 1}, {'-', 1}, {':', 3}, {'-', 3}, {'-', 2}, {'.', 2}, {0, 6},
	} {
		if ok, err := mac6(s, format.sep, format.group, check); ok || err != nil {
			return ok, err
		}
	}
	return false, nil
}

func macSkipSpace(s string, check func() error) (string, error) {
	i := 0
	for i < len(s) && textscan.IsSpace(s[i]) {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return "", err
			}
		}
		i++
	}
	return s[i:], nil
}

func mac6(s string, sep byte, group int, check func() error) (bool, error) {
	for field := range 6 {
		if field != 0 && field%group == 0 {
			if len(s) == 0 || s[0] != sep {
				return false, nil
			}
			s = s[1:]
		}
		var err error
		if s, err = macSkipSpace(s, check); err != nil {
			return false, err
		}
		if s == "" {
			return false, nil
		}
		limit := len(s)
		if group != 1 {
			limit = min(limit, 2)
		}
		i := 0
		negative := s[0] == '-'
		if negative || s[0] == '+' {
			i++
		}
		if i+2 <= limit && s[i] == '0' && (s[i+1] == 'x' || s[i+1] == 'X') {
			i += 2
		}
		start := i
		// PostgreSQL uses unsigned hexadecimal conversions. Check for
		// overflow of the conversion before narrowing to an unsigned int.
		var n uint64
		for i < limit && textscan.HexDigit(s[i]) <= 15 {
			if check != nil && i > 0 && i%4096 == 0 {
				if err := check(); err != nil {
					return false, err
				}
			}
			if n>>60 != 0 {
				return false, nil
			}
			n = n<<4 | uint64(textscan.HexDigit(s[i]))
			i++
		}
		if i == start {
			return false, nil
		}
		if negative {
			n = -n
		}
		if uint32(n) > 255 {
			return false, nil
		}
		s = s[i:]
	}
	tail, err := macSkipSpace(s, check)
	return tail == "" && err == nil, err
}

func mac8(s string, check func() error) (bool, error) {
	var separator byte
	count := 0
	for len(s) >= 2 && !textscan.IsSpace(s[0]) {
		if count == 8 || textscan.HexDigit(s[0]) > 15 || textscan.HexDigit(s[1]) > 15 {
			return false, nil
		}
		s = s[2:]
		count++
		if len(s) > 0 && (s[0] == ':' || s[0] == '-' || s[0] == '.') {
			if separator != 0 && separator != s[0] {
				return false, nil
			}
			separator = s[0]
			s = s[1:]
		}
	}
	if count != 6 && count != 8 {
		return false, nil
	}
	// PostgreSQL 18 processes complete pairs only, ignoring one final
	// unmatched byte. Once whitespace starts, only whitespace may follow.
	if len(s) < 2 {
		return true, nil
	}
	tail, err := macSkipSpace(s, check)
	return tail == "" && err == nil, err
}
