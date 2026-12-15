package pginput

import "strings"

// Bytea accepts either hex pairs or the legacy format with doubled
// backslashes and three-digit octal escapes. No decoded buffer is needed.
func Bytea(s string, check func() error) (bool, error) {
	hex := strings.HasPrefix(s, `\x`)
	if hex {
		s = s[2:]
	}
	for i, checkpoint := 0, 0; i < len(s); {
		if check != nil && i >= checkpoint {
			if err := check(); err != nil {
				return false, err
			}
			checkpoint = i + 4096
		}
		c := s[i]
		i++
		if hex {
			switch c {
			case ' ', '\t', '\r', '\n':
				continue
			}
			if hexValue[c] == 0 || i == len(s) || hexValue[s[i]] == 0 {
				return false, nil
			}
			i++
		} else if c == '\\' {
			if i < len(s) && s[i] == '\\' {
				i++
				continue
			}
			if len(s)-i < 3 || s[i]-'0' > 3 || s[i+1]-'0' > 7 || s[i+2]-'0' > 7 {
				return false, nil
			}
			i += 3
		}
	}
	return true, nil
}

// BitString validates bit and varbit values. A zero width denotes a
// catalog type without a length modifier. A hex digit occupies four bits.
func BitString(s string, width int, varying bool, check func() error) (bool, error) {
	hex := false
	if len(s) > 0 {
		switch s[0] {
		case 'x', 'X':
			hex = true
			s = s[1:]
		case 'b', 'B':
			s = s[1:]
		}
	}
	n := int64(len(s))
	if hex {
		n *= 4
	}
	if n > 1<<31-1 || width != 0 && (n > int64(width) || !varying && n != int64(width)) {
		return false, nil
	}
	for i := 0; i < len(s); i++ {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return false, err
			}
		}
		if hex && hexValue[s[i]] == 0 || !hex && s[i]-'0' > 1 {
			return false, nil
		}
	}
	return true, nil
}
