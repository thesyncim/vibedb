package pginput

import (
	"encoding/binary"
	"slices"
	"strings"
)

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
		if hex {
			rem := len(s) - i
			if check != nil && checkpoint-i < rem {
				rem = checkpoint - i
			}
			if rem >= 16 {
				even := rem &^ 1
				if allHexASCII(s[i : i+even]) {
					i += even
					continue
				}
			}
			c := s[i]
			i++
			switch c {
			case ' ', '\t', '\r', '\n':
				continue
			}
			if hexValue[c] == 0 || i == len(s) || hexValue[s[i]] == 0 {
				return false, nil
			}
			i++
		} else {
			rem := len(s) - i
			if check != nil && checkpoint-i < rem {
				rem = checkpoint - i
			}
			if next := strings.IndexByte(s[i:i+rem], '\\'); next < 0 {
				i += rem
				continue
			} else if next > 0 {
				i += next
				continue
			}
			i++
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
	if check == nil {
		if hex {
			return allHexASCII(s), nil
		}
		return allBits01(s), nil
	}
	for i := 0; i < len(s); {
		if err := check(); err != nil {
			return false, err
		}
		end := min(i+4096, len(s))
		if hex && !allHexASCII(s[i:end]) || !hex && !allBits01(s[i:end]) {
			return false, nil
		}
		i = end
	}
	return true, nil
}

var (
	// ErrByteaHexDigit is invalid_parameter_value (22023), as PostgreSQL
	// reports a non-hex character in \x input.
	ErrByteaHexDigit = &Error{"22023", "invalid hexadecimal digit"}
	// ErrByteaHexOdd is invalid_parameter_value (22023).
	ErrByteaHexOdd = &Error{"22023", "invalid hexadecimal data: odd number of digits"}
	// ErrByteaSyntax is invalid_text_representation (22P02) for a bad
	// escape-format backslash sequence.
	ErrByteaSyntax = &Error{"22P02", "invalid input syntax for type bytea"}
)

const lowerHex = "0123456789abcdef"

const hexPairTable = "" +
	"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f" +
	"202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f" +
	"404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f" +
	"606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f" +
	"808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f" +
	"a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf" +
	"c0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedf" +
	"e0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"

var hexPairU16 = func() (t [256]uint16) {
	for i := range 256 {
		t[i] = uint16(lowerHex[i>>4]) | uint16(lowerHex[i&0x0f])<<8
	}
	return t
}()

// AppendByteaHex decodes PostgreSQL bytea text input, hex (\x pairs, with
// whitespace allowed between pairs) or escape format (\\ and \ooo octal
// escapes, every other byte literal), and appends the canonical output form:
// \x followed by lowercase hex pairs.
func AppendByteaHex(dst []byte, s string) ([]byte, error) {
	dst = append(dst, '\\', 'x')
	if len(s) >= 2 && s[0] == '\\' && s[1] == 'x' {
		body := s[2:]
		if len(body)&1 == 0 {
			pos := len(dst)
			if cap(dst)-pos < len(body) {
				dst = slices.Grow(dst, len(body))
			}
			out := dst[pos : pos+len(body)]
			i := 0
			ok := true
			for len(body)-i >= 32 {
				w0 := loadU64LE(body, i)
				w1 := loadU64LE(body, i+8)
				w2 := loadU64LE(body, i+16)
				w3 := loadU64LE(body, i+24)
				m := swarHexValidMask(w0) & swarHexValidMask(w1) & swarHexValidMask(w2) & swarHexValidMask(w3)
				if m&swarHighs != swarHighs {
					ok = false
					break
				}
				// For valid ASCII hex, bit 5 is already set on '0'..'9' and
				// setting it folds 'A'..'F' to 'a'..'f'.
				const fold = 0x2020202020202020
				ow := out[i : i+32 : i+32]
				binary.LittleEndian.PutUint64(ow[0:8], w0|fold)
				binary.LittleEndian.PutUint64(ow[8:16], w1|fold)
				binary.LittleEndian.PutUint64(ow[16:24], w2|fold)
				binary.LittleEndian.PutUint64(ow[24:32], w3|fold)
				i += 32
			}
			if ok {
				for len(body)-i >= 8 {
					w := loadU64LE(body, i)
					if swarHexValidMask(w)&swarHighs != swarHighs {
						ok = false
						break
					}
					binary.LittleEndian.PutUint64(out[i:], w|0x2020202020202020)
					i += 8
				}
			}
			if ok {
				for ; i < len(body); i++ {
					if hexValue[body[i]] == 0 {
						ok = false
						break
					}
					out[i] = body[i] | 0x20
				}
			}
			if ok {
				return dst[:pos+len(body)], nil
			}
			dst = dst[:pos]
		}
		for i := 0; i < len(body); {
			c := body[i]
			if isSpace(c) {
				i++
				continue
			}
			hi := hexValue[c]
			if hi == 0 {
				return dst, ErrByteaHexDigit
			}
			if i+1 == len(body) {
				return dst, ErrByteaHexOdd
			}
			lo := hexValue[body[i+1]]
			if lo == 0 {
				return dst, ErrByteaHexDigit
			}
			dst = append(dst, lowerHex[hi-1], lowerHex[lo-1])
			i += 2
		}
		return dst, nil
	}
	pos := len(dst)
	if len(s) > (cap(dst)-pos)/2 {
		grow := 4096
		if len(s) < 2048 {
			grow = len(s) * 2
		}
		dst = slices.Grow(dst, grow)
	}
	out := dst[:cap(dst)]
	for i := 0; i < len(s); {
		if pos+2 > len(out) {
			rem := len(s) - i
			grow := 4096
			if rem < 2048 {
				grow = rem * 2
			}
			dst = slices.Grow(out[:pos], grow)
			out = dst[:cap(dst)]
		}
		b := s[i]
		if b == '\\' {
			switch {
			case i+1 < len(s) && s[i+1] == '\\':
				b = '\\'
				i += 2
			case i+3 < len(s) && s[i+1] >= '0' && s[i+1] <= '3' &&
				s[i+2] >= '0' && s[i+2] <= '7' && s[i+3] >= '0' && s[i+3] <= '7':
				b = (s[i+1]-'0')<<6 | (s[i+2]-'0')<<3 | (s[i+3] - '0')
				i += 4
			default:
				return out[:pos], ErrByteaSyntax
			}
		} else {
			i++
		}
		binary.LittleEndian.PutUint16(out[pos:], hexPairU16[b])
		pos += 2
	}
	return out[:pos], nil
}
