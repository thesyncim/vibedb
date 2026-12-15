package pginput

import (
	"errors"
	"strings"
)

var (
	ErrIntegerSyntax = errors.New("invalid integer input")
	ErrIntegerRange  = errors.New("integer input out of range")
)

// Integer parses a PostgreSQL signed 16-, 32- or 64-bit integer. A leading
// zero alone never implies octal. Separators may follow an explicit base
// prefix or occur between digits. Accumulate unsigned for MinInt64.
func Integer(text string, bits int, check func() error) (int64, error) {
	s := trimSpace(text)
	neg := len(s) > 0 && s[0] == '-'
	if neg || len(s) > 0 && s[0] == '+' {
		s = s[1:]
	}
	base := uint64(10)
	if len(s) >= 2 && s[0] == '0' {
		switch s[1] {
		case 'x', 'X':
			base = 16
		case 'b', 'B':
			base = 2
		case 'o', 'O':
			base = 8
		}
		if base != 10 {
			s = strings.TrimPrefix(s[2:], "_")
		}
	}
	if len(s) == 0 || s[0] == '_' || s[len(s)-1] == '_' {
		return 0, ErrIntegerSyntax
	}
	maximum := uint64(1) << (bits - 1)
	if !neg {
		maximum--
	}
	cutoff, remainder := maximum/base, maximum%base
	var magnitude uint64
	for i := 0; i < len(s); i++ {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return 0, err
			}
		}
		c := s[i]
		var d uint64
		switch {
		case c >= '0' && c <= '9':
			d = uint64(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint64(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint64(c-'A') + 10
		case c == '_' && i > 0 && s[i-1] != '_':
			continue
		default:
			return 0, ErrIntegerSyntax
		}
		if d >= base {
			return 0, ErrIntegerSyntax
		}
		if magnitude > cutoff || magnitude == cutoff && d > remainder {
			return 0, ErrIntegerRange
		}
		magnitude = magnitude*base + d
	}
	n := int64(magnitude)
	if neg {
		n = -n
	}
	return n, nil
}
