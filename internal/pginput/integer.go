package pginput

import (
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/internal/textscan"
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
	// Fast path: short unseparated decimal values cannot overflow or hit the
	// 4096-byte cancellation checkpoint.
	if base == 10 && ((bits == 64 && len(s) <= 18) || (bits == 32 && len(s) <= 9) || (bits == 16 && len(s) <= 4)) {
		if check != nil {
			if err := check(); err != nil {
				return 0, err
			}
		}
		var mag uint64
		fastOK := true
		i := 0
		for len(s)-i >= 8 {
			chunk, ok := swarParse8Digits(loadU64LE(s, i))
			if !ok {
				fastOK = false
				break
			}
			mag = mag*100_000_000 + chunk
			i += 8
		}
		if fastOK && len(s)-i >= 4 {
			chunk, ok := swarParse4Digits(loadU32LE(s, i))
			if !ok {
				fastOK = false
			} else {
				mag = mag*10_000 + uint64(chunk)
				i += 4
			}
		}
		if fastOK {
			for ; i < len(s); i++ {
				d := s[i] - '0'
				if d > 9 {
					fastOK = false
					break
				}
				mag = mag*10 + uint64(d)
			}
		}
		if fastOK {
			n := int64(mag)
			if neg {
				return -n, nil
			}
			return n, nil
		}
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
		if c == '_' && i > 0 && s[i-1] != '_' {
			continue
		}
		d := uint64(textscan.HexDigit(c))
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
