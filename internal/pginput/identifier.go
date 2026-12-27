package pginput

import (
	"math"

	"github.com/thesyncim/vibedb/internal/textscan"
)

// LSN validates a PostgreSQL WAL location. Each half must have one to
// eight hexadecimal digits, without a prefix or surrounding whitespace.
func LSN(s string) bool {
	if len(s) < 3 || len(s) > 17 {
		return false
	}
	digits := 0
	slash := false
	for i := 0; i < len(s); i++ {
		if s[i] == '/' && !slash && digits > 0 {
			slash = true
			digits = 0
		} else if textscan.HexDigit(s[i]) <= 15 && digits < 8 {
			digits++
		} else {
			return false
		}
	}
	return slash && digits > 0
}

// OID validates oid or oidvector input. The vector parser repeatedly
// consumes numbers, so even adjacent signed values like "1-2" are valid.
func OID(s string, vector bool, check func() error) (bool, error) {
	seen := false
	for i := 0; ; {
		start, err := identifierSpace(s, i, check)
		if err != nil {
			return false, err
		}
		if start == len(s) {
			return seen || vector, nil
		}
		if seen && !vector {
			return false, nil
		}
		end, ok, err := identifierNumber(s, start, objectID, check)
		if !ok || err != nil {
			return false, err
		}
		i = end
		seen = true
	}
}

// TID validates a decimal block number and a 16-bit tuple offset.
// PostgreSQL starts at the first '(' or ',' and stops at the closing ')'.
func TID(s string, check func() error) (bool, error) {
	i := 0
	for i < len(s) && s[i] != '(' && s[i] != ',' {
		if s[i] == ')' {
			return false, nil
		}
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return false, err
			}
		}
		i++
	}
	for _, field := range [...]struct {
		kind  identifierKind
		delim byte
	}{{blockNumber, ','}, {tupleOffset, ')'}} {
		if i == len(s) {
			return false, nil
		}
		start, err := identifierSpace(s, i+1, check)
		if err != nil || start == len(s) {
			return false, err
		}
		end, ok, err := identifierNumber(s, start, field.kind, check)
		if err != nil || !ok || end == len(s) || s[end] != field.delim {
			return false, err
		}
		i = end
	}
	return true, nil
}

func identifierSpace(s string, i int, check func() error) (int, error) {
	for i < len(s) && textscan.IsSpace(s[i]) {
		if check != nil && i%4096 == 0 {
			if err := check(); err != nil {
				return 0, err
			}
		}
		i++
	}
	return i, nil
}

type identifierKind uint8

const (
	objectID identifierKind = iota
	blockNumber
	tupleOffset
)

// PostgreSQL reads unsigned longs and accepts either an unsigned 32-bit
// value or a sign-extended 32-bit value. OIDs use C base detection, while
// tuple IDs always use decimal. The caller has already skipped whitespace.
func identifierNumber(s string, i int, kind identifierKind, check func() error) (int, bool, error) {
	prefixStart := i
	negative := s[i] == '-'
	if negative || s[i] == '+' {
		i++
	}
	base := uint64(10)
	if kind == objectID && i < len(s) && s[i] == '0' {
		base = 8
		if i+1 < len(s) && (s[i+1] == 'x' || s[i+1] == 'X') {
			base = 16
			i += 2
		}
	}
	start := i
	var n uint64
	cutoff, remainder := uint64(math.MaxUint64)/base, uint64(math.MaxUint64)%base
	for i < len(s) {
		if check != nil && (i%4096 == 0 || i == start && i%4096 <= i-prefixStart) {
			if err := check(); err != nil {
				return 0, false, err
			}
		}
		d := uint64(textscan.HexDigit(s[i]))
		if d >= base {
			break
		}
		if n > cutoff || n == cutoff && d > remainder {
			return 0, false, nil
		}
		n = n*base + d
		i++
	}
	if negative {
		n = -n
	}
	ok := n <= math.MaxUint32 || int64(n) == int64(int32(n))
	if kind == tupleOffset {
		ok = n <= math.MaxUint16
	}
	return i, i != start && ok, nil
}
