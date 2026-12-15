package sql

import (
	"strconv"
	"strings"
)

// IntegerRangeError distinguishes PostgreSQL's 22003 from malformed input
// (22P02) without echoing the supplied value.
type IntegerRangeError struct{ ParseError }

func (e *IntegerRangeError) Unwrap() error    { return &e.ParseError }
func (e *IntegerRangeError) SQLState() string { return "22003" }

func integerType(head string) (int, string, ScalarCastHint) {
	switch {
	case equalFoldASCII(head, "int2"), equalFoldASCII(head, "smallint"):
		return 16, "smallint", ScalarCastHintInt2
	case equalFoldASCII(head, "int8"), equalFoldASCII(head, "bigint"):
		return 64, "bigint", ScalarCastHintInt8
	default:
		return 32, "integer", ScalarCastHintInt4
	}
}

// integerConstant normalizes PostgreSQL integer input once, before planning.
// A leading zero alone never implies octal. Separators may follow an explicit
// base prefix, or occur between digits. Accumulate unsigned for MinInt64.
func (p *Parser) integerConstant(head, literal token) (Operand, error) {
	bits, name, _ := integerType(head.text)
	invalid := func() (Operand, error) {
		return Operand{}, newInvalidTextRepresentationError(p.lx.src, literal.pos, name, "invalid input syntax for type "+name)
	}
	s := strings.Trim(literal.text, " \t\r\n\v\f")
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
		return invalid()
	}
	maximum := uint64(1) << (bits - 1)
	if !neg {
		maximum--
	}
	cutoff, remainder := maximum/base, maximum%base
	var magnitude uint64
	for i := 0; i < len(s); i++ {
		if p.cancel != nil && i%parserCancelByteInterval == 0 {
			if err := p.checkCancellation(); err != nil {
				return Operand{}, err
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
			return invalid()
		}
		if d >= base {
			return invalid()
		}
		if magnitude > cutoff || magnitude == cutoff && d > remainder {
			return Operand{}, &IntegerRangeError{parseErrorAt(p.lx.src, literal.pos, "value out of range for type "+name)}
		}
		magnitude = magnitude*base + d
	}
	n := int64(magnitude)
	if neg {
		n = -n
	}
	var buf [20]byte
	return Operand{Kind: OperandNumber, Text: p.intern(strconv.AppendInt(buf[:0], n, 10)), Pos: literal.pos}, nil
}
