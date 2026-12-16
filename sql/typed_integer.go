package sql

import (
	"strconv"

	"github.com/thesyncim/vibedb/internal/pginput"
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
func (p *Parser) integerConstant(head, literal token) (Operand, error) {
	bits, name, _ := integerType(head.text)
	var check func() error
	if p.cancel != nil {
		check = p.checkCancellation
	}
	n, err := pginput.Integer(literal.text, bits, check)
	switch err {
	case pginput.ErrIntegerSyntax:
		return Operand{}, newInvalidTextRepresentationError(p.lx.src, literal.pos, name, "invalid input syntax for type "+name)
	case pginput.ErrIntegerRange:
		return Operand{}, &IntegerRangeError{parseErrorAt(p.lx.src, literal.pos, "value out of range for type "+name)}
	case nil:
	default:
		return Operand{}, err
	}
	var buf [20]byte
	return Operand{Kind: OperandNumber, Text: p.intern(strconv.AppendInt(buf[:0], n, 10)), Pos: literal.pos}, nil
}
