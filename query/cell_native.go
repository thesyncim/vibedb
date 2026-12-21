package query

import (
	"errors"
	"math"
)

// Native cell constructors build a Cell from an already-decoded value without
// any JSON parsing. They exist for binary transports (internal/colwire) that
// carry typed vectors instead of JSON text. Each constructor yields a cell whose
// Kind and AppendJSON output equal those of the cell ParseJSONCell would build
// from the value's canonical JSON spelling. Cells without a retained spelling
// report a nil Payload, exactly like engine-computed integers, floats, and
// strings; consumers that need JSON bytes must use AppendJSON.

// Int64Cell returns an integer number cell. AppendJSON emits
// strconv.FormatInt(v, 10).
func Int64Cell(v int64) Cell {
	return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(v)}
}

// Float64Cell returns a non-integer number cell holding f. AppendJSON emits
// strconv.FormatFloat(f, 'g', -1, 64).
func Float64Cell(f float64) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(f)}
}

// BoolCell returns a boolean cell.
func BoolCell(b bool) Cell {
	if b {
		return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
	}
	return Cell{kind: TypeBool, raw: falseBytes}
}

// StringCell returns a string cell that borrows text. AppendJSON emits the
// package's canonical JSON escaping of text (quotes, \" \\ \n \r \t, and
// \u00XX for other control bytes; everything else verbatim). The caller keeps
// text's backing memory immutable for the cell's lifetime.
func StringCell(text string) Cell {
	return Cell{kind: TypeString, text: text}
}

// JSONValueCell returns a JSON object/array cell that borrows raw. raw must be
// one valid JSON object or array; it is not validated here.
func JSONValueCell(raw []byte) Cell {
	return Cell{kind: TypeJSON, raw: raw}
}

var errNotNumber = errors.New("query: invalid JSON number cell")

// NumberTextCell returns a number cell that keeps raw as its exact spelling
// (for example "1.50", "1e2", or an integer beyond int64). It classifies raw
// exactly as ParseJSONCell does and rejects anything that is not a single JSON
// number. The cell borrows raw.
func NumberTextCell(raw []byte) (Cell, error) {
	if len(raw) == 0 || !(raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9')) {
		return Cell{}, errNotNumber
	}
	c, err := ParseJSONCell(raw)
	if err != nil || c.kind != TypeNumber {
		return Cell{}, errNotNumber
	}
	return c, nil
}

// NumberRepr says which in-memory form a TypeNumber cell uses.
type NumberRepr uint8

const (
	// NumberNone is reported for a cell that is not a number.
	NumberNone NumberRepr = iota
	// NumberInteger is an int64 word ([Cell.Int64] succeeds). The cell may
	// also retain a source spelling in Payload, which need not be canonical.
	NumberInteger
	// NumberFloat is a float64 word ([Cell.Float64] reads it directly). The
	// cell may retain a source spelling in Payload.
	NumberFloat
	// NumberExact is a number kept only as its exact spelling in Payload.
	NumberExact
)

// NumberRepr reports the cell's numeric representation without parsing.
func (c Cell) NumberRepr() NumberRepr {
	if c.kind != TypeNumber {
		return NumberNone
	}
	switch {
	case c.flag&cellInteger != 0:
		return NumberInteger
	case c.flag&cellNumberRaw != 0:
		return NumberExact
	default:
		return NumberFloat
	}
}

// NumberWord returns the raw 64-bit value word of an integer or float cell:
// the int64 two's complement bits for NumberInteger and the IEEE-754 bits for
// NumberFloat. It is meaningless for other cells.
func (c Cell) NumberWord() uint64 { return c.word }
