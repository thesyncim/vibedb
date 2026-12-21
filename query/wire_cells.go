package query

import (
	"math"

	"github.com/thesyncim/vibejson/x/byteview"
)

// Constructors for cells a columnar wire decoder rebuilds without reparsing
// JSON. Each returns the cell ParseJSONCell would return for the value's
// canonical spelling; the borrowed byte arguments must stay immutable for the
// cell's lifetime.

// BoolCell returns a boolean cell.
func BoolCell(v bool) Cell {
	if v {
		return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
	}
	return Cell{kind: TypeBool, raw: falseBytes}
}

// Int64Cell returns a native integer cell. It has no payload; AppendJSON
// spells it in canonical decimal.
func Int64Cell(v int64) Cell {
	return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(v)}
}

// FloatSpellingCell returns a non-integer number cell whose JSON spelling is
// raw and whose value is f. The caller guarantees f is raw's float64 value.
func FloatSpellingCell(f float64, raw []byte) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(f), raw: raw}
}

// QuotedStringCell returns a string cell whose JSON spelling is raw: a double
// quote, content with no escape sequence, and a double quote.
func QuotedStringCell(raw []byte) Cell {
	return Cell{kind: TypeString, text: byteview.String(raw[1 : len(raw)-1]), raw: raw}
}

// JSONValueCell returns an object or array cell whose JSON spelling is raw.
func JSONValueCell(raw []byte) Cell {
	return Cell{kind: TypeJSON, raw: raw}
}

// CleanSpelling returns a string cell's JSON spelling and true when its
// content is exactly the bytes between the spelling's quotes, i.e. the
// spelling has no escape sequence.
func (c Cell) CleanSpelling() ([]byte, bool) {
	if cellTextAliasesRaw(c) {
		return c.raw, true
	}
	return nil, false
}
