package query

import (
	"bytes"
	"cmp"
	"math"
	"strings"

	"github.com/thesyncim/vibedb/internal/filterterm"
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

// CleanStringSpelling is [Cell.CleanSpelling] for a loop over borrowed cells:
// it returns nil unless c is a string whose spelling has no escape sequence.
// It may also return nil for an empty string.
func CleanStringSpelling(c *Cell) []byte {
	if c.kind != TypeString || len(c.raw) < 2 || len(c.text) != len(c.raw)-2 ||
		c.raw[0] != '"' {
		return nil
	}
	view := byteview.Bytes(c.text)
	if len(view) == 0 || &view[0] != &c.raw[1] {
		return nil
	}
	return c.raw
}

// CellPayloadSize is the length of c's JSON spelling, or 8 for an integer,
// whether or not c carries its spelling: a cell and the copy of it that crossed
// the wire have the same size.
func CellPayloadSize(c *Cell) int {
	switch {
	case c.flag&cellInteger != 0:
		return 8
	case c.raw != nil:
		return len(c.raw)
	case c.kind == TypeString:
		return len(c.text) + 2
	default:
		return 8
	}
}

// CompareCells returns the sign of a - b under the order ORDER BY uses across
// types: null, boolean, number, string, then objects and arrays. Numbers
// compare by exact value, strings by content, objects and arrays by spelling.
func CompareCells(a, b *Cell) int {
	if a.kind != b.kind {
		return cmp.Compare(cellRank(a.kind), cellRank(b.kind))
	}
	switch a.kind {
	case TypeNull:
		return 0
	case TypeNumber:
		if a.flag&b.flag&cellInteger != 0 {
			return cmp.Compare(int64(a.word), int64(b.word))
		}
		if (a.flag|b.flag)&cellNumberRaw == 0 {
			// Rounding to float64 keeps the order of numbers, so only equal
			// floats need the exact spellings.
			x, _ := a.Float64()
			y, _ := b.Float64()
			if x != y {
				return cmp.Compare(x, y)
			}
		}
		if a.raw != nil && b.raw != nil {
			return filterterm.CompareValidatedJSONNumbers(a.raw, b.raw)
		}
	case TypeString:
		return strings.Compare(a.text, b.text)
	case TypeJSON:
		return bytes.Compare(a.raw, b.raw)
	}
	return compareExtAggCells(*a, *b)
}

func cellRank(kind ValueType) int {
	switch kind {
	case TypeNull:
		return 0
	case TypeBool:
		return 1
	case TypeNumber:
		return 2
	case TypeString:
		return 3
	default:
		return 4
	}
}

// NextRun advances c over up to limit surviving rows that are contiguous in
// the result and returns their number, zero at the end. RunCells reads them.
func (c *Cursor) NextRun(limit int, cancel *CancelFlag) (int, error) {
	next, err := c.NextWithCancel(cancel)
	if err != nil || !next {
		return 0, err
	}
	n := 1
	if c.st == nil || !c.st.having.active {
		more := min(limit-1, c.res.RowCount-c.row)
		if c.left >= 0 {
			more = min(more, c.left)
			c.left -= max(more, 0)
		}
		if more > 0 {
			c.row += more
			n += more
		}
		return n, nil
	}
	for n < limit && c.left != 0 && c.row < c.res.RowCount {
		if !c.st.having.keep(c.res, c.row) {
			break
		}
		c.row++
		n++
		if c.left > 0 {
			c.left--
		}
	}
	return n, nil
}

// Unread steps c back over the last n rows of the run NextRun just returned.
func (c *Cursor) Unread(n int) {
	c.row -= n
	if c.left >= 0 {
		c.left += n
	}
}

// RunCells borrows output column col of the n rows NextRun just returned.
func (c *Cursor) RunCells(col, n int) []Cell {
	return c.res.Columns[col].Cells[c.cur : c.cur+n]
}

// Exhausted reports that no row follows the one the cursor is on, without
// evaluating a pending HAVING: it may report false before the last row.
func (c *Cursor) Exhausted() bool { return c.left == 0 || c.row >= c.res.RowCount }
