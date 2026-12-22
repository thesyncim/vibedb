package query

import (
	"math"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
)

// Accessors for loops over borrowed cells, such as the ones [Cursor.RunCells]
// returns. They read through the pointer: the methods of Cell take a value,
// and each call copies the whole cell.

// CellKind is [Cell.Kind].
func CellKind(c *Cell) ValueType { return c.kind }

// CellPayload is [Cell.Payload].
func CellPayload(c *Cell) []byte { return c.raw }

// CellInt64 is [Cell.Int64].
func CellInt64(c *Cell) (int64, bool) {
	return int64(c.word), c.kind == TypeNumber && c.flag&cellInteger != 0
}

// CellBool is [Cell.Bool].
func CellBool(c *Cell) (value, ok bool) { return c.flag&cellTrue != 0, c.kind == TypeBool }

// CellText is [Cell.TextBytes].
func CellText(c *Cell) ([]byte, bool) {
	return byteview.Bytes(c.text), c.kind == TypeString
}

// CellFloat64 is [Cell.Float64].
func CellFloat64(c *Cell) (float64, bool) {
	switch {
	case c.kind != TypeNumber:
		return 0, false
	case c.flag&cellInteger != 0:
		return float64(int64(c.word)), true
	case c.flag&cellNumberRaw != 0:
		f, err := strconv.ParseFloat(byteview.String(c.raw), 64)
		return f, err == nil
	}
	return math.Float64frombits(c.word), true
}

// Width returns the number of columns [Cursor.RunCells] can read.
func (c *Cursor) Width() int {
	if c.res == nil {
		return 0
	}
	return len(c.res.Columns)
}
