package query

import (
	"math"

	ext "github.com/thesyncim/vibedb-ext"
)

type batchInputTypeError ext.Kind

func (k batchInputTypeError) Error() string {
	return ErrScalarType.Error() + ": expected " + ext.Kind(k).String() + " input"
}

func (batchInputTypeError) Unwrap() error { return ErrScalarType }

// packBatchInput borrows src and the current chunk of selected row indexes
// only for this call. The column owns its typed storage across evaluations.
// Dispatch once per column. Dense input starts at start and selected indexes
// are absolute.
func packBatchInput(c *ext.BatchColumn, kind ext.Kind, src []Cell, start, n int, sel []int) error {
	if sel == nil {
		src = src[start : start+n]
	} else {
		sel = sel[:n]
	}
	c.Kind, c.Broadcast = kind, false
	c.Nulls = c.Nulls[:0]
	switch kind {
	case ext.KindInt64:
		dst := resizeSlice(c.Int64, n)
		c.Int64 = dst
		for i := range dst {
			cell := batchInputCell(src, sel, i)
			v, ok := CellInt64(cell)
			if !ok {
				if cell.kind == TypeNull {
					setBatchInputNull(c, n, i)
					dst[i] = 0
					continue
				}
				if cell.kind != TypeNumber {
					return batchInputTypeError(kind)
				}
				if v, ok = parseExactInt64JSON(cell.raw); !ok {
					return batchInputTypeError(kind)
				}
			}
			dst[i] = v
		}
	case ext.KindFloat64:
		dst := resizeSlice(c.Float64, n)
		c.Float64 = dst
		for i := range dst {
			cell := batchInputCell(src, sel, i)
			v, ok := CellFloat64(cell)
			if !ok {
				if cell.kind != TypeNull {
					return batchInputTypeError(kind)
				}
				setBatchInputNull(c, n, i)
			}
			dst[i] = v
		}
	case ext.KindBool:
		dst := resizeSlice(c.Bool, n)
		c.Bool = dst
		for i := range dst {
			cell := batchInputCell(src, sel, i)
			v, ok := CellBool(cell)
			if !ok {
				if cell.kind != TypeNull {
					return batchInputTypeError(kind)
				}
				setBatchInputNull(c, n, i)
			}
			dst[i] = v
		}
	case ext.KindText:
		data := c.Bytes[:0]
		c.Offsets = resizeSlice(c.Offsets, n+1)
		c.Offsets[0] = 0
		ends := c.Offsets[1:]
		for i := range ends {
			cell := batchInputCell(src, sel, i)
			if cell.kind == TypeNull {
				setBatchInputNull(c, n, i)
			} else {
				if cell.kind != TypeString || len(cell.text) > math.MaxInt32-len(data) {
					c.Bytes = data[:0]
					return batchInputTypeError(kind)
				}
				data = append(data, cell.text...)
			}
			ends[i] = int32(len(data))
		}
		c.Bytes = data
	default:
		return batchInputTypeError(kind)
	}
	return nil
}

func batchInputCell(src []Cell, sel []int, i int) *Cell {
	if sel != nil {
		i = sel[i]
	}
	return &src[i]
}

// Keep the null-free representation empty. Allocate or clear the flags only
// on the first NULL in a chunk.
func setBatchInputNull(c *ext.BatchColumn, n, i int) {
	if len(c.Nulls) == 0 {
		c.Nulls = resizeSlice(c.Nulls, n)
		clear(c.Nulls)
	}
	c.Nulls[i] = true
}
