package colwire

import (
	"math/bits"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Rows returns the batch's row count.
func (b *Batch) Rows() int { return b.rows }

// Cols returns the batch's column count.
func (b *Batch) Cols() int { return b.ncols }

// Compressed reports whether the batch body was LZ4-compressed on the wire
// (its borrowed cells then point into the Workspace, not the input buffer).
func (b *Batch) Compressed() bool { return b.compressed }

func (c *colState) isNull(row int) bool {
	if c.allNull {
		return true
	}
	return c.nulls != nil && c.nulls[row>>6]>>(uint(row)&63)&1 != 0
}

// dense maps a non-null row to its dense value index.
func (c *colState) dense(row int) int {
	if c.nulls == nil {
		return row
	}
	w := c.nulls[row>>6] | (^uint64(0) << (uint(row) & 63))
	return int(c.rank[row>>6]) + bits.OnesCount64(^w)
}

// IsNull reports whether (row, col) is SQL NULL. It panics on out-of-range
// indexes like a slice access.
func (b *Batch) IsNull(row, col int) bool {
	if uint(row) >= uint(b.rows) {
		panic("colwire: row out of range")
	}
	return b.cols[col].isNull(row)
}

func (v *vec) at(j int) query.Cell {
	switch v.mode {
	case modeConst:
		return v.cst
	case modeDict:
		return v.dict[v.codes[j]]
	case modeCells:
		return v.cells[j]
	}
	switch v.kind {
	case kindInt:
		return query.Int64Cell(v.ints[j])
	case kindFloat:
		return query.Float64Cell(v.floats[j])
	case kindBool:
		return query.BoolCell(bitGet(v.bits, j))
	case kindStr:
		return query.StringCell(byteview.String(v.data[v.offs[j]:v.offs[j+1]]))
	default: // kindJSON
		o0, o1 := v.offs[j], v.offs[j+1]
		return query.JSONValueCell(v.data[o0:o1:o1])
	}
}

func (c *colState) at(j int) query.Cell {
	if c.nchild == 1 {
		return c.child[0].at(j)
	}
	return c.child[c.tags[j]].at(int(c.idx[j]))
}

// Cell returns the cell at (row, col), borrowing the batch (see Batch).
func (b *Batch) Cell(row, col int) query.Cell {
	if uint(row) >= uint(b.rows) {
		panic("colwire: row out of range")
	}
	b.materialize()
	c := &b.cols[col]
	if c.isNull(row) {
		return query.NullCell()
	}
	return c.at(c.dense(row))
}

// CellOwned is Cell with variable-width bytes copied into arena.
func (b *Batch) CellOwned(row, col int, arena []byte) (query.Cell, []byte) {
	return query.OwnCellInto(arena, b.Cell(row, col))
}

// AppendJSON appends the JSON spelling of (row, col) — byte-identical to the
// source cell's AppendJSON — for consumers of the legacy JSON cell form.
func (b *Batch) AppendJSON(row, col int, dst []byte) []byte {
	if out, ok := b.appendLazyJSON(row, col, dst); ok {
		return out
	}
	cell := b.Cell(row, col)
	if text, ok := cell.Text(); ok && cell.Payload() == nil && !needsEscape(text) {
		dst = append(dst, '"')
		dst = append(dst, text...)
		return append(dst, '"')
	}
	return cell.AppendJSON(dst)
}

func needsEscape(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c == '"' || c == '\\' {
			return true
		}
	}
	return false
}

// DecodeColumn decodes column col into dst[:Rows()] (reusing dst's capacity)
// and returns it. Cells borrow the batch.
func (b *Batch) DecodeColumn(col int, dst []query.Cell) []query.Cell {
	b.materialize()
	dst = growCells(&dst, b.rows)
	b.cols[col].fill(dst, 0, 1, 0, b.rows)
	return dst
}

// rowTile is the row-major decode tile: a multiple of 64 so tiles start on
// null-bitmap word boundaries, small enough that a tile of a wide row stays
// in L1/L2 while every column writes into it.
const rowTile = 256

// DecodeRowMajor decodes the whole batch into dst[:Rows()*Cols()] in
// row-major order (cell (r, c) at r*Cols()+c), reusing dst's capacity. Cells
// borrow the batch.
func (b *Batch) DecodeRowMajor(dst []query.Cell) []query.Cell {
	b.materialize()
	n := b.rows * b.ncols
	dst = growCells(&dst, n)
	if b.ncols == 1 {
		b.cols[0].fill(dst, 0, 1, 0, b.rows)
		return dst
	}
	for r0 := 0; r0 < b.rows; r0 += rowTile {
		r1 := min(r0+rowTile, b.rows)
		for c := range b.cols {
			b.cols[c].fill(dst, r0*b.ncols+c, b.ncols, r0, r1)
		}
	}
	return dst
}

// DecodeRowMajorOwned is DecodeRowMajor with every variable-width value
// copied into arena, so the cells outlive the batch buffer and Workspace.
// It returns the cells and the grown arena.
func (b *Batch) DecodeRowMajorOwned(dst []query.Cell, arena []byte) ([]query.Cell, []byte) {
	dst = b.DecodeRowMajor(dst)
	for i := range dst {
		dst[i], arena = query.OwnCellInto(arena, dst[i])
	}
	return dst, arena
}

// fill writes rows [r0, r1) of the column to dst[k], dst[k+stride], ....
// r0 must be a multiple of 64. Each value shape has its own small loop.
func (c *colState) fill(dst []query.Cell, k, stride, r0, r1 int) {
	if c.allNull {
		fillNull(dst, k, stride, r1-r0)
		return
	}
	j := r0
	if c.nulls != nil {
		j = int(c.rank[r0>>6])
	}
	if c.nchild != 1 {
		c.fillMixed(dst, k, stride, r0, r1, j)
		return
	}
	v := &c.child[0]
	nulls := c.nulls
	switch v.mode {
	case modeConst:
		fillConst(dst, k, stride, r0, r1, nulls, v.cst)
	case modeDict:
		fillDict(dst, k, stride, r0, r1, j, nulls, v.dict, v.codes)
	case modeCells:
		fillDict(dst, k, stride, r0, r1, j, nulls, v.cells, nil)
	default:
		switch v.kind {
		case kindInt:
			fillInt(dst, k, stride, r0, r1, j, nulls, v.ints)
		case kindFloat:
			fillFloat(dst, k, stride, r0, r1, j, nulls, v.floats)
		case kindBool:
			fillBool(dst, k, stride, r0, r1, j, nulls, v.bits)
		case kindStr:
			fillStr(dst, k, stride, r0, r1, j, nulls, v.offs, v.data)
		default:
			fillJSON(dst, k, stride, r0, r1, j, nulls, v.offs, v.data)
		}
	}
}

func isNullRow(nulls []uint64, r int) bool { return nulls[r>>6]>>(uint(r)&63)&1 != 0 }

func fillNull(dst []query.Cell, k, stride, n int) {
	null := query.NullCell()
	for ; n > 0; n-- {
		dst[k] = null
		k += stride
	}
}

func fillConst(dst []query.Cell, k, stride, r0, r1 int, nulls []uint64, cst query.Cell) {
	null := query.NullCell()
	for r := r0; r < r1; r++ {
		if nulls != nil && isNullRow(nulls, r) {
			dst[k] = null
		} else {
			dst[k] = cst
		}
		k += stride
	}
}

// fillDict copies dict[codes[j]] (or dict[j] when codes is nil).
func fillDict(dst []query.Cell, k, stride, r0, r1, j int, nulls []uint64, dict []query.Cell, codes []int64) {
	if nulls == nil {
		if codes == nil {
			for _, c := range dict[j : j+r1-r0] {
				dst[k] = c
				k += stride
			}
			return
		}
		for _, code := range codes[j : j+r1-r0] {
			dst[k] = dict[code]
			k += stride
		}
		return
	}
	null := query.NullCell()
	for r := r0; r < r1; r++ {
		if isNullRow(nulls, r) {
			dst[k] = null
		} else if codes == nil {
			dst[k] = dict[j]
			j++
		} else {
			dst[k] = dict[codes[j]]
			j++
		}
		k += stride
	}
}

func fillInt(dst []query.Cell, k, stride, r0, r1, j int, nulls []uint64, ints []int64) {
	if nulls == nil {
		for _, x := range ints[j : j+r1-r0] {
			dst[k] = query.Int64Cell(x)
			k += stride
		}
		return
	}
	null := query.NullCell()
	for r := r0; r < r1; r++ {
		if isNullRow(nulls, r) {
			dst[k] = null
		} else {
			dst[k] = query.Int64Cell(ints[j])
			j++
		}
		k += stride
	}
}

func fillFloat(dst []query.Cell, k, stride, r0, r1, j int, nulls []uint64, fs []float64) {
	if nulls == nil {
		for _, x := range fs[j : j+r1-r0] {
			dst[k] = query.Float64Cell(x)
			k += stride
		}
		return
	}
	null := query.NullCell()
	for r := r0; r < r1; r++ {
		if isNullRow(nulls, r) {
			dst[k] = null
		} else {
			dst[k] = query.Float64Cell(fs[j])
			j++
		}
		k += stride
	}
}

func fillBool(dst []query.Cell, k, stride, r0, r1, j int, nulls []uint64, bm []byte) {
	t, f := query.BoolCell(true), query.BoolCell(false)
	null := query.NullCell()
	for r := r0; r < r1; r++ {
		if nulls != nil && isNullRow(nulls, r) {
			dst[k] = null
		} else {
			if bm[j>>3]>>(uint(j)&7)&1 != 0 {
				dst[k] = t
			} else {
				dst[k] = f
			}
			j++
		}
		k += stride
	}
}

func fillStr(dst []query.Cell, k, stride, r0, r1, j int, nulls []uint64, offs []uint32, data []byte) {
	if nulls == nil {
		o := offs[j : j+r1-r0+1]
		for i := 0; i+1 < len(o); i++ {
			dst[k] = query.StringCell(byteview.String(data[o[i]:o[i+1]]))
			k += stride
		}
		return
	}
	null := query.NullCell()
	for r := r0; r < r1; r++ {
		if isNullRow(nulls, r) {
			dst[k] = null
		} else {
			dst[k] = query.StringCell(byteview.String(data[offs[j]:offs[j+1]]))
			j++
		}
		k += stride
	}
}

func fillJSON(dst []query.Cell, k, stride, r0, r1, j int, nulls []uint64, offs []uint32, data []byte) {
	null := query.NullCell()
	for r := r0; r < r1; r++ {
		if nulls != nil && isNullRow(nulls, r) {
			dst[k] = null
		} else {
			o0, o1 := offs[j], offs[j+1]
			dst[k] = query.JSONValueCell(data[o0:o1:o1])
			j++
		}
		k += stride
	}
}

func (c *colState) fillMixed(dst []query.Cell, k, stride, r0, r1, j int) {
	nulls := c.nulls
	null := query.NullCell()
	tags, idx := c.tags, c.idx
	for r := r0; r < r1; r++ {
		if nulls != nil && isNullRow(nulls, r) {
			dst[k] = null
			k += stride
			continue
		}
		ch := &c.child[tags[j]]
		i := int(idx[j])
		j++
		switch {
		case ch.mode == modeConst:
			dst[k] = ch.cst
		case ch.mode == modeDict:
			dst[k] = ch.dict[ch.codes[i]]
		case ch.mode == modeCells:
			dst[k] = ch.cells[i]
		case ch.kind == kindInt:
			dst[k] = query.Int64Cell(ch.ints[i])
		case ch.kind == kindFloat:
			dst[k] = query.Float64Cell(ch.floats[i])
		case ch.kind == kindStr:
			dst[k] = query.StringCell(byteview.String(ch.data[ch.offs[i]:ch.offs[i+1]]))
		default:
			dst[k] = ch.at(i)
		}
		k += stride
	}
}
