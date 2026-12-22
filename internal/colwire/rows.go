package colwire

import (
	"encoding/binary"
	"hash/crc32"
	"slices"

	"github.com/thesyncim/vibedb/query"
)

// Rows is a result held by column. The zero value is an empty result of no
// columns. Copying a Rows shares its cells; a full slice expression keeps an
// append to one copy out of the others.
type Rows struct {
	n    int
	cols [][]query.Cell
}

// NewRows returns an empty result of columns columns with room for capacity
// rows.
func NewRows(columns, capacity int) Rows {
	rows := Rows{cols: make([][]query.Cell, columns)}
	if capacity > 0 {
		rows.allocate(capacity)
	}
	return rows
}

// allocate gives every column of an empty result room for capacity rows, in
// one block. A column that outgrows its part moves to storage of its own.
func (r *Rows) allocate(capacity int) {
	cells := make([]query.Cell, len(r.cols)*capacity)
	for c := range r.cols {
		r.cols[c] = cells[c*capacity : c*capacity : (c+1)*capacity]
	}
}

// RowsOf returns a result of the given rows, which must have equal lengths.
func RowsOf(rows ...[]query.Cell) Rows {
	if len(rows) == 0 {
		return Rows{}
	}
	out := NewRows(len(rows[0]), len(rows))
	for _, row := range rows {
		out.AppendRow(row...)
	}
	return out
}

// Len reports the number of rows.
func (r *Rows) Len() int { return r.n }

// Columns reports the number of columns.
func (r *Rows) Columns() int { return len(r.cols) }

// Column borrows column c, one cell per row. An empty result may not know its
// columns, so it returns nil for every one.
func (r *Rows) Column(c int) []query.Cell {
	if r.n == 0 {
		return nil
	}
	return r.cols[c][:r.n:r.n]
}

// Cell returns the cell of one row and column.
func (r *Rows) Cell(row, column int) query.Cell { return r.cols[column][row] }

// Row appends the cells of one row to dst.
func (r *Rows) Row(dst []query.Cell, row int) []query.Cell {
	for c := range r.cols {
		dst = append(dst, r.cols[c][row])
	}
	return dst
}

// Reset empties r for a result of columns columns. It drops every cell
// reference and keeps the storage.
func (r *Rows) Reset(columns int) {
	all := r.cols[:cap(r.cols)]
	for c := range all {
		clear(all[c])
		all[c] = all[c][:0]
	}
	if cap(r.cols) < columns {
		r.cols = append(all, make([][]query.Cell, columns-len(all))...)
	}
	r.cols, r.n = r.cols[:columns], 0
}

// AppendRow adds one row. A result without columns takes its width from the
// first row.
func (r *Rows) AppendRow(row ...query.Cell) {
	if r.n == 0 && len(r.cols) == 0 {
		r.cols = make([][]query.Cell, len(row))
	}
	_ = row[:len(r.cols)]
	for c := range r.cols {
		r.cols[c] = append(r.cols[c], row[c])
	}
	r.n++
}

// AppendRange adds rows [from, to) of src, which must have as many columns. A
// result without columns takes its width from src.
func (r *Rows) AppendRange(src *Rows, from, to int) {
	if from == to {
		return
	}
	if r.n == 0 && len(r.cols) == 0 {
		*r = NewRows(len(src.cols), to-from)
	}
	_ = src.cols[:len(r.cols)]
	for c := range r.cols {
		r.cols[c] = append(r.cols[c], src.cols[c][from:to]...)
	}
	r.n += to - from
}

// Slice returns rows [from, to), sharing r's cells.
func (r *Rows) Slice(from, to int) Rows {
	out := Rows{n: to - from, cols: make([][]query.Cell, len(r.cols))}
	for c := range r.cols {
		out.cols[c] = r.cols[c][from:to:to]
	}
	return out
}

// Select returns the rows at the given positions, in their order.
func (r *Rows) Select(positions []int) Rows {
	out := NewRows(len(r.cols), len(positions))
	for c := range r.cols {
		src, dst := r.cols[c], out.cols[c]
		for _, at := range positions {
			dst = append(dst, src[at])
		}
		out.cols[c] = dst
	}
	out.n = len(positions)
	return out
}

// SetColumn replaces column c, or adds it when c is the column count. cells
// must hold one cell per row.
func (r *Rows) SetColumn(c int, cells []query.Cell) {
	if len(r.cols) == 0 {
		r.n = len(cells)
	}
	_ = cells[:r.n]
	if c == len(r.cols) {
		r.cols = append(slices.Clip(r.cols), cells)
		return
	}
	r.cols[c] = cells
}

// DropColumn returns r without column c, sharing the other columns.
func (r *Rows) DropColumn(c int) Rows {
	return Rows{n: r.n, cols: slices.Delete(slices.Clone(r.cols), c, c+1)}
}

// Head returns the first columns columns of r, sharing them.
func (r *Rows) Head(columns int) Rows {
	return Rows{n: r.n, cols: r.cols[:columns:columns]}
}

// Clone returns a result that owns every byte its cells refer to.
func (r *Rows) Clone() Rows {
	size := int64(0)
	for c := range r.cols {
		for i := range r.cols[c][:r.n] {
			size += query.OwnedCellBytes(r.cols[c][i])
		}
	}
	arena := make([]byte, 0, size)
	out := NewRows(len(r.cols), r.n)
	for c := range r.cols {
		dst := out.cols[c][:r.n]
		for i := range dst {
			dst[i], arena = query.OwnCellInto(arena, r.cols[c][i])
		}
		out.cols[c] = dst
	}
	out.n = r.n
	return out
}

// PayloadBytes estimates the JSON text of the rows, taking eight bytes for an
// integer.
func (r *Rows) PayloadBytes() uint64 { return r.payloadRange(0, r.n) }

func (r *Rows) payloadRange(from, to int) uint64 {
	total := 0
	for c := range r.cols {
		cells := r.cols[c][from:to]
		for i := range cells {
			total += query.CellPayloadSize(&cells[i])
		}
	}
	return uint64(total)
}

// Fit returns how many rows from position from on have payloads that add up to
// at most limit bytes, and those bytes.
func (r *Rows) Fit(from, limit int) (rows, size int) {
	for at := from; at < r.n; at++ {
		row := 0
		for c := range r.cols {
			row += query.CellPayloadSize(&r.cols[c][at])
		}
		if row > limit-size {
			break
		}
		size += row
		rows++
	}
	return rows, size
}

// SetRun makes r the n rows cursor's NextRun just returned, borrowing them.
func (r *Rows) SetRun(cursor *query.Cursor, columns, n int) {
	if cap(r.cols) < columns {
		r.cols = make([][]query.Cell, columns)
	}
	r.cols, r.n = r.cols[:columns], n
	for c := range r.cols {
		r.cols[c] = cursor.RunCells(c, n)
	}
}

// DecodeLimits bounds what one untrusted stream may decode to.
type DecodeLimits struct {
	Columns int // exact column count of every batch
	Rows    int // total rows
	Cells   int // total cells, a bound on memory that constant columns would escape
	Bytes   int // decoded vectors and texts
}

// DecodeRows reads a whole stream into rows, replacing its contents. The cells
// borrow stream and the decoder's text buffers: they stay valid while stream is
// unchanged, until the decoder is used again or, after Detach, for good.
func (d *Decoder) DecodeRows(rows *Rows, stream []byte, limits DecodeLimits) error {
	rows.Reset(limits.Columns)
	total, err := streamRows(stream, limits)
	if err != nil {
		return err
	}
	for c := range rows.cols {
		if cap(rows.cols[c]) < total {
			rows.allocate(total)
			break
		}
	}
	for c := range rows.cols {
		rows.cols[c] = rows.cols[c][:total]
	}
	d.MaxBytes = limits.Bytes
	d.arena, d.text, d.spent = d.arena[:0], d.text[:0], 0
	for len(stream) != 0 {
		end := batchHeader + int(binary.LittleEndian.Uint32(stream))
		if err := d.decodeRowBatch(rows, stream[batchHeader:end:end]); err != nil {
			rows.Reset(limits.Columns)
			d.fail()
			return err
		}
		stream = stream[end:]
	}
	return nil
}

func (d *Decoder) decodeRowBatch(rows *Rows, body []byte) error {
	if len(body) != 0 && body[0] == 1 && d.decodeRow(rows, body) {
		return nil
	}
	if err := d.decodeBody(body); err != nil {
		return err
	}
	for c := range d.cols {
		if err := d.buildCells(&d.cols[c], rows.cols[c][rows.n:rows.n+d.rows]); err != nil {
			return err
		}
	}
	rows.n += d.rows
	return nil
}

// Detach gives up the text buffers that decoded cells may borrow, so the
// decoder can serve another stream while they live. It also releases the
// last batch.
func (d *Decoder) Detach() {
	d.Release()
	d.arena, d.text = nil, nil
}

// streamRows checks the frame and the checksum of every batch in stream and
// returns their total rows, which size the result before any value is read.
func streamRows(stream []byte, limits DecodeLimits) (int, error) {
	if len(stream) == 0 {
		return 0, ErrCorrupt
	}
	total := 0
	for len(stream) != 0 {
		if len(stream) < batchHeader {
			return 0, ErrCorrupt
		}
		size := binary.LittleEndian.Uint32(stream)
		if uint64(size) > uint64(len(stream)-batchHeader) {
			return 0, ErrCorrupt
		}
		r := reader{b: stream[batchHeader : batchHeader+int(size)]}
		if crc32.Checksum(r.b, castagnoli) != binary.LittleEndian.Uint32(stream[4:]) {
			return 0, ErrCorrupt
		}
		rows, columns := r.uvarint(), r.uvarint()
		if r.bad || columns != uint64(limits.Columns) || rows > uint64(limits.Rows-total) ||
			rows != 0 && (columns == 0 || rows > uint64(limits.Cells)/columns-uint64(total)) {
			return 0, ErrCorrupt
		}
		total += int(rows)
		stream = stream[batchHeader+int(size):]
	}
	return total, nil
}

// EncodeRows appends rows as a stream of batches.
func (w *StreamWriter) EncodeRows(rows *Rows) error {
	return w.encodeRange(rows, 0, rows.n)
}

func (w *StreamWriter) encodeRange(rows *Rows, from, to int) error {
	for from < to {
		n := min(to-from, w.opts.BatchRows-w.enc.Rows())
		before := w.enc.Bound()
		for c := range rows.cols {
			w.enc.AppendColumn(c, rows.cols[c][from:from+n])
		}
		w.enc.EndRows(n)
		if err := w.endText(before); err != nil {
			return err
		}
		from += n
	}
	return nil
}

// AppendOwned adds the first n rows of src and copies every byte they refer
// to, so they outlive what src borrows.
func (r *Rows) AppendOwned(src *Rows, n int) {
	size := int64(0)
	for c := range src.cols {
		for i := range src.cols[c][:n] {
			size += query.OwnedCellBytes(src.cols[c][i])
		}
	}
	arena := make([]byte, 0, size)
	at := r.n
	r.AppendRange(src, 0, n)
	for c := range r.cols {
		cells := r.cols[c][at:r.n]
		for i := range cells {
			cells[i], arena = query.OwnCellInto(arena, cells[i])
		}
	}
}
