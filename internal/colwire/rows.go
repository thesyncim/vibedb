package colwire

import (
	"encoding/binary"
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

// SelectInto makes r hold the rows of src at positions, in their order,
// sharing their cells' bytes and reusing r's storage. src must not alias r.
func (r *Rows) SelectInto(src *Rows, positions []int) {
	cols := len(src.cols)
	if cap(r.cols) < cols {
		r.cols = make([][]query.Cell, cols)
	}
	r.cols, r.n = r.cols[:cols], len(positions)
	for c := range r.cols {
		from := src.cols[c]
		to := slices.Grow(r.cols[c][:0], len(positions))[:len(positions)]
		for i, at := range positions {
			to[i] = from[at]
		}
		r.cols[c] = to
	}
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
// Dropping the first or last column returns a full-slice view with zero allocations.
func (r *Rows) DropColumn(c int) Rows {
	nCols := len(r.cols)
	if c == 0 && nCols > 0 {
		return Rows{n: r.n, cols: r.cols[1:nCols:nCols]}
	}
	if c == nCols-1 && nCols > 0 {
		return Rows{n: r.n, cols: r.cols[:c:c]}
	}
	return Rows{n: r.n, cols: slices.Delete(slices.Clone(r.cols), c, c+1)}
}

// DropColumnInto makes r hold src without column c, sharing the other columns
// and reusing r's column slice storage. Safe when r == src.
func (r *Rows) DropColumnInto(src *Rows, c int) {
	nCols := len(src.cols)
	_ = src.cols[c]
	want := nCols - 1
	if r == src {
		copy(r.cols[c:], r.cols[c+1:])
		r.cols[want] = nil
		r.cols = r.cols[:want]
		return
	}
	if cap(r.cols) < want {
		r.cols = make([][]query.Cell, want)
	}
	r.cols, r.n = r.cols[:want], src.n
	copy(r.cols[:c], src.cols[:c])
	copy(r.cols[c:], src.cols[c+1:])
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

// DecodeRows is ReadRows for a stream that nothing follows.
func (d *Decoder) DecodeRows(rows *Rows, stream []byte, limits DecodeLimits) error {
	rest, err := d.ReadRows(rows, stream, limits)
	if err == nil && len(rest) != 0 {
		rows.Reset(limits.Columns)
		err = ErrCorrupt
	}
	return err
}

// ReadRows reads the stream at the front of src into rows, replacing their
// contents, and returns the bytes after it. The cells
// borrow src and the decoder's text buffers: they stay valid while src is
// unchanged, until the decoder is used again or, after Detach, for good.
func (d *Decoder) ReadRows(rows *Rows, src []byte, limits DecodeLimits) ([]byte, error) {
	d.MaxBytes = limits.Bytes
	d.arena, d.text, d.spent = d.arena[:0], d.text[:0], 0
	body, last, ok := openBatch(src)
	if !ok {
		rows.Reset(limits.Columns)
		return nil, ErrCorrupt
	}
	if last && len(body) >= 2 && body[0]&1 != 0 {
		if err := d.readFewRows(rows, body, limits); err != nil {
			rows.Reset(limits.Columns)
			d.fail()
			return nil, err
		}
		return src[batchHeader+len(body):], nil
	}
	rows.Reset(limits.Columns)
	total, err := streamRows(src, limits)
	if err != nil {
		return nil, err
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
	for {
		size := binary.LittleEndian.Uint32(src)
		end := batchHeader + int(size&^lastBatch)
		if err := d.decodeRowBatch(rows, src[batchHeader:end:end]); err != nil {
			rows.Reset(limits.Columns)
			d.fail()
			return nil, err
		}
		src = src[end:]
		if size&lastBatch != 0 {
			return src, nil
		}
	}
}

// readFewRows reads a result that is one plain batch, without the passes that
// size a longer one.
func (d *Decoder) readFewRows(rows *Rows, body []byte, limits DecodeLimits) error {
	r := reader{b: body, off: 1}
	n, columns := int(body[0]>>1), r.uvarint()
	if n == 0 || n >= fewRows || columns != uint64(limits.Columns) || n > limits.Rows ||
		columns > uint64(limits.Cells/n) || columns > uint64(len(body)) {
		return ErrCorrupt
	}
	if cap(rows.cols) < limits.Columns {
		rows.Reset(limits.Columns)
	}
	all := rows.cols[:cap(rows.cols)]
	rows.cols, rows.n = all[:limits.Columns], n
	for c := range all {
		if old := all[c]; c >= limits.Columns || cap(old) < n {
			clear(old)
			all[c] = old[:0]
		} else {
			if len(old) > n {
				clear(old[n:])
			}
			all[c] = old[:n]
		}
	}
	for c := range rows.cols {
		if len(rows.cols[c]) != n {
			rows.allocate(fewRows)
			for c := range rows.cols {
				rows.cols[c] = rows.cols[c][:n]
			}
			break
		}
	}
	return d.decodePlain(&r, rows.cols, 0, n)
}

func (d *Decoder) decodeRowBatch(rows *Rows, body []byte) error {
	if len(body) != 0 && body[0]&1 != 0 && body[0] < 2*fewRows {
		r := reader{b: body, off: 1}
		r.uvarint() // columns, checked by streamRows
		n := int(body[0] >> 1)
		if err := d.decodePlain(&r, rows.cols, rows.n, n); err != nil {
			return err
		}
		rows.n += n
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

// streamRows checks the frame and the checksum of every batch of a stream and
// returns their total rows, which size the result before any value is read.
func streamRows(src []byte, limits DecodeLimits) (int, error) {
	total := 0
	for {
		body, last, ok := openBatch(src)
		if !ok {
			return 0, ErrCorrupt
		}
		r := reader{b: body}
		rows, columns := r.uvarint()>>1, r.uvarint()
		if r.bad || columns != uint64(limits.Columns) || rows > uint64(limits.Rows-total) ||
			rows != 0 && (columns == 0 || rows > uint64(limits.Cells)/columns-uint64(total)) {
			return 0, ErrCorrupt
		}
		total += int(rows)
		if last {
			return total, nil
		}
		src = src[batchHeader+len(body):]
	}
}

// EncodeRows appends rows as a stream of batches.
func (w *StreamWriter) EncodeRows(rows *Rows) error {
	w.enc.fromCells = !w.opts.Small
	if w.enc.Rows() == 0 && w.rows == 0 && rows.n != 0 && rows.n < fewRows {
		w.last = len(w.dst)
		dst, head := beginPlain(w.dst, w.enc.Columns(), rows.n)
		for c := range rows.cols {
			dst = appendPlainCells(dst, rows.cols[c][:rows.n])
		}
		sealBatch(dst, head)
		w.dst = dst
		if w.opts.Small && rows.n >= 4 {
			w.keepSmaller(rows)
		}
		w.rows += rows.n
		w.size += len(w.dst) - w.last
		if w.opts.MaxBytes > 0 && w.size > w.opts.MaxBytes {
			return ErrStreamBytes
		}
		return nil
	}
	return w.encodeRange(rows, 0, rows.n)
}

// keepSmaller replaces the plain batch that ends dst by the typed columns of
// the same rows if those are smaller.
func (w *StreamWriter) keepSmaller(rows *Rows) {
	end := len(w.dst)
	for c := range rows.cols {
		w.enc.AppendColumn(c, rows.cols[c][:rows.n])
	}
	w.enc.EndRows(rows.n)
	w.dst = w.enc.AppendBatch(w.dst)
	if typed := w.dst[end:]; len(typed) < end-w.last {
		end = w.last + copy(w.dst[w.last:], typed)
	}
	w.dst = w.dst[:end]
}

// AppendRows adds rows to the batch being collected. Unlike EncodeRows it
// writes nothing to the destination while the batch has room, so writers that
// are finished one after another can share one.
func (w *StreamWriter) AppendRows(rows *Rows) error {
	w.enc.fromCells = !w.opts.Small
	return w.encodeRange(rows, 0, rows.n)
}

func (w *StreamWriter) encodeRange(rows *Rows, from, to int) error {
	for from < to {
		n := min(to-from, w.opts.BatchRows-w.enc.Rows())
		for c := range rows.cols {
			w.enc.AppendColumn(c, rows.cols[c][from:from+n])
		}
		w.enc.EndRows(n)
		if err := w.endRows(); err != nil {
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
	r.appendOwned(make([]byte, 0, size), src, n)
}

// AppendOwnedInto adds the rows of src and copies every byte they refer to
// behind arena, which it returns.
func (r *Rows) AppendOwnedInto(arena []byte, src *Rows) []byte {
	return r.appendOwned(arena, src, src.n)
}

func (r *Rows) appendOwned(arena []byte, src *Rows, n int) []byte {
	at := r.n
	r.AppendRange(src, 0, n)
	for c := range r.cols {
		cells := r.cols[c][at:r.n]
		for i := range cells {
			cells[i], arena = query.OwnCellInto(arena, cells[i])
		}
	}
	return arena
}

// Gather makes r the rows of src at the given positions, sharing their cells'
// bytes. It reuses r's storage.
func (r *Rows) Gather(src *Rows, positions []int32) {
	if cap(r.cols) < len(src.cols) {
		r.cols = make([][]query.Cell, len(src.cols))
	}
	r.cols, r.n = r.cols[:len(src.cols)], len(positions)
	for c := range r.cols {
		from := src.cols[c]
		to := slices.Grow(r.cols[c][:0], len(positions))[:len(positions)]
		for i, at := range positions {
			to[i] = from[at]
		}
		r.cols[c] = to
	}
}
