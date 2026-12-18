package query

import "errors"

// SetSingleRow copies borrowed cells into result-owned storage, enforcing the
// same result limits as normal projections. The input must not alias e.Result.
func (e *Exec) SetSingleRow(headers []string, cells []Cell) error {
	if len(headers) != len(cells) {
		return errors.New("query: row arity mismatch")
	}
	rows, bytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return err
	}
	r := &e.Result
	r.abortResult()
	r.beginResultBudget(rows, bytes)
	if err = r.admitResultShape(len(cells), 1); err != nil {
		return err
	}
	for _, c := range cells {
		if err = r.admitResultCell(c); err != nil {
			return err
		}
	}
	if cap(r.Columns) < len(cells) {
		r.Columns = make([]ResultColumn, len(cells))
	} else {
		r.Columns = r.Columns[:len(cells)]
	}
	if r.fileData.dataCap == 0 && len(cells) <= 4 {
		var size int64
		for _, c := range cells {
			size += OwnedCellBytes(c)
		}
		if size > 0 && size <= 256 {
			// Avoid a full 4 KiB slab for a handful of cursor names.
			first := new(struct {
				slabs [1][]byte
				data  [256]byte
			})
			first.slabs[0] = first.data[:0]
			r.fileData.slabs = first.slabs[:]
			r.fileData.dataCap = len(first.data)
		}
	}
	for i, c := range cells {
		col := &r.Columns[i]
		col.Header = headers[i]
		col.Cells = append(col.Cells[:0], r.ownFileCell(c))
	}
	r.RowCount = 1
	return nil
}

// PortalRows copies a window of row-major cursor cells into result-owned
// storage. An error leaves the cursor position to the caller.
func (e *Exec) PortalRows(headers []string, cells []Cell, first, step, n int) (Cursor, error) {
	return e.portalRows(headers, cells, nil, first, step, n)
}

// Fetch copies a disk-backed window into result-owned storage using the
// same cancellation and result budgets as Exec.PortalRows.
func (s *PortalSpool) Fetch(e *Exec, headers []string, first, step, n int) (Cursor, error) {
	return e.portalRows(headers, nil, s, first, step, n)
}

func (e *Exec) portalRows(headers []string, cells []Cell, spill *PortalSpool, first, step, n int) (Cursor, error) {
	width := len(headers)
	if width == 0 || n < 0 || len(cells)%width != 0 || spill != nil && len(spill.cells) != width || step != 1 && step != -1 {
		return Cursor{}, errors.New("query: invalid cursor shape")
	}
	rows, bytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, err
	}
	r := &e.Result
	r.abortResult()
	r.node.bind(e.Options.Memory)
	r.beginResultBudget(rows, bytes)
	if err = r.admitResultShape(width, n); err != nil {
		return Cursor{}, err
	}
	if cap(r.Columns) < width {
		r.Columns = make([]ResultColumn, width)
	} else {
		r.Columns = r.Columns[:width]
	}
	for i, h := range headers {
		r.Columns[i].Header = h
		r.Columns[i].Cells = r.Columns[i].Cells[:0]
	}
	for i := 0; i < n; i++ {
		if err := cancellationCheckpoint(e.Options.Cancel, i); err != nil {
			return Cursor{}, err
		}
		row := first + i*step
		var values []Cell
		if spill != nil {
			values, err = spill.Row(row)
			if err != nil {
				return Cursor{}, err
			}
		} else {
			if row < 0 || row >= len(cells)/width {
				return Cursor{}, errors.New("query: invalid cursor position")
			}
			values = cells[row*width : (row+1)*width]
		}
		for j, c := range values {
			if err = r.admitResultCell(c); err != nil {
				return Cursor{}, err
			}
			r.Columns[j].Cells = append(r.Columns[j].Cells, r.ownFileCell(c))
		}
	}
	r.RowCount = n
	return NewResultCursor(r)
}

// SingleRowBuffer seeds a short-lived result with caller-owned storage.
// The result can grow normally, but its storage must not outlive the buffer.
type SingleRowBuffer struct {
	columns [4]ResultColumn
	// Local FETCH reuses these columns after CALL. Keep two rows per
	// column so a short result can grow without reallocating each one.
	cells [4][2]Cell
	slabs [1][]byte
	data  [256]byte
}

// Result returns an empty result borrowing b. A new call invalidates earlier views.
func (b *SingleRowBuffer) Result() Result {
	*b = SingleRowBuffer{}
	for i := range b.columns {
		b.columns[i].Cells = b.cells[i][:0]
	}
	b.slabs[0] = b.data[:0]
	var r Result
	r.Columns = b.columns[:0]
	r.fileData.slabs = b.slabs[:]
	r.fileData.dataCap = len(b.data)
	return r
}
