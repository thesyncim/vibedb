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
	width := len(headers)
	if width == 0 || n < 0 || len(cells)%width != 0 || step != 1 && step != -1 {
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
		if row < 0 || row >= len(cells)/width {
			return Cursor{}, errors.New("query: invalid cursor position")
		}
		for j, c := range cells[row*width : (row+1)*width] {
			if err = r.admitResultCell(c); err != nil {
				return Cursor{}, err
			}
			r.Columns[j].Cells = append(r.Columns[j].Cells, r.ownFileCell(c))
		}
	}
	r.RowCount = n
	return NewResultCursor(r)
}
