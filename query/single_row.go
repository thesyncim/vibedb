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
