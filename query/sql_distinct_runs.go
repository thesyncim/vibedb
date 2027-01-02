package query

import "cmp"

// compactRuns keeps the first row of each equal run in the input columns.
// Monotonicity in either direction proves that a key cannot reappear. Check
// the actual values, since ORDER BY can permute keys or mix directions. If
// the proof fails, the compacted prefix plus the untouched suffix is still
// a valid input to the general hash reducer. No restart or key arena is needed.
func (d *statementDistinctOn) compactRuns(r *Result, cancel *CancelFlag, maxRows int) (bool, error) {
	n, direction := 0, 0
	for row := 0; row < r.RowCount && n < maxRows; row++ {
		if err := cancel.checkpoint(row); err != nil {
			return false, err
		}
		if n > 0 {
			order, ok := d.compareRunKeys(r, n-1, row)
			if !ok || order != 0 && direction != 0 && order != direction {
				if n != row {
					for _, col := range r.Columns {
						copy(col.Cells[n:], col.Cells[row:])
					}
					r.truncateRows(n + (r.RowCount - row))
				}
				return false, nil
			}
			if order == 0 {
				continue
			}
			direction = order
		}
		if n != row {
			for _, col := range r.Columns {
				col.Cells[n] = col.Cells[row]
			}
		}
		n++
	}
	r.truncateRows(n)
	return true, nil
}

// Only compare values whose equality is identical to insertKey. The kind
// order need not match SQL order. A reversal just selects the hash path.
func (d *statementDistinctOn) compareRunKeys(r *Result, left, right int) (int, bool) {
	for _, idx := range d.onColIndices {
		cells := r.Columns[idx].Cells
		a, b := &cells[left], &cells[right]
		if a.kind != b.kind {
			return cmp.Compare(a.kind, b.kind), true
		}
		var order int
		switch a.kind {
		case TypeNull:
			continue
		case TypeBool:
			order = cmp.Compare(a.flag&cellTrue, b.flag&cellTrue)
		case TypeNumber:
			if a.flag&b.flag&cellInteger == 0 {
				return 0, false
			}
			order = cmp.Compare(int64(a.word), int64(b.word))
		case TypeString:
			order = cmp.Compare(a.text, b.text)
		default:
			return 0, false
		}
		if order != 0 {
			return order, true
		}
	}
	return 0, true
}
