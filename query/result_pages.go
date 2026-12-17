package query

import "math"

// PageBudget applies one logical result budget to a series of pages from
// the same projection. Only the first page pays for the shared column headers.
type PageBudget struct {
	rows    int
	bytes   int64
	started bool
}

func (b *PageBudget) Admit(r *Result) error {
	n := r.resultBytesUsed
	if b.started {
		n -= int64(len(r.Columns)) * resultColumnBytes
	}
	if n < 0 || b.bytes > math.MaxInt64-n || b.rows > math.MaxInt-r.RowCount {
		return ErrResultBudget
	}
	rows, bytes := b.rows+r.RowCount, b.bytes+n
	if r.resultRowsLimit >= 0 && rows > r.resultRowsLimit || r.resultBytesLimit >= 0 && bytes > r.resultBytesLimit {
		return &ResultBudgetError{Rows: rows, RowLimit: r.resultRowsLimit, Bytes: bytes, ByteLimit: r.resultBytesLimit}
	}
	b.rows, b.bytes, b.started = rows, bytes, true
	return nil
}
