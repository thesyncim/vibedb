package query

import (
	"fmt"
	"math"
)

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

// PageWindow carries OFFSET and LIMIT across independent projection pages.
// Bind once before reading the first page. The per-page plan may still push
// down offset+limit, since it is an upper bound on the rows needed.
type PageWindow struct {
	skip, left int
	bounded    bool
}

func (s *Statement) BindPageWindow(args []any) (PageWindow, error) {
	var w PageWindow
	if len(args) != s.params {
		return w, fmt.Errorf("query: statement has %d placeholder(s) and %d argument(s) were bound", s.params, len(args))
	}
	var err error
	if s.tree.Offset != nil {
		w.skip, err = s.count(*s.tree.Offset, args, "OFFSET")
		if err != nil {
			return w, err
		}
	}
	if s.tree.Limit != nil {
		w.bounded = true
		w.left, err = s.count(*s.tree.Limit, args, "LIMIT")
	}
	return w, err
}

// PageSize bounds the next read even if every input row passes the filter.
func (w PageWindow) PageSize(maxRows int) int {
	if !w.bounded || w.left >= maxRows {
		return maxRows
	}
	if w.left == 0 {
		return 0
	}
	return w.left + min(w.skip, maxRows-w.left)
}

// Apply transfers this page's portion of the window to an unconsumed cursor.
// Only projections with no post-scan filters can use the physical row count.
func (w *PageWindow) Apply(c *Cursor) {
	n := c.res.RowCount
	c.skip = min(w.skip, n)
	w.skip -= c.skip
	if w.bounded {
		c.left = min(n-c.skip, w.left)
		w.left -= c.left
	}
}
