package query

import "math"

// ReuseCapacityBytes reports owned backing-array capacity, unlike RetainedBytes
// which accounts for the current logical result. Call ResetForReuse before
// retaining a result across source lifetimes: cells and headers can borrow
// arbitrary source storage until they are scrubbed.
func (r *Result) ReuseCapacityBytes() int64 {
	if r == nil {
		return 0
	}
	total, ok := resultSize(cap(r.Columns), resultColumnBytes)
	if !ok {
		return math.MaxInt64
	}
	for _, column := range r.Columns[:cap(r.Columns)] {
		n, ok := resultSize(cap(column.Cells), resultCellBytes)
		if !ok || total > math.MaxInt64-n {
			return math.MaxInt64
		}
		total += n
	}
	dataCap := int64(r.fileData.cap())
	if total > math.MaxInt64-dataCap {
		return math.MaxInt64
	}
	return total + dataCap
}

// ResetForReuse severs all borrowed cells, headers, and budget state while
// keeping only owned backing arrays within maxBytes. Oversized results are
// released. It invalidates every prior result view and is single-consumer.
func (r *Result) ResetForReuse(maxBytes int64) {
	if r == nil {
		return
	}
	if maxBytes <= 0 || r.ReuseCapacityBytes() > maxBytes {
		r.Release()
		return
	}
	for i := range r.Columns[:cap(r.Columns)] {
		column := &r.Columns[:cap(r.Columns)][i]
		clear(column.Cells[:cap(column.Cells)])
		column.Cells = column.Cells[:0]
		column.Header = ""
	}
	r.fileData.scrubAndReset()
	r.unpinVCSDCols()
	columns, data := r.Columns[:0], r.fileData
	*r = Result{Columns: columns, fileData: data}
}
