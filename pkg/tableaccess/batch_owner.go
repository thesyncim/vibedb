package tableaccess

// pollRows is how many rows a reader visits between looks at its context.
const pollRows = 64

// maxBatchBytes keeps a batch's offsets inside uint32 with room for one more
// document.
const maxBatchBytes = 1 << 31

// Take moves b's rows to dst and leaves b empty. It is how a sink keeps rows
// past its return: a batch is only lent to it, and any other use of a key or a
// document after the sink returned reads memory the reader has reused.
//
// dst owns the rows and no longer depends on the reader. Rows b owns change
// hands without a copy, and b gets dst's old buffers in exchange. Rows b
// borrowed are copied, because b can't pass on what it doesn't own. A batch of
// columns can't be taken.
func (b *RowBatch) Take(dst *RowBatch) {
	if b.columns != nil {
		panic("tableaccess: Take of a batch of columns")
	}
	dst.Reset()
	if len(b.views) == 0 {
		b.data, dst.data = dst.data, b.data
		b.off, dst.off = dst.off, b.off
		return
	}
	for i := 0; i < len(b.views); i += 2 {
		dst.Append(b.views[i], b.views[i+1])
	}
	b.Reset()
}

// full reports whether a batch filled by a scan has reached its bounds.
func (b *RowBatch) full(rows, maxBytes int) bool {
	return len(b.off) >= 3*rows || maxBytes > 0 && len(b.data) >= maxBytes || uint64(len(b.data)) >= maxBatchBytes
}

// Scrub empties the batch, drops its rows' bytes and clears the offsets it
// keeps.
func (b *RowBatch) Scrub() {
	b.data = nil
	clear(b.off[:cap(b.off)])
	clear(b.views[:cap(b.views)])
	b.off, b.views = b.off[:0], b.views[:0]
}

// ScrubbedBytes reports the size of what Scrub keeps.
func (b *RowBatch) ScrubbedBytes() int64 {
	return 4*int64(cap(b.off)) + 24*int64(cap(b.views))
}

// PointScratch supplies the first row's backing storage for a point lookup.
// The caller owns it separately from the batch. Ordinary scans pay no space
// for it. A larger document or a second row grows the usual batch buffers.
type PointScratch struct {
	data  [96]byte
	off   [3]uint32
	views [2][]byte
}

// Bind lends idle storage to an empty Get destination. Existing capacity
// takes precedence. Neither value may be copied or used for Take until
// Release, which the caller must invoke even when Get fails.
func (s *PointScratch) Bind(b *RowBatch) {
	if cap(b.data) == 0 {
		b.data = s.data[:0]
	}
	if cap(b.off) == 0 {
		b.off = s.off[:0]
	}
	if cap(b.views) == 0 {
		b.views = s.views[:0]
	}
}

// Release ends the borrow and resets b. Keep independently grown buffers
// with b and clear any views that growth left behind in the scratch.
func (s *PointScratch) Release(b *RowBatch) {
	b.Reset()
	clear(s.views[:])
	if cap(b.data) == len(s.data) && &b.data[:1][0] == &s.data[0] {
		b.data = nil
	}
	if cap(b.off) == len(s.off) && &b.off[:1][0] == &s.off[0] {
		b.off = nil
	}
	if cap(b.views) == len(s.views) && &b.views[:1][0] == &s.views[0] {
		b.views = nil
	}
}
