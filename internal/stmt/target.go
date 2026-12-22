package stmt

import (
	"context"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	firstTargetRows = 64
	maxTargetRows   = 256
	// targetBytes is how many bytes of rows a batch aims for.
	targetBytes = 1 << 20
	// maxRetainedBytes bounds the rows' buffer kept between statements.
	maxRetainedBytes = 64 << 10
)

// Rows are the rows an UPDATE or DELETE changes. The statement selects all
// their keys before its first write, so it never meets a row it wrote, and
// changes them in key order, so every engine reports the same row's error.
type Rows struct {
	Reader tableaccess.Reader
	Keys   []string // in key order
	// Gone is the error of a selected row that is no longer there.
	Gone error

	at    int
	size  int
	most  int // bytes in the largest batch so far
	keys  [][]byte
	found []bool
	old   tableaccess.RowBatch
}

// Select sets the rows and keeps the buffers of the statement before.
func (r *Rows) Select(rows Rows) {
	rows.keys, rows.found, rows.old = r.keys, r.found, r.old
	*r = rows
}

// next reads the next batch of rows and returns its keys, none at the end.
func (r *Rows) next(ctx context.Context) ([][]byte, error) {
	switch {
	case r.at == 0:
		r.size = firstTargetRows
	case r.old.Bytes() > targetBytes:
		r.size = max(1, r.size/2)
	case r.old.Bytes() < targetBytes/4:
		r.size = min(maxTargetRows, 2*r.size)
	}
	r.old.Reset()
	r.fill()
	if len(r.keys) == 0 {
		return nil, nil
	}
	if err := r.Reader.Get(ctx, r.keys, &r.old, r.found); err != nil {
		return nil, err
	}
	r.most = max(r.most, r.old.Bytes())
	if r.old.Len() != len(r.keys) {
		return nil, r.Gone
	}
	return r.keys, nil
}

// fill takes the next keys without reading their rows.
func (r *Rows) fill() {
	r.keys, r.found = r.keys[:0], r.found[:0]
	for ; r.at < len(r.Keys) && len(r.keys) < r.size; r.at++ {
		r.keys, r.found = append(r.keys, byteview.Bytes(r.Keys[r.at])), append(r.found, false)
	}
}

// end drops the statement's rows and keeps the buffers, unless they are
// large.
func (r *Rows) end() {
	clear(r.keys)
	keys, found, old := r.keys[:0], r.found[:0], r.old
	old.Reset()
	if r.most > maxRetainedBytes {
		old = tableaccess.RowBatch{}
	}
	*r = Rows{keys: keys, found: found, old: old}
}
