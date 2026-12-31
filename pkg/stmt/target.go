package stmt

import (
	"context"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	firstTargetRows = 64
	maxTargetRows   = 256
	// batchRows is how many rows a batch grows to, maxTargetRows at a time, so
	// that a large statement's rows are worth sharing among processors.
	batchRows = 4096
	// targetBytes is how many bytes of rows a batch aims for.
	targetBytes = 1 << 20
	// maxRetainedBytes bounds the rows' buffer kept between statements.
	maxRetainedBytes = 64 << 10
)

// Rows are the rows an UPDATE or DELETE changes. The statement selects all
// their keys before its first write, so it never meets a row it wrote, and
// changes them in key order, so every engine reports the same row's error.
// Do not copy a running selection. End detaches all point storage before
// the owner is reused, including when a reader or emitter fails.
type Rows struct {
	Reader tableaccess.Reader
	Keys   []string // in key order
	// Gone is the error of a selected row that is no longer there. Without
	// one the row is left out, so Keys may name rows nobody has looked for.
	Gone error
	// Whole gives the writer every row in one batch, for a table that takes a
	// statement's changes at once.
	Whole bool

	at       int
	size     int
	read     int // bytes the last Get returned
	most     int // bytes in the largest batch so far
	keys     [][]byte
	found    []bool
	oneKey   [1][]byte // avoids slice heap allocs on cold single-row UPDATE/DELETE
	oneFound [1]bool
	old      tableaccess.RowBatch
	point    tableaccess.PointScratch
}

// Select sets the rows and keeps the buffers of the statement before.
func (r *Rows) Select(rows Rows) {
	if r.at != 0 {
		r.end()
	}
	r.Reader, r.Keys, r.Gone, r.Whole = rows.Reader, rows.Keys, rows.Gone, rows.Whole
}

// next reads the next batch of rows into r.old. more is false at the end.
func (r *Rows) next(ctx context.Context) (more bool, err error) {
	if r.at == len(r.Keys) {
		return false, nil
	}
	r.old.Reset()
	if len(r.Keys) == 1 {
		r.point.Bind(&r.old)
	}
	for rows := 0; ; {
		start := r.old.Bytes()
		switch {
		case r.Whole:
			r.size = len(r.Keys)
		case r.at == 0:
			r.size = firstTargetRows
		case r.read > targetBytes:
			r.size = max(1, r.size/2)
		case r.read < targetBytes/4:
			r.size = min(maxTargetRows, 2*r.size)
		}
		r.fill()
		if err := r.Reader.Get(ctx, r.keys, &r.old, r.found); err != nil {
			return false, err
		}
		if rows += len(r.keys); r.old.Len() != rows && r.Gone != nil {
			return false, r.Gone
		}
		r.read = r.old.Bytes() - start
		if r.at == len(r.Keys) || rows >= batchRows || r.old.Bytes() >= targetBytes/2 {
			break
		}
	}
	r.most = max(r.most, r.old.Bytes())
	return true, nil
}

// fill takes the next keys without reading their rows.
func (r *Rows) fill() {
	rem := len(r.Keys) - r.at
	if rem <= 0 || r.size <= 0 {
		r.keys, r.found = r.keys[:0], r.found[:0]
		return
	}
	n := min(r.size, rem)
	if n == 1 && cap(r.keys) == 0 && cap(r.found) == 0 {
		r.oneKey[0] = byteview.Bytes(r.Keys[r.at])
		r.oneFound[0] = false
		r.keys = r.oneKey[:]
		r.found = r.oneFound[:]
		r.at++
		return
	}
	r.keys = growSlice(r.keys, n)
	r.found = growSlice(r.found, n)
	clear(r.found)
	src := r.Keys[r.at : r.at+n]
	for i := range src {
		r.keys[i] = byteview.Bytes(src[i])
	}
	r.at += n
}

// end drops the statement's rows and keeps the buffers, unless they are
// large.
func (r *Rows) end() {
	r.oneKey[0], r.oneFound[0] = nil, false
	keys, found := r.keys, r.found
	if cap(keys) == len(r.oneKey) && &keys[:1][0] == &r.oneKey[0] {
		keys = nil
	} else {
		clear(keys[:cap(keys)])
		keys = keys[:0]
	}
	if cap(found) == len(r.oneFound) && &found[:1][0] == &r.oneFound[0] {
		found = nil
	} else {
		found = found[:0]
	}
	drop := r.most > maxRetainedBytes || r.old.Bytes() > maxRetainedBytes
	r.point.Release(&r.old)
	if drop {
		r.old = tableaccess.RowBatch{}
	}
	r.keys, r.found = keys, found
	r.Reader, r.Keys, r.Gone, r.Whole = nil, nil, nil, false
	r.at, r.size, r.read, r.most = 0, 0, 0, 0
}
