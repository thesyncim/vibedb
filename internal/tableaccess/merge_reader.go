package tableaccess

import "context"

// Staged is what a transaction wrote to one table, as of the start of the
// statement that reads it: writes the statement makes itself don't show.
// Bytes it lends stay valid for the call.
type Staged interface {
	// Lookup reports whether the transaction wrote key, which hides the
	// table's row, and the row it left there, if it left one.
	Lookup(key []byte) (doc []byte, present, shadowed bool)
	// RangePresent visits every row the transaction stored and didn't delete.
	RangePresent(visit func(key, doc []byte) error) error
}

// MergeReader shows a table with a transaction's writes applied. A scan
// delivers the base rows the transaction did not write and then the rows it
// stored, whatever the base held under their keys. The base may therefore
// leave rows out, because of a filter or a list of candidates: a row whose old
// version was left out still arrives, once, and goes through the same filter.
type MergeReader struct {
	base   Reader
	staged Staged

	// MaxBytes ends a batch of staged rows early; see DurableReader.
	MaxBytes int

	// Scan state, reused so a warmed Scan allocates nothing.
	ctx     context.Context
	span    Span
	push    *Pushdown
	rows    int
	sink    Sink
	seen    uint
	stopped bool
	out     RowBatch // rows not delivered yet
	pushed  int      // how many rows of out have been through push
	eval    PushEval
	drop    Sink
	add     func(key, doc []byte) error

	one   [1][]byte
	found [1]bool
}

// Reset points the reader at another table and keeps its buffers.
func (r *MergeReader) Reset(base Reader, staged Staged) { r.base, r.staged = base, staged }

// Ordered is false: the stored rows follow the base rows.
func (r *MergeReader) Ordered() bool { return false }

func (r *MergeReader) lends() bool {
	l, ok := r.base.(interface{ lends() bool })
	return ok && l.lends()
}

func (r *MergeReader) Get(ctx context.Context, keys [][]byte, dst *RowBatch, found []bool) error {
	defer func() { r.one[0] = nil }()
	for i, key := range keys {
		doc, present, shadowed := r.staged.Lookup(key)
		if !shadowed {
			r.one[0] = key
			if err := r.base.Get(ctx, r.one[:], dst, r.found[:]); err != nil {
				return err
			}
			found[i] = r.found[0]
			continue
		}
		found[i] = present
		switch {
		case !present:
		case r.lends():
			// A batch is lent or owned as a whole, and doc is only ours for
			// the call.
			dst.appendBorrowed(key, append([]byte(nil), doc...))
		default:
			dst.Append(key, doc)
		}
	}
	return nil
}

func (r *MergeReader) Scan(ctx context.Context, span Span, push *Pushdown, batchRows int, sink Sink) error {
	if batchRows <= 0 {
		batchRows = DefaultBatchRows
	}
	if r.drop == nil {
		r.drop, r.add = r.dropWritten, r.addStaged
	}
	r.ctx, r.span, r.push, r.rows, r.sink = ctx, span, push, batchRows, sink
	r.seen, r.stopped, r.pushed = 0, false, 0
	r.out.Reset()
	if push != nil && push.blocks != nil {
		// Dropping a written row needs its key, which columns don't have.
		r.push = nil
	}
	err := r.base.Scan(ctx, span, r.push, batchRows, r.drop)
	if err == nil && !r.stopped {
		if err = r.staged.RangePresent(r.add); err == nil {
			err = r.flush()
		}
	}
	r.ctx, r.span, r.push, r.sink = nil, Span{}, nil, nil
	r.out.Reset()
	if err == ErrStop {
		return nil
	}
	return err
}

// deliver hands b to the sink and notes a stop, which the base reader
// doesn't report.
func (r *MergeReader) deliver(b *RowBatch) error {
	err := r.sink(b)
	r.stopped = err == ErrStop
	return err
}

// dropWritten removes the rows the transaction wrote from a base batch. A batch
// with room left waits in out: when it is the base's last, the stored rows
// fill it up, so a small table still arrives as one batch.
func (r *MergeReader) dropWritten(b *RowBatch) error {
	kept := 0
	for i := range b.Len() {
		if _, _, shadowed := r.staged.Lookup(b.Key(i)); !shadowed {
			b.moveRow(kept, i)
			kept++
		}
	}
	b.truncate(kept)
	if kept == 0 {
		return r.ctx.Err()
	}
	if err := r.flush(); err != nil {
		return err
	}
	if len(b.views) != 0 || b.full(r.rows, r.MaxBytes) {
		return r.deliver(b)
	}
	b.Take(&r.out)
	r.pushed = kept
	return nil
}

func (r *MergeReader) addStaged(key, doc []byte) error {
	if r.seen++; r.seen%pollRows == 0 {
		if err := r.ctx.Err(); err != nil {
			return err
		}
	}
	if !r.span.Contains(key) {
		return nil
	}
	if r.out.Append(key, doc); !r.out.full(r.rows, r.MaxBytes) {
		return nil
	}
	return r.flush()
}

func (r *MergeReader) flush() error {
	err := r.eval.Apply(r.push, &r.out, r.pushed)
	if err == nil && r.out.Len() > 0 {
		err = r.deliver(&r.out)
	}
	r.out.Reset()
	r.pushed = 0
	return err
}
