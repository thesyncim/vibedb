package tableaccess

import (
	"context"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// Narrow leaves rows out of a DurableReader's scans. Only the planner of the
// same snapshot can say which rows are safe to leave out, so it is a setting
// of this reader and not part of the contract. Get ignores it.
type Narrow struct {
	// Masks, unless nil, holds the only rows to read. An empty list reads none.
	Masks []store.Mask
	// Skip passes over the pages that hold no match. It needs a scan without
	// Masks, and of the whole table unless it reads columns.
	Skip *durable.DataSkippingFilter
}

// DurableReader reads a pinned durable snapshot. The caller owns the
// snapshot and closes it after the reader's last use. Scan is
// single-consumer.
type DurableReader struct {
	snap *durable.Snapshot

	// Narrow applies to every later Scan.
	Narrow Narrow
	// MaxBytes ends a batch once its keys and documents take that many bytes.
	// Zero leaves only the row bound.
	MaxBytes int

	visit     func(key, value []byte) error
	batch     RowBatch
	batchRows int
	seen      uint
	sink      Sink
	ctx       context.Context
	fill      func(dst []byte) ([]byte, bool, error)
	fillKey   []byte
	scratch   []byte // overflow reconstruction, reused across scans
	push      *Pushdown
	eval      PushEval

	columns  durable.ColumnBlockScratch
	lent     RowBatch // the columns of one page
	blocksFn func(rows int, columns []storeio.ColumnBlock) error
	rowFn    func(doc []byte) error
	vrtBuf   []byte
}

// NewDurableReader reads snap.
func NewDurableReader(snap *durable.Snapshot) *DurableReader {
	r := &DurableReader{snap: snap}
	r.visit = r.visitRow
	r.fill = r.fillRow
	r.blocksFn, r.rowFn = r.visitBlocks, r.visitDoc
	return r
}

// Reset points the reader at another snapshot and keeps its buffers.
func (r *DurableReader) Reset(snap *durable.Snapshot) { r.snap = snap }

// Buffer is the batch the next Scan fills. Between scans a caller can put its
// own buffers there, and take the reader's back, with RowBatch.Take.
func (r *DurableReader) Buffer() *RowBatch { return &r.batch }

func (r *DurableReader) Ordered() bool { return true }

func (r *DurableReader) Get(ctx context.Context, keys [][]byte, dst *RowBatch, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		r.fillKey = key
		ok, err := dst.appendKeyed(key, r.fill)
		if err != nil {
			r.fillKey = nil
			return err
		}
		found[i] = ok
	}
	r.fillKey = nil
	return nil
}

// fillRow copies one document out of the snapshot straight into the batch.
func (r *DurableReader) fillRow(dst []byte) ([]byte, bool, error) {
	if vrt := r.snap.TypedTupleSchema(); vrt != nil {
		raw, found, err := r.snap.AppendRaw(r.vrtBuf[:0], r.fillKey)
		if err != nil || !found {
			r.vrtBuf = raw[:0]
			return dst, found, err
		}
		if durable.IsTypedTuple(raw) {
			r.vrtBuf = raw
			out, derr := durable.AppendVRT1AsCanonicalJSON(dst, vrt, raw)
			return out, true, derr
		}
		r.vrtBuf = raw[:0]
		return append(dst, raw...), true, nil
	}
	return r.snap.AppendRaw(dst, r.fillKey)
}

func (r *DurableReader) Scan(ctx context.Context, span Span, push *Pushdown, batchRows int, sink Sink) error {
	if batchRows <= 0 {
		batchRows = DefaultBatchRows
	}
	r.batchRows, r.sink, r.ctx, r.push, r.seen = batchRows, sink, ctx, push, 0
	r.batch.Reset()
	var (
		scratch []byte
		err     error
	)
	switch {
	case push != nil && push.blocks != nil && r.Narrow.Masks == nil && r.snap.HasDocumentLeaves():
		scratch = r.scratch
		_, err = r.snap.VisitColumnBlocks(
			push.blocks, span.Lower, span.Upper, false, -1, batchRows, r.Narrow.Skip, &r.columns, r.blocksFn, r.rowFn)
	case r.Narrow.Masks != nil:
		scratch, err = r.snap.RangeMasksBoundsRawBuffer(
			r.Narrow.Masks, span.Lower, span.Upper, r.scratch[:0], false, r.visit)
	case r.Narrow.Skip != nil && len(span.Lower) == 0 && len(span.Upper) == 0:
		scratch, err = r.snap.RangeDataSkippingRawBuffer(r.Narrow.Skip, r.scratch[:0], r.visit)
	default:
		// The snapshot decodes inline rows straight onto the batch buffer, so a
		// kept row is written once; visitRow only records its offsets.
		scratch, err = r.snap.RangeBoundsRawInto(span.Lower, span.Upper, &r.batch.data, r.scratch[:0], r.visit)
	}
	r.scratch = scratch[:0]
	if err == nil && r.batch.Len() > 0 {
		err = r.flush()
	}
	r.sink, r.ctx, r.push = nil, nil, nil
	r.batch.Reset()
	r.lent.Reset()
	if err == ErrStop {
		return nil
	}
	return err
}

func (r *DurableReader) visitRow(key, value []byte) error {
	if r.seen++; r.seen%pollRows == 0 {
		if err := r.ctx.Err(); err != nil {
			return err
		}
	}
	b := &r.batch
	start := b.tail()
	inTail := len(key) != 0 && len(b.data)-start == len(key)+len(value) &&
		&b.data[start] == &key[0]
	if vrt := r.snap.TypedTupleSchema(); vrt != nil && durable.IsTypedTuple(value) {
		var err error
		r.vrtBuf, err = durable.AppendVRT1AsCanonicalJSON(r.vrtBuf[:0], vrt, value)
		if err != nil {
			return err
		}
		b.data = b.data[:start]
		b.Append(key, r.vrtBuf)
	} else if inTail {
		b.adoptTail(start, start+len(key))
	} else {
		// Overflow rows and backends that do not decode in place.
		b.data = b.data[:start]
		b.Append(key, value)
	}
	if !b.full(r.batchRows, r.MaxBytes) {
		return nil
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if err := r.flush(); err != nil {
		return err
	}
	r.batch.Reset()
	return nil
}

// visitBlocks delivers one page's rows as columns.
func (r *DurableReader) visitBlocks(rows int, columns []storeio.ColumnBlock) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if r.batch.Len() != 0 {
		if err := r.flush(); err != nil {
			return err
		}
		r.batch.Reset()
	}
	r.lent.columns, r.lent.rows = columns, rows
	return r.sink(&r.lent)
}

// visitDoc collects a row of a page that has no columns.
func (r *DurableReader) visitDoc(doc []byte) error { return r.visitRow(nil, doc) }

// flush applies the pushdown to the pending batch, which the snapshot
// decoded straight into the batch buffer, and hands the survivors to the
// sink. Rejected rows drop out by offset; no surviving row is copied again.
func (r *DurableReader) flush() error {
	if err := r.eval.Apply(r.push, &r.batch, 0); err != nil {
		return err
	}
	if r.batch.Len() == 0 {
		return nil
	}
	return r.sink(&r.batch)
}
