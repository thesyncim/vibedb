package tableaccess

import (
	"context"

	"github.com/thesyncim/vibedb/store/durable"
)

// DurableReader reads a pinned durable snapshot. The caller owns the
// snapshot and closes it after the reader's last use. Scan is
// single-consumer.
type DurableReader struct {
	snap *durable.Snapshot

	visit     func(key, value []byte) error
	batch     RowBatch
	batchRows int
	sink      Sink
	ctx       context.Context
	fill      func(dst []byte) ([]byte, bool, error)
	fillKey   []byte
	scratch   []byte // overflow reconstruction, reused across scans
}

// NewDurableReader reads snap.
func NewDurableReader(snap *durable.Snapshot) *DurableReader {
	r := &DurableReader{snap: snap}
	r.visit = r.visitRow
	r.fill = r.fillRow
	return r
}

// Reset points the reader at another snapshot and keeps its buffers.
func (r *DurableReader) Reset(snap *durable.Snapshot) { r.snap = snap }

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
	return r.snap.AppendRaw(dst, r.fillKey)
}

func (r *DurableReader) Scan(ctx context.Context, span Span, batchRows int, sink Sink) error {
	if batchRows <= 0 {
		batchRows = DefaultBatchRows
	}
	r.batchRows, r.sink, r.ctx = batchRows, sink, ctx
	r.batch.Reset()
	// The snapshot decodes inline rows straight onto the batch buffer, so a
	// kept row is written once; visitRow only records its offsets.
	scratch, err := r.snap.RangeBoundsRawInto(span.Lower, span.Upper, &r.batch.data, r.scratch[:0], r.visit)
	r.scratch = scratch[:0]
	if err == nil && r.batch.Len() > 0 {
		err = sink(&r.batch)
	}
	r.sink, r.ctx = nil, nil
	r.batch.Reset()
	if err == ErrStop {
		return nil
	}
	return err
}

func (r *DurableReader) visitRow(key, value []byte) error {
	b := &r.batch
	if start := b.tail(); len(key) != 0 && len(b.data)-start == len(key)+len(value) &&
		&b.data[start] == &key[0] {
		b.adoptTail(start, start+len(key))
	} else {
		// Overflow rows and backends that do not decode in place.
		b.data = b.data[:start]
		b.Append(key, value)
	}
	if r.batch.Len() < r.batchRows {
		return nil
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if err := r.sink(&r.batch); err != nil {
		return err
	}
	r.batch.Reset()
	return nil
}

// DurableWriter writes a durable table directly; each call publishes one
// row. Use a LocalTxn to publish many rows as one atomic batch.
type DurableWriter struct{ table *durable.Table }

// NewDurableWriter writes table.
func NewDurableWriter(table *durable.Table) *DurableWriter { return &DurableWriter{table: table} }

func (w *DurableWriter) Put(_ context.Context, key, doc []byte) error {
	_, err := w.table.Put(key, doc)
	return err
}

func (w *DurableWriter) Delete(_ context.Context, key []byte) error {
	_, err := w.table.Delete(key)
	return err
}
