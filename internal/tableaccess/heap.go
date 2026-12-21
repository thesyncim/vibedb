package tableaccess

import (
	"context"

	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// HeapReader reads an in-memory store snapshot. The snapshot is immutable,
// so a HeapReader is safe for concurrent use by readers that each own their
// destination batches; Scan itself is single-consumer.
type HeapReader struct {
	snap store.Snapshot

	// Scan state, reused so a warmed Scan allocates nothing.
	visit     func(key string, value vibejson.RawValue) bool
	span      Span
	bounded   bool
	rows      int
	batch     RowBatch
	batchRows int
	sink      Sink
	ctx       context.Context
	err       error
}

// NewHeapReader reads snap.
func NewHeapReader(snap store.Snapshot) *HeapReader {
	r := &HeapReader{snap: snap}
	r.visit = r.visitRow
	return r
}

// Reset points the reader at another snapshot and keeps its buffers.
func (r *HeapReader) Reset(snap store.Snapshot) { r.snap = snap }

func (r *HeapReader) Ordered() bool { return false }

func (r *HeapReader) Get(ctx context.Context, keys [][]byte, dst *RowBatch, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		mark := len(dst.data)
		dst.data = append(dst.data, key...)
		keyEnd := len(dst.data)
		data, ok := r.snap.AppendRaw(dst.data, byteview.String(key))
		if !ok {
			dst.data = dst.data[:mark]
			found[i] = false
			continue
		}
		dst.data = data
		dst.ends = append(dst.ends, uint32(keyEnd), uint32(len(dst.data)))
		found[i] = true
	}
	return nil
}

func (r *HeapReader) Scan(ctx context.Context, span Span, batchRows int, sink Sink) error {
	if batchRows <= 0 {
		batchRows = DefaultBatchRows
	}
	r.span, r.batchRows, r.sink, r.ctx, r.err = span, batchRows, sink, ctx, nil
	r.bounded = span.Lower != nil || span.Upper != nil
	r.rows = 0
	r.batch.Reset()
	if cap(r.batch.views) < 2*batchRows {
		r.batch.views = make([][]byte, 0, 2*batchRows)
	}
	r.snap.Range(r.visit)
	err := r.err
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

func (r *HeapReader) visitRow(key string, value vibejson.RawValue) bool {
	k := byteview.Bytes(key)
	if r.bounded && !r.span.Contains(k) {
		return true
	}
	r.batch.views = append(r.batch.views, k, value.Src)
	if r.rows++; r.rows < r.batchRows {
		return true
	}
	r.rows = 0
	if err := r.ctx.Err(); err != nil {
		r.err = err
		return false
	}
	if err := r.sink(&r.batch); err != nil {
		r.err = err
		return false
	}
	r.batch.Reset()
	return true
}

// HeapWriter writes an in-memory store table directly. Each call publishes
// immediately; use a LocalTxn for atomic multi-row work.
type HeapWriter struct{ table *store.Table }

// NewHeapWriter writes table.
func NewHeapWriter(table *store.Table) *HeapWriter { return &HeapWriter{table: table} }

func (w *HeapWriter) Put(_ context.Context, key, doc []byte) error {
	_, err := w.table.Put(string(key), doc)
	return err
}

func (w *HeapWriter) Delete(_ context.Context, key []byte) error {
	_, err := w.table.Delete(byteview.String(key))
	return err
}
