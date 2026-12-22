package tableaccess

import (
	"context"
	"math/bits"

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
	visitHeap func(id uint32, chunk *store.Chunk) bool
	span      Span
	bounded   bool
	rows      int
	batch     RowBatch
	batchRows int
	sink      Sink
	ctx       context.Context
	err       error
	push      *Pushdown
	eval      PushEval
}

// NewHeapReader reads snap.
func NewHeapReader(snap store.Snapshot) *HeapReader {
	r := &HeapReader{snap: snap}
	r.visit = r.visitRow
	r.visitHeap = r.visitChunk
	return r
}

// Reset points the reader at another snapshot and keeps its buffers.
func (r *HeapReader) Reset(snap store.Snapshot) { r.snap = snap }

func (r *HeapReader) Ordered() bool { return false }

// lends reports that Get and Scan hand out views rather than copies.
func (r *HeapReader) lends() bool { return true }

func (r *HeapReader) Get(ctx context.Context, keys [][]byte, dst *RowBatch, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		raw, ok := r.snap.GetRaw(byteview.String(key))
		found[i] = ok
		if ok {
			// The snapshot is immutable: lend the row instead of copying it.
			dst.appendBorrowed(key, raw.Src)
		}
	}
	return nil
}

func (r *HeapReader) Scan(ctx context.Context, span Span, push *Pushdown, batchRows int, sink Sink) error {
	if batchRows <= 0 {
		batchRows = DefaultBatchRows
	}
	r.span, r.push, r.batchRows, r.sink, r.ctx, r.err = span, push, batchRows, sink, ctx, nil
	r.bounded = span.Lower != nil || span.Upper != nil
	r.rows = 0
	r.batch.Reset()
	if r.bounded {
		if cap(r.batch.views) < 2*batchRows {
			r.batch.views = make([][]byte, 0, 2*batchRows)
		}
		r.snap.Range(r.visit)
	} else {
		if cap(r.batch.views) < 2*batchRows {
			r.batch.views = make([][]byte, 0, 2*batchRows)
		}
		r.snap.EachChunk(r.visitHeap)
	}
	err := r.err
	if err == nil && r.batch.Len() > 0 {
		err = r.flush()
	}
	r.sink, r.ctx, r.push = nil, nil, nil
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
	if err := r.flush(); err != nil {
		r.err = err
		return false
	}
	r.batch.Reset()
	return true
}

// flush applies the pushdown to the pending batch and hands the survivors
// to the sink. Lent rows are dropped by moving views, never by copying.
func (r *HeapReader) flush() error {
	if err := r.eval.Apply(r.push, &r.batch, 0); err != nil {
		return err
	}
	if r.batch.Len() == 0 {
		return nil
	}
	return r.sink(&r.batch)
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

// visitChunk lends a chunk's live rows: the chunk loop resolves each key
// and document view directly, with no per-row callback.
func (r *HeapReader) visitChunk(_ uint32, chunk *store.Chunk) bool {
	b := &r.batch
	for live := chunk.Live; live != 0; live &= live - 1 {
		slot := bits.TrailingZeros64(live)
		b.views = append(b.views, byteview.Bytes(chunk.Key(slot)), chunk.Raw(slot))
		if r.rows++; r.rows < r.batchRows {
			continue
		}
		r.rows = 0
		if err := r.ctx.Err(); err != nil {
			r.err = err
			return false
		}
		if err := r.flush(); err != nil {
			r.err = err
			return false
		}
		b.Reset()
	}
	return true
}
