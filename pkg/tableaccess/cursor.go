package tableaccess

import "context"

// ScanCursor reads a table one batch at a time so callers can pause between
// batches, resume on the same read cut and write fence, or rewind to repeat
// the same rows in the same order.
//
// Next is single-consumer. A batch delivered to sink is borrowed until sink
// returns; a sink that keeps rows calls Take or copies them.
type ScanCursor interface {
	// Next delivers at most batchRows rows (DefaultBatchRows when zero) to
	// sink and reports whether more rows may remain. An empty batch is never
	// delivered. Returning ErrStop from sink pauses the cursor cleanly and
	// makes Next return (true, nil); the next call continues after that batch.
	Next(ctx context.Context, batchRows int, sink Sink) (more bool, err error)
	// Rewind moves the cursor back to its first row on the same read cut and
	// write fence. It reports false when the cursor cannot rewind.
	Rewind() bool
	// Close releases pins and buffers held by the cursor.
	Close()
}

// CursorReader is a Reader that opens pausable, rewindable scans.
type CursorReader interface {
	Reader
	OpenScan(span Span, push *Pushdown) (ScanCursor, error)
}
