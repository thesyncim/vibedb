package colwire

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

// ErrStreamBytes reports a stream that would exceed StreamOptions.MaxBytes.
var ErrStreamBytes = errors.New("colwire: stream exceeds its byte limit")

// defaultStreamBatchRows is where a stream closes a batch by default.
const defaultStreamBatchRows = 4096

// StreamOptions configures a StreamWriter.
type StreamOptions struct {
	Options
	// BatchRows closes a batch once it holds at least this many rows; zero
	// selects 4096. A batch can exceed it by one stored leaf.
	BatchRows int
	// Small spends encode time on the bytes of a short result: every string
	// layout is tried, and rows too few to repay typed columns are written in
	// both forms to keep the smaller.
	Small bool
	// MaxBytes, when positive, refuses a result whose estimated size before
	// compression is larger. The estimate is an upper bound, 10 bytes for an
	// integer and 12 for a decimal of any length, so it bounds the stream and
	// also what a reader must hold: a constant column of any length encodes to
	// a few bytes. A plain batch is held to its encoded size.
	MaxBytes int
}

// StreamWriter appends a result to one buffer as consecutive batches. It is
// the sink a shard's scan writes into, and takes cells for every other plan.
type StreamWriter struct {
	enc  *Encoder
	opts StreamOptions
	dst  []byte
	rows int
	size int  // uncompressed bytes of the closed batches
	last int  // where the last closed batch starts
	text bool // documents go as text for the rest of the result
}

// NewStreamWriter returns a writer for results of columns columns.
func NewStreamWriter(columns int, opts StreamOptions) *StreamWriter {
	if opts.BatchRows <= 0 {
		opts.BatchRows = defaultStreamBatchRows
	}
	return &StreamWriter{enc: NewEncoder(columns, opts.Options), opts: opts}
}

// Reset starts a new result appended to dst.
func (w *StreamWriter) Reset(columns int, dst []byte) {
	w.enc.Reset(columns)
	w.dst, w.rows, w.size, w.text = dst, 0, 0, false
}

// SetMaxBytes replaces StreamOptions.MaxBytes.
func (w *StreamWriter) SetMaxBytes(n int) { w.opts.MaxBytes = n }

// Rows reports the rows written since Reset.
func (w *StreamWriter) Rows() int { return w.rows + w.enc.Rows() }

func (w *StreamWriter) endRows() error {
	if w.opts.MaxBytes > 0 && w.enc.Bound() > w.opts.MaxBytes-w.size {
		return ErrStreamBytes
	}
	if w.enc.Rows() >= w.opts.BatchRows {
		w.flush()
	}
	return nil
}

func (w *StreamWriter) flush() {
	w.rows += w.enc.Rows()
	w.size += w.enc.Bound()
	w.last = len(w.dst)
	w.dst = w.enc.AppendBatch(w.dst)
}

// AppendBlocks implements [query.ColumnSink].
func (w *StreamWriter) AppendBlocks(rows int, blocks []storeio.ColumnBlock, outputs []int) error {
	if !w.text && w.enc.textFollows(blocks, outputs) {
		w.flush()
		w.text = true
	}
	w.enc.AppendBlocks(rows, blocks, outputs)
	w.text = w.text || w.enc.holdsText()
	return w.endRows()
}

// AppendKeptBlocks is AppendBlocks for the kept of the rows whose bits are set
// in keep; nil keeps all of them. Columns must not be split by shape.
func (w *StreamWriter) AppendKeptBlocks(rows, kept int, keep []uint64, blocks []storeio.ColumnBlock, outputs []int) error {
	if keep == nil {
		return w.AppendBlocks(rows, blocks, outputs)
	}
	if kept == 0 {
		return nil
	}
	if !w.text && w.enc.textFollows(blocks, outputs) {
		w.flush()
		w.text = true
	}
	w.enc.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
	w.text = w.text || w.enc.holdsText()
	return w.endRows()
}

// SplitShapes implements [query.ColumnSink]. Documents go by shape until one
// comes as text: from then on they stay text, so that no batch has to parse
// documents to hold both.
func (w *StreamWriter) SplitShapes() bool { return !w.text }

// AppendSpellings implements [query.ColumnSink].
func (w *StreamWriter) AppendSpellings(values [][]byte, outputs []int) error {
	if !w.text && w.enc.textSpelled(values, outputs) {
		w.flush()
		w.text = true
	}
	w.enc.AppendSpellings(values, outputs)
	w.text = w.text || w.enc.holdsText()
	return w.endRows()
}

// AppendCursor adds every remaining row of cursor and closes their batch, so
// that a document goes from the result to the stream in one copy.
func (w *StreamWriter) AppendCursor(cursor *query.Cursor, cancel *query.CancelFlag) error {
	w.enc.holds = !w.enc.opts.Shred
	w.enc.fromCells = true
	defer func() { w.enc.holds, w.enc.fromCells = false, false }()
	if w.enc.Rows() == 0 {
		w.last = len(w.dst)
		dst, n, done, err := AppendFewRows(w.dst, w.enc.Columns(), cursor, cancel)
		if done {
			w.dst = dst
			w.rows += n
			w.size += len(dst) - w.last
			if err == nil && w.opts.MaxBytes > 0 && w.size > w.opts.MaxBytes {
				err = ErrStreamBytes
			}
			return err
		}
	}
	for {
		n, err := cursor.NextRun(w.opts.BatchRows-w.enc.Rows(), cancel)
		if err != nil {
			return err
		}
		if n == 0 {
			if w.enc.Rows() != 0 {
				w.flush()
			}
			return nil
		}
		for col := range w.enc.Columns() {
			w.enc.AppendColumn(col, cursor.RunCells(col, n))
		}
		w.enc.EndRows(n)
		if err := w.endRows(); err != nil {
			return err
		}
	}
}

// Buffer returns the bytes of the closed batches, after dst.
func (w *StreamWriter) Buffer() []byte { return w.dst }

// Release drops the writer's references to the last result and buffer.
func (w *StreamWriter) Release() { w.Reset(0, nil) }

// Finish closes the last batch, marks it and returns the buffer. A result always has at
// least one batch, so an empty one still carries its column count.
func (w *StreamWriter) Finish() []byte {
	if w.enc.Rows() != 0 || w.rows == 0 {
		w.flush()
	}
	if w.dst[w.last+3]&(lastBatch>>24) == 0 {
		markLast(w.dst[w.last:])
	}
	return w.dst
}
