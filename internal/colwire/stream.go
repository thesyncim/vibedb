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
	// MaxBytes, when positive, refuses a result whose estimated size before
	// compression is larger. The estimate is an upper bound, 10 bytes for an
	// integer and 12 for a decimal of any length, so it bounds the stream and
	// also what a reader must hold: a constant column of any length encodes to
	// a few bytes. A result of one row is held to its encoded size.
	MaxBytes int
}

// StreamWriter appends a result to one buffer as consecutive batches. It is
// the sink a shard's scan writes into, and takes cells for every other plan.
type StreamWriter struct {
	enc  *Encoder
	opts StreamOptions
	dst  []byte
	rows int
	size int // uncompressed bytes of the closed batches
	// text is the uncompressed bytes of the open batch that arrived as
	// finished values rather than as stored columns.
	text int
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
	w.dst, w.rows, w.size, w.text = dst, 0, 0, 0
}

// SetMaxBytes replaces StreamOptions.MaxBytes.
func (w *StreamWriter) SetMaxBytes(n int) { w.opts.MaxBytes = n }

// Rows reports the rows written since Reset.
func (w *StreamWriter) Rows() int { return w.rows + w.enc.Rows() }

// endText is endRows for rows that arrived as finished values; before is the
// encoder's bound without them.
func (w *StreamWriter) endText(before int) error {
	w.text += w.enc.Bound() - before
	return w.endRows()
}

func (w *StreamWriter) endRows() error {
	if w.opts.MaxBytes > 0 && w.enc.Bound() > w.opts.MaxBytes-w.size {
		return ErrStreamBytes
	}
	if w.enc.Rows() >= w.opts.BatchRows {
		w.flush()
	}
	return nil
}

// flush closes the open batch. Symbols cost the shard CPU, which it has to
// spare only for rows it read as stored columns: those skipped the text a row
// format has to build. Text that arrives finished, a document stored whole or
// the cell of a filter, join or sort, costs a row format one copy, so coding
// it would make the reply dearer than rows. A batch holding both goes by the
// larger part.
func (w *StreamWriter) flush() {
	bound := w.enc.Bound()
	w.rows += w.enc.Rows()
	w.size += bound
	w.enc.noSymbols = 2*w.text > bound
	w.dst = w.enc.AppendBatch(w.dst)
	w.enc.noSymbols, w.text = false, 0
}

// AppendBlocks implements [query.ColumnSink].
func (w *StreamWriter) AppendBlocks(rows int, blocks []storeio.ColumnBlock, outputs []int) error {
	w.enc.AppendBlocks(rows, blocks, outputs)
	return w.endRows()
}

// AppendSpellings implements [query.ColumnSink].
func (w *StreamWriter) AppendSpellings(values [][]byte, outputs []int) error {
	before := w.enc.Bound()
	w.enc.AppendSpellings(values, outputs)
	return w.endText(before)
}

// AppendCursor adds every remaining row of cursor.
func (w *StreamWriter) AppendCursor(cursor *query.Cursor, cancel *query.CancelFlag) error {
	for {
		n, err := cursor.NextRun(w.opts.BatchRows-w.enc.Rows(), cancel)
		if err != nil || n == 0 {
			return err
		}
		if n == 1 && w.enc.Rows() == 0 && cursor.Exhausted() {
			at := len(w.dst)
			w.dst = w.enc.appendRowBatch(w.dst, cursor)
			w.rows++
			w.size += len(w.dst) - at
			if w.opts.MaxBytes > 0 && w.size > w.opts.MaxBytes {
				return ErrStreamBytes
			}
			return nil
		}
		before := w.enc.Bound()
		for col := range w.enc.Columns() {
			w.enc.AppendColumn(col, cursor.RunCells(col, n))
		}
		w.enc.EndRows(n)
		if err := w.endText(before); err != nil {
			return err
		}
	}
}

// Buffer returns the bytes of the closed batches, after dst.
func (w *StreamWriter) Buffer() []byte { return w.dst }

// Release drops the writer's references to the last result and buffer.
func (w *StreamWriter) Release() { w.Reset(0, nil) }

// Finish closes the last batch and returns the buffer. A result always has at
// least one batch, so an empty one still carries its column count.
func (w *StreamWriter) Finish() []byte {
	if w.enc.Rows() != 0 || w.rows == 0 {
		w.flush()
	}
	return w.dst
}
