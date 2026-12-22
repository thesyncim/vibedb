package pgwire

import (
	"sync"

	"github.com/thesyncim/vibedb/query"
)

var testEncoders = sync.Pool{New: func() any { return new(rowEncoder) }}

// appendDataRow encodes one row the way a run of one row is.
func appendDataRow(dst []byte, cells []query.Cell, cols []column, formats []int16) ([]byte, error) {
	if len(cells) != len(cols) {
		return dst, rowWidthMismatch()
	}
	e := testEncoders.Get().(*rowEncoder)
	defer testEncoders.Put(e)
	e.reset(cols, formats)
	for i := range cells {
		e.cols[i].cells = cells[i : i+1]
	}
	dst, _, err := e.appendRows(dst, 0, 1, len(dst)+retainedBuffer)
	return dst, err
}

func writeDataRow(w *writer, cells []query.Cell, cols []column, formats []int16) (err error) {
	if w.buf, err = appendDataRow(w.buf[:0], cells, cols, formats); err == nil {
		w.write(w.buf)
	}
	return err
}

func verifyDataRows(rows query.Cursor, cols []column, formats []int16) error {
	e := testEncoders.Get().(*rowEncoder)
	defer testEncoders.Put(e)
	e.reset(cols, formats)
	return e.verify(0, 0, rows, make([]byte, 0, 4096))
}
