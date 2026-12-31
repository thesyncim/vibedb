package pgwire

import (
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibemem/memlife"
)

var testEncoders = memlife.NewPool(nil, func(e *rowEncoder) bool {
	e.release()
	*e = rowEncoder{
		cols:  memlife.ResetSlice(e.cols[:cap(e.cols)], maxResultColumns),
		ahead: memlife.ResetSlice(e.ahead[:cap(e.ahead)], maxResultColumns),
	}
	return true
})

// appendDataRow encodes one row the way a run of one row is.
func appendDataRow(dst []byte, cells []query.Cell, cols []column, formats []int16) ([]byte, error) {
	if len(cells) != len(cols) {
		return dst, rowWidthMismatch()
	}
	e := testEncoders.Get()
	defer testEncoders.Put(e)
	e.reset(cols, formats)
	for i := range cells {
		e.cols[i].cells = cells[i : i+1]
	}
	dst, _, err := e.appendRows(dst, 0, 1, len(dst)+retainedBuffer)
	return dst, err
}

func (w *writer) writeDataRow(cells []query.Cell, cols []column, formats []int16) (err error) {
	if w.err != nil {
		return w.err
	}
	start := len(w.out)
	w.out, err = appendDataRow(w.out, cells, cols, formats)
	if err != nil {
		w.out = w.out[:start]
		return err
	}
	w.sent += int64(len(w.out) - start)
	w.maybeFlush()
	return w.err
}

var testVerifyBufs = memlife.NewPool(func() *[]byte {
	b := make([]byte, 0, 4096)
	return &b
}, func(b *[]byte) bool {
	*b = (*b)[:0]
	return true
})

func verifyDataRows(rows query.Cursor, cols []column, formats []int16) error {
	e := testEncoders.Get()
	defer testEncoders.Put(e)
	buf := testVerifyBufs.Get()
	defer testVerifyBufs.Put(buf)
	e.reset(cols, formats)
	return e.verify(0, 0, rows, (*buf)[:0])
}
