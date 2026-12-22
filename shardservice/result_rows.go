package shardservice

import (
	"encoding/binary"
	"errors"
	"sync"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

// A result travels as a length-prefixed colwire stream after its column names.
// No rows is a zero length.

// resultDecodeBytes bounds the vectors and texts one frame may decode to. A
// frame's values take at most maxFrameBody before compression, and a value of
// a few bytes decodes to as many as three machine words.
const resultDecodeBytes = 4 * maxFrameBody

var errBadResultRows = errors.New("shardservice: result rows are malformed")

var resultWriterPool = sync.Pool{New: func() any {
	return colwire.NewStreamWriter(0, colwire.StreamOptions{})
}}

// resultWriter is a pooled stream writer over a frame buffer: the values of
// the result go straight into the frame.
type resultWriter struct {
	*colwire.StreamWriter
	at int
}

// beginResultRows starts a result of columns columns at the end of dst. The
// result fails with colwire.ErrStreamBytes beyond maxBytes before compression.
func beginResultRows(dst []byte, columns, maxBytes int) resultWriter {
	w := resultWriter{resultWriterPool.Get().(*colwire.StreamWriter), len(dst)}
	w.SetMaxBytes(maxBytes)
	w.Reset(columns, append(dst, 0, 0, 0, 0))
	return w
}

// finish returns the frame with the result in place.
func (w resultWriter) finish() []byte {
	if w.Rows() == 0 {
		return w.abandon()
	}
	b := w.Finish()
	binary.BigEndian.PutUint32(b[w.at:], uint32(len(b)-w.at-4))
	w.release()
	return b
}

// abandon returns the frame buffer with an empty result.
func (w resultWriter) abandon() []byte {
	b := w.Buffer()[:w.at+4]
	w.release()
	return b
}

func (w resultWriter) release() {
	w.Release()
	resultWriterPool.Put(w.StreamWriter)
}

func appendResultRows(e *encbuf, rows *colwire.Rows, columns int) error {
	if rows.Len() == 0 {
		e.u32(0)
		return nil
	}
	if rows.Columns() != columns {
		return errRowArity
	}
	if rows.Len() > maxRows {
		return errFieldTooLarge
	}
	w := beginResultRows(e.b, columns, maxFrameBody)
	if err := w.EncodeRows(rows); err != nil {
		e.b = w.abandon()
		return errFrameTooLarge
	}
	e.b = w.finish()
	return nil
}

var resultDecoderPool = sync.Pool{New: func() any { return new(colwire.Decoder) }}

// resultRows decodes a result into resp. Its cells borrow the frame.
func (d *deccur) resultRows(resp *ShardResponse, columns, rows int, ws *ResponseDecodeWorkspace) error {
	stream := d.slice()
	if d.bad() {
		return d.why
	}
	if len(stream) == 0 {
		return nil
	}
	if columns == 0 {
		return errRowArity
	}
	limits := colwire.DecodeLimits{Columns: columns, Rows: rows, Cells: maxFrameBody, Bytes: resultDecodeBytes}
	if ws != nil {
		if err := ws.decoder.DecodeRows(&ws.rows, stream, limits); err != nil {
			return errBadResultRows
		}
		resp.Rows = ws.rows
		return nil
	}
	decoder := resultDecoderPool.Get().(*colwire.Decoder)
	err := decoder.DecodeRows(&resp.Rows, stream, limits)
	decoder.Detach()
	resultDecoderPool.Put(decoder)
	if err != nil {
		return errBadResultRows
	}
	return nil
}

func (d *deccur) responseColumns(ws *ResponseDecodeWorkspace) []Column {
	// Each column occupies at least a 4-byte name length plus a 4-byte OID.
	n := d.count(8, maxColumns)
	if n == 0 {
		return nil
	}
	var columns []Column
	if ws != nil && cap(ws.Columns) >= n {
		columns = ws.Columns[:n]
	} else {
		columns = make([]Column, n)
	}
	if ws != nil {
		ws.Columns = columns
	}
	for i := range columns {
		columns[i] = Column{Name: byteview.String(d.slice()), TypeOID: int32(d.u32())}
	}
	return columns
}

// records decodes raw records into resp. Their fields borrow the frame.
func (d *deccur) records(resp *ShardResponse, ws *ResponseDecodeWorkspace) error {
	fields := len(resp.Columns)
	n := d.count(fields, maxRows) // a field occupies at least its null flag
	if d.bad() {
		return d.why
	}
	if fields == 0 && n != 0 {
		return errRowArity
	}
	if n == 0 {
		return nil
	}
	var cells []Cell
	if ws != nil {
		if cap(ws.Records) < n {
			ws.Records = make([][]Cell, n)
		}
		if cap(ws.Cells) < n*fields {
			ws.Cells = make([]Cell, n*fields)
		}
		ws.Records, ws.Cells = ws.Records[:n], ws.Cells[:n*fields]
		resp.Records, cells = ws.Records, ws.Cells
	} else {
		resp.Records, cells = make([][]Cell, n), make([]Cell, n*fields)
	}
	for i := range resp.Records {
		record := cells[i*fields : (i+1)*fields : (i+1)*fields]
		for j := range record {
			switch d.u8() {
			case 0:
				b := d.slice()
				record[j] = Cell{Bytes: b[:len(b):len(b)]}
			case 1:
				record[j] = Cell{Null: true}
			default:
				return errBadEnum
			}
		}
		if d.bad() {
			return d.why
		}
		resp.Records[i] = record
	}
	return nil
}

// carriesReadPosition reports whether a reply of kind k may name the applied
// log cut it was read from.
func (k ResponseKind) carriesReadPosition(final bool) bool {
	return k == ResponseRows || k == ResponseRecords || k == ResponseRowBatch && final
}

// ownResult copies the rest of cursor into a result that owns its bytes.
func ownResult(cursor query.Cursor, columns int) colwire.Rows {
	var (
		rows  colwire.Rows
		arena []byte
	)
	for {
		n, _ := cursor.NextRun(4096, nil)
		if n == 0 {
			return rows
		}
		rows, arena = appendOwnedRun(rows, arena, &cursor, columns, n)
	}
}

// appendOwnedRun adds the n rows cursor is on to rows, copying their bytes to
// arena.
func appendOwnedRun(rows colwire.Rows, arena []byte, cursor *query.Cursor, columns, n int) (colwire.Rows, []byte) {
	var run colwire.Rows
	for c := range columns {
		run.SetColumn(c, cursor.RunCells(c, n))
	}
	at := rows.Len()
	rows.AppendRange(&run, 0, n)
	for c := range columns {
		cells := rows.Column(c)[at:]
		for i := range cells {
			cells[i], arena = query.OwnCellInto(arena, cells[i])
		}
	}
	return rows, arena
}
