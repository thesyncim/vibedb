package shardservice

import (
	"errors"
	"sync"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// A result travels as a colwire stream after its column names. No rows is
// four zero bytes, which no batch starts with.

// resultDecodeBytes bounds the vectors and texts one frame may decode to. A
// frame's values take at most maxFrameBody before compression, and a value of
// a few bytes decodes to as many as three machine words.
const resultDecodeBytes = 4 * maxFrameBody

const emptyResult = "\x00\x00\x00\x00"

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
	w.Reset(columns, dst)
	return w
}

// finish returns the frame with the result in place.
func (w resultWriter) finish() []byte {
	if w.Rows() == 0 {
		return w.abandon()
	}
	b := w.Finish()
	w.release()
	return b
}

// abandon returns the frame buffer with an empty result.
func (w resultWriter) abandon() []byte {
	b := append(w.Buffer()[:w.at], emptyResult...)
	w.release()
	return b
}

// finishRead returns the frame with the result in place, or as far as it got
// when the read failed with err, and the result's rows.
func (w resultWriter) finishRead(err error) ([]byte, int) {
	rows := w.Rows()
	if err == nil {
		return w.finish(), rows
	}
	b := w.Buffer()
	w.release()
	return b, rows
}

func (w resultWriter) release() {
	w.Release()
	resultWriterPool.Put(w.StreamWriter)
}

func appendResultRows(e *encbuf, rows *colwire.Rows, columns int) error {
	if rows.Len() == 0 {
		e.b = append(e.b, emptyResult...)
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

// resultRows decodes a result into resp. Its cells borrow the frame. When
// allowRaw and ws.RawColwire are set, it validates the colwire stream headers
// and CRC32C checksums without building [][]query.Cell, recording the raw
// stream slice in ws.RawStream.
func (d *deccur) resultRows(resp *ShardResponse, columns int, bounds resultBounds, ws *ResponseDecodeWorkspace, allowRaw bool) error {
	if d.bad() {
		return d.why
	}
	if len(d.b) >= len(emptyResult) && string(d.b[:len(emptyResult)]) == emptyResult {
		if allowRaw && ws != nil && ws.RawColwire {
			ws.RawIsCWPT = false
			ws.RawStream = nil
			ws.RawRows = 0
			ws.RawColumns = columns
			ws.RawLimits = colwire.DecodeLimits{Columns: columns, Rows: bounds.rows, Cells: bounds.bytes, Bytes: resultDecodeBytes}
		}
		d.b = d.b[len(emptyResult):]
		return nil
	}
	if columns == 0 {
		return errRowArity
	}
	limits := colwire.DecodeLimits{Columns: columns, Rows: bounds.rows, Cells: bounds.bytes, Bytes: resultDecodeBytes}
	if allowRaw && ws != nil && ws.RawColwire && colwire.IsPassthrough(d.b) {
		rows, rest, err := colwire.ScanPassthroughStream(d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		ws.RawIsCWPT = true
		ws.RawStream = d.b[:len(d.b)-len(rest)]
		ws.RawRows = rows
		ws.RawColumns = columns
		ws.RawLimits = limits
		d.b = rest
		resp.Rows = colwire.Rows{}
		return nil
	}
	if allowRaw && ws != nil && ws.RawColwire && !colwire.IsPlainBatch(d.b) {
		rows, rest, err := colwire.ScanStream(d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		ws.RawIsCWPT = false
		ws.RawStream = d.b[:len(d.b)-len(rest)]
		ws.RawRows = rows
		ws.RawColumns = columns
		ws.RawLimits = limits
		d.b = rest
		resp.Rows = colwire.Rows{}
		return nil
	}
	if colwire.IsPassthrough(d.b) {
		cw, rest, err := decodeCWPTToColwire(d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		if ws != nil {
			if _, err := ws.decoder.ReadRows(&ws.rows, cw, limits); err != nil {
				return errBadResultRows
			}
			d.b = rest
			resp.Rows = ws.rows
			return nil
		}
		decoder := resultDecoderPool.Get().(*colwire.Decoder)
		_, err = decoder.ReadRows(&resp.Rows, cw, limits)
		decoder.Detach()
		resultDecoderPool.Put(decoder)
		if err != nil {
			return errBadResultRows
		}
		d.b = rest
		return nil
	}
	if ws != nil {
		rest, err := ws.decoder.ReadRows(&ws.rows, d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		d.b = rest
		resp.Rows = ws.rows
		return nil
	}
	decoder := resultDecoderPool.Get().(*colwire.Decoder)
	rest, err := decoder.ReadRows(&resp.Rows, d.b, limits)
	decoder.Detach()
	resultDecoderPool.Put(decoder)
	if err != nil {
		return errBadResultRows
	}
	d.b = rest
	return nil
}

type cwptToColwireScratch struct {
	dec       colwire.PassthroughDecoder
	blkWS     colwire.PassthroughBlockScratch
	blocks    []storeio.ColumnBlock
	outputs   []int
	spelled   [][]byte
	spans     [][2]int
	cellBuf   []byte
	shapeNext []int
	buf       []byte
}

var cwptToColwirePool = sync.Pool{New: func() any { return new(cwptToColwireScratch) }}

func decodeCWPTToColwire(src []byte, limits colwire.DecodeLimits) ([]byte, []byte, error) {
	s := cwptToColwirePool.Get().(*cwptToColwireScratch)
	defer func() {
		s.dec.Release()
		s.blkWS.Release()
		clear(s.blocks)
		clear(s.spelled)
		cwptToColwirePool.Put(s)
	}()
	s.dec.MaxRows = limits.Rows
	s.dec.MaxBytes = limits.Bytes
	ncols := limits.Columns
	if cap(s.outputs) < ncols {
		s.outputs = make([]int, ncols)
	} else {
		s.outputs = s.outputs[:ncols]
	}
	for i := range ncols {
		s.outputs[i] = i
	}
	w := beginResultRows(s.buf[:0], ncols, limits.Bytes)
	rem := src
	total := 0
	for colwire.IsPassthrough(rem) {
		var err error
		rem, err = s.dec.Decode(rem)
		if err != nil || s.dec.Columns() != ncols {
			return nil, nil, errBadResultRows
		}
		rows := s.dec.Rows()
		if limits.Rows > 0 && rows > limits.Rows-total {
			return nil, nil, errBadResultRows
		}
		total += rows
		keepMask := s.dec.KeepMask()
		if !s.dec.IsMultiShape() && s.dec.SkipRows() == 0 && keepMask == nil {
			blocks, err := s.dec.DecodeToBlocks(s.blocks, &s.blkWS)
			if err != nil {
				return nil, nil, errBadResultRows
			}
			s.blocks = blocks
			if err := w.AppendBlocks(rows, blocks, s.outputs); err != nil {
				return nil, nil, errBadResultRows
			}
		} else {
			sc := s.dec.ShapeCount()
			if cap(s.shapeNext) < sc {
				s.shapeNext = make([]int, sc)
			} else {
				s.shapeNext = s.shapeNext[:sc]
			}
			clear(s.shapeNext)
			skip := s.dec.SkipRows()
			if s.dec.IsMultiShape() {
				for r := range skip {
					s.shapeNext[s.dec.RowShape(r)]++
				}
			} else {
				s.shapeNext[0] = skip
			}
			if cap(s.spelled) < ncols {
				s.spelled = make([][]byte, ncols)
				s.spans = make([][2]int, ncols)
			} else {
				s.spelled = s.spelled[:ncols]
				s.spans = s.spans[:ncols]
			}
			totalLoop := rows
			if keepMask != nil {
				totalLoop = len(keepMask) * 8
			}
			emitted := 0
			for r := range totalLoop {
				if keepMask != nil && emitted >= rows {
					break
				}
				sh := s.dec.RowShape(skip + r)
				sr := s.shapeNext[sh]
				s.shapeNext[sh] = sr + 1
				if keepMask != nil && (keepMask[r>>3]>>(r&7))&1 == 0 {
					continue
				}
				emitted++
				s.cellBuf = s.cellBuf[:0]
				for c := range ncols {
					v, mode, mask := s.dec.ShapeColumn(sh, c)
					switch mode {
					case storeio.RawColAbsent:
						s.spans[c] = [2]int{-1, -1}
					case storeio.RawColAllPresent:
						start := len(s.cellBuf)
						var ok bool
						if s.cellBuf, ok = v.AppendRow(s.cellBuf, sr); !ok {
							return nil, nil, errBadResultRows
						}
						s.spans[c] = [2]int{start, len(s.cellBuf)}
					case storeio.RawColMasked:
						if (mask[sr>>3]>>(sr&7))&1 == 0 {
							s.spans[c] = [2]int{-1, -1}
							continue
						}
						dense := 0
						for k := range sr {
							if (mask[k>>3]>>(k&7))&1 != 0 {
								dense++
							}
						}
						start := len(s.cellBuf)
						var ok bool
						if s.cellBuf, ok = v.AppendRow(s.cellBuf, dense); !ok {
							return nil, nil, errBadResultRows
						}
						s.spans[c] = [2]int{start, len(s.cellBuf)}
					default:
						return nil, nil, errBadResultRows
					}
				}
				for c := range ncols {
					if s.spans[c][0] < 0 {
						s.spelled[c] = nil
					} else {
						s.spelled[c] = s.cellBuf[s.spans[c][0]:s.spans[c][1]]
					}
				}
				if err := w.AppendSpellings(s.spelled, s.outputs); err != nil {
					return nil, nil, errBadResultRows
				}
			}
		}
	}
	out, _ := w.finishRead(nil)
	s.buf = out
	if limits.Bytes > 0 && len(out) > limits.Bytes {
		return nil, nil, errBadResultRows
	}
	// Copy to an owned slice so resp.Rows outlives the pooled scratch buffer.
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, rem, nil
}

func (d *deccur) responseColumns(ws *ResponseDecodeWorkspace) []Column {
	n := int(d.uvarint32())
	// Each column takes at least a byte each for its name length and type.
	if n > maxColumns || n > len(d.b)/2 {
		d.fail(errImpossibleCount)
	}
	if n == 0 || d.bad() {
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
	b := d.b
	for i := range columns {
		if len(b) < 2 || int(b[0]) > len(b)-2 || b[0]|b[int(b[0])+1] >= 0x80 {
			d.b = b
			d.longColumns(columns[i:])
			return columns
		}
		n := int(b[0])
		columns[i] = Column{Name: byteview.String(b[1 : n+1]), TypeOID: int32(b[n+1])}
		b = b[n+2:]
	}
	d.b = b
	return columns
}

// EncodeSQLReadCWPTInto encodes a clean, overlay-free primary .vjc table scan
// straight into a ResponseRows frame carrying zero-transcode CWPT bytes
// (single-shape, masked union, or multi-shape) with zero allocations warm.
// Returns handled=false without modifying the result when the table has pending
// overlay writes, overflow values, unsupported encodings, or would exceed limit.
func EncodeSQLReadCWPTInto(
	dst []byte,
	names []string,
	table *durable.Table,
	pf *durable.ProjectionFilter,
	lower, upper []byte,
	limit int,
	ws *durable.RawStreamScratch,
) ([]byte, int, bool, error) {
	if table == nil || pf == nil || len(names) == 0 || ws == nil {
		return dst, 0, false, nil
	}
	limit = min(limit, maxFrameBody+5)
	b, err := beginSQLRead(dst, names, limit)
	if err != nil {
		return dst, 0, false, err
	}
	start := len(b)
	res, err := table.VisitRawColumnStreams(pf, lower, upper, false, nil, ws, func(frame durable.RawStreamFrame) error {
		var aerr error
		switch frame.Kind {
		case durable.RawFrameSingle:
			b, aerr = colwire.AppendPassthroughBatch(b, frame.Rows, frame.Streams)
		case durable.RawFrameMasked:
			b, aerr = colwire.AppendMaskedPassthroughBatch(b, frame.Rows, frame.Masked)
		case durable.RawFrameMultiShape:
			b, aerr = colwire.AppendMultiShapePassthroughBatch(b, frame.Multi)
		default:
			return errBadResultRows
		}
		if aerr != nil {
			return aerr
		}
		if len(b) > limit {
			return errSQLReadFrameBound
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, errSQLReadFrameBound) {
			return b[:start], 0, false, nil
		}
		return dst, 0, false, err
	}
	if !res.Handled {
		return b[:start], 0, false, nil
	}
	if res.Rows == 0 {
		b = append(b, emptyResult...)
	}
	out, err := finishSQLRead(b, res.Rows, nil, names, limit)
	if err != nil {
		return dst, 0, false, err
	}
	return out, res.Rows, true, nil
}

// longColumns decodes columns whose name lengths or types may take more than a
// byte.
func (d *deccur) longColumns(columns []Column) {
	for i := range columns {
		size := d.uvarint32()
		if uint64(size) > uint64(len(d.b)) {
			d.fail(errTruncated)
			return
		}
		name := d.b[:size]
		d.b = d.b[size:]
		columns[i] = Column{Name: byteview.String(name), TypeOID: int32(d.uvarint32())}
	}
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
	var run, rows colwire.Rows
	for {
		n, _ := cursor.NextRun(4096, nil)
		if n == 0 {
			return rows
		}
		run.SetRun(&cursor, columns, n)
		rows.AppendOwned(&run, n)
	}
}
