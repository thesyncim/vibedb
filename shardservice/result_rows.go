package shardservice

import (
	"encoding/binary"
	"errors"
	"math/bits"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/memlife"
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

// Limit the batch geometry as well as encoded bytes. A compressed column
// may represent many more cells than its wire length suggests.
const (
	maxPooledResultColumns = 256
	maxPooledResultCells   = 32 << 10
	maxPooledResultBytes   = 1 << 20
)

func poolResultShape(rows, columns int) bool {
	return columns <= maxPooledResultColumns && rows <= maxPooledResultCells/max(1, columns)
}

var resultWriterPool = memlife.NewPool(func() *colwire.StreamWriter {
	return colwire.NewStreamWriter(0, colwire.StreamOptions{})
}, nil)

// resultWriter is a pooled stream writer over a frame buffer: the values of
// the result go straight into the frame.
type resultWriter struct {
	*colwire.StreamWriter
	at      int
	columns int
}

// beginResultRows starts a result of columns columns at the end of dst. The
// result fails with colwire.ErrStreamBytes beyond maxBytes before compression.
func beginResultRows(dst []byte, columns, maxBytes int) resultWriter {
	w := resultWriter{StreamWriter: resultWriterPool.Get(), at: len(dst), columns: columns}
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
	keep := poolResultShape(w.Rows(), w.columns) && len(w.Buffer())-w.at <= maxPooledResultBytes
	w.Release()
	if keep {
		resultWriterPool.Put(w.StreamWriter)
	}
}

func (e *encbuf) resultRows(rows *colwire.Rows, columns int) error {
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

var resultDecoderPool = memlife.NewPool(nil, func(d *colwire.Decoder) bool {
	keep := poolResultShape(d.Rows(), d.Columns())
	d.Detach()
	return keep
})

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
	if allowRaw && ws != nil && ws.RawColwire && (colwire.IsPassthrough(d.b) || isCSBA(d.b)) {
		rows, rest, err := scanAdaptiveStream(d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		ws.RawIsCWPT = true
		end := len(d.b) - len(rest)
		ws.RawStream = d.b[:end:end]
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
		end := len(d.b) - len(rest)
		ws.RawStream = d.b[:end:end]
		ws.RawRows = rows
		ws.RawColumns = columns
		ws.RawLimits = limits
		d.b = rest
		resp.Rows = colwire.Rows{}
		return nil
	}
	if colwire.IsPassthrough(d.b) || isCSBA(d.b) {
		if ws != nil && cap(ws.cwptBuf) > 0 {
			cw, rest, err := decodeCWPTToColwireInto(ws.cwptBuf[:0], d.b, limits, true)
			if err != nil {
				ws.cwptBuf = cw[:0]
				return errBadResultRows
			}
			ws.cwptBuf = cw
			if _, err := ws.decoder.ReadRows(&ws.rows, cw, limits); err != nil {
				return errBadResultRows
			}
			d.b = rest
			resp.Rows = ws.rows
			return nil
		}
		cw, rest, err := decodeCWPTToColwireInto(nil, d.b, limits, false)
		if err != nil {
			return errBadResultRows
		}
		if ws != nil {
			ws.cwptBuf = cw
			if _, err := ws.decoder.ReadRows(&ws.rows, cw, limits); err != nil {
				return errBadResultRows
			}
			d.b = rest
			resp.Rows = ws.rows
			return nil
		}
		decoder := resultDecoderPool.Get()
		_, err = decoder.ReadRows(&resp.Rows, cw, limits)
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
	decoder := resultDecoderPool.Get()
	rest, err := decoder.ReadRows(&resp.Rows, d.b, limits)
	resultDecoderPool.Put(decoder)
	if err != nil {
		return errBadResultRows
	}
	d.b = rest
	return nil
}

const (
	csbaMagic0    = 'C'
	csbaMagic1    = 'S'
	csbaMagic2    = 'B'
	csbaMagic3    = 'A'
	csbaVersion   = 1
	csbaHdrLen    = 20
	csbaFlagNulls = 0x01
)

func isCSBA(src []byte) bool {
	return len(src) >= 4 &&
		src[0] == csbaMagic0 && src[1] == csbaMagic1 &&
		src[2] == csbaMagic2 && src[3] == csbaMagic3
}

func parseCSBAFrame(src []byte, limits colwire.DecodeLimits) (colTypes []byte, nullColMask []byte, nullRows []byte, csb2Frame []byte, nrows int, bodyLen int, rest []byte, err error) {
	if len(src) < csbaHdrLen || !isCSBA(src) || src[4] != csbaVersion {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	flags := src[5]
	if flags&^csbaFlagNulls != 0 {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	ncols := int(binary.LittleEndian.Uint16(src[6:8]))
	rows := binary.LittleEndian.Uint32(src[8:12])
	bl := binary.LittleEndian.Uint32(src[12:16])
	wantSum := binary.LittleEndian.Uint32(src[16:20])
	if ncols != limits.Columns || ncols <= 0 ||
		uint64(bl) > uint64(len(src)-csbaHdrLen) ||
		(limits.Bytes > 0 && uint64(bl) > uint64(limits.Bytes)) {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	body := src[csbaHdrLen : csbaHdrLen+int(bl) : csbaHdrLen+int(bl)]
	if storeio.PageChecksum(body) != wantSum {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	if len(body) < ncols {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	colTypes = body[:ncols]
	for _, ct := range colTypes {
		if colwire.StreamColType(ct) > colwire.StreamColStructural {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
	}
	pos := ncols
	if flags&csbaFlagNulls != 0 {
		colMaskBytes := (ncols + 7) / 8
		if uint64(colMaskBytes) > uint64(len(body)-pos) {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
		nullColMask = body[pos : pos+colMaskBytes]
		pos += colMaskBytes
		if tail := uint(ncols & 7); tail != 0 && nullColMask[colMaskBytes-1]>>tail != 0 {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
		nullCols := 0
		for _, b := range nullColMask {
			nullCols += bits.OnesCount8(b)
		}
		rowMaskBytes := (int(rows) + 7) / 8
		totalNullBytes := uint64(nullCols) * uint64(rowMaskBytes)
		if totalNullBytes > uint64(len(body)-pos) {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
		nullRows = body[pos : pos+int(totalNullBytes)]
		pos += int(totalNullBytes)
	}
	csb2Frame = body[pos:len(body):len(body)]
	if len(csb2Frame) < 20 || string(csb2Frame[:4]) != "CSB2" {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	csb2CRC := binary.LittleEndian.Uint32(csb2Frame[len(csb2Frame)-4:])
	if storeio.PageChecksum(csb2Frame[:len(csb2Frame)-4]) != csb2CRC {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	return colTypes, nullColMask, nullRows, csb2Frame, int(rows), int(bl), src[csbaHdrLen+int(bl):], nil
}

func scanAdaptiveStream(src []byte, limits colwire.DecodeLimits) (rows int, rest []byte, err error) {
	if !colwire.IsPassthrough(src) && !isCSBA(src) {
		return 0, nil, errBadResultRows
	}
	total := 0
	totalBytes := 0
	for colwire.IsPassthrough(src) || isCSBA(src) {
		if colwire.IsPassthrough(src) {
			sub := limits
			if sub.Rows > 0 {
				sub.Rows -= total
			}
			if sub.Bytes > 0 {
				sub.Bytes -= totalBytes
			}
			r, next, serr := colwire.ScanPassthroughStream(src, sub)
			if serr != nil {
				return 0, nil, errBadResultRows
			}
			total += r
			totalBytes += len(src) - len(next)
			src = next
			continue
		}
		_, _, _, _, nrows, bl, next, perr := parseCSBAFrame(src, limits)
		if perr != nil {
			return 0, nil, errBadResultRows
		}
		if (limits.Bytes > 0 && uint64(bl) > uint64(limits.Bytes-totalBytes)) ||
			(limits.Rows > 0 && uint64(nrows) > uint64(limits.Rows-total)) ||
			(nrows != 0 && limits.Columns > 0 && uint64(nrows) > uint64(limits.Cells)/uint64(limits.Columns)-uint64(total)) {
			return 0, nil, errBadResultRows
		}
		total += nrows
		totalBytes += bl
		src = next
	}
	return total, src, nil
}

type cwptToColwireScratch struct {
	dec         colwire.PassthroughDecoder
	blkWS       colwire.PassthroughBlockScratch
	blocks      []storeio.ColumnBlock
	outputs     []int
	spelled     [][]byte
	spans       [][2]int
	cellBuf     []byte
	shapeNext   []int
	shapeLastSR []int
	shapeDense  []int
	buf         []byte
	csbDec      *colwire.StreamBatchDecoder
	csbSpec     []colwire.StreamColSpec
	csbOut      colwire.StreamBatchOutput
	csbNullOff  []int
}

var cwptToColwirePool = memlife.NewPool(nil, (*cwptToColwireScratch).reset)

func (s *cwptToColwireScratch) reset() bool {
	if !poolResultShape(s.dec.Rows(), cap(s.outputs)) || cap(s.shapeNext) > maxPooledResultCells ||
		cap(s.shapeDense) > maxPooledResultCells || cap(s.csbSpec) > maxPooledResultColumns {
		return false
	}
	s.dec.Release()
	s.blkWS.Release()
	s.blocks = memlife.ResetSlice(s.blocks[:cap(s.blocks)], maxPooledResultColumns)
	s.spelled = memlife.ResetSlice(s.spelled[:cap(s.spelled)], maxPooledResultColumns)
	s.spans = memlife.ReuseCap(s.spans, maxPooledResultColumns)
	s.cellBuf = memlife.ReuseBytes(s.cellBuf, maxFrameArenaBytes)
	s.buf = memlife.ReuseBytes(s.buf, maxPooledResultBytes)
	if s.csbDec != nil {
		s.csbDec.Reset()
	}
	cells, size := maxPooledResultCells, maxPooledResultBytes
	cols := s.csbOut.Cols[:cap(s.csbOut.Cols)]
	for i := range cols {
		col := &cols[i]
		cells -= cap(col.Ints) + cap(col.Floats) + cap(col.Strings)
		if cells < 0 {
			return false
		}
		col.Strings = memlife.ResetSlice(col.Strings[:cap(col.Strings)], maxPooledResultCells)
	}
	for _, data := range s.csbOut.StringBytes[:cap(s.csbOut.StringBytes)] {
		size -= cap(data)
		if size < 0 {
			return false
		}
	}
	return true
}

func decodeCWPTToColwireInto(dst, src []byte, limits colwire.DecodeLimits, useCallerDst bool) ([]byte, []byte, error) {
	s := cwptToColwirePool.Get()
	ncols, total := limits.Columns, 0
	defer func() {
		// The last frame can be much smaller than the earlier frames
		// that sized the decoder's internal workspace.
		if poolResultShape(total, ncols) {
			cwptToColwirePool.Put(s)
		}
	}()
	s.dec.MaxRows = limits.Rows
	s.dec.MaxBytes = limits.Bytes
	if cap(s.outputs) < ncols {
		s.outputs = make([]int, ncols)
	} else {
		s.outputs = s.outputs[:ncols]
	}
	for i := range ncols {
		s.outputs[i] = i
	}
	baseBuf := s.buf[:0]
	if useCallerDst {
		baseBuf = dst[:0]
	}
	w := beginResultRows(baseBuf, ncols, limits.Bytes)
	finishErr := func() ([]byte, []byte, error) {
		out, _ := w.finishRead(errBadResultRows)
		if useCallerDst {
			return out[:0], nil, errBadResultRows
		}
		s.buf = out
		return nil, nil, errBadResultRows
	}
	rem := src
	for colwire.IsPassthrough(rem) || isCSBA(rem) {
		if isCSBA(rem) {
			colTypes, nullColMask, nullRows, csb2Frame, nrows, _, next, perr := parseCSBAFrame(rem, limits)
			if perr != nil {
				return finishErr()
			}
			rem = next
			if limits.Rows > 0 && nrows > limits.Rows-total {
				return finishErr()
			}
			total += nrows
			if nrows == 0 {
				continue
			}
			same := s.csbDec != nil && len(s.csbSpec) == len(colTypes)
			if same {
				for i, ct := range colTypes {
					if s.csbSpec[i].Type != colwire.StreamColType(ct) {
						same = false
						break
					}
				}
			}
			if same {
				s.csbDec.Reset()
			} else {
				s.csbSpec = s.csbSpec[:0]
				for _, ct := range colTypes {
					s.csbSpec = append(s.csbSpec, colwire.StreamColSpec{Type: colwire.StreamColType(ct), MaxDictEntries: 65536})
				}
				s.csbDec = colwire.NewStreamBatchDecoder(s.csbSpec)
			}
			if err := s.csbDec.DecodeBatchInto(&s.csbOut, csb2Frame); err != nil {
				return finishErr()
			}
			if cap(s.csbNullOff) < ncols {
				s.csbNullOff = make([]int, ncols)
			} else {
				s.csbNullOff = s.csbNullOff[:ncols]
			}
			rowMaskBytes := (nrows + 7) / 8
			off := 0
			for c := range ncols {
				if nullColMask != nil && (nullColMask[c>>3]>>(c&7))&1 != 0 {
					s.csbNullOff[c] = off
					off += rowMaskBytes
				} else {
					s.csbNullOff[c] = -1
				}
			}
			if cap(s.spelled) < ncols {
				s.spelled = make([][]byte, ncols)
				s.spans = make([][2]int, ncols)
			} else {
				s.spelled = s.spelled[:ncols]
				s.spans = s.spans[:ncols]
			}
			for r := range nrows {
				s.cellBuf = s.cellBuf[:0]
				for c := range ncols {
					if bmOff := s.csbNullOff[c]; bmOff >= 0 && (nullRows[bmOff+(r>>3)]>>(r&7))&1 != 0 {
						s.spans[c] = [2]int{-1, -1}
						continue
					}
					start := len(s.cellBuf)
					switch colwire.StreamColType(colTypes[c]) {
					case colwire.StreamColInt64:
						s.cellBuf = appendInt64ASCII(s.cellBuf, s.csbOut.Cols[c].Ints[r])
					case colwire.StreamColDecimal:
						s.cellBuf = append(s.cellBuf, s.csbOut.Cols[c].Strings[r]...)
					case colwire.StreamColDict, colwire.StreamColStructural:
						s.cellBuf = appendQuotedJSON(s.cellBuf, s.csbOut.Cols[c].Strings[r])
					default:
						return finishErr()
					}
					s.spans[c] = [2]int{start, len(s.cellBuf)}
				}
				for c := range ncols {
					if s.spans[c][0] < 0 {
						s.spelled[c] = nil
					} else {
						s.spelled[c] = s.cellBuf[s.spans[c][0]:s.spans[c][1]]
					}
				}
				if err := w.AppendSpellings(s.spelled, s.outputs); err != nil {
					return finishErr()
				}
			}
			continue
		}
		// A shorter frame can hide columns and masks from the next Release.
		s.dec.Release()
		var err error
		rem, err = s.dec.Decode(rem)
		if err != nil || s.dec.Columns() != ncols {
			return finishErr()
		}
		rows := s.dec.Rows()
		if limits.Rows > 0 && rows > limits.Rows-total {
			return finishErr()
		}
		total += rows
		keepMask := s.dec.KeepMask()
		if !s.dec.IsMultiShape() && s.dec.SkipRows() == 0 && keepMask == nil {
			blocks, err := s.dec.DecodeToBlocks(s.blocks, &s.blkWS)
			if err != nil {
				return finishErr()
			}
			s.blocks = blocks
			if err := w.AppendBlocks(rows, blocks, s.outputs); err != nil {
				return finishErr()
			}
		} else {
			sc := s.dec.ShapeCount()
			if cap(s.shapeNext) < sc {
				s.shapeNext = make([]int, sc)
			} else {
				s.shapeNext = s.shapeNext[:sc]
			}
			clear(s.shapeNext)
			denseSlots := sc * ncols
			if cap(s.shapeLastSR) < denseSlots {
				s.shapeLastSR = make([]int, denseSlots)
				s.shapeDense = make([]int, denseSlots)
			} else {
				s.shapeLastSR = s.shapeLastSR[:denseSlots]
				s.shapeDense = s.shapeDense[:denseSlots]
			}
			clear(s.shapeLastSR)
			clear(s.shapeDense)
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
							return finishErr()
						}
						s.spans[c] = [2]int{start, len(s.cellBuf)}
					case storeio.RawColMasked:
						if (mask[sr>>3]>>(sr&7))&1 == 0 {
							s.spans[c] = [2]int{-1, -1}
							continue
						}
						slot := sh*ncols + c
						dense := s.shapeDense[slot] + countMaskBitsRange(mask, s.shapeLastSR[slot], sr)
						s.shapeLastSR[slot] = sr + 1
						s.shapeDense[slot] = dense + 1
						start := len(s.cellBuf)
						var ok bool
						if s.cellBuf, ok = v.AppendRow(s.cellBuf, dense); !ok {
							return finishErr()
						}
						s.spans[c] = [2]int{start, len(s.cellBuf)}
					default:
						return finishErr()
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
					return finishErr()
				}
			}
		}
	}
	out, _ := w.finishRead(nil)
	if useCallerDst {
		if limits.Bytes > 0 && len(out) > limits.Bytes {
			return out[:0], nil, errBadResultRows
		}
		return out, rem, nil
	}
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

func appendInt64ASCII(dst []byte, v int64) []byte {
	var buf [20]byte
	i := len(buf)
	neg := v < 0
	u := uint64(v)
	if neg {
		u = -u
	}
	for {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
		if u == 0 {
			break
		}
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return append(dst, buf[i:]...)
}

func appendQuotedJSON(dst, raw []byte) []byte {
	dst = append(dst, '"')
	dst = append(dst, raw...)
	return append(dst, '"')
}
