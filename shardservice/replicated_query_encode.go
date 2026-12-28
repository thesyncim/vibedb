package shardservice

import (
	"context"
	"encoding/binary"
	"errors"
	"math/bits"
	"runtime/trace"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	sqlReadEncodeInitialCap = 4 << 10
	sqlReadEncodeMaxPoolCap = maxFrameArenaBytes
)

var sqlReadEncodePool = memlife.NewBytePool(sqlReadEncodeInitialCap, sqlReadEncodeMaxPoolCap)

func releaseSQLReadEncodeBuf(bufPtr *[]byte, b []byte) {
	// Retain the original buffer if encoding failed or outgrew the cap.
	clear(b)
	if b != nil && cap(b) <= sqlReadEncodeMaxPoolCap {
		*bufPtr = b
	} else {
		clear((*bufPtr)[:cap(*bufPtr)])
	}
	sqlReadEncodePool.Put(bufPtr)
}

var errSQLReadFrameBound = errors.New("shardservice: encoded SQL result exceeds its frame budget")

// resultWindowFactor relates the two bounds of a reply of limit bytes: its
// frame stays within limit, and its values before compression within this many
// times limit. The encoder counts ten bytes for an integer that may be one
// digit, so a smaller factor would page results that fit as text.
const resultWindowFactor = 2

// startResultFrame starts a ResponseRows frame in dst up to its column names.
func startResultFrame(dst []byte, columns, limit int) ([]byte, error) {
	if columns > maxColumns {
		return nil, errFieldTooLarge
	}
	b := dst[:0]
	if cap(b) == 0 {
		b = make([]byte, 0, min(max(limit, 0), sqlReadEncodeInitialCap))
	}
	b = append(b, tagResponse, 0, 0, 0, 0, wireVersion, uint8(ResponseRows))
	return binary.AppendUvarint(b, uint64(columns)), nil
}

func beginCursorFrame(columns []Column) ([]byte, error) {
	b, err := startResultFrame(nil, len(columns), maxFrameBody)
	if err != nil {
		return nil, err
	}
	for i := range columns {
		b = appendColumn(b, columns[i].Name, columns[i].TypeOID)
	}
	return b, nil
}

func finishCursorFrame(b []byte, observed hlc.Timestamp, cursor uint64) ([]byte, error) {
	b = append(b, 0) // no inner read position; the RF3 envelope carries the fenced cut
	if !observed.IsEmpty() {
		b = append(b, observedTimestampMarker)
		b = observed.AppendBinary(b)
	}
	if cursor != 0 {
		b = append(b, sqlCursorMarker)
		b = binary.BigEndian.AppendUint64(b, cursor)
	}
	if len(b) > maxFrameBody+5 {
		return nil, errFrameTooLarge
	}
	binary.BigEndian.PutUint32(b[1:5], uint32(len(b)-1))
	return b, nil
}

// encodeSQLReadCursorInto encodes the cursor's rows as a ResponseRows frame
// into dst[:0], so callers holding a reusable lease buffer avoid per-query
// frame allocations and copies. A result past either bound of
// resultWindowFactor fails with errSQLReadFrameBound.
func encodeSQLReadCursorInto(dst []byte, cursor query.Cursor, names []string, limit int, cancel *query.CancelFlag) ([]byte, error) {
	limit = min(limit, maxFrameBody+5)
	b, err := beginSQLRead(dst, names, limit)
	if err != nil {
		return nil, err
	}
	b, rows, done, err := colwire.AppendFewRows(b, len(names), &cursor, cancel)
	if !done {
		w := beginResultRows(b, len(names), resultWindowFactor*limit)
		err = w.AppendCursor(&cursor, cancel)
		b, rows = w.finishRead(err)
	} else if rows == 0 {
		b = append(b, emptyResult...)
	}
	return finishSQLRead(b, rows, err, names, limit)
}

// sqlColumnReader is a prepared read that can hand over stored columns.
type sqlColumnReader interface {
	QueryColumnsInto(context.Context, []any, query.ColumnSink, *sqldriver.Cursor) (bool, error)
	Columns() []string
}

// sqlReadSink starts a reply when the first stored columns arrive.
type sqlReadSink struct {
	w        resultWriter
	dst      []byte
	names    []string
	limit    int
	started  bool
	raw      durable.RawStreamScratch
	cwptOut  []byte
	cwptRows int
	cwptUsed bool
	trimMask []byte
	csba     csbaEncodeScratch
}

var sqlReadSinkPool = memlife.NewPool(nil, (*sqlReadSink).reset)

func (s *sqlReadSink) reset() bool {
	// VisitRawColumnStreamsFiltered closes its cursor. Its private filter
	// and leaf views are valid only for the lifetime of the read cut.
	s.raw = durable.RawStreamScratch{}
	s.w = resultWriter{}
	s.dst, s.names, s.cwptOut = nil, nil, nil
	s.limit, s.cwptRows = 0, 0
	s.started, s.cwptUsed = false, false
	s.trimMask = memlife.ReuseBytes(s.trimMask, maxFrameArenaBytes)
	return s.csba.resetForPool()
}

func (s *sqlReadSink) start() error {
	if s.started {
		return nil
	}
	b, err := beginSQLRead(s.dst, s.names, s.limit)
	if err != nil {
		return err
	}
	s.w, s.started = beginResultRows(b, len(s.names), resultWindowFactor*s.limit), true
	return nil
}

func (s *sqlReadSink) AppendBlocks(rows int, blocks []storeio.ColumnBlock, outputs []int) error {
	if err := s.start(); err != nil {
		return err
	}
	return s.w.AppendBlocks(rows, blocks, outputs)
}

func (s *sqlReadSink) AppendSpellings(values [][]byte, outputs []int) error {
	if err := s.start(); err != nil {
		return err
	}
	return s.w.AppendSpellings(values, outputs)
}

func (s *sqlReadSink) SplitShapes() bool { return !s.started || s.w.SplitShapes() }

var errCWPTLimitReached = errors.New("shardservice: cwpt sql limit reached")

func (s *sqlReadSink) TryStreamRaw(
	snap *durable.Snapshot,
	filter *durable.ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	sqlLimit int,
	rowLimit int,
	cancel *query.CancelFlag,
) (int, bool, error) {
	return s.TryStreamRawFiltered(snap, filter, lower, upper, lowerExclusive, nil, sqlLimit, rowLimit, cancel)
}

func (s *sqlReadSink) TryStreamRawFiltered(
	snap *durable.Snapshot,
	filter *durable.ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	leafQuery *storeio.LeafQuery,
	sqlLimit int,
	rowLimit int,
	cancel *query.CancelFlag,
) (int, bool, error) {
	if s.started || snap == nil || filter == nil || len(s.names) == 0 {
		return 0, false, nil
	}
	if cancel != nil && cancel.Canceled() {
		return 0, false, nil
	}
	b, err := beginSQLRead(s.dst, s.names, s.limit)
	if err != nil {
		return 0, false, nil
	}
	if sqlLimit == 0 {
		b = append(b, emptyResult...)
		s.cwptOut = b
		s.cwptRows = 0
		s.cwptUsed = true
		s.started = true
		return 0, true, nil
	}
	total := 0
	hitLimit := false
	res, err := snap.VisitRawColumnStreamsFiltered(filter, lower, upper, lowerExclusive, leafQuery, nil, &s.raw, func(frame durable.RawStreamFrame) error {
		if cancel != nil && cancel.Canceled() {
			return errSQLReadFrameBound
		}
		var aerr error
		var emitted int
		if frame.KeepMask != nil {
			keepRows := frame.KeepRows
			mask := frame.KeepMask
			if sqlLimit >= 0 && keepRows >= sqlLimit-total {
				rem := sqlLimit - total
				if rem <= 0 {
					hitLimit = true
					return errCWPTLimitReached
				}
				if rem < keepRows {
					if cap(s.trimMask) < len(mask) {
						s.trimMask = make([]byte, len(mask))
					}
					trimmed := s.trimMask[:len(mask)]
					copy(trimmed, mask)
					seen := 0
					for i := range trimmed {
						if seen >= rem {
							trimmed[i] = 0
							continue
						}
						v := trimmed[i]
						if v == 0 {
							continue
						}
						pc := bits.OnesCount8(v)
						if seen+pc <= rem {
							seen += pc
							continue
						}
						var out byte
						for v != 0 && seen < rem {
							bit := bits.TrailingZeros8(v)
							out |= 1 << uint(bit)
							v &= v - 1
							seen++
						}
						trimmed[i] = out
					}
					mask = trimmed
					keepRows = rem
				}
				hitLimit = true
			}
			if rowLimit >= 0 && keepRows > rowLimit-total {
				return errSQLReadFrameBound
			}
			if keepRows*2 < frame.Rows {
				if out, ok := s.tryAppendCSBA(b, &frame, mask, keepRows); ok {
					b = out
					emitted = keepRows
					goto afterFrame
				}
			}
			switch frame.Kind {
			case durable.RawFrameSingle:
				b, aerr = colwire.AppendPassthroughBatchRowMask(b, frame.Rows, keepRows, mask, frame.Streams)
			case durable.RawFrameMasked:
				b, aerr = colwire.AppendMaskedPassthroughBatchRowMask(b, frame.Rows, keepRows, mask, frame.Masked)
			case durable.RawFrameMultiShape:
				b, aerr = colwire.AppendMultiShapePassthroughBatchRowMask(b, keepRows, mask, frame.Multi)
			default:
				return errSQLReadFrameBound
			}
			emitted = keepRows
		afterFrame:
		} else {
			skip := frame.Skip
			take := frame.Take
			if skip == 0 && take == 0 {
				take = frame.Rows
			}
			if sqlLimit >= 0 && take >= sqlLimit-total {
				take = sqlLimit - total
				if take <= 0 {
					hitLimit = true
					return errCWPTLimitReached
				}
				hitLimit = true
			}
			if rowLimit >= 0 && take > rowLimit-total {
				return errSQLReadFrameBound
			}
			switch frame.Kind {
			case durable.RawFrameSingle:
				b, aerr = colwire.AppendPassthroughBatchSlice(b, frame.Rows, skip, take, frame.Streams)
			case durable.RawFrameMasked:
				b, aerr = colwire.AppendMaskedPassthroughBatchSlice(b, frame.Rows, skip, take, frame.Masked)
			case durable.RawFrameMultiShape:
				b, aerr = colwire.AppendMultiShapePassthroughBatchSlice(b, skip, take, frame.Multi)
			default:
				return errSQLReadFrameBound
			}
			emitted = take
		}
		if aerr != nil {
			return aerr
		}
		total += emitted
		if len(b) > s.limit {
			return errSQLReadFrameBound
		}
		if hitLimit {
			return errCWPTLimitReached
		}
		return nil
	})
	if hitLimit && errors.Is(err, errCWPTLimitReached) {
		err = nil
		res.Handled = true
		res.Rows = total
	}
	if err != nil || !res.Handled {
		if cap(b) <= cap(s.dst) {
			s.dst = b[:0]
		}
		return 0, false, nil
	}
	if res.Rows == 0 {
		b = append(b, emptyResult...)
	}
	s.cwptOut = b
	s.cwptRows = res.Rows
	s.cwptUsed = true
	s.started = true
	return res.Rows, true, nil
}

// encodeSQLReadInto runs read and encodes its rows as encodeSQLReadCursorInto
// does. Rows that are a plain projection of stored ones go from the stored
// columns into the frame without becoming cells; others pass through cursor,
// which the caller closes.
func encodeSQLReadInto(ctx context.Context, dst []byte, read sqlColumnReader, args []any, cursor *sqldriver.Cursor, limit int, cancel *query.CancelFlag) ([]byte, error) {
	limit = min(limit, maxFrameBody+5)
	sink := sqlReadSinkPool.Get()
	sink.dst, sink.names, sink.limit = dst, read.Columns(), limit
	defer sqlReadSinkPool.Put(sink)
	streamed, err := read.QueryColumnsInto(ctx, args, sink, cursor)
	if !streamed && err == nil {
		defer trace.StartRegion(ctx, "sql.read.encode").End()
		return encodeSQLReadCursorInto(dst, cursor.Snapshot(), sink.names, limit, cancel)
	}
	if sink.cwptUsed {
		return finishSQLRead(sink.cwptOut, sink.cwptRows, err, sink.names, limit)
	}
	if err == nil {
		err = sink.start()
	}
	if !sink.started {
		return nil, err
	}
	b, rows := sink.w.finishRead(err)
	return finishSQLRead(b, rows, err, sink.names, limit)
}

// beginSQLRead returns the frame up to its result.
func beginSQLRead(dst []byte, names []string, limit int) ([]byte, error) {
	b, err := startResultFrame(dst, len(names), limit)
	if err != nil {
		return nil, err
	}
	size, longest := 2*len(names), 0
	for i := range names {
		size += len(names[i])
		longest = max(longest, len(names[i]))
	}
	if longest < 0x80 {
		// As appendColumn, in one pass over room made once.
		b = slices.Grow(b, size)
		out := b[len(b) : len(b)+size]
		b = b[:len(b)+size]
		for i := range names {
			name := names[i]
			n := len(name)
			out[0] = byte(n)
			copy(out[1:], name)
			out[n+1] = pgOIDJSON
			out = out[n+2:]
		}
	} else {
		for _, name := range names {
			b = appendColumn(b, name, pgOIDJSON)
		}
	}
	if len(b)+5 > limit { // with an empty result and the absent read position
		clear(b)
		return nil, errSQLReadFrameBound
	}
	return b, nil
}

// finishSQLRead completes a frame that holds a result of rows rows, or fails
// with err and clears it.
func finishSQLRead(b []byte, rows int, err error, names []string, limit int) ([]byte, error) {
	if err != nil {
		clear(b)
		if errors.Is(err, colwire.ErrStreamBytes) {
			err = errSQLReadFrameBound
		}
		return nil, err
	}
	b = append(b, 0) // no inner read position; the RF3 envelope carries the fenced cut
	if len(b) > limit || rows > maxRows || rows != 0 && len(names) == 0 {
		clear(b)
		return nil, errSQLReadFrameBound
	}
	binary.BigEndian.PutUint32(b[1:5], uint32(len(b)-1))
	return b, nil
}

// encodeSQLReadCursor produces the ordinary ResponseRows grammar directly from
// the borrowed cursor in a single pass. Visible rows (including HAVING, OFFSET,
// and LIMIT) are encoded directly into a pooled scratch buffer while enforcing
// every byte and row bound, then copied into one exact-sized owned frame. The
// frame outlives the cursor without a detached row/cell matrix or a second
// cursor scan.
func encodeSQLReadCursor(cursor query.Cursor, names []string, limit int, cancel *query.CancelFlag) ([]byte, error) {
	bufPtr := sqlReadEncodePool.Get(0)
	b, err := encodeSQLReadCursorInto(*bufPtr, cursor, names, limit, cancel)
	if err != nil {
		releaseSQLReadEncodeBuf(bufPtr, nil)
		return nil, err
	}
	out := make([]byte, len(b))
	copy(out, b)
	releaseSQLReadEncodeBuf(bufPtr, b)
	return out, nil
}

// Error replies retain the ordinary encoder and identical frame admission.
func (response *ShardResponse) encodeSQLReadError(limit int) ([]byte, error) {
	if !response.fitsSQLBudget(limit) {
		return nil, errSQLReadFrameBound
	}
	bufPtr := sqlReadEncodePool.Get(0)
	base := (*bufPtr)[:0]
	e := encbuf{b: append(base, tagResponse, 0, 0, 0, 0)}
	if err := e.shardResponse(response); err != nil {
		releaseSQLReadEncodeBuf(bufPtr, e.b)
		return nil, err
	}
	if len(e.b)-5 > maxFrameBody {
		releaseSQLReadEncodeBuf(bufPtr, e.b)
		return nil, errFrameTooLarge
	}
	binary.BigEndian.PutUint32(e.b[1:5], uint32(len(e.b)-1))
	out := make([]byte, len(e.b))
	copy(out, e.b)
	releaseSQLReadEncodeBuf(bufPtr, e.b)
	return out, nil
}

func stampEncodedSQLObservedTimestamp(encoded []byte, ts hlc.Timestamp, limit int) ([]byte, error) {
	return stampEncodedSQLObservedTimestampInto(encoded[:len(encoded):len(encoded)], ts, limit)
}

// stampEncodedSQLObservedTimestampInto appends the observed timestamp trailer
// in place when the caller-owned encoded slice has sufficient spare capacity,
// avoiding an extra allocation and full-frame copy on leased SQL responses.
func stampEncodedSQLObservedTimestampInto(encoded []byte, ts hlc.Timestamp, limit int) ([]byte, error) {
	if ts.IsEmpty() || len(encoded) < 5 {
		return encoded, nil
	}
	extra := 1 + hlc.BinarySize
	if len(encoded)+extra > min(limit, maxFrameBody+5) {
		return nil, errSQLReadFrameBound
	}
	out := encoded
	if cap(out)-len(out) < extra {
		out = make([]byte, len(encoded), len(encoded)+extra)
		copy(out, encoded)
	}
	out = append(out, observedTimestampMarker)
	out = ts.AppendBinary(out)
	binary.BigEndian.PutUint32(out[1:5], uint32(len(out)-1))
	return out, nil
}

// materializeBudget returns what is left of limit for the values of a result
// after its frame and column names.
func materializeBudget(names []string, limit int) (int, error) {
	if len(names) > maxColumns {
		return 0, errFieldTooLarge
	}
	left := min(limit, maxFrameBody+5) - 16
	for _, name := range names {
		left -= 8 + len(name)
	}
	if left < 0 {
		return 0, errSQLReadFrameBound
	}
	return left, nil
}

// materializeSQLReadCursor copies the cursor's rows into an owned response for
// a caller in this process. It charges what encodeSQLReadCursor bounds, the
// names and the values before compression, against limit.
func materializeSQLReadCursor(cursor query.Cursor, names []string, limit int, cancel *query.CancelFlag) (*ShardResponse, error) {
	left, err := materializeBudget(names, limit)
	if err != nil {
		return nil, err
	}
	nameBytes := 0
	for _, name := range names {
		nameBytes += len(name)
	}
	var nameBuf strings.Builder
	nameBuf.Grow(nameBytes)
	for _, name := range names {
		nameBuf.WriteString(name)
	}
	packedNames := nameBuf.String()
	columns := make([]Column, len(names))
	nameOff := 0
	for i, name := range names {
		columns[i] = Column{Name: packedNames[nameOff : nameOff+len(name)], TypeOID: pgOIDJSON}
		nameOff += len(name)
	}
	resp := &ShardResponse{Kind: ResponseRows, Columns: columns}
	var run, rows colwire.Rows
	for {
		n, err := cursor.NextRun(sqlCursorInputRows, cancel)
		if err != nil {
			return nil, err
		}
		if n == 0 {
			resp.Rows = rows
			return resp, nil
		}
		if len(names) == 0 || rows.Len()+n > maxRows {
			return nil, errSQLReadFrameBound
		}
		run.SetRun(&cursor, len(names), n)
		if size := run.PayloadBytes(); size > uint64(left) {
			return nil, errSQLReadFrameBound
		} else {
			left -= int(size)
		}
		rows.AppendOwned(&run, n)
	}
}

var directSQLRowsResponse = &ShardResponse{Kind: ResponseRows}

// materializeSQLReadCursorDirect writes owned query.Cell values directly into
// target.Result and target.Arena on the local fused SQL read path, avoiding
// the intermediate ShardResponse and per-query arena allocations.
func materializeSQLReadCursorDirect(
	cursor query.Cursor,
	names []string,
	limit int,
	cancel *query.CancelFlag,
	target *DirectSQLTarget,
) (*ShardResponse, error) {
	target.Populated = false
	target.RowCount = 0
	target.WireBytes = 0
	target.PayloadBytes = 0
	left, err := materializeBudget(names, limit)
	if err != nil {
		return nil, err
	}
	budget, frame := left, min(limit, maxFrameBody+5)
	cols := len(names)
	dst := target.Result
	prevCols := dst.Columns
	if cap(prevCols) < cols {
		for i := range prevCols {
			clear(prevCols[i].Cells)
		}
		dst.Columns = make([]query.ResultColumn, cols)
	} else {
		for i := cols; i < len(prevCols); i++ {
			clear(prevCols[i].Cells)
			prevCols[i] = query.ResultColumn{}
		}
		dst.Columns = prevCols[:cols]
	}
	for i, name := range names {
		cells := dst.Columns[i].Cells
		clear(cells)
		dst.Columns[i] = query.ResultColumn{Header: name, Cells: cells[:0]}
	}
	dst.RowCount = 0
	var arena []byte
	if target.Arena != nil {
		arena = (*target.Arena)[:0]
	}
	var run colwire.Rows
	rows := 0
	for {
		n, err := cursor.NextRun(sqlCursorInputRows, cancel)
		if err != nil {
			return nil, err
		}
		if n == 0 {
			break
		}
		if rows += n; cols == 0 || rows > maxRows {
			return nil, errSQLReadFrameBound
		}
		run.SetRun(&cursor, cols, n)
		size := run.PayloadBytes()
		if size > uint64(left) {
			return nil, errSQLReadFrameBound
		}
		left -= int(size)
		for c := range cols {
			cells := dst.Columns[c].Cells
			for _, cell := range run.Column(c) {
				cell, arena = query.OwnCellInto(arena, cell)
				cells = append(cells, cell)
			}
			dst.Columns[c].Cells = cells
		}
	}
	dst.RowCount = rows
	if target.Arena != nil {
		*target.Arena = arena
	}
	target.Populated = true
	target.RowCount = rows
	target.WireBytes = uint64(frame - left)
	target.PayloadBytes = uint64(budget - left)
	return directSQLRowsResponse, nil
}

const colByteSlabNull = ^uint32(0)

// colByteSlab stores variable-length column byte values in flat, pointer-free
// slices (0 GC pointers). Null entries are encoded with ln == colByteSlabNull.
type colByteSlab struct {
	data []byte
	off  []uint32
	ln   []uint32
}

func (s *colByteSlab) reset() {
	s.data = s.data[:0]
	s.off = s.off[:0]
	s.ln = s.ln[:0]
}

func (s *colByteSlab) appendSpan(off, ln uint32) {
	s.off = append(s.off, off)
	s.ln = append(s.ln, ln)
}

func (s *colByteSlab) appendNull() {
	s.off = append(s.off, 0)
	s.ln = append(s.ln, colByteSlabNull)
}

func (s *colByteSlab) materializeInto(dst [][]byte, start, count int, nullVal []byte) [][]byte {
	dst = dst[:count]
	data := s.data
	offs := s.off[start : start+count]
	lns := s.ln[start : start+count]
	for i := range count {
		ln := lns[i]
		if ln == colByteSlabNull {
			dst[i] = nullVal
			continue
		}
		off := offs[i]
		dst[i] = data[off : off+ln : off+ln]
	}
	return dst
}

type csbaEncodeScratch struct {
	enc         *colwire.StreamBatchEncoder
	spec        []colwire.StreamColSpec
	colTypes    []byte
	cols        []colwire.StreamColData
	views       []storeio.RawStreamView
	intsTmp     []int64
	selInts     []int64
	intColOff   []int
	dictEntries [][]byte
	dictCodes   []int64
	dictOff     []uint32
	dictLn      []uint32
	slab        colByteSlab
	strColStart []int
	strColDec   []bool
	strRows     [][]byte
	keepLeafRow []int
	nullColMask []byte
	nullRows    []byte
	nullColOff  []int
	anyNull     bool
}

func (c *csbaEncodeScratch) resetForPool() bool {
	// Column arrays grow together. Dropping the whole set preserves that
	// invariant and bounds the encoder's per-column dictionary workspace.
	if cap(c.colTypes) > maxPooledResultColumns || cap(c.spec) > maxPooledResultColumns ||
		cap(c.selInts) > maxPooledResultCells || cap(c.intsTmp) > maxPooledResultCells ||
		cap(c.dictCodes) > maxPooledResultCells || cap(c.dictEntries) > maxPooledResultCells ||
		cap(c.dictOff) > maxPooledResultCells || cap(c.keepLeafRow) > maxPooledResultCells ||
		cap(c.slab.data) > maxPooledResultBytes || cap(c.slab.off) > maxPooledResultCells ||
		cap(c.nullRows) > maxPooledResultBytes || cap(c.strRows) > maxPooledResultCells {
		return false
	}
	c.views = memlife.ResetSlice(c.views[:cap(c.views)], maxPooledResultColumns)
	c.cols = memlife.ResetSlice(c.cols[:cap(c.cols)], maxPooledResultColumns)
	c.dictEntries = memlife.ResetSlice(c.dictEntries[:cap(c.dictEntries)], maxPooledResultCells)
	c.strRows = memlife.ResetSlice(c.strRows[:cap(c.strRows)], maxPooledResultCells)
	return true
}

func (c *csbaEncodeScratch) ensureEncoder(ncols int, colTypes []byte) *colwire.StreamBatchEncoder {
	same := c.enc != nil && len(c.spec) == ncols
	if same {
		for i := range ncols {
			if c.spec[i].Type != colwire.StreamColType(colTypes[i]) {
				same = false
				break
			}
		}
	}
	if same {
		c.enc.Reset()
		return c.enc
	}
	if cap(c.spec) < ncols {
		c.spec = make([]colwire.StreamColSpec, ncols)
	} else {
		c.spec = c.spec[:ncols]
	}
	for i := range ncols {
		c.spec[i] = colwire.StreamColSpec{
			Type:           colwire.StreamColType(colTypes[i]),
			MaxDictEntries: 65536,
		}
	}
	c.enc = colwire.NewStreamBatchEncoder(c.spec)
	return c.enc
}

func (c *csbaEncodeScratch) prepareCols(ncols, keepRows int) {
	if cap(c.colTypes) < ncols {
		c.colTypes = make([]byte, ncols)
		c.cols = make([]colwire.StreamColData, ncols)
		c.views = make([]storeio.RawStreamView, ncols)
		c.intColOff = make([]int, ncols)
		c.strColStart = make([]int, ncols)
		c.strColDec = make([]bool, ncols)
		c.nullColOff = make([]int, ncols)
	} else {
		c.colTypes = c.colTypes[:ncols]
		c.cols = c.cols[:ncols]
		c.views = c.views[:ncols]
		c.intColOff = c.intColOff[:ncols]
		c.strColStart = c.strColStart[:ncols]
		c.strColDec = c.strColDec[:ncols]
		c.nullColOff = c.nullColOff[:ncols]
	}
	for i := range ncols {
		c.strColStart[i] = -1
		c.strColDec[i] = false
		c.nullColOff[i] = -1
	}
	c.selInts = c.selInts[:0]
	c.slab.reset()
	c.nullRows = c.nullRows[:0]

	colMaskBytes := (ncols + 7) / 8
	if cap(c.nullColMask) < colMaskBytes {
		c.nullColMask = make([]byte, colMaskBytes)
	} else {
		c.nullColMask = c.nullColMask[:colMaskBytes]
	}
	clear(c.nullColMask)
	c.anyNull = false

	if cap(c.keepLeafRow) < keepRows {
		c.keepLeafRow = make([]int, keepRows)
	} else {
		c.keepLeafRow = c.keepLeafRow[:keepRows]
	}
}

func unescapeSimpleJSONString(raw []byte) ([]byte, bool) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return nil, false
	}
	inner := raw[1 : len(raw)-1]
	for _, ch := range inner {
		if ch < 0x20 || ch == '"' || ch == '\\' {
			return nil, false
		}
	}
	return inner, true
}

func rawCWPTLeafSize(frame *durable.RawStreamFrame, maskLen int) int {
	total := 20 + 4 + maskLen
	switch frame.Kind {
	case durable.RawFrameSingle:
		for i := range frame.Streams {
			total += 6 + len(frame.Streams[i].Raw)
		}
	case durable.RawFrameMasked:
		for i := range frame.Masked {
			total += 8 + len(frame.Masked[i].Present) + len(frame.Masked[i].Stream.Raw)
		}
	default:
		return 0
	}
	return total
}

func (s *sqlReadSink) tryAppendCSBA(dst []byte, frame *durable.RawStreamFrame, mask []byte, keepRows int) ([]byte, bool) {
	if frame.Kind != durable.RawFrameSingle && frame.Kind != durable.RawFrameMasked {
		return dst, false
	}
	var ncols int
	if frame.Kind == durable.RawFrameSingle {
		ncols = len(frame.Streams)
	} else {
		ncols = len(frame.Masked)
	}
	if ncols <= 0 || keepRows <= 0 {
		return dst, false
	}
	cwptBytes := rawCWPTLeafSize(frame, len(mask))
	c := &s.csba
	c.prepareCols(ncols, keepRows)

	k := 0
	for i, b := range mask {
		for b != 0 && k < keepRows {
			bit := bits.TrailingZeros8(b)
			c.keepLeafRow[k] = i*8 + bit
			k++
			b &= b - 1
		}
	}
	if k != keepRows {
		return dst, false
	}

	rowMaskBytes := (keepRows + 7) / 8
	strTotal := 0
	for col := range ncols {
		var mode storeio.RawColMaskMode
		var colMask []byte
		var stream *storeio.RawStreamView
		if frame.Kind == durable.RawFrameSingle {
			mode = storeio.RawColAllPresent
			rs := &frame.Streams[col]
			if err := storeio.OpenRawColumnStreamInto(&c.views[col], rs.Kind, rs.SubKind, rs.Rows, rs.Raw); err != nil {
				return dst, false
			}
			stream = &c.views[col]
		} else {
			m := &frame.Masked[col]
			mode = m.MaskMode
			colMask = m.Present
			if mode != storeio.RawColAbsent {
				if err := storeio.OpenRawColumnStreamInto(&c.views[col], m.Stream.Kind, m.Stream.SubKind, m.Stream.Rows, m.Stream.Raw); err != nil {
					return dst, false
				}
				stream = &c.views[col]
			}
		}

		markNull := func(r int) {
			if c.nullColOff[col] < 0 {
				off := len(c.nullRows)
				c.nullRows = slices.Grow(c.nullRows, rowMaskBytes)[:off+rowMaskBytes]
				clear(c.nullRows[off : off+rowMaskBytes])
				c.nullColOff[col] = off
				c.nullColMask[col>>3] |= 1 << uint(col&7)
				c.anyNull = true
			}
			c.nullRows[c.nullColOff[col]+(r>>3)] |= 1 << uint(r&7)
		}

		if mode == storeio.RawColAbsent {
			c.colTypes[col] = byte(colwire.StreamColDict)
			c.strColStart[col] = len(c.slab.off)
			for r := range keepRows {
				c.slab.appendNull()
				markNull(r)
			}
			strTotal += keepRows
			continue
		}

		switch stream.Kind() {
		case storeio.RawStreamFOR, storeio.RawStreamDelta, storeio.RawStreamDeltaPack,
			storeio.RawStreamPrefixInt, storeio.RawStreamRankAffine:
			vals, err := stream.DecodeInts(c.intsTmp)
			if err != nil {
				return dst, false
			}
			c.intsTmp = vals
			intOff := len(c.selInts)
			c.selInts = slices.Grow(c.selInts, keepRows)[:intOff+keepRows]
			sel := c.selInts[intOff : intOff+keepRows]
			if mode == storeio.RawColAllPresent {
				for r, lr := range c.keepLeafRow {
					sel[r] = vals[lr]
				}
			} else {
				dense := 0
				prev := 0
				for r, lr := range c.keepLeafRow {
					dense += countMaskBitsRange(colMask, prev, lr)
					prev = lr + 1
					if (colMask[lr>>3]>>(lr&7))&1 == 0 {
						sel[r] = 0
						markNull(r)
						continue
					}
					sel[r] = vals[dense]
					dense++
				}
			}
			c.intColOff[col] = intOff
			c.colTypes[col] = byte(colwire.StreamColInt64)

		case storeio.RawStreamDictionary:
			entries, err := stream.DecodeDictionaryEntries(c.dictEntries)
			if err != nil {
				return dst, false
			}
			c.dictEntries = entries
			codes, err := stream.DecodeDictionaryCodes(c.dictCodes)
			if err != nil {
				clear(c.dictEntries)
				c.dictEntries = c.dictEntries[:0]
				return dst, false
			}
			c.dictCodes = codes
			if cap(c.dictOff) < len(entries) {
				c.dictOff = make([]uint32, len(entries))
				c.dictLn = make([]uint32, len(entries))
			} else {
				c.dictOff = c.dictOff[:len(entries)]
				c.dictLn = c.dictLn[:len(entries)]
			}
			for id, raw := range entries {
				if string(raw) == "null" {
					c.dictOff[id] = 0
					c.dictLn[id] = colByteSlabNull
					continue
				}
				inner, ok := unescapeSimpleJSONString(raw)
				if !ok || uint64(len(c.slab.data))+uint64(len(inner)) >= uint64(colByteSlabNull) {
					clear(c.dictEntries)
					c.dictEntries = c.dictEntries[:0]
					return dst, false
				}
				c.dictOff[id] = uint32(len(c.slab.data))
				c.dictLn[id] = uint32(len(inner))
				c.slab.data = append(c.slab.data, inner...)
			}
			clear(c.dictEntries)
			c.dictEntries = c.dictEntries[:0]

			c.strColStart[col] = len(c.slab.off)
			if mode == storeio.RawColAllPresent {
				for r, lr := range c.keepLeafRow {
					id := int(codes[lr])
					ln := c.dictLn[id]
					if ln == colByteSlabNull {
						c.slab.appendNull()
						markNull(r)
					} else {
						c.slab.appendSpan(c.dictOff[id], ln)
					}
				}
			} else {
				dense := 0
				prev := 0
				for r, lr := range c.keepLeafRow {
					dense += countMaskBitsRange(colMask, prev, lr)
					prev = lr + 1
					if (colMask[lr>>3]>>(lr&7))&1 == 0 {
						c.slab.appendNull()
						markNull(r)
						continue
					}
					id := int(codes[dense])
					dense++
					ln := c.dictLn[id]
					if ln == colByteSlabNull {
						c.slab.appendNull()
						markNull(r)
					} else {
						c.slab.appendSpan(c.dictOff[id], ln)
					}
				}
			}
			c.colTypes[col] = byte(colwire.StreamColDict)
			strTotal += keepRows

		case storeio.RawStreamStructural, storeio.RawStreamAlphabet:
			isDec := false
			if stream.Kind() == storeio.RawStreamStructural {
				st := stream.Structural()
				if st == nil {
					return dst, false
				}
				isDec = st.Kind() == storeio.StructuralALP
			}
			c.strColStart[col] = len(c.slab.off)
			c.strColDec[col] = isDec
			dense := 0
			prev := 0
			for r, lr := range c.keepLeafRow {
				idx := lr
				if mode == storeio.RawColMasked {
					dense += countMaskBitsRange(colMask, prev, lr)
					prev = lr + 1
					if (colMask[lr>>3]>>(lr&7))&1 == 0 {
						c.slab.appendNull()
						markNull(r)
						continue
					}
					idx = dense
					dense++
				}
				st := len(c.slab.data)
				var ok bool
				c.slab.data, ok = stream.AppendRow(c.slab.data, idx)
				if !ok || uint64(len(c.slab.data)) >= uint64(colByteSlabNull) {
					return dst, false
				}
				raw := c.slab.data[st:]
				if string(raw) == "null" {
					c.slab.data = c.slab.data[:st]
					c.slab.appendNull()
					markNull(r)
					continue
				}
				if isDec {
					if len(raw) == 0 || raw[0] == '"' {
						return dst, false
					}
					c.slab.appendSpan(uint32(st), uint32(len(raw)))
				} else {
					inner, ok := unescapeSimpleJSONString(raw)
					if !ok {
						return dst, false
					}
					copy(c.slab.data[st:], inner)
					c.slab.data = c.slab.data[:st+len(inner)]
					c.slab.appendSpan(uint32(st), uint32(len(inner)))
				}
			}
			if isDec {
				c.colTypes[col] = byte(colwire.StreamColDecimal)
			} else {
				c.colTypes[col] = byte(colwire.StreamColStructural)
			}
			strTotal += keepRows

		default:
			return dst, false
		}
	}

	if cap(c.strRows) < strTotal {
		c.strRows = make([][]byte, strTotal)
	} else {
		c.strRows = c.strRows[:strTotal]
	}
	strCursor := 0
	for col := range ncols {
		start := c.strColStart[col]
		if start < 0 {
			off := c.intColOff[col]
			c.cols[col] = colwire.StreamColData{Ints: c.selInts[off : off+keepRows]}
			continue
		}
		var nullVal []byte
		if c.strColDec[col] {
			nullVal = csbaZeroDecimal
		}
		rows := c.slab.materializeInto(c.strRows[strCursor:], start, keepRows, nullVal)
		strCursor += keepRows
		c.cols[col] = colwire.StreamColData{Strings: rows}
	}

	hdrBytes := 20 + ncols
	var flags byte
	if c.anyNull {
		flags = csbaFlagNulls
		hdrBytes += len(c.nullColMask)
		for col := range ncols {
			if c.nullColOff[col] >= 0 {
				hdrBytes += rowMaskBytes
			}
		}
	}
	start := len(dst)
	dst = slices.Grow(dst, hdrBytes)[:start+hdrBytes]
	bodyHdr := dst[start+20 : start+hdrBytes]
	pos := copy(bodyHdr, c.colTypes)
	if c.anyNull {
		pos += copy(bodyHdr[pos:], c.nullColMask)
		for col := range ncols {
			if off := c.nullColOff[col]; off >= 0 {
				pos += copy(bodyHdr[pos:], c.nullRows[off:off+rowMaskBytes])
			}
		}
	}

	enc := c.ensureEncoder(ncols, c.colTypes)
	var err error
	dst, err = enc.EncodeBatchInto(dst, c.cols)
	clear(c.strRows)
	c.strRows = c.strRows[:0]
	clear(c.cols)
	if err != nil {
		return dst[:start], false
	}

	bodyLen := len(dst) - start - 20
	if 20+bodyLen >= cwptBytes {
		return dst[:start], false
	}

	hdr := dst[start : start+20]
	hdr[0], hdr[1], hdr[2], hdr[3] = 'C', 'S', 'B', 'A'
	hdr[4] = csbaVersion
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(ncols))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(keepRows))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(bodyLen))
	binary.LittleEndian.PutUint32(hdr[16:20], storeio.PageChecksum(dst[start+20:]))
	return dst, true
}

var csbaZeroDecimal = []byte("0")

// countMaskBitsRange returns the number of set bits in mask at bit positions [start, end).
func countMaskBitsRange(mask []byte, start, end int) int {
	if start >= end {
		return 0
	}
	sb := start >> 3
	eb := end >> 3
	if sb == eb {
		lo := byte(0xff << uint(start&7))
		hi := byte((1 << uint(end&7)) - 1)
		return bits.OnesCount8(mask[sb] & lo & hi)
	}
	count := bits.OnesCount8(mask[sb] >> uint(start&7))
	for i := sb + 1; i < eb; i++ {
		count += bits.OnesCount8(mask[i])
	}
	if rem := uint(end & 7); rem != 0 {
		count += bits.OnesCount8(mask[eb] & byte((1<<rem)-1))
	}
	return count
}
