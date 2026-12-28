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
