package shardservice

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
)

const (
	sqlReadEncodeInitialCap = 4 << 10
	sqlReadEncodeMaxPoolCap = maxFrameArenaBytes
)

var sqlReadEncodePool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, sqlReadEncodeInitialCap)
		return &buf
	},
}

func releaseSQLReadEncodeBuf(bufPtr *[]byte, b []byte) {
	clear(b)
	if cap(b) <= sqlReadEncodeMaxPoolCap {
		*bufPtr = b[:0]
		sqlReadEncodePool.Put(bufPtr)
		return
	}
	// b grew onto an oversized backing array (> sqlReadEncodeMaxPoolCap).
	// Scrub and return the original small pooled buffer so the pool stays warm
	// without retaining the oversized allocation.
	if orig := *bufPtr; cap(orig) > 0 && cap(orig) <= sqlReadEncodeMaxPoolCap {
		clear(orig[:cap(orig)])
		*bufPtr = orig[:0]
		sqlReadEncodePool.Put(bufPtr)
	}
}

var errSQLReadFrameBound = errors.New("shardservice: encoded SQL result exceeds its frame budget")

// resultWindowFactor relates the two bounds of a reply of limit bytes: its
// frame stays within limit, and its values before compression within this many
// times limit. The encoder counts ten bytes for an integer that may be one
// digit, so a smaller factor would page results that fit as text.
const resultWindowFactor = 2

// appendResultFrameHead starts a ResponseRows frame in dst.
func appendResultFrameHead(dst []byte, columns int, name func(int) (string, int32), limit int) ([]byte, error) {
	if columns > maxColumns {
		return nil, errFieldTooLarge
	}
	size := 15 // frame header, version, kind, column count, result length
	for i := range columns {
		text, _ := name(i)
		size += 8 + len(text)
		if size >= limit {
			return nil, errSQLReadFrameBound
		}
	}
	if size >= limit {
		return nil, errSQLReadFrameBound
	}
	b := dst[:0]
	if cap(b) <= size {
		b = make([]byte, 0, min(limit, max(size+1, sqlReadEncodeInitialCap)))
	}
	b = append(b, tagResponse, 0, 0, 0, 0, wireVersion, uint8(ResponseRows))
	b = binary.BigEndian.AppendUint32(b, uint32(columns))
	for i := range columns {
		text, oid := name(i)
		b = binary.BigEndian.AppendUint32(b, uint32(len(text)))
		b = append(b, text...)
		b = binary.BigEndian.AppendUint32(b, uint32(oid))
	}
	return b, nil
}

func beginCursorFrame(columns []Column) ([]byte, error) {
	return appendResultFrameHead(nil, len(columns), func(i int) (string, int32) {
		return columns[i].Name, columns[i].TypeOID
	}, maxFrameBody)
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
	b, err := appendResultFrameHead(dst, len(names), func(i int) (string, int32) { return names[i], pgOIDJSON }, limit)
	if err != nil {
		return nil, err
	}
	w := beginResultRows(b, len(names), resultWindowFactor*limit)
	if err := w.AppendCursor(&cursor, cancel); err != nil {
		clear(w.abandon())
		if errors.Is(err, colwire.ErrStreamBytes) {
			err = errSQLReadFrameBound
		}
		return nil, err
	}
	rows := w.Rows()
	b = append(w.finish(), 0) // no inner read position; the RF3 envelope carries the fenced cut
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
	bufPtr := sqlReadEncodePool.Get().(*[]byte)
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
func encodeSQLReadError(response *ShardResponse, limit int) ([]byte, error) {
	if !replicatedSQLResponseFits(response, limit) {
		return nil, errSQLReadFrameBound
	}
	var encoded bytes.Buffer
	if err := EncodeResponse(&encoded, response); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}

func stampEncodedSQLObservedTimestamp(encoded []byte, ts hlc.Timestamp, limit int) ([]byte, error) {
	if ts.IsEmpty() || len(encoded) < 5 {
		return encoded, nil
	}
	extra := 1 + hlc.BinarySize
	if len(encoded)+extra > min(limit, maxFrameBody+5) {
		return nil, errSQLReadFrameBound
	}
	out := make([]byte, len(encoded), len(encoded)+extra)
	copy(out, encoded)
	out = append(out, observedTimestampMarker)
	out = ts.AppendBinary(out)
	binary.BigEndian.PutUint32(out[1:5], uint32(len(out)-1))
	return out, nil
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
	columns := make([]Column, len(names))
	for i, name := range names {
		columns[i] = Column{Name: strings.Clone(name), TypeOID: pgOIDJSON}
	}
	resp := &ShardResponse{Kind: ResponseRows, Columns: columns}
	var (
		run  colwire.Rows
		rows colwire.OwnedRows
	)
	for {
		n, err := cursor.NextRun(sqlCursorInputRows, cancel)
		if err != nil {
			return nil, err
		}
		if n == 0 {
			resp.Rows = rows.Rows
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
		rows.AppendRun(&cursor, len(names), n)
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
