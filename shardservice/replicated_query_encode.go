package shardservice

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"sync"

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

// encodeSQLReadCursorInto produces the ordinary ResponseRows grammar directly
// from the borrowed cursor in a single pass, writing into dst[:0] so callers
// holding a reusable lease buffer avoid per-query frame allocations and copies.
func encodeSQLReadCursorInto(dst []byte, cursor query.Cursor, names []string, limit int, cancel *query.CancelFlag) ([]byte, error) {
	if len(names) > maxColumns {
		return nil, errFieldTooLarge
	}
	limit = min(limit, maxFrameBody+5)
	// Minimum frame: 5-byte frame header, version, kind, column count,
	// row count, and trailing absent-position byte.
	if limit < 16 {
		return nil, errSQLReadFrameBound
	}
	// Reserve 1 byte for the trailing absent-position marker written at the end.
	maxPayloadEnd := limit - 1
	headerSize := 15
	for _, name := range names {
		if 8 > maxPayloadEnd-headerSize || len(name) > maxPayloadEnd-headerSize-8 {
			return nil, errSQLReadFrameBound
		}
		headerSize += 8 + len(name)
	}

	b := dst[:0]
	if cap(b) < headerSize+1 {
		wantCap := min(limit, max(headerSize+1, sqlReadEncodeInitialCap))
		b = make([]byte, 0, wantCap)
	}

	b = append(b, tagResponse, 0, 0, 0, 0, wireVersion, uint8(ResponseRows))
	b = binary.BigEndian.AppendUint32(b, uint32(len(names)))
	for _, name := range names {
		b = binary.BigEndian.AppendUint32(b, uint32(len(name)))
		b = append(b, name...)
		b = binary.BigEndian.AppendUint32(b, pgOIDJSON)
	}
	rowCountAt := len(b)
	b = append(b, 0, 0, 0, 0)

	rows := 0
	for {
		next, err := cursor.NextWithCancel(cancel)
		if err != nil {
			clear(b)
			return nil, err
		}
		if !next {
			break
		}
		rows++
		if rows > maxRows || len(names) == 0 {
			clear(b)
			return nil, errSQLReadFrameBound
		}
		for col := range names {
			cell := cursor.Cell(col)
			if cell.IsNull() {
				if len(b) >= maxPayloadEnd {
					clear(b)
					return nil, errSQLReadFrameBound
				}
				b = append(b, 1)
				continue
			}
			if maxPayloadEnd-len(b) < 5 {
				clear(b)
				return nil, errSQLReadFrameBound
			}
			if payload := cell.Payload(); payload != nil {
				if len(payload) > maxPayloadEnd-len(b)-5 {
					clear(b)
					return nil, errSQLReadFrameBound
				}
				b = append(b, 0)
				b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
				b = append(b, payload...)
				continue
			}
			if text, ok := cell.TextBytes(); ok && len(text)+2 > maxPayloadEnd-len(b)-5 {
				clear(b)
				return nil, errSQLReadFrameBound
			}
			b = append(b, 0)
			lengthAt := len(b)
			b = append(b, 0, 0, 0, 0)
			b = cell.AppendJSON(b)
			if len(b) > maxPayloadEnd {
				clear(b)
				return nil, errSQLReadFrameBound
			}
			binary.BigEndian.PutUint32(b[lengthAt:lengthAt+4], uint32(len(b)-lengthAt-4))
		}
	}
	binary.BigEndian.PutUint32(b[rowCountAt:rowCountAt+4], uint32(rows))
	b = append(b, 0) // no inner read position; the RF3 envelope carries the fenced cut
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

// materializeSQLReadCursor materializes an owned, detached ShardResponse and
// parallel flat TypedCells matrix directly from cursor for in-process semantic
// dispatch, skipping wire framing, decoding, cloning, and gateway JSON
// reparsing while enforcing the exact same frame-size and row bounds as
// encodeSQLReadCursor.
func materializeSQLReadCursor(cursor query.Cursor, names []string, limit int, cancel *query.CancelFlag) (*ShardResponse, []query.Cell, error) {
	if len(names) > maxColumns {
		return nil, nil, errFieldTooLarge
	}
	limit = min(limit, maxFrameBody+5)
	size := 16
	take := func(n int) bool {
		if n < 0 || n > limit-size {
			return false
		}
		size += n
		return true
	}
	if !take(0) {
		return nil, nil, errSQLReadFrameBound
	}
	for _, name := range names {
		if !take(8) || !take(len(name)) {
			return nil, nil, errSQLReadFrameBound
		}
	}
	cols := len(names)
	columns := make([]Column, cols)
	for i, name := range names {
		columns[i] = Column{Name: strings.Clone(name), TypeOID: pgOIDJSON}
	}
	resp := &ShardResponse{
		Kind:    ResponseRows,
		Columns: columns,
	}
	next, err := cursor.NextWithCancel(cancel)
	if err != nil {
		return nil, nil, err
	}
	if !next {
		return resp, nil, nil
	}
	if cols == 0 {
		return nil, nil, errSQLReadFrameBound
	}
	cellArena := make([]Cell, 0, cols)
	typedCells := make([]query.Cell, 0, cols)
	var byteArena []byte
	rows := 0
	for {
		rows++
		if rows > maxRows {
			return nil, nil, errSQLReadFrameBound
		}
		if rows == 2 && cap(cellArena) < 64*cols {
			nextCells := make([]Cell, len(cellArena), 64*cols)
			copy(nextCells, cellArena)
			cellArena = nextCells
			nextTyped := make([]query.Cell, len(typedCells), 64*cols)
			copy(nextTyped, typedCells)
			typedCells = nextTyped
		}
		for col := range cols {
			if !take(1) {
				return nil, nil, errSQLReadFrameBound
			}
			cell := cursor.Cell(col)
			if cell.IsNull() {
				cellArena = append(cellArena, Cell{Null: true})
				typedCells = append(typedCells, query.NullCell())
				continue
			}
			owned, nextArena := query.OwnCellInto(byteArena, cell)
			byteArena = nextArena
			typedCells = append(typedCells, owned)
			var raw []byte
			if payload := owned.Payload(); len(payload) != 0 {
				raw = payload
			} else {
				start := len(byteArena)
				byteArena = owned.AppendJSON(byteArena)
				raw = byteArena[start:len(byteArena):len(byteArena)]
			}
			if !take(4) || !take(len(raw)) {
				return nil, nil, errSQLReadFrameBound
			}
			cellArena = append(cellArena, Cell{Bytes: raw})
		}
		next, err = cursor.NextWithCancel(cancel)
		if err != nil {
			return nil, nil, err
		}
		if !next {
			break
		}
	}
	rowSlices := make([][]Cell, rows)
	for r := range rows {
		base := r * cols
		rowSlices[r] = cellArena[base : base+cols : base+cols]
	}
	resp.Rows = rowSlices
	return resp, typedCells, nil
}

var directSQLRowsResponse = &ShardResponse{Kind: ResponseRows}

// materializeSQLReadCursorDirect writes owned query.Cell values directly into
// target.Result and target.Arena on the local fused SQL read path, avoiding
// intermediate ShardResponse row/cell slices, TypedCells transpose arrays,
// unused JSON conversions, and per-query arena allocations while enforcing the
// exact same frame-size and row bounds as encodeSQLReadCursor.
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
	var payload uint64
	if len(names) > maxColumns {
		return nil, errFieldTooLarge
	}
	limit = min(limit, maxFrameBody+5)
	size := 16
	take := func(n int) bool {
		if n < 0 || n > limit-size {
			return false
		}
		size += n
		return true
	}
	if !take(0) {
		return nil, errSQLReadFrameBound
	}
	for _, name := range names {
		if !take(8) || !take(len(name)) {
			return nil, errSQLReadFrameBound
		}
	}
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
	next, err := cursor.NextWithCancel(cancel)
	if err != nil {
		return nil, err
	}
	if !next {
		if target.Arena != nil {
			*target.Arena = arena
		}
		target.Populated = true
		target.RowCount = 0
		target.WireBytes = uint64(size)
		return directSQLRowsResponse, nil
	}
	if cols == 0 {
		return nil, errSQLReadFrameBound
	}
	rows := 0
	for {
		rows++
		if rows > maxRows {
			return nil, errSQLReadFrameBound
		}
		for col := range cols {
			if !take(1) {
				return nil, errSQLReadFrameBound
			}
			cell := cursor.Cell(col)
			if cell.IsNull() {
				dst.Columns[col].Cells = append(dst.Columns[col].Cells, query.NullCell())
				continue
			}
			owned, nextArena := query.OwnCellInto(arena, cell)
			arena = nextArena
			dst.Columns[col].Cells = append(dst.Columns[col].Cells, owned)
			wireLen := len(owned.Payload())
			if wireLen == 0 {
				var scratch [32]byte
				wireLen = len(owned.AppendJSON(scratch[:0]))
			}
			if !take(4) || !take(wireLen) {
				return nil, errSQLReadFrameBound
			}
			payload += uint64(wireLen)
		}
		next, err = cursor.NextWithCancel(cancel)
		if err != nil {
			return nil, err
		}
		if !next {
			break
		}
	}
	dst.RowCount = rows
	if target.Arena != nil {
		*target.Arena = arena
	}
	target.Populated = true
	target.RowCount = rows
	target.WireBytes = uint64(size)
	target.PayloadBytes = payload
	return directSQLRowsResponse, nil
}
