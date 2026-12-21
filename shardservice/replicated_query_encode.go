package shardservice

import (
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

// sqlRowBudget charges one SQL result against its frame budget with the
// shared rule (CellFrameBytes per cell plus rowColumnReserve per column). The
// socket encoder and both in-process materializers use it, so a result is
// admitted on one delivery path exactly when it is admitted on the other, and
// an admitted result always fits its encoded frame.
type sqlRowBudget struct {
	size    int
	limit   int
	payload uint64
}

// sqlRowsFixedBytes is a rows frame's fixed cost: the 5-byte frame header,
// version, kind, column count, the rows section header (form, payload,
// length, pad count, pad, batch header) and the absent-position byte.
const sqlRowsFixedBytes = 5 + 2 + 5 + (1 + 10 + 5 + 1 + 7 + 8) + 1

func newSQLRowBudget(names []string, limit int) (sqlRowBudget, bool) {
	b := sqlRowBudget{size: sqlRowsFixedBytes, limit: min(limit, maxFrameBody+5)}
	if b.size > b.limit {
		return b, false
	}
	for _, name := range names {
		if !b.take(uvarintWidth(uint64(len(name))) + len(name) + uvarintWidth(pgOIDJSON) + rowColumnReserve) {
			return b, false
		}
	}
	return b, true
}

func (b *sqlRowBudget) take(n int) bool {
	if n < 0 || n > b.limit-b.size {
		return false
	}
	b.size += n
	return true
}

// cell charges one cell.
func (b *sqlRowBudget) cell(c query.Cell) bool {
	if c.IsNull() || c.Kind() == query.TypeAny {
		return b.take(1)
	}
	p := CellPayloadBytes(c)
	b.payload += uint64(p)
	return b.take(5 + p)
}

// encodeSQLReadCursorInto produces the ResponseRows frame directly from the
// borrowed cursor in a single pass: every cell is charged against the frame
// budget and appended to a pooled colwire builder, which then encodes the
// typed batch straight into dst[:0]. No cell is spelled as JSON.
func encodeSQLReadCursorInto(dst []byte, cursor query.Cursor, names []string, limit int, cancel *query.CancelFlag) ([]byte, error) {
	if len(names) > colwireMaxCols {
		return nil, errFieldTooLarge
	}
	budget, ok := newSQLRowBudget(names, limit)
	if !ok {
		return nil, errSQLReadFrameBound
	}
	builder := rowBuilderPool.Get().(*colwire.Builder)
	defer rowBuilderPool.Put(builder)
	builder.Reset(len(names))
	rows := 0
	for {
		next, err := cursor.NextWithCancel(cancel)
		if err != nil {
			return nil, err
		}
		if !next {
			break
		}
		rows++
		if rows > maxRows || len(names) == 0 {
			return nil, errSQLReadFrameBound
		}
		for col := range names {
			cell := cursor.Cell(col)
			if !budget.cell(cell) {
				return nil, errSQLReadFrameBound
			}
			_ = builder.Append(col, cell)
		}
	}
	b := dst[:0]
	if want := min(budget.limit, budget.size); cap(b) < want {
		b = make([]byte, 0, want)
	}
	e := encbuf{b: append(b, tagResponse, 0, 0, 0, 0, wireVersion, uint8(ResponseRows))}
	e.b = binary.AppendUvarint(e.b, uint64(len(names)))
	for _, name := range names {
		e.b = binary.AppendUvarint(e.b, uint64(len(name)))
		e.b = append(e.b, name...)
		e.b = binary.AppendUvarint(e.b, pgOIDJSON)
	}
	resp := ShardResponse{Kind: ResponseRows, Data: builderRows(builder, budget.payload)}
	appendRowsSection(&e, &resp, len(names), maxRows, 5)
	if e.err != nil {
		return nil, e.err
	}
	e.b = append(e.b, 0) // no inner read position; the RF3 envelope carries the fenced cut
	if len(e.b) > budget.limit {
		return nil, errSQLReadFrameBound
	}
	binary.BigEndian.PutUint32(e.b[1:5], uint32(len(e.b)-1))
	return e.b, nil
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
	return encodeResponseFrame(response)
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

// materializeSQLReadCursor materializes an owned, detached ShardResponse whose
// typed rows (owned query.Cell values in one arena) come straight from the
// cursor for in-process semantic dispatch, skipping wire framing, decoding and
// any JSON while enforcing the same frame budget as encodeSQLReadCursorInto.
func materializeSQLReadCursor(cursor query.Cursor, names []string, limit int, cancel *query.CancelFlag) (*ShardResponse, error) {
	if len(names) > colwireMaxCols {
		return nil, errFieldTooLarge
	}
	budget, ok := newSQLRowBudget(names, limit)
	if !ok {
		return nil, errSQLReadFrameBound
	}
	cols := len(names)
	columns := make([]Column, cols)
	for i, name := range names {
		columns[i] = Column{Name: strings.Clone(name), TypeOID: pgOIDJSON}
	}
	resp := &ShardResponse{Kind: ResponseRows, Columns: columns}
	next, err := cursor.NextWithCancel(cancel)
	if err != nil {
		return nil, err
	}
	if !next {
		resp.Data = RowData{present: true, cols: cols}
		return resp, nil
	}
	if cols == 0 {
		return nil, errSQLReadFrameBound
	}
	typedCells := make([]query.Cell, 0, cols)
	var byteArena []byte
	rows := 0
	for {
		rows++
		if rows > maxRows {
			return nil, errSQLReadFrameBound
		}
		if rows == 2 && cap(typedCells) < 64*cols {
			nextTyped := make([]query.Cell, len(typedCells), 64*cols)
			copy(nextTyped, typedCells)
			typedCells = nextTyped
		}
		for col := range cols {
			cell := cursor.Cell(col)
			if !budget.cell(cell) {
				return nil, errSQLReadFrameBound
			}
			if cell.IsNull() {
				typedCells = append(typedCells, query.NullCell())
				continue
			}
			owned, nextArena := query.OwnCellInto(byteArena, cell)
			byteArena = nextArena
			typedCells = append(typedCells, owned)
		}
		next, err = cursor.NextWithCancel(cancel)
		if err != nil {
			return nil, err
		}
		if !next {
			break
		}
	}
	resp.Data = RowData{present: true, rows: rows, cols: cols, payload: budget.payload, cells: typedCells}
	return resp, nil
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
	if len(names) > colwireMaxCols {
		return nil, errFieldTooLarge
	}
	budget, ok := newSQLRowBudget(names, limit)
	if !ok {
		return nil, errSQLReadFrameBound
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
		target.WireBytes = uint64(budget.size)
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
			cell := cursor.Cell(col)
			if !budget.cell(cell) {
				return nil, errSQLReadFrameBound
			}
			if cell.IsNull() {
				dst.Columns[col].Cells = append(dst.Columns[col].Cells, query.NullCell())
				continue
			}
			owned, nextArena := query.OwnCellInto(arena, cell)
			arena = nextArena
			dst.Columns[col].Cells = append(dst.Columns[col].Cells, owned)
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
	target.WireBytes = uint64(budget.size)
	target.PayloadBytes = budget.payload
	return directSQLRowsResponse, nil
}
