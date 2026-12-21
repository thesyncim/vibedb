package shardservice

import (
	"encoding/binary"
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Result rows travel as one colwire batch (internal/colwire) per frame. The
// rows section of a ResponseRows or ResponseRowBatch body is
//
//	form:u8 payload:uvarint batchLen:uvarint npad:u8 pad:npad*0x00 batch
//
// form 0 (typed) carries query.Cell values exactly as the cursor produced
// them; form 1 (opaque) carries legacy byte cells (documents, locators,
// binary blobs) as string values whose bytes are the cell bytes, never
// parsed or re-spelled. payload is the logical payload (CellPayloadBytes
// summed over the non-null cells) the shard charged, so a gateway bounds the
// rows it retains with the same number on every delivery path. batchLen 0
// means no rows; otherwise the batch's column count equals the frame's.
// npad (0..7) zero bytes make the batch start 8-byte aligned relative to the
// frame body, so a decoder can view fixed-width vectors in place.
const (
	rowFormTyped  uint8 = 0
	rowFormOpaque uint8 = 1
)

// rowColumnReserve is the per-column physical overhead a frame budget
// reserves for a column's colwire headers (kind, null form, nested vector
// headers, alignment). With CellFrameBytes per cell it makes every budget an
// upper bound of the encoded batch, so a result admitted by its budget always
// fits its frame.
const rowColumnReserve = 256

// colwireMaxCols is the colwire format's column bound.
const colwireMaxCols = 1<<16 - 1

var (
	errBadRowData   = errors.New("shardservice: frame carries an invalid row batch body")
	errRowDataShape = errors.New("shardservice: row data does not match the response columns")
)

var rowBatchOptions = colwire.Options{MaxRows: maxRows, MaxCols: colwireMaxCols, MaxBytes: maxFrameBody}

var rowDecodeLimits = colwire.DecodeLimits{
	MaxRows: maxRows, MaxCols: colwireMaxCols, MaxCells: maxFrameBody, MaxBodyBytes: maxFrameBody,
}

var rowBuilderPool = sync.Pool{New: func() any { return new(colwire.Builder) }}

var colwireWorkspacePool = sync.Pool{New: func() any {
	return &colwire.Workspace{Limits: rowDecodeLimits}
}}

// CellPayloadBytes is the logical payload of one result cell, the unit every
// row and byte limit is charged in: 0 for NULL, 1 for a boolean, 8 for a
// number (or its retained spelling when longer), the decoded text (or the
// retained spelling when present) for a string, and the raw bytes for a JSON
// value. It bounds the bytes colwire stores for the value.
func CellPayloadBytes(c query.Cell) int {
	switch c.Kind() {
	case query.TypeBool:
		return 1
	case query.TypeNumber:
		return max(8, len(c.Payload()))
	case query.TypeString:
		if raw := c.Payload(); raw != nil {
			return len(raw)
		}
		text, _ := c.TextBytes()
		return len(text)
	case query.TypeJSON:
		return len(c.Payload())
	default:
		return 0
	}
}

// CellFrameBytes is the frame budget one cell consumes: one byte for a NULL
// and five bytes plus CellPayloadBytes otherwise.
func CellFrameBytes(c query.Cell) int {
	if c.IsNull() || c.Kind() == query.TypeAny {
		return 1
	}
	return 5 + CellPayloadBytes(c)
}

func opaqueFrameBytes(c Cell) int {
	if c.Null {
		return 1
	}
	return 5 + len(c.Bytes)
}

// RowData is a result row set in typed columnar form. It is one of: rows
// pending in a colwire Builder (shard encode side), a parsed colwire batch
// borrowing its frame and decode workspace (gateway decode side), or owned
// row-major query.Cell values (in-process replies and detached decodes). The
// zero value holds no rows and reports Present false.
type RowData struct {
	present bool
	rows    int
	cols    int
	payload uint64
	builder *colwire.Builder
	batch   *colwire.Batch
	cells   []query.Cell
}

// TypedRows returns owned row-major cells (len = rows*cols) as RowData.
func TypedRows(cols int, cells []query.Cell) RowData {
	d := RowData{present: true, cols: cols, cells: cells}
	if cols > 0 {
		d.rows = len(cells) / cols
	}
	for _, c := range cells {
		d.payload += uint64(CellPayloadBytes(c))
	}
	return d
}

// builderRows wraps rows pending in b; payload is their CellPayloadBytes sum.
func builderRows(b *colwire.Builder, payload uint64) RowData {
	return RowData{present: true, rows: b.Rows(), cols: b.Cols(), payload: payload, builder: b}
}

// Present reports whether the RowData holds a row set (possibly empty).
func (d *RowData) Present() bool { return d.present }

// Rows returns the row count.
func (d *RowData) Rows() int { return d.rows }

// Cols returns the column count.
func (d *RowData) Cols() int { return d.cols }

// PayloadBytes is the CellPayloadBytes sum the producing shard charged.
func (d *RowData) PayloadBytes() uint64 { return d.payload }

// Batch returns the parsed colwire batch, or nil when the rows are not a
// decoded wire batch. Its cells borrow the frame and decode workspace.
func (d *RowData) Batch() *colwire.Batch { return d.batch }

// Cell returns cell (row, col). Cells borrow the RowData's backing memory.
func (d *RowData) Cell(row, col int) query.Cell {
	switch {
	case d.batch != nil:
		return d.batch.Cell(row, col)
	case d.cells != nil:
		return d.cells[row*d.cols+col]
	}
	panic("shardservice: RowData has no readable rows")
}

// DecodeColumn decodes column col into dst[:Rows()] (reusing its capacity).
// The cells borrow the RowData's backing memory; use query.OwnCellInto for
// cells that must outlive it.
func (d *RowData) DecodeColumn(col int, dst []query.Cell) []query.Cell {
	if d.batch != nil {
		return d.batch.DecodeColumn(col, dst)
	}
	if cap(dst) < d.rows {
		dst = make([]query.Cell, d.rows)
	}
	dst = dst[:d.rows]
	if d.rows == 0 {
		return dst
	}
	if d.cells == nil {
		panic("shardservice: RowData has no readable rows")
	}
	for r := range dst {
		dst[r] = d.cells[r*d.cols+col]
	}
	return dst
}

// AppendJSON appends the legacy JSON spelling of cell (row, col).
func (d *RowData) AppendJSON(row, col int, dst []byte) []byte {
	if d.batch != nil {
		return d.batch.AppendJSON(row, col, dst)
	}
	return d.Cell(row, col).AppendJSON(dst)
}

// fillBuilder appends the rows to b (reset to d.cols columns).
func (d *RowData) fillBuilder(b *colwire.Builder) error {
	b.Reset(d.cols)
	switch {
	case d.cells != nil:
		for r := 0; r < d.rows; r++ {
			if err := b.AppendRow(d.cells[r*d.cols : (r+1)*d.cols]); err != nil {
				return err
			}
		}
	case d.batch != nil:
		for r := 0; r < d.rows; r++ {
			for c := 0; c < d.cols; c++ {
				if err := b.Append(c, d.batch.Cell(r, c)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// RowCount returns the response's row count in whichever form it holds rows.
func (r *ShardResponse) RowCount() int {
	if r.Data.present {
		return r.Data.rows
	}
	return len(r.Rows)
}

// RowPayloadBytes is the logical payload of the response's rows: the shard's
// charged CellPayloadBytes sum for typed rows, the cell byte lengths for
// opaque rows.
func (r *ShardResponse) RowPayloadBytes() uint64 {
	if r.Data.present {
		return r.Data.payload
	}
	var n uint64
	for _, row := range r.Rows {
		for _, c := range row {
			n += uint64(len(c.Bytes))
		}
	}
	return n
}

// JSONRows returns the rows as legacy JSON byte cells, materializing typed
// rows once into a single arena (the response then holds them as Rows). It is
// the one bridge for consumers that still read Cell.Bytes; typed consumers
// use TypedColumn instead. The cells are owned by the response.
func (r *ShardResponse) JSONRows() [][]Cell {
	if !r.Data.present {
		return r.Rows
	}
	d := &r.Data
	rows, cols := d.rows, d.cols
	if rows == 0 {
		r.Rows, r.Data = nil, RowData{}
		return nil
	}
	cells := make([]Cell, rows*cols)
	out := make([][]Cell, rows)
	arena := make([]byte, 0, int(min(d.payload, uint64(maxFrameBody)))+rows*cols)
	for row := range rows {
		line := cells[row*cols : (row+1)*cols : (row+1)*cols]
		for col := range cols {
			if d.Cell(row, col).IsNull() {
				line[col] = Cell{Null: true}
				continue
			}
			start := len(arena)
			arena = d.AppendJSON(row, col, arena)
			line[col] = Cell{Bytes: arena[start:len(arena):len(arena)]}
		}
		out[row] = line
	}
	// Cells referencing a grown arena keep the earlier backing alive; the
	// capacity hint above makes growth rare.
	r.Rows, r.Data = out, RowData{}
	return out
}

// TypedColumn decodes column col of the response's rows into dst (reusing its
// capacity) as typed cells. Typed rows decode without parsing; opaque or
// legacy rows parse each cell's JSON bytes. Cells borrow the response.
func (r *ShardResponse) TypedColumn(col int, dst []query.Cell) ([]query.Cell, error) {
	if r.Data.present {
		return r.Data.DecodeColumn(col, dst), nil
	}
	n := len(r.Rows)
	if cap(dst) < n {
		dst = make([]query.Cell, n)
	}
	dst = dst[:n]
	for i, row := range r.Rows {
		if col >= len(row) {
			return dst, errRowArity
		}
		c := row[col]
		if c.Null {
			dst[i] = query.NullCell()
			continue
		}
		v, err := query.ParseJSONCell(c.Bytes)
		if err != nil {
			return dst, err
		}
		dst[i] = v
	}
	return dst, nil
}

// TypedCell returns cell (row, col) of the response's rows as a typed cell.
func (r *ShardResponse) TypedCell(row, col int) (query.Cell, error) {
	if r.Data.present {
		return r.Data.Cell(row, col), nil
	}
	c := r.Rows[row][col]
	if c.Null {
		return query.NullCell(), nil
	}
	return query.ParseJSONCell(c.Bytes)
}

// appendRowsSection appends the rows section for ncols columns. bodyStart is
// the offset of the frame body in e.b (the alignment reference).
func appendRowsSection(e *encbuf, resp *ShardResponse, ncols, maxRowCount int, bodyStart int) {
	if e.err != nil {
		return
	}
	form, payload := rowFormTyped, uint64(0)
	rows := 0
	// Every row form is staged in one builder, so equal rows encode to equal
	// bytes whichever form produced them.
	var builder *colwire.Builder
	pooled := func() *colwire.Builder {
		if builder == nil {
			builder = rowBuilderPool.Get().(*colwire.Builder)
		}
		return builder
	}
	defer func() {
		if builder != nil && builder != resp.Data.builder {
			rowBuilderPool.Put(builder)
		}
	}()
	if resp.Data.present {
		d := &resp.Data
		if d.cols != ncols && !(d.rows == 0 && d.cols == 0) {
			e.err = errRowArity
			return
		}
		if d.rows > maxRowCount {
			e.err = errFieldTooLarge
			return
		}
		payload, rows = d.payload, d.rows
		if rows != 0 {
			if ncols > colwireMaxCols {
				e.err = errFieldTooLarge
				return
			}
			if d.builder != nil {
				builder = d.builder
			} else if err := d.fillBuilder(pooled()); err != nil {
				e.err = err
				return
			}
		}
	} else {
		form = rowFormOpaque
		rows = len(resp.Rows)
		if rows > maxRowCount {
			e.err = errFieldTooLarge
			return
		}
		if rows != 0 {
			if ncols > colwireMaxCols {
				e.err = errFieldTooLarge
				return
			}
			b := pooled()
			b.Reset(ncols)
			for _, row := range resp.Rows {
				if len(row) != ncols {
					e.err = errRowArity
					return
				}
				for c, cell := range row {
					if cell.Null {
						if len(cell.Bytes) != 0 {
							e.err = errNonCanonicalCell
							return
						}
						_ = b.Append(c, query.NullCell())
						continue
					}
					payload += uint64(len(cell.Bytes))
					_ = b.Append(c, query.StringCell(byteview.String(cell.Bytes)))
				}
			}
		}
	}
	e.u8(form)
	e.b = binary.AppendUvarint(e.b, payload)
	if rows == 0 {
		e.b = append(e.b, 0, 0) // batchLen 0, npad 0
		return
	}
	hint := builder.EncodedSizeHint()
	width := uvarintWidth(uint64(hint))
	lenAt := len(e.b)
	e.b = append(e.b, make([]byte, width)...)
	npad := 0
	if hint >= 256 {
		npad = (8 - (len(e.b)+1-bodyStart)&7) & 7
	}
	e.u8(uint8(npad))
	for range npad {
		e.b = append(e.b, 0)
	}
	start := len(e.b)
	var err error
	e.b, err = builder.AppendBatch(e.b, rowBatchOptions)
	if err != nil {
		e.err = err
		return
	}
	n := len(e.b) - start
	if uvarintWidth(uint64(n)) > width {
		// The size hint is an upper bound; never reached in practice.
		grow := uvarintWidth(uint64(n)) - width
		e.b = append(e.b, make([]byte, grow)...)
		copy(e.b[lenAt+width+grow:], e.b[lenAt+width:len(e.b)-grow])
		width += grow // the moved batch loses alignment, which decoding tolerates
	}
	putUvarintWidth(e.b[lenAt:lenAt+width], uint64(n))
}

var errNonCanonicalCell = errors.New("shardservice: NULL cell carries bytes")

func uvarintWidth(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// putUvarintWidth writes v as a LEB128 uvarint occupying exactly len(dst)
// bytes (continuation bits pad short values), which binary.Uvarint reads.
func putUvarintWidth(dst []byte, v uint64) {
	for i := range dst {
		b := byte(v & 0x7f)
		v >>= 7
		if i < len(dst)-1 {
			b |= 0x80
		}
		dst[i] = b
	}
}

// rowDecodeWorkspace holds the colwire state of a reusable response decode.
type rowDecodeWorkspace struct {
	cw      colwire.Workspace
	scratch []query.Cell
}

// decodeRowsSection reads the rows section for ncols columns from d. bodyLen
// is the frame body length (the alignment reference). With rws the typed
// batch borrows the frame and rws; without it the rows are copied into owned
// memory before the pooled colwire workspace is returned.
func decodeRowsSection(d *deccur, bodyLen int, resp *ShardResponse, ncols, maxRowCount int, ws *ResponseDecodeWorkspace) error {
	form := d.u8()
	if d.bad() {
		return d.why
	}
	if form > rowFormOpaque {
		return errBadEnum
	}
	payload, n := binary.Uvarint(d.b)
	if n <= 0 {
		return errTruncated
	}
	d.b = d.b[n:]
	blen, n := binary.Uvarint(d.b)
	if n <= 0 {
		return errTruncated
	}
	d.b = d.b[n:]
	npad := d.u8()
	if d.bad() {
		return d.why
	}
	if npad > 7 || int(npad) > len(d.b) {
		return errBadRowData
	}
	for _, b := range d.b[:npad] {
		if b != 0 {
			return errBadRowData
		}
	}
	d.b = d.b[npad:]
	if blen > uint64(len(d.b)) {
		return errTruncated
	}
	if blen == 0 {
		if npad != 0 || (form == rowFormOpaque && payload != 0) {
			return errBadRowData
		}
		if form == rowFormTyped {
			resp.Data = RowData{present: true, cols: ncols, payload: payload}
		}
		return nil
	}
	if ncols == 0 {
		return errRowArity
	}
	buf := d.b[:blen:blen]
	d.b = d.b[blen:]
	var cw *colwire.Workspace
	if ws != nil {
		cw = &ws.rows.cw
		cw.Limits = rowDecodeLimits
	} else {
		cw = colwireWorkspacePool.Get().(*colwire.Workspace)
		defer colwireWorkspacePool.Put(cw)
	}
	batch, err := colwire.ParseBatch(buf, cw)
	if err != nil {
		return errBadRowData
	}
	rows := batch.Rows()
	if batch.Cols() != ncols || rows == 0 || rows > maxRowCount {
		return errBadRowData
	}
	if form == rowFormTyped {
		if ws != nil {
			resp.Data = RowData{present: true, rows: rows, cols: ncols, payload: payload, batch: batch}
			return nil
		}
		cells, arena := batch.DecodeRowMajorOwned(make([]query.Cell, 0, rows*ncols), nil)
		_ = arena
		resp.Data = RowData{present: true, rows: rows, cols: ncols, payload: payload, cells: cells}
		return nil
	}
	return decodeOpaqueRows(batch, resp, payload, ws)
}

func decodeOpaqueRows(batch *colwire.Batch, resp *ShardResponse, payload uint64, ws *ResponseDecodeWorkspace) error {
	rows, ncols := batch.Rows(), batch.Cols()
	total := rows * ncols
	var cells []Cell
	if ws != nil {
		if cap(ws.Rows) < rows {
			ws.Rows = make([][]Cell, rows)
		}
		resp.Rows = ws.Rows[:rows]
		if cap(ws.Cells) < total {
			ws.Cells = make([]Cell, total)
		}
		cells = ws.Cells[:total]
	} else {
		resp.Rows = make([][]Cell, rows)
		cells = make([]Cell, total)
	}
	var scratch []query.Cell
	if ws != nil {
		scratch = ws.rows.scratch
	}
	var arena []byte
	if ws == nil {
		arena = make([]byte, 0, int(min(payload, uint64(maxFrameBody))))
	}
	var sum uint64
	for c := range ncols {
		scratch = batch.DecodeColumn(c, scratch)
		for r, v := range scratch {
			if v.IsNull() {
				cells[r*ncols+c] = Cell{Null: true}
				continue
			}
			text, ok := v.TextBytes()
			if !ok {
				return errBadRowData
			}
			sum += uint64(len(text))
			if ws == nil {
				start := len(arena)
				arena = append(arena, text...)
				text = arena[start:len(arena):len(arena)]
			} else {
				text = text[:len(text):len(text)]
			}
			if text == nil {
				text = []byte{}
			}
			cells[r*ncols+c] = Cell{Bytes: text}
		}
	}
	if ws != nil {
		clear(scratch)
		ws.rows.scratch = scratch[:0]
	}
	if sum != payload {
		return errBadRowData
	}
	for r := range rows {
		resp.Rows[r] = cells[r*ncols : (r+1)*ncols : (r+1)*ncols]
	}
	return nil
}

// cloneRowData returns owned typed rows equal to d, independent of any frame,
// workspace or builder d borrows.
func cloneRowData(d *RowData) RowData {
	if !d.present {
		return RowData{}
	}
	out := RowData{present: true, rows: d.rows, cols: d.cols, payload: d.payload}
	if d.rows == 0 || d.cols == 0 {
		return out
	}
	if d.builder != nil {
		panic("shardservice: cannot clone rows pending in a builder")
	}
	var arenaBytes int64
	cells := make([]query.Cell, d.rows*d.cols)
	for r := range d.rows {
		for c := range d.cols {
			cell := d.Cell(r, c)
			cells[r*d.cols+c] = cell
			arenaBytes += query.OwnedCellBytes(cell)
		}
	}
	arena := make([]byte, 0, arenaBytes)
	for i := range cells {
		cells[i], arena = query.OwnCellInto(arena, cells[i])
	}
	out.cells = cells
	return out
}

// RowFrameBytes is the frame budget the response's rows were charged
// (CellFrameBytes summed over its cells, with the shard's charged payload for
// typed rows): the unit of RowBatchRequest.BatchBytes.
func (r *ShardResponse) RowFrameBytes() uint64 {
	d := &r.Data
	if !d.present {
		var n uint64
		for _, row := range r.Rows {
			for _, c := range row {
				n += uint64(opaqueFrameBytes(c))
			}
		}
		return n
	}
	var nulls uint64
	for row := 0; row < d.rows; row++ {
		for col := 0; col < d.cols; col++ {
			if d.isNull(row, col) {
				nulls++
			}
		}
	}
	cells := uint64(d.rows) * uint64(d.cols)
	return nulls + 5*(cells-nulls) + d.payload
}

func (d *RowData) isNull(row, col int) bool {
	if d.batch != nil {
		return d.batch.IsNull(row, col)
	}
	c := d.cells[row*d.cols+col]
	return c.IsNull() || c.Kind() == query.TypeAny
}

// Materialize fills t.Result from resp's rows column at a time (the
// batch-oriented shape: one DecodeColumn per column into the reused
// query.ResultColumn cells) and marks t populated. Cells of a decoded wire
// batch borrow the frame, so their variable-width bytes are copied into
// t.Arena; owned typed rows are referenced as they are. Opaque or legacy rows
// parse each cell's JSON. WireBytes and PayloadBytes report the shard's
// charge so retained-result limits reach the same verdict as the in-process
// fused path.
func (t *DirectSQLTarget) Materialize(resp *ShardResponse) error {
	t.Populated = false
	dst := t.Result
	cols := len(resp.Columns)
	prev := dst.Columns
	if cap(prev) < cols {
		for i := range prev {
			clear(prev[i].Cells)
		}
		dst.Columns = make([]query.ResultColumn, cols)
	} else {
		for i := cols; i < len(prev); i++ {
			clear(prev[i].Cells)
			prev[i] = query.ResultColumn{}
		}
		dst.Columns = prev[:cols]
	}
	rows := resp.RowCount()
	var arena []byte
	if t.Arena != nil {
		arena = (*t.Arena)[:0]
	}
	borrowed := resp.Data.present && resp.Data.batch != nil
	if borrowed && cap(arena) < int(min(resp.Data.payload, uint64(maxFrameBody))) {
		arena = make([]byte, 0, resp.Data.payload)
	}
	var nulls uint64
	for c := range cols {
		cells := dst.Columns[c].Cells
		clear(cells)
		var err error
		cells, err = resp.TypedColumn(c, cells[:0])
		if err != nil {
			return err
		}
		own := borrowed || !resp.Data.present
		for i := range cells {
			cell := &cells[i]
			switch cell.Kind() {
			case query.TypeNull, query.TypeAny:
				nulls++
			case query.TypeBool:
			case query.TypeNumber:
				if own && cell.Payload() != nil {
					*cell, arena = query.OwnCellInto(arena, *cell)
				}
			default:
				if own {
					*cell, arena = query.OwnCellInto(arena, *cell)
				}
			}
		}
		header := resp.Columns[c].Name
		if borrowed {
			start := len(arena)
			arena = append(arena, header...)
			header = byteview.String(arena[start:])
		}
		dst.Columns[c] = query.ResultColumn{Header: header, Cells: cells}
	}
	dst.RowCount = rows
	if t.Arena != nil {
		*t.Arena = arena
	}
	t.Populated = true
	t.RowCount = rows
	t.PayloadBytes = resp.RowPayloadBytes()
	cellsTotal := uint64(rows) * uint64(cols)
	t.WireBytes = uint64(sqlRowsFixedBytes) + nulls + 5*(cellsTotal-nulls) + t.PayloadBytes
	if !resp.Data.present {
		t.WireBytes = uint64(sqlRowsFixedBytes) + resp.RowFrameBytes()
	}
	for i := range resp.Columns {
		t.WireBytes += uint64(uvarintWidth(uint64(len(resp.Columns[i].Name))) + len(resp.Columns[i].Name) +
			uvarintWidth(uint64(uint32(resp.Columns[i].TypeOID))) + rowColumnReserve)
	}
	return nil
}
