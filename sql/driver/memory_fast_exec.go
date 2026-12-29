package driver

import (
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibecodec/colview"
	"github.com/thesyncim/vibecodec/pipe"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

var (
	// ErrMemoryFastUnsupported reports that a table or column cannot use the
	// columnar in-memory fast execution path (e.g. non-columnar rows, invalid
	// column index, or text primary key where int64 extraction is requested).
	ErrMemoryFastUnsupported = errors.New("vibedb: in-memory fast execution unsupported for table or column")
)

// MemoryFastExecutor runs verified exprjit programs and radix GROUP BY
// directly over in-memory tempTable columnar storage (*memoryColumns).
//
// All scratch buffers are reusable so warm calls allocate 0 B/op, 0 allocs/op.
// Zero unsafe and zero background goroutines are used. Not safe for concurrent
// use on the same instance; give each connection or worker its own executor.
type MemoryFastExecutor struct {
	jit      *query.TieredExprExecutor
	cols     [exprjit.MaxCols][]int64
	keysBuf  []int64
	valsBuf  []int64
	idxOut   []uint32
	gSums    []int64
	gCnts    []uint64
	optNodes []exprjit.Node
	wireProg exprjit.Program
	wireCols [exprjit.MaxCols]int
	radix    pipe.FastRadixScratch
}

// NewMemoryFastExecutor constructs a reusable executor backed by a bounded
// TieredExprExecutor code cache (<= 0 selects exprjit.DefaultCodeCacheBytes).
func NewMemoryFastExecutor(maxCodeBytes int) *MemoryFastExecutor {
	return &MemoryFastExecutor{
		jit: query.NewTieredExprExecutor(maxCodeBytes),
	}
}

// Close releases any cached executable mappings owned by the executor.
func (e *MemoryFastExecutor) Close() error {
	if e == nil || e.jit == nil {
		return nil
	}
	return e.jit.Close()
}

func growI64(buf []int64, n int) []int64 {
	if cap(buf) < n {
		return make([]int64, n)
	}
	return buf[:n]
}

func isRowNull(nulls []uint64, row int) bool {
	return colview.IsNullBit(nulls, row)
}

// decodeInt64Into extracts column col from *memoryColumns into dst
// using width-specialized per-page loops (zero per-row switch overhead).
// Non-primary integers are zigzag-decoded; primary integers emit exact row IDs
// (including sparse gap offsets); dictionary columns emit their uint8 codes as
// int64. Returns ok=false for non-columnar tables, invalid column indices, or
// text primary-key columns.
func (d *memoryColumns) decodeInt64Into(col int, first int64, count int, dst []int64) ([]int64, bool) {
	if d == nil || col < 0 || col >= len(d.fields) || count < 0 {
		return dst, false
	}
	if col == d.primary && d.keys != nil {
		return dst, false
	}
	dst = growI64(dst, count)
	if count == 0 {
		return dst[:0], true
	}

	if col == d.primary {
		gap := d.gap
		if gap == 0 || count <= gap {
			for i := range count {
				dst[i] = first + int64(i)
			}
			return dst, true
		}
		for i := range gap {
			dst[i] = first + int64(i)
		}
		f := &d.fields[col]
		row := gap
		for pIdx := range f.pages {
			p := &f.pages[pIdx]
			rem := count - row
			if rem <= 0 {
				break
			}
			take := min(int(p.rows), rem)
			p.decodeRawInto(take, dst[row:row+take])
			for j := range take {
				dst[row+j] += first + int64(row+j)
			}
			row += take
		}
		return dst, true
	}

	f := &d.fields[col]
	isDict := f.text != nil
	row := 0
	for pIdx := range f.pages {
		p := &f.pages[pIdx]
		rem := count - row
		if rem <= 0 {
			break
		}
		take := min(int(p.rows), rem)
		if isDict {
			p.decodeRawInto(take, dst[row:row+take])
		} else {
			p.decodeZigzagInto(take, dst[row:row+take])
		}
		row += take
	}
	return dst, true
}

func (p *integerPage) decodeRawInto(take int, out []int64) {
	data := p.data
	switch p.width {
	case 2:
		for i := range take {
			out[i] = int64((data[i>>2] >> uint((i&3)*2)) & 3)
		}
	case 4:
		for i := range take {
			out[i] = int64((data[i>>1] >> uint((i&1)*4)) & 15)
		}
	case 8:
		for i := range take {
			out[i] = int64(data[i])
		}
	case 16:
		for i := range take {
			out[i] = int64(binary.LittleEndian.Uint16(data[i*2:]))
		}
	case 32:
		for i := range take {
			out[i] = int64(binary.LittleEndian.Uint32(data[i*4:]))
		}
	default:
		for i := range take {
			out[i] = int64(binary.LittleEndian.Uint64(data[i*8:]))
		}
	}
}

func (p *integerPage) decodeZigzagInto(take int, out []int64) {
	data := p.data
	switch p.width {
	case 2:
		for i := range take {
			v := uint64((data[i>>2] >> uint((i&3)*2)) & 3)
			out[i] = int64(v>>1) ^ -int64(v&1)
		}
	case 4:
		for i := range take {
			v := uint64((data[i>>1] >> uint((i&1)*4)) & 15)
			out[i] = int64(v>>1) ^ -int64(v&1)
		}
	case 8:
		for i := range take {
			v := uint64(data[i])
			out[i] = int64(v>>1) ^ -int64(v&1)
		}
	case 16:
		for i := range take {
			v := uint64(binary.LittleEndian.Uint16(data[i*2:]))
			out[i] = int64(v>>1) ^ -int64(v&1)
		}
	case 32:
		for i := range take {
			v := uint64(binary.LittleEndian.Uint32(data[i*4:]))
			out[i] = int64(v>>1) ^ -int64(v&1)
		}
	default:
		for i := range take {
			v := binary.LittleEndian.Uint64(data[i*8:])
			out[i] = int64(v>>1) ^ -int64(v&1)
		}
	}
}

func (e *MemoryFastExecutor) ensureJIT() *query.TieredExprExecutor {
	if e.jit == nil {
		e.jit = query.NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	}
	return e.jit
}

// EvalExpr evaluates a verified exprjit.Program directly over columnar pages of
// tbl using query.TieredExprExecutor (auto-promoting hot/large scans to verified
// native machine code with clean -tags nojit fallback). Allocates 0 B/op warm.
func (e *MemoryFastExecutor) EvalExpr(
	tbl *tempTable,
	colIndices []int,
	nulls [exprjit.MaxCols][]uint64,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) error {
	if tbl == nil || !tbl.rows.supportsFastColumnExec() && (tbl.rows.columns == nil || tbl.rows.count != 0) {
		return ErrMemoryFastUnsupported
	}
	if prog == nil || res == nil || len(colIndices) != prog.NumCols || prog.NumCols > exprjit.MaxCols {
		return exprjit.ErrInvalidIR
	}
	m := &tbl.rows
	var cols [exprjit.MaxCols][]int64
	for c, slot := range colIndices {
		buf, ok := m.decodeInt64ColumnInto(slot, e.cols[c])
		if !ok {
			return ErrMemoryFastUnsupported
		}
		e.cols[c] = buf
		cols[c] = buf
	}
	return e.evalExprSlices(m.count, cols, nulls, prog, res)
}

func (e *MemoryFastExecutor) evalExprSlices(
	rowCount int,
	cols [exprjit.MaxCols][]int64,
	nulls [exprjit.MaxCols][]uint64,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) error {
	var in exprjit.EvalInput
	in.RowCount = rowCount
	in.Cols = cols
	in.ColNulls = nulls
	if prog.Sink == exprjit.SinkFilterIndices {
		if cap(e.idxOut) < rowCount {
			e.idxOut = make([]uint32, rowCount)
		} else {
			e.idxOut = e.idxOut[:rowCount]
		}
		in.OutIndices = e.idxOut
	}
	if prog.Sink == exprjit.SinkGroupCodeSum {
		if cap(e.gSums) < prog.MaxGroups {
			e.gSums = make([]int64, prog.MaxGroups)
		} else {
			e.gSums = e.gSums[:prog.MaxGroups]
		}
		if cap(e.gCnts) < prog.MaxGroups {
			e.gCnts = make([]uint64, prog.MaxGroups)
		} else {
			e.gCnts = e.gCnts[:prog.MaxGroups]
		}
		clear(e.gSums)
		clear(e.gCnts)
		in.GroupSums = e.gSums
		in.GroupCounts = e.gCnts
	}
	return e.ensureJIT().Eval(prog, &in, res)
}

// EvalFilterIndicesInto runs a SinkFilterIndices program over tbl and returns
// the slice of matching row indices backed by caller-reused scratch.
func (e *MemoryFastExecutor) EvalFilterIndicesInto(
	tbl *tempTable,
	colIndices []int,
	nulls [exprjit.MaxCols][]uint64,
	prog *exprjit.Program,
) ([]uint32, uint64, error) {
	if prog == nil || prog.Sink != exprjit.SinkFilterIndices {
		return nil, 0, exprjit.ErrInvalidIR
	}
	var res exprjit.EvalResult
	if err := e.EvalExpr(tbl, colIndices, nulls, prog, &res); err != nil {
		return nil, 0, err
	}
	return e.idxOut[:res.Count], res.Count, nil
}

// GroupByRadixInto computes exact COUNT/SUM/MIN/MAX per distinct keyCol value
// directly over tbl's columnar pages via pipe.FastRadixGroupSumInto (256-way
// L1-WCB carry-free SWAR Swiss-tag table). Rows where either keyCol or valCol
// is flagged NULL in the optional masks are excluded. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) GroupByRadixInto(
	tbl *tempTable,
	keyCol, valCol int,
	keyNulls, valNulls []uint64,
) ([]pipe.GroupAgg, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return nil, ErrMemoryFastUnsupported
	}
	m := &tbl.rows
	if m.count == 0 {
		e.radix.Groups = e.radix.Groups[:0]
		return e.radix.Groups, nil
	}
	var ok bool
	e.keysBuf, ok = m.decodeInt64ColumnInto(keyCol, e.keysBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	e.valsBuf, ok = m.decodeInt64ColumnInto(valCol, e.valsBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	keys, vals := e.keysBuf, e.valsBuf
	if len(keyNulls) > 0 || len(valNulls) > 0 {
		out := 0
		for i := range m.count {
			if colview.IsNullBit(keyNulls, i) || colview.IsNullBit(valNulls, i) {
				continue
			}
			keys[out] = keys[i]
			vals[out] = vals[i]
			out++
		}
		keys, vals = keys[:out], vals[:out]
	}
	return pipe.FastRadixGroupSumInto(keys, vals, &e.radix), nil
}
