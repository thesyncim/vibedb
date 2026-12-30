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
	wireIn   exprjit.WireBinaryInput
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

func growSlice[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, n)
	}
	return buf[:n]
}

// decodeInt64Into extracts column col from *memoryColumns into dst
// using width-specialized per-page loops (zero per-row switch overhead).
// Non-primary integers are zigzag-decoded; primary integers emit exact row IDs
// (including sparse gap offsets); dictionary columns emit their uint8 codes as
// int64. Returns ok=false for non-columnar tables, invalid column indices, or
// text primary-key columns.
func (d *memoryColumns) decodeInt64Into(col int, first int64, count int, dst []int64) ([]int64, bool) {
	if d == nil || col < 0 || col >= len(d.fields) || count < 0 || (col == d.primary && d.keys != nil) {
		return dst, false
	}
	dst = growSlice(dst, count)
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
		for pIdx, row := 0, gap; pIdx < len(f.pages) && row < count; pIdx++ {
			p := &f.pages[pIdx]
			take := min(int(p.rows), count-row)
			p.decodeInto(take, dst[row:row+take], false)
			for j := range take {
				dst[row+j] += first + int64(row+j)
			}
			row += take
		}
		return dst, true
	}
	f := &d.fields[col]
	zigzag := f.text == nil
	for pIdx, row := 0, 0; pIdx < len(f.pages) && row < count; pIdx++ {
		p := &f.pages[pIdx]
		take := min(int(p.rows), count-row)
		p.decodeInto(take, dst[row:row+take], zigzag)
		row += take
	}
	return dst, true
}

func (p *integerPage) decodeInto(take int, out []int64, zigzag bool) {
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
	if zigzag {
		for i := range take {
			v := uint64(out[i])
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

const memoryRadixParallelRows = 65536

var memoryRadixGroupPool = exprjit.NewRadixGroupAggPool(exprjit.RadixGroupAggConfig{})

func (e *MemoryFastExecutor) tryEvalExprCompressedPages(
	m *memoryRows,
	colIndices []int,
	nulls [exprjit.MaxCols][]uint64,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) (bool, error) {
	d := m.columns
	if m.count == 0 || d == nil || len(colIndices) == 0 {
		return false, nil
	}
	switch prog.Sink {
	case exprjit.SinkCount, exprjit.SinkSumI64, exprjit.SinkMinMaxSumCount, exprjit.SinkFilterIndices:
	default:
		return false, nil
	}
	for i := range prog.Nodes {
		switch prog.Nodes[i].Op {
		case exprjit.OpColRef:
		case exprjit.OpF64ColRef, exprjit.OpColRefBitPacked, exprjit.OpColRefZigZagW, exprjit.OpColRefFOR, exprjit.OpColRefALP, exprjit.OpColRefRLE, exprjit.OpColRefByteSlice:
			return false, nil
		}
	}
	nPages := -1
	for _, slot := range colIndices {
		if slot < 0 || slot >= len(d.fields) || slot == d.primary {
			return false, nil
		}
		np := len(d.fields[slot].pages)
		if np == 0 || (nPages >= 0 && np != nPages) {
			return false, nil
		}
		nPages = np
	}
	rowBase := 0
	for pIdx := range nPages {
		pRows := 0
		for c, slot := range colIndices {
			pg := &d.fields[slot].pages[pIdx]
			if pg.rows == 0 || (pRows != 0 && int(pg.rows) != pRows) || rowBase+int(pg.rows) > m.count {
				return false, nil
			}
			pRows = int(pg.rows)
			if pg.width != 2 && pg.width != 4 && pg.width != 8 && pg.width != 16 && pg.width != 32 {
				return false, nil
			}
			if len(pg.data) < (pRows*int(pg.width)+7)/8 {
				return false, nil
			}
			if len(nulls[c]) > 0 && (rowBase&63 != 0 || len(nulls[c]) < (rowBase+pRows+63)>>6) {
				return false, nil
			}
		}
		rowBase += pRows
	}
	if rowBase != m.count {
		return false, nil
	}
	if prog.Sink == exprjit.SinkFilterIndices {
		e.idxOut = growSlice(e.idxOut, m.count)
	}
	jit := e.ensureJIT()
	var out exprjit.EvalResult
	var nodesBuf [exprjit.MaxOps]exprjit.Node
	rowBase, outOff := 0, 0
	for pIdx := range nPages {
		pRows := int(d.fields[colIndices[0]].pages[pIdx].rows)
		copy(nodesBuf[:len(prog.Nodes)], prog.Nodes)
		for i := range prog.Nodes {
			if nodesBuf[i].Op != exprjit.OpColRef {
				continue
			}
			c := nodesBuf[i].Col
			f := &d.fields[colIndices[c]]
			w := uint64(f.pages[pIdx].width)
			if f.text == nil {
				nodesBuf[i] = exprjit.ColRefZigZagW(c, w)
			} else {
				nodesBuf[i] = exprjit.ColRefBitPacked(c, w)
			}
		}
		pageProg := *prog
		pageProg.Nodes = nodesBuf[:len(prog.Nodes)]
		var in exprjit.EvalInput
		in.RowCount, in.RowBase = pRows, rowBase
		for c, slot := range colIndices {
			in.CompressedCols[c] = d.fields[slot].pages[pIdx].data
			if len(nulls[c]) > 0 {
				in.ColNulls[c] = nulls[c][rowBase>>6:]
			}
		}
		if prog.Sink == exprjit.SinkFilterIndices {
			in.OutIndices = e.idxOut[outOff:]
		}
		var pageRes exprjit.EvalResult
		if err := jit.Eval(&pageProg, &in, &pageRes); err != nil {
			return false, err
		}
		out.Count += pageRes.Count
		out.Sum += pageRes.Sum
		if pageRes.HasMin {
			if !out.HasMin {
				out.Min, out.Max, out.HasMin = pageRes.Min, pageRes.Max, true
			} else {
				if pageRes.Min < out.Min {
					out.Min = pageRes.Min
				}
				if pageRes.Max > out.Max {
					out.Max = pageRes.Max
				}
			}
		}
		if prog.Sink == exprjit.SinkFilterIndices {
			outOff += int(pageRes.Count)
		}
		rowBase += pRows
	}
	*res = out
	return true, nil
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
	if ok, err := e.tryEvalExprCompressedPages(m, colIndices, nulls, prog, res); ok {
		return err
	}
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

func (e *MemoryFastExecutor) evalExprSlices(rowCount int, cols [exprjit.MaxCols][]int64, nulls [exprjit.MaxCols][]uint64, prog *exprjit.Program, res *exprjit.EvalResult) error {
	in := exprjit.EvalInput{RowCount: rowCount, Cols: cols, ColNulls: nulls}
	if prog.Sink == exprjit.SinkFilterIndices {
		e.idxOut = growSlice(e.idxOut, rowCount)
		in.OutIndices = e.idxOut
	}
	if prog.Sink == exprjit.SinkGroupCodeSum {
		e.gSums = growSlice(e.gSums, prog.MaxGroups)
		e.gCnts = growSlice(e.gCnts, prog.MaxGroups)
		clear(e.gSums)
		clear(e.gCnts)
		in.GroupSums, in.GroupCounts = e.gSums, e.gCnts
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
	if len(keys) >= memoryRadixParallelRows {
		exec := memoryRadixGroupPool.Get()
		res, err := exec.Execute(keys, vals, nil, nil)
		if err == nil {
			n := len(res.Keys)
			e.radix.Groups = growSlice(e.radix.Groups, n)
			for i := range n {
				e.radix.Groups[i] = pipe.GroupAgg{Key: res.Keys[i], Count: int64(res.Counts[i]), Sum: res.Sums[i], Min: res.Mins[i], Max: res.Maxs[i]}
			}
			memoryRadixGroupPool.Put(exec)
			return e.radix.Groups, nil
		}
		memoryRadixGroupPool.Put(exec)
	}
	return pipe.FastRadixGroupSumInto(keys, vals, &e.radix), nil
}
