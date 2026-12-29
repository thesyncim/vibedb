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
	jit         *query.TieredExprExecutor
	cols        [exprjit.MaxCols][]int64
	keysBuf     []int64
	valsBuf     []int64
	idxOut      []uint32
	gSums       []int64
	gCnts       []uint64
	optNodes    []exprjit.Node
	wireProg    exprjit.Program
	wireCols    [exprjit.MaxCols]int
	radix       pipe.FastRadixScratch
	packedCache map[packedProgKey]*exprjit.Program
}

const maxPackedProgCache = 64

type packedProgKey struct {
	origFP uint64
	widths [exprjit.MaxCols]uint8
	ops    [exprjit.MaxCols]uint8
}

func compressedPinnedBudgetOK(prog *exprjit.Program, distinctWidths int) bool {
	// Matches vibeexpr v0.4.0 tryPlanARM64CompressedNEON(..., pinWidths=true)
	// caller-saved 24-NEON-register budget conservatively.
	pinned := 5 + 3*distinctWidths
	switch prog.Sink {
	case exprjit.SinkCount:
		pinned++
	case exprjit.SinkSumI64:
		pinned += 2
	case exprjit.SinkMinMaxSumCount:
		pinned += 4
	}
	consts, nonConsts := 0, 0
	for _, n := range prog.Nodes {
		switch n.Op {
		case exprjit.OpConstI64, exprjit.OpParamI64:
			consts++
		case exprjit.OpInBitset64:
			if n.Mask != 0 {
				pinned++
				if n.Imm != 0 {
					pinned++
				}
			}
			nonConsts++
		default:
			nonConsts++
		}
	}
	return pinned+consts+2*nonConsts <= 24
}

func widthBit(w uint8) uint8 {
	switch w {
	case 2:
		return 1
	case 4:
		return 2
	case 8:
		return 4
	case 16:
		return 8
	case 32:
		return 16
	default:
		return 0
	}
}

func fitsCompressedPinnedAllPages(prog *exprjit.Program, d *memoryColumns, colIndices []int, used [exprjit.MaxCols]bool, numPages int) bool {
	// Matches vibeexpr v0.4.0 tryPlanARM64CompressedNEON(..., pinWidths=true)
	// caller-saved 24-NEON-register budget conservatively to avoid the
	// upstream pinWidths=false codegen bug on multi-width programs.
	var seen uint8
	nWidths := 0
	for pIdx := range numPages {
		var pSeen uint8
		pn := 0
		for c := range prog.NumCols {
			if !used[c] {
				continue
			}
			b := widthBit(d.fields[colIndices[c]].pages[pIdx].width)
			if pSeen&b == 0 {
				pSeen |= b
				pn++
			}
			if seen&b == 0 {
				seen |= b
				nWidths++
			}
		}
		if !compressedPinnedBudgetOK(prog, pn) {
			return false
		}
	}
	return nWidths <= 1 || compressedPinnedBudgetOK(prog, nWidths)
}

func isZeroDecompWidth(w uint8) bool {
	return w == 2 || w == 4 || w == 8 || w == 16 || w == 32
}

func isZeroDecompOp(op exprjit.Op) bool {
	switch op {
	case exprjit.OpColRef, exprjit.OpColRefBitPacked, exprjit.OpColRefZigZagW, exprjit.OpColRefFOR,
		exprjit.OpConstI64, exprjit.OpParamI64,
		exprjit.OpNeg, exprjit.OpAbs, exprjit.OpNot,
		exprjit.OpAdd, exprjit.OpSub, exprjit.OpMul,
		exprjit.OpBitAnd, exprjit.OpBitOr, exprjit.OpBitXor,
		exprjit.OpEq, exprjit.OpNe, exprjit.OpLt, exprjit.OpLe, exprjit.OpGt, exprjit.OpGe,
		exprjit.OpMin2, exprjit.OpMax2,
		exprjit.OpAnd, exprjit.OpOr, exprjit.OpBetween,
		exprjit.OpSelect, exprjit.OpCoalesce,
		exprjit.OpIsNull, exprjit.OpIsNotNull, exprjit.OpIsDistinctFrom,
		exprjit.OpNullIf, exprjit.OpInBitset64:
		return true
	default:
		return false
	}
}

func isZeroDecompSink(s exprjit.SinkKind) bool {
	switch s {
	case exprjit.SinkCount, exprjit.SinkSumI64, exprjit.SinkMinMaxSumCount, exprjit.SinkFilterIndices:
		return true
	default:
		return false
	}
}

func mergeEvalResult(dst, src *exprjit.EvalResult) {
	dst.Count += src.Count
	dst.Sum += src.Sum
	if src.HasMin {
		if !dst.HasMin {
			dst.Min, dst.Max, dst.HasMin = src.Min, src.Max, true
		} else {
			dst.Min = min(dst.Min, src.Min)
			dst.Max = max(dst.Max, src.Max)
		}
	}
}

func (e *MemoryFastExecutor) getOrBuildPackedProg(orig *exprjit.Program, key packedProgKey) *exprjit.Program {
	if p := e.packedCache[key]; p != nil {
		return p
	}
	nodes := make([]exprjit.Node, len(orig.Nodes))
	copy(nodes, orig.Nodes)
	for i := range nodes {
		n := &nodes[i]
		if n.Op == exprjit.OpColRef {
			c := int(n.Col)
			n.Op = exprjit.Op(key.ops[c])
			n.Mask = uint64(key.widths[c])
		}
	}
	cp := *orig
	cp.Nodes = nodes
	if e.packedCache == nil {
		e.packedCache = make(map[packedProgKey]*exprjit.Program, 8)
	}
	if len(e.packedCache) >= maxPackedProgCache {
		for k := range e.packedCache {
			delete(e.packedCache, k)
			break
		}
	}
	e.packedCache[key] = &cp
	return &cp
}

func (e *MemoryFastExecutor) tryEvalZeroDecomp(
	m *memoryRows,
	colIndices []int,
	nulls [exprjit.MaxCols][]uint64,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) (bool, error) {
	d := m.columns
	if d == nil || m.count == 0 || !isZeroDecompSink(prog.Sink) ||
		len(prog.Nodes) == 0 || len(prog.Nodes) > exprjit.MaxOps {
		return false, nil
	}
	var ops [exprjit.MaxCols]uint8
	var used [exprjit.MaxCols]bool
	var refField *memoryField
	hasCol := false
	for _, n := range prog.Nodes {
		if !isZeroDecompOp(n.Op) {
			return false, nil
		}
		if n.Op == exprjit.OpColRefBitPacked || n.Op == exprjit.OpColRefZigZagW || n.Op == exprjit.OpColRefFOR {
			return false, nil
		}
		if n.Op != exprjit.OpColRef {
			continue
		}
		c := int(n.Col)
		if c < 0 || c >= len(colIndices) {
			return false, nil
		}
		slot := colIndices[c]
		if slot < 0 || slot >= len(d.fields) || slot == d.primary {
			return false, nil
		}
		f := &d.fields[slot]
		op := exprjit.OpColRefZigZagW
		if f.text != nil {
			op = exprjit.OpColRefBitPacked
		}
		ops[c] = uint8(op)
		if refField == nil {
			refField = f
		} else if len(f.pages) != len(refField.pages) {
			return false, nil
		}
		used[c] = true
		hasCol = true
	}
	if !hasCol || refField == nil {
		return false, nil
	}

	// Validate all page widths, boundaries, packed byte lengths, and null alignments
	// before executing page 0 so fallback never leaves partial state in res.
	rowOff := 0
	for pIdx := range refField.pages {
		take := min(int(refField.pages[pIdx].rows), m.count-rowOff)
		if take <= 0 {
			return false, nil
		}
		for c := range prog.NumCols {
			if !used[c] {
				continue
			}
			p := &d.fields[colIndices[c]].pages[pIdx]
			if !isZeroDecompWidth(p.width) || min(int(p.rows), m.count-rowOff) != take {
				return false, nil
			}
			needBytes := (take*int(p.width) + 7) >> 3
			if len(p.data) < needBytes {
				return false, nil
			}
			if len(nulls[c]) > 0 {
				if (rowOff&63) != 0 || len(nulls[c]) < (rowOff+take+63)>>6 {
					return false, nil
				}
			}
		}
		rowOff += take
	}
	if rowOff != m.count {
		return false, nil
	}

	if !fitsCompressedPinnedAllPages(prog, d, colIndices, used, len(refField.pages)) {
		return false, nil
	}

	if prog.Sink == exprjit.SinkFilterIndices {
		e.idxOut = growSlice(e.idxOut, m.count)
	}
	origFP := prog.Fingerprint()
	rowOff = 0
	jit := e.ensureJIT()
	for pIdx := range refField.pages {
		take := min(int(refField.pages[pIdx].rows), m.count-rowOff)
		var widths [exprjit.MaxCols]uint8
		var pCols [exprjit.MaxCols][]byte
		var pNulls [exprjit.MaxCols][]uint64
		for c := range prog.NumCols {
			if !used[c] {
				continue
			}
			p := &d.fields[colIndices[c]].pages[pIdx]
			widths[c] = p.width
			pCols[c] = p.data
			if len(nulls[c]) > 0 {
				pNulls[c] = nulls[c][rowOff>>6 : (rowOff+take+63)>>6]
			}
		}
		pProg := e.getOrBuildPackedProg(prog, packedProgKey{origFP: origFP, widths: widths, ops: ops})
		in := exprjit.EvalInput{
			RowCount:       take,
			RowBase:        rowOff,
			CompressedCols: pCols,
			ColNulls:       pNulls,
		}
		if prog.Sink == exprjit.SinkFilterIndices {
			in.OutIndices = e.idxOut[res.Count:]
		}
		var pageRes exprjit.EvalResult
		if err := jit.Eval(pProg, &in, &pageRes); err != nil {
			return true, err
		}
		mergeEvalResult(res, &pageRes)
		rowOff += take
	}
	return true, nil
}

// EvalPacked executes a pre-encoded zero-decompression program (using
// OpColRefBitPacked, OpColRefZigZagW, or OpColRefFOR) directly over packed byte
// columns via TieredExprExecutor with zero unpacking and 0 allocs warm.
func (e *MemoryFastExecutor) EvalPacked(
	packedCols [exprjit.MaxCols][]byte,
	rowCount int,
	nulls [exprjit.MaxCols][]uint64,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) error {
	if prog == nil || res == nil || rowCount < 0 {
		return exprjit.ErrInvalidIR
	}
	in := exprjit.EvalInput{
		RowCount:       rowCount,
		CompressedCols: packedCols,
		ColNulls:       nulls,
	}
	if prog.Sink == exprjit.SinkFilterIndices {
		e.idxOut = growSlice(e.idxOut, rowCount)
		in.OutIndices = e.idxOut
	}
	return e.ensureJIT().Eval(prog, &in, res)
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
	if ok, err := e.tryEvalZeroDecomp(m, colIndices, nulls, prog, res); ok {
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
	return pipe.FastRadixGroupSumInto(keys, vals, &e.radix), nil
}
