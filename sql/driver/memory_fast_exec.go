package driver

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/index"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/query"
)

var (
	// ErrMemoryFastUnsupported reports that a table or column cannot use the
	// columnar in-memory fast execution path (e.g. non-columnar rows, invalid
	// column index, or text primary key where int64 extraction is requested).
	ErrMemoryFastUnsupported = errors.New("vibedb: in-memory fast execution unsupported for table or column")
)

// MemoryFastExecutor unifies VibeDB's columnar execution engines directly over
// in-memory tempTable columnar storage (*memoryColumns):
//   - query.TieredExprExecutor (verified multi-arch safe JIT, nojit fallback)
//   - pipe.FastRadixGroupSumInto (256-way L1-WCB carry-free SWAR GROUP BY)
//   - query.HLL16K (COUNT(DISTINCT)) and query.DDSketch (PERCENTILE_CONT)
//   - query.ASOFJoinInto and query.SlidingMinMaxInto (O(1) Lemire deque)
//
// All scratch buffers are reusable so warm calls allocate 0 B/op, 0 allocs/op.
// Zero unsafe and zero background goroutines are used. Not safe for concurrent
// use on the same instance; give each connection or worker its own executor.
type packedCacheEntry struct {
	q  exprjit.PackedQuery
	cp *exprjit.CompiledPacked
}

type MemoryFastExecutor struct {
	jit         *query.TieredExprExecutor
	cols        [exprjit.MaxCols][]int64
	keysBuf     []int64
	valsBuf     []int64
	u64Buf      []uint64
	partBuf     []uint64
	rPartBuf    []uint64
	rTSBuf      []int64
	lDictBuf    [][]byte
	rDictBuf    [][]byte
	lCodeBuf    []uint32
	rCodeBuf    []uint32
	idxOut      []uint32
	gSums       []int64
	gCnts       []uint64
	asofOut     []int32
	minOut      []int64
	maxOut      []int64
	optNodes    []exprjit.Node
	packedCache []packedCacheEntry
	wireProg    exprjit.Program
	wireCols    [exprjit.MaxCols]int
	radix       pipe.FastRadixScratch
	rleSc       pipe.RLEGroupScratch
	dictJoinSc  pipe.DictJoinScratch
	dphypSc     *query.HyperDPhypScratch
	art         *index.ART
	bff8        index.BinaryFuse8
	bffSc       index.BinaryFuseScratch
	dictMap     bytemap.Table[uint32]
	xcrSc       codec.XCR1Scratch
	frlSc       codec.FormulaScratch
	hll         query.HLL16K
	dd          query.DDSketch
	winScratch  query.ASOFWindowScratch
	pax         paxExecCache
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
	if e == nil {
		return nil
	}
	for i := range e.packedCache {
		if e.packedCache[i].cp != nil {
			e.packedCache[i].cp.Release()
		}
	}
	clear(e.packedCache)
	e.packedCache = e.packedCache[:0]
	e.pax.reset()
	if e.jit == nil {
		return nil
	}
	return e.jit.Close()
}

// columnIndex resolves a column name to its slot in tbl's columnar layout.
// Returns -1 when tbl is not columnar or the column does not exist.
func (tbl *tempTable) columnIndex(name string) int {
	if tbl == nil || tbl.rows.columns == nil {
		return -1
	}
	return tbl.rows.columns.index(name)
}

func growI64(buf []int64, n int) []int64 {
	if cap(buf) < n {
		return make([]int64, n)
	}
	return buf[:n]
}

func growU64(buf []uint64, n int) []uint64 {
	if cap(buf) < n {
		return make([]uint64, n)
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

// EvalExprView evaluates a verified exprjit.Program directly over a
// colview.TableView without decoding or copying column buffers (0 B/op warm).
func (e *MemoryFastExecutor) EvalExprView(
	view colview.TableView,
	colIndices []int,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) error {
	if prog == nil || res == nil || len(colIndices) != prog.NumCols || prog.NumCols > exprjit.MaxCols {
		return exprjit.ErrInvalidIR
	}
	var cols [exprjit.MaxCols][]int64
	var nulls [exprjit.MaxCols][]uint64
	for c, slot := range colIndices {
		buf, ok := view.Int64Slice(slot)
		if !ok {
			return ErrMemoryFastUnsupported
		}
		cols[c] = buf
		nulls[c] = view.NullBitmap(slot)
	}
	return e.evalExprSlices(view.Len(), cols, nulls, prog, res)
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

// decodeDictInto extracts raw dictionary byte slices (zero string() casts)
// and uint32 row codes from a dictionary-encoded text column.
func (d *memoryColumns) decodeDictInto(col, count int, dictDst [][]byte, codeDst []uint32) ([][]byte, []uint32, bool) {
	if d == nil || col < 0 || col >= len(d.fields) || count < 0 {
		return dictDst, codeDst, false
	}
	f := &d.fields[col]
	if f.text == nil {
		return dictDst, codeDst, false
	}
	dictVals := f.text.values
	if cap(dictDst) < len(dictVals) {
		dictDst = make([][]byte, len(dictVals))
	} else {
		dictDst = dictDst[:len(dictVals)]
	}
	for i := range dictVals {
		dictDst[i] = dictVals[i].Payload()
	}
	if cap(codeDst) < count {
		codeDst = make([]uint32, count)
	} else {
		codeDst = codeDst[:count]
	}
	row := 0
	for pIdx := range f.pages {
		p := &f.pages[pIdx]
		rem := count - row
		if rem <= 0 {
			break
		}
		take := min(int(p.rows), rem)
		data := p.data
		switch p.width {
		case 2:
			for i := range take {
				codeDst[row+i] = uint32((data[i>>2] >> uint((i&3)*2)) & 3)
			}
		case 4:
			for i := range take {
				codeDst[row+i] = uint32((data[i>>1] >> uint((i&1)*4)) & 15)
			}
		case 8:
			for i := range take {
				codeDst[row+i] = uint32(data[i])
			}
		case 16:
			for i := range take {
				codeDst[row+i] = uint32(binary.LittleEndian.Uint16(data[i*2:]))
			}
		case 32:
			for i := range take {
				codeDst[row+i] = binary.LittleEndian.Uint32(data[i*4:])
			}
		default:
			for i := range take {
				codeDst[row+i] = uint32(binary.LittleEndian.Uint64(data[i*8:]))
			}
		}
		row += take
	}
	return dictDst, codeDst, true
}

// ComputeColumnRange returns exact [min, max] bounds for an integer column of
// tbl (used by exprjit.PartialEvalInto zone-map skipping).
func (e *MemoryFastExecutor) ComputeColumnRange(tbl *tempTable, col int, nulls []uint64) (exprjit.ColRange, bool) {
	if tbl == nil || tbl.rows.columns == nil || tbl.rows.count == 0 {
		return exprjit.ColRange{}, false
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return exprjit.ColRange{}, false
	}
	return computeColumnRangeInt64(e.valsBuf, nulls)
}

// ComputeColumnRangeView returns exact [min, max] bounds for a ColInt64 column
// in a colview.TableView with 0 B/op warm.
func (e *MemoryFastExecutor) ComputeColumnRangeView(view colview.TableView, col int) (exprjit.ColRange, bool) {
	if view.Len() == 0 {
		return exprjit.ColRange{}, false
	}
	vals, ok := view.Int64Slice(col)
	if !ok {
		return exprjit.ColRange{}, false
	}
	return computeColumnRangeInt64(vals, view.NullBitmap(col))
}

func computeColumnRangeInt64(vals []int64, nulls []uint64) (exprjit.ColRange, bool) {
	mn := int64(math.MaxInt64)
	mx := int64(math.MinInt64)
	hasNulls := false
	hasVal := false
	for i, v := range vals {
		if isRowNull(nulls, i) {
			hasNulls = true
			continue
		}
		if !hasVal {
			mn, mx, hasVal = v, v, true
		} else {
			mn = min(mn, v)
			mx = max(mx, v)
		}
	}
	return exprjit.ColRange{Min: mn, Max: mx, HasNulls: hasNulls}, hasVal
}

// EvalExprWithZoneMap runs exprjit.PartialEvalInto against caller-provided
// column ranges before executing: BlockSkip returns immediately (0 rows scanned),
// and BlockAllMatch strips the filter predicate before JIT evaluation.
func (e *MemoryFastExecutor) EvalExprWithZoneMap(
	tbl *tempTable,
	colIndices []int,
	nulls [exprjit.MaxCols][]uint64,
	ranges []exprjit.ColRange,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) (exprjit.BlockStatus, error) {
	if prog == nil || res == nil {
		return exprjit.BlockPartial, exprjit.ErrInvalidIR
	}
	vp, err := exprjit.VerifyIR(prog)
	if err != nil {
		return exprjit.BlockPartial, err
	}
	if cap(e.optNodes) < len(prog.Nodes) {
		e.optNodes = make([]exprjit.Node, 0, len(prog.Nodes))
	}
	optProg, status := exprjit.PartialEvalInto(vp, ranges, e.optNodes[:0])
	e.optNodes = optProg.Nodes
	if status == exprjit.BlockSkip {
		return exprjit.BlockSkip, nil
	}
	if err := e.EvalExpr(tbl, colIndices, nulls, &optProg, res); err != nil {
		return status, err
	}
	return status, nil
}

// EvalSemiJoinBitset evaluates a verified exprjit.Program containing
// OpBitsetLookup / OpInBitset64 directly over tbl columns against a caller-
// owned semi-join bitmap (0 B/op, 0 allocs/op warm).
func (e *MemoryFastExecutor) EvalSemiJoinBitset(
	tbl *tempTable,
	colIndices []int,
	nulls [exprjit.MaxCols][]uint64,
	bitset []uint64,
	bitsetBits uint64,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) error {
	if tbl == nil || (!tbl.rows.supportsFastColumnExec() && (tbl.rows.columns == nil || tbl.rows.count != 0)) {
		return ErrMemoryFastUnsupported
	}
	if prog == nil || res == nil || len(colIndices) != prog.NumCols || prog.NumCols > exprjit.MaxCols {
		return exprjit.ErrInvalidIR
	}
	m := &tbl.rows
	var in exprjit.EvalInput
	in.RowCount = m.count
	in.ColNulls = nulls
	in.Bitset = bitset
	in.BitsetBits = bitsetBits
	for c, slot := range colIndices {
		buf, ok := m.decodeInt64ColumnInto(slot, e.cols[c])
		if !ok {
			return ErrMemoryFastUnsupported
		}
		e.cols[c] = buf
		in.Cols[c] = buf
	}
	return e.ensureJIT().Eval(prog, &in, res)
}

// EvalF64Expr executes a verified float64 exprjit.Program (NEON/AVX2 SinkSumF64
// or SinkMinMaxSumCountF64, with clean -tags nojit fallback) at 0 B/op warm.
func (e *MemoryFastExecutor) EvalF64Expr(
	f64Cols [exprjit.MaxCols][]float64,
	rowCount int,
	nulls [exprjit.MaxCols][]uint64,
	prog *exprjit.Program,
	res *exprjit.EvalResult,
) error {
	if prog == nil || res == nil {
		return exprjit.ErrInvalidIR
	}
	var in exprjit.EvalInput
	in.RowCount = rowCount
	in.F64Cols = f64Cols
	in.ColNulls = nulls
	return e.ensureJIT().Eval(prog, &in, res)
}

// EvalPackedColumnInto executes a verified uint8/uint16 packed SIMD predicate
// directly over *memoryColumns raw integerPage bytes without unpacking to int64.
// Falls back to EvalPackedFallback automatically under -tags nojit.
func (e *MemoryFastExecutor) EvalPackedColumnInto(
	tbl *tempTable,
	col int,
	q exprjit.PackedQuery,
	res *exprjit.EvalResult,
) ([]uint32, bool, error) {
	if tbl == nil || tbl.rows.columns == nil || res == nil {
		return nil, false, ErrMemoryFastUnsupported
	}
	m := &tbl.rows
	d := m.columns
	if col < 0 || col >= len(d.fields) || (col == d.primary && d.gap == 0) {
		return nil, false, ErrMemoryFastUnsupported
	}
	f := &d.fields[col]
	if m.count == 0 {
		return nil, true, nil
	}
	// Require every page in the column to match q.Width for zero-copy streaming.
	row := 0
	for pIdx := range f.pages {
		p := &f.pages[pIdx]
		if row >= m.count {
			break
		}
		if p.width != q.Width {
			return nil, false, nil
		}
		row += int(p.rows)
	}
	var cp *exprjit.CompiledPacked
	for i := range e.packedCache {
		if e.packedCache[i].q == q {
			cp = e.packedCache[i].cp
			break
		}
	}
	if cp == nil {
		var err error
		cp, err = exprjit.CompilePacked(q)
		if err != nil {
			return nil, false, err
		}
		e.packedCache = append(e.packedCache, packedCacheEntry{q: q, cp: cp})
	}
	if q.Sink == exprjit.SinkFilterIndices {
		if cap(e.idxOut) < m.count {
			e.idxOut = make([]uint32, m.count)
		} else {
			e.idxOut = e.idxOut[:m.count]
		}
	}
	row = 0
	for pIdx := range f.pages {
		p := &f.pages[pIdx]
		rem := m.count - row
		if rem <= 0 {
			break
		}
		take := min(int(p.rows), rem)
		pc := exprjit.PackedCol{Width: p.width, Base: q.Base, Data: p.data}
		var outSlice []uint32
		if q.Sink == exprjit.SinkFilterIndices {
			outSlice = e.idxOut[res.Count:]
		}
		if err := cp.Eval(pc, take, row, outSlice, res); err != nil {
			return nil, false, err
		}
		row += take
	}
	if q.Sink == exprjit.SinkFilterIndices {
		return e.idxOut[:res.Count], true, nil
	}
	return nil, true, nil
}

// RLEGroupSumCountMinMaxInto runs O(runs) compressed-domain GROUP BY using
// pipe.RLEGroupSumCountMinMaxInto at 0 B/op, 0 allocs/op warm.
func (e *MemoryFastExecutor) RLEGroupSumCountMinMaxInto(runs []pipe.RLEGroupRun) []pipe.GroupAgg {
	return pipe.RLEGroupSumCountMinMaxInto(runs, &e.rleSc)
}

// DictDomainEquiJoinInto joins two dictionary-encoded *memoryColumns tables
// purely in uint32 code space via pipe.DictDomainEquiJoinInto (zero string()
// casts, zero Go maps, 0 B/op warm).
func (e *MemoryFastExecutor) DictDomainEquiJoinInto(
	left *tempTable, leftCol, leftNullCode int,
	right *tempTable, rightCol, rightNullCode int,
) ([]pipe.JoinPair, error) {
	if left == nil || right == nil || left.rows.columns == nil || right.rows.columns == nil {
		return nil, ErrMemoryFastUnsupported
	}
	var ok bool
	e.lDictBuf, e.lCodeBuf, ok = left.rows.decodeDictCodesU32Into(leftCol, e.lDictBuf, e.lCodeBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	e.rDictBuf, e.rCodeBuf, ok = right.rows.decodeDictCodesU32Into(rightCol, e.rDictBuf, e.rCodeBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	return pipe.DictDomainEquiJoinInto(e.lDictBuf, e.lCodeBuf, leftNullCode, e.rDictBuf, e.rCodeBuf, rightNullCode, &e.dictJoinSc), nil
}

// DictDomainEquiJoinCountInto returns the exact inner-join cardinality between
// two dictionary-encoded *memoryColumns tables without materializing pairs.
func (e *MemoryFastExecutor) DictDomainEquiJoinCountInto(
	left *tempTable, leftCol, leftNullCode int,
	right *tempTable, rightCol, rightNullCode int,
) (uint64, error) {
	if left == nil || right == nil || left.rows.columns == nil || right.rows.columns == nil {
		return 0, ErrMemoryFastUnsupported
	}
	var ok bool
	e.lDictBuf, e.lCodeBuf, ok = left.rows.decodeDictCodesU32Into(leftCol, e.lDictBuf, e.lCodeBuf)
	if !ok {
		return 0, ErrMemoryFastUnsupported
	}
	e.rDictBuf, e.rCodeBuf, ok = right.rows.decodeDictCodesU32Into(rightCol, e.rDictBuf, e.rCodeBuf)
	if !ok {
		return 0, ErrMemoryFastUnsupported
	}
	return pipe.DictDomainEquiJoinCountInto(e.lDictBuf, e.lCodeBuf, leftNullCode, e.rDictBuf, e.rCodeBuf, rightNullCode, &e.dictJoinSc), nil
}

// FORRangeSumCountU16Into evaluates WHERE (base+code) BETWEEN lo AND hi directly
// on compressed uint16 FOR codes with a single final base adjustment.
func FORRangeSumCountU16Into(codes []uint16, base int64, nulls []uint64, lo, hi int64) pipe.FORRangeResult {
	return pipe.FORRangeSumCountU16Into(codes, base, nulls, lo, hi)
}

// FORRangeSumCountU32Into evaluates WHERE (base+code) BETWEEN lo AND hi directly
// on compressed uint32 FOR codes with a single final base adjustment.
func FORRangeSumCountU32Into(codes []uint32, base int64, nulls []uint64, lo, hi int64) pipe.FORRangeResult {
	return pipe.FORRangeSumCountU32Into(codes, base, nulls, lo, hi)
}

// PlanJoinHypergraph runs exact Moerkotte-Neumann DPhyp join optimization via
// query.OptimizeHypergraph reusing a pointer-free HyperDPhypScratch arena.
func (e *MemoryFastExecutor) PlanJoinHypergraph(g *query.HyperGraph) (query.HyperPlan, error) {
	if e.dphypSc == nil {
		e.dphypSc = query.NewHyperDPhypScratch(1024)
	}
	return query.OptimizeHypergraph(g, e.dphypSc)
}
