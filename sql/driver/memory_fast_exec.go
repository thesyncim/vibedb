package driver

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/delta"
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
type MemoryFastExecutor struct {
	jit        *query.TieredExprExecutor
	cols       [exprjit.MaxCols][]int64
	keysBuf    []int64
	valsBuf    []int64
	u64Buf     []uint64
	partBuf    []uint64
	rPartBuf   []uint64
	rTSBuf     []int64
	lDictBuf   [][]byte
	rDictBuf   [][]byte
	lCodeBuf   []uint32
	rCodeBuf   []uint32
	idxOut     []uint32
	gSums      []int64
	gCnts      []uint64
	asofOut    []int32
	minOut     []int64
	maxOut     []int64
	optNodes   []exprjit.Node
	packedMap  map[exprjit.PackedQuery]*exprjit.CompiledPacked
	wireProg   exprjit.Program
	wireCols   [exprjit.MaxCols]int
	wireKeyBuf [256]byte
	radix      pipe.FastRadixScratch
	rleSc      pipe.RLEGroupScratch
	dictJoinSc pipe.DictJoinScratch
	dphypSc    *query.HyperDPhypScratch
	art        *index.ART
	bff8       index.BinaryFuse8
	bffSc      index.BinaryFuseScratch
	dictMap    bytemap.Table[uint32]
	xcrSc      codec.XCR1Scratch
	frlSc      codec.FormulaScratch
	hll        query.HLL16K
	dd         query.DDSketch
	winScratch query.ASOFWindowScratch
	pax        paxExecCache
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
	for k, cp := range e.packedMap {
		if cp != nil {
			cp.Release()
		}
		delete(e.packedMap, k)
	}
	e.pax.reset()
	if e.jit == nil {
		return nil
	}
	return e.jit.Close()
}

// ColumnIndex resolves a column name to its slot in tbl's columnar layout.
// Returns -1 when tbl is not columnar or the column does not exist.
func ColumnIndex(tbl *tempTable, name string) int {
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

// decodeMemoryColumnInt64Into extracts column col from *memoryColumns into dst
// using width-specialized per-page loops (zero per-row switch overhead).
// Non-primary integers are zigzag-decoded; primary integers emit exact row IDs
// (including sparse gap offsets); dictionary columns emit their uint8 codes as
// int64. Returns ok=false for non-columnar tables, invalid column indices, or
// text primary-key columns.
func decodeMemoryColumnInt64Into(d *memoryColumns, col int, first int64, count int, dst []int64) ([]int64, bool) {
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
			decodePageRawInto(p, take, dst[row:row+take])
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
			decodePageRawInto(p, take, dst[row:row+take])
		} else {
			decodePageZigzagInto(p, take, dst[row:row+take])
		}
		row += take
	}
	return dst, true
}

func decodePageRawInto(p *integerPage, take int, out []int64) {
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

func decodePageZigzagInto(p *integerPage, take int, out []int64) {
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

// GroupSums returns the group sum slice populated by the last SinkGroupCodeSum call.
func (e *MemoryFastExecutor) GroupSums() []int64 { return e.gSums }

// GroupCounts returns the group count slice populated by the last SinkGroupCodeSum call.
func (e *MemoryFastExecutor) GroupCounts() []uint64 { return e.gCnts }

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
			if isRowNull(keyNulls, i) || isRowNull(valNulls, i) {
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

// GroupByRadixViewInto computes exact COUNT/SUM/MIN/MAX per distinct keyCol
// value over a colview.TableView without copying when neither column has a null
// bitmap (and without mutating caller slices when nulls are present). Allocates
// 0 B/op warm.
func (e *MemoryFastExecutor) GroupByRadixViewInto(
	view colview.TableView,
	keyCol, valCol int,
) ([]pipe.GroupAgg, error) {
	if view.Len() == 0 {
		if view.NumCols() == 0 {
			return nil, ErrMemoryFastUnsupported
		}
		e.radix.Groups = e.radix.Groups[:0]
		return e.radix.Groups, nil
	}
	keys, ok := view.Int64Slice(keyCol)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	vals, ok := view.Int64Slice(valCol)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	keyNulls := view.NullBitmap(keyCol)
	valNulls := view.NullBitmap(valCol)
	if len(keyNulls) > 0 || len(valNulls) > 0 {
		n := view.Len()
		e.keysBuf = growI64(e.keysBuf, n)
		e.valsBuf = growI64(e.valsBuf, n)
		out := 0
		for i := range n {
			if isRowNull(keyNulls, i) || isRowNull(valNulls, i) {
				continue
			}
			e.keysBuf[out] = keys[i]
			e.valsBuf[out] = vals[i]
			out++
		}
		keys, vals = e.keysBuf[:out], e.valsBuf[:out]
	}
	return pipe.FastRadixGroupSumInto(keys, vals, &e.radix), nil
}

// ApproxCountDistinct estimates COUNT(DISTINCT col) over tbl using query.HLL16K.
// For integer columns it hashes int64 values directly; for dictionary-encoded
// text columns it tracks seen dictionary codes and hashes each distinct string
// once. Rows flagged NULL in nulls are skipped. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) ApproxCountDistinct(tbl *tempTable, col int, nulls []uint64) (uint64, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return 0, ErrMemoryFastUnsupported
	}
	m := &tbl.rows
	d := m.columns
	if col < 0 || col >= len(d.fields) {
		return 0, ErrMemoryFastUnsupported
	}
	e.hll.Reset()
	if m.count == 0 {
		return 0, nil
	}
	f := &d.fields[col]
	if f.text != nil {
		codes, ok := m.decodeInt64ColumnInto(col, e.valsBuf)
		if !ok {
			return 0, ErrMemoryFastUnsupported
		}
		e.valsBuf = codes
		var seen [256]bool
		dict := f.text.values
		hasNull := len(nulls) > 0
		for i, c := range codes {
			if hasNull && isRowNull(nulls, i) {
				continue
			}
			ci := uint8(c)
			if seen[ci] {
				continue
			}
			seen[ci] = true
			if int(ci) < len(dict) {
				e.hll.AddBytes(dict[ci].Payload())
			}
		}
		return e.hll.Estimate(), nil
	}
	vals, ok := m.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return 0, ErrMemoryFastUnsupported
	}
	e.valsBuf = vals
	return e.approxCountDistinctInt64(vals, nulls), nil
}

// ApproxCountDistinctView estimates COUNT(DISTINCT col) directly over a
// colview.TableView (ColInt64 or ColDictText) with 0 B/op warm.
func (e *MemoryFastExecutor) ApproxCountDistinctView(view colview.TableView, col int) (uint64, error) {
	kind := view.Kind(col)
	if kind == colview.ColInvalid {
		return 0, ErrMemoryFastUnsupported
	}
	e.hll.Reset()
	n := view.Len()
	if n == 0 {
		return 0, nil
	}
	nulls := view.NullBitmap(col)
	switch kind {
	case colview.ColInt64:
		vals, ok := view.Int64Slice(col)
		if !ok {
			return 0, ErrMemoryFastUnsupported
		}
		return e.approxCountDistinctInt64(vals, nulls), nil
	case colview.ColDictText:
		for i := range n {
			if b, ok := view.DictBytes(col, i); ok {
				e.hll.AddBytes(b)
			}
		}
		return e.hll.Estimate(), nil
	default:
		return 0, ErrMemoryFastUnsupported
	}
}

func (e *MemoryFastExecutor) approxCountDistinctInt64(vals []int64, nulls []uint64) uint64 {
	if len(nulls) == 0 {
		for _, v := range vals {
			e.hll.AddUint64(uint64(v))
		}
	} else {
		for i, v := range vals {
			if !isRowNull(nulls, i) {
				e.hll.AddUint64(uint64(v))
			}
		}
	}
	return e.hll.Estimate()
}

// PercentileCont estimates PERCENTILE_CONT(q) over integer column col of tbl
// using query.DDSketch (relative error <= 1%). Rows flagged NULL in nulls are
// skipped. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) PercentileCont(tbl *tempTable, col int, nulls []uint64, q float64) (float64, bool, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return 0, false, ErrMemoryFastUnsupported
	}
	if q < 0 || q > 1 || math.IsNaN(q) {
		return 0, false, errors.New("vibedb: quantile must be in [0, 1]")
	}
	m := &tbl.rows
	d := m.columns
	if col < 0 || col >= len(d.fields) || d.fields[col].text != nil {
		return 0, false, ErrMemoryFastUnsupported
	}
	e.dd.Reset()
	if m.count == 0 {
		return 0, false, nil
	}
	vals, ok := m.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return 0, false, ErrMemoryFastUnsupported
	}
	e.valsBuf = vals
	v, ok := e.percentileContInt64(vals, nulls, q)
	return v, ok, nil
}

// PercentileContView estimates PERCENTILE_CONT(q) directly over a ColInt64
// column in a colview.TableView with 0 B/op warm.
func (e *MemoryFastExecutor) PercentileContView(view colview.TableView, col int, q float64) (float64, bool, error) {
	if q < 0 || q > 1 || math.IsNaN(q) {
		return 0, false, errors.New("vibedb: quantile must be in [0, 1]")
	}
	vals, ok := view.Int64Slice(col)
	if !ok {
		return 0, false, ErrMemoryFastUnsupported
	}
	e.dd.Reset()
	if len(vals) == 0 {
		return 0, false, nil
	}
	v, ok := e.percentileContInt64(vals, view.NullBitmap(col), q)
	return v, ok, nil
}

func (e *MemoryFastExecutor) percentileContInt64(vals []int64, nulls []uint64, q float64) (float64, bool) {
	if len(nulls) == 0 {
		for _, v := range vals {
			e.dd.Add(float64(v))
		}
	} else {
		for i, v := range vals {
			if !isRowNull(nulls, i) {
				e.dd.Add(float64(v))
			}
		}
	}
	return e.dd.Quantile(q)
}

// ASOFJoinInto runs an O(N + M) two-pointer ASOF LEFT JOIN directly over two
// sorted in-memory columnar tables via query.ASOFJoinInto. Passing -1 for
// leftPartCol/rightPartCol performs a single-partition join. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) ASOFJoinInto(
	left *tempTable, leftPartCol, leftTSCol int,
	right *tempTable, rightPartCol, rightTSCol int,
	dir query.ASOFDirection, tolerance int64,
) ([]int32, error) {
	if left == nil || right == nil || left.rows.columns == nil || right.rows.columns == nil {
		return nil, ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = left.rows.decodeInt64ColumnInto(leftTSCol, e.valsBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	e.rTSBuf, ok = right.rows.decodeInt64ColumnInto(rightTSCol, e.rTSBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	var lPart, rPart []uint64
	if leftPartCol >= 0 && rightPartCol >= 0 {
		e.keysBuf, ok = left.rows.decodeInt64ColumnInto(leftPartCol, e.keysBuf)
		if !ok {
			return nil, ErrMemoryFastUnsupported
		}
		e.partBuf = growU64(e.partBuf, len(e.keysBuf))
		for i, v := range e.keysBuf {
			e.partBuf[i] = uint64(v)
		}
		lPart = e.partBuf

		e.keysBuf, ok = right.rows.decodeInt64ColumnInto(rightPartCol, e.keysBuf)
		if !ok {
			return nil, ErrMemoryFastUnsupported
		}
		e.rPartBuf = growU64(e.rPartBuf, len(e.keysBuf))
		for i, v := range e.keysBuf {
			e.rPartBuf[i] = uint64(v)
		}
		rPart = e.rPartBuf
	}
	e.asofOut = query.ASOFJoinInto(lPart, e.valsBuf, rPart, e.rTSBuf, dir, tolerance, e.asofOut)
	return e.asofOut, nil
}

// SlidingMinMaxInto computes exact trailing sliding-window MIN and MAX over
// [max(0, i-width+1), i] on column valCol of tbl using query.SlidingMinMaxInto
// (O(1) amortized Lemire monotonic deque). Allocates 0 B/op warm.
func (e *MemoryFastExecutor) SlidingMinMaxInto(tbl *tempTable, valCol, width int) ([]int64, []int64, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return nil, nil, ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(valCol, e.valsBuf)
	if !ok {
		return nil, nil, ErrMemoryFastUnsupported
	}
	n := len(e.valsBuf)
	e.minOut = growI64(e.minOut, n)
	e.maxOut = growI64(e.maxOut, n)
	e.minOut, e.maxOut = query.SlidingMinMaxInto(e.valsBuf, width, e.minOut, e.maxOut, &e.winScratch)
	return e.minOut, e.maxOut, nil
}

// SlidingMinMaxViewInto computes exact trailing sliding-window MIN and MAX
// directly over a ColInt64 column in a colview.TableView (0 B/op warm).
func (e *MemoryFastExecutor) SlidingMinMaxViewInto(view colview.TableView, valCol, width int) ([]int64, []int64, error) {
	vals, ok := view.Int64Slice(valCol)
	if !ok {
		return nil, nil, ErrMemoryFastUnsupported
	}
	n := len(vals)
	e.minOut = growI64(e.minOut, n)
	e.maxOut = growI64(e.maxOut, n)
	e.minOut, e.maxOut = query.SlidingMinMaxInto(vals, width, e.minOut, e.maxOut, &e.winScratch)
	return e.minOut, e.maxOut, nil
}

// decodeMemoryDictInto extracts raw dictionary byte slices (zero string() casts)
// and uint32 row codes from a dictionary-encoded text column.
func decodeMemoryDictInto(d *memoryColumns, col, count int, dictDst [][]byte, codeDst []uint32) ([][]byte, []uint32, bool) {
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
	if e.packedMap == nil {
		e.packedMap = make(map[exprjit.PackedQuery]*exprjit.CompiledPacked, 8)
	}
	cp, ok := e.packedMap[q]
	if !ok {
		var err error
		cp, err = exprjit.CompilePacked(q)
		if err != nil {
			return nil, false, err
		}
		e.packedMap[q] = cp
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

func encodeOrderPreservingI64(dst *[8]byte, v int64) []byte {
	binary.BigEndian.PutUint64(dst[:], uint64(v)^(uint64(1)<<63))
	return dst[:]
}

// BuildARTIndex builds a pointer-free SWAR Adaptive Radix Tree (internal/index.ART)
// over an integer column of tbl mapping order-preserving key bytes -> row index.
func (e *MemoryFastExecutor) BuildARTIndex(tbl *tempTable, col int) error {
	if tbl == nil || tbl.rows.columns == nil {
		return ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return ErrMemoryFastUnsupported
	}
	if e.art == nil {
		e.art = index.NewART(len(e.valsBuf))
	} else {
		e.art.Reset()
	}
	var k [8]byte
	for i, v := range e.valsBuf {
		e.art.Put(encodeOrderPreservingI64(&k, v), uint64(i))
	}
	return nil
}

// GetART performs a zero-alloc point lookup in the built ART index.
func (e *MemoryFastExecutor) GetART(key int64) (uint64, bool) {
	if e.art == nil {
		return 0, false
	}
	var k [8]byte
	return e.art.Get(encodeOrderPreservingI64(&k, key))
}

// RangeScanART scans [lo, hi] in sorted key order through the ART index.
func (e *MemoryFastExecutor) RangeScanART(lo, hi int64, fn func(row uint64) bool) {
	if e.art == nil {
		return
	}
	var klo, khi [8]byte
	e.art.RangeScan(encodeOrderPreservingI64(&klo, lo), encodeOrderPreservingI64(&khi, hi), func(_ []byte, val uint64) bool {
		return fn(val)
	})
}

// BuildBinaryFuse8 constructs an ~9-bits/key Binary Fuse membership filter (BFF1)
// over an integer column of tbl.
func (e *MemoryFastExecutor) BuildBinaryFuse8(tbl *tempTable, col int) error {
	if tbl == nil || tbl.rows.columns == nil {
		return ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return ErrMemoryFastUnsupported
	}
	e.u64Buf = growU64(e.u64Buf, len(e.valsBuf))
	for i, v := range e.valsBuf {
		e.u64Buf[i] = uint64(v)
	}
	return e.bff8.BuildInto(e.u64Buf, &e.bffSc)
}

// MaybeContainsKey probes the built BFF1 Binary Fuse filter (0 B/op, 0 allocs/op).
func (e *MemoryFastExecutor) MaybeContainsKey(key int64) bool {
	return e.bff8.Contains(uint64(key))
}

// BuildDictBytemap indexes a dictionary-encoded text column of tbl into a
// pointer-free internal/bytemap.Table[uint32] (zero string() casts, zero Go maps).
func (e *MemoryFastExecutor) BuildDictBytemap(tbl *tempTable, textCol int) error {
	if tbl == nil || tbl.rows.columns == nil {
		return ErrMemoryFastUnsupported
	}
	var ok bool
	e.lDictBuf, e.lCodeBuf, ok = tbl.rows.decodeDictCodesU32Into(textCol, e.lDictBuf, e.lCodeBuf)
	if !ok {
		return ErrMemoryFastUnsupported
	}
	e.dictMap.Reset()
	e.dictMap.Reserve(len(e.lDictBuf))
	for i, b := range e.lDictBuf {
		e.dictMap.Put(b, uint32(i))
	}
	return nil
}

// LookupDictBytemap looks up raw bytes in the built dictionary bytemap (0 B/op warm).
func (e *MemoryFastExecutor) LookupDictBytemap(key []byte) (uint32, bool) {
	return e.dictMap.Get(key)
}

// NewSnapshotMVCC creates a zero-header-per-row MVB1 MVCC overlay over tbl's
// integer column valCol and returns the backing base values slice.
func (e *MemoryFastExecutor) NewSnapshotMVCC(tbl *tempTable, valCol int) (*delta.MVCCBitset, []uint64, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return nil, nil, ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(valCol, e.valsBuf)
	if !ok {
		return nil, nil, ErrMemoryFastUnsupported
	}
	base := make([]uint64, len(e.valsBuf))
	for i, v := range e.valsBuf {
		base[i] = uint64(v)
	}
	return delta.NewMVCCBitset(len(base)), base, nil
}

// EncodeSnapshotXCR1Into compresses columnar snapshot slices via XCR1 FD-quotient + VRA1 rANS.
func (e *MemoryFastExecutor) EncodeSnapshotXCR1Into(dst []byte, cols []codec.XCR1Column) ([]byte, error) {
	return codec.EncodeXCR1Into(dst, cols, &e.xcrSc)
}

// DecodeSnapshotXCR1Into decompresses an XCR1 snapshot frame reusing e.xcrSc.
func (e *MemoryFastExecutor) DecodeSnapshotXCR1Into(dst *codec.XCR1Decoded, frame []byte) error {
	return codec.DecodeXCR1Into(dst, frame, &e.xcrSc)
}

// EncodeSnapshotFRL1Into compresses columnar snapshot slices via FRL1 formula synthesis.
func (e *MemoryFastExecutor) EncodeSnapshotFRL1Into(dst []byte, cols []codec.FormulaColumn) ([]byte, []codec.FormulaColMeta, error) {
	return codec.EncodeFormulaInto(dst, cols, &e.frlSc)
}

// OpenSnapshotFRL1 opens a CRC32C-verified FRL1 formula-synthesized snapshot frame.
func (e *MemoryFastExecutor) OpenSnapshotFRL1(frame []byte) (*codec.FormulaFrame, error) {
	return codec.OpenFormulaFrame(frame)
}
