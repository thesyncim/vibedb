package driver

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/exprjit"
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
	partBuf    []uint64
	rPartBuf   []uint64
	rTSBuf     []int64
	idxOut     []uint32
	gSums      []int64
	gCnts      []uint64
	asofOut    []int32
	minOut     []int64
	maxOut     []int64
	radix      pipe.FastRadixScratch
	hll        query.HLL16K
	dd         query.DDSketch
	winScratch query.ASOFWindowScratch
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
	if len(nulls) == 0 {
		return false
	}
	return (nulls[row>>6] & (1 << (uint(row) & 63))) != 0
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
	var in exprjit.EvalInput
	in.RowCount = m.count
	in.ColNulls = nulls
	for c, slot := range colIndices {
		buf, ok := m.decodeInt64ColumnInto(slot, e.cols[c])
		if !ok {
			return ErrMemoryFastUnsupported
		}
		e.cols[c] = buf
		in.Cols[c] = buf
	}
	if prog.Sink == exprjit.SinkFilterIndices {
		if cap(e.idxOut) < m.count {
			e.idxOut = make([]uint32, m.count)
		} else {
			e.idxOut = e.idxOut[:m.count]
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
	return e.hll.Estimate(), nil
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
	v, ok := e.dd.Quantile(q)
	return v, ok, nil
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
