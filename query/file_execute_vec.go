package query

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store/durable"
)

// fileVecTopKEntry is a 24-byte pointer-free (noscan) heap entry for live
// durable ORDER BY <int64> LIMIT K selection without fileRow materialization.
type fileVecTopKEntry struct {
	key     int64
	ordinal uint64
	slot    uint32
	_       uint32
}

func fileVecTopKWorse(a, b fileVecTopKEntry, desc bool) bool {
	if a.key != b.key {
		if desc {
			return a.key < b.key
		}
		return a.key > b.key
	}
	return a.ordinal > b.ordinal
}

func fileVecTopKSiftDown(heap []fileVecTopKEntry, root, n int, desc bool) {
	for {
		child := root*2 + 1
		if child >= n {
			return
		}
		if right := child + 1; right < n && fileVecTopKWorse(heap[right], heap[child], desc) {
			child = right
		}
		if !fileVecTopKWorse(heap[child], heap[root], desc) {
			return
		}
		heap[root], heap[child] = heap[child], heap[root]
		root = child
	}
}

func (p *plan) fileSpanReader0(e *Exec) *fileSpanReader {
	if len(e.file.spans) < 1 {
		e.file.spans = resize(e.file.spans, 1)
	}
	r := e.file.spans[0]
	if r == nil {
		r = &fileSpanReader{reader: tableaccess.NewDurableReader(nil), resume: make(chan bool, 1)}
		r.sink = r.reduce
		e.file.spans[0] = r
	}
	return r
}

func opToVecCmp(op Op) (VecCmpOp, bool) {
	switch op {
	case Eq:
		return VecCmpEQ, true
	case Ne:
		return VecCmpNE, true
	case Lt:
		return VecCmpLT, true
	case Le:
		return VecCmpLE, true
	case Gt:
		return VecCmpGT, true
	case Ge:
		return VecCmpGE, true
	default:
		return 0, false
	}
}

// int64BlockFitsInt32Abs checks branchlessly whether every value satisfies
// |v| < 2^32 so summing up to 2^30 rows in int64 cannot mathematically overflow.
func int64BlockFitsInt32Abs(vals []int64) bool {
	var orMask uint64
	for _, v := range vals {
		orMask |= uint64(v ^ (v >> 63))
	}
	return orMask < (1 << 32)
}

type fileVecTopKState struct {
	sink        func(*tableaccess.RowBatch) error
	heap        []fileVecTopKEntry
	vals        []int64
	orderCol    int
	projCols    [8]int
	numProj     int
	hasFilter   bool
	filterCol   int
	filterOp    Op
	filterVal   int64
	k           int
	desc        bool
	cutKey      int64
	full        bool
	declined    bool
	rowsScanned uint64
	batches     uint64
	peakRows    int
}

func (st *fileVecTopKState) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	cnt := b.Len()
	if cnt == 0 {
		return nil
	}
	ob := &blocks[st.orderCol]
	if ob.Kind != storeio.ColumnBlockInts || ob.Count != cnt {
		st.declined = true
		return tableaccess.ErrStop
	}
	var fvals []int64
	if st.hasFilter {
		fb := &blocks[st.filterCol]
		if fb.Kind != storeio.ColumnBlockInts || fb.Count != cnt {
			st.declined = true
			return tableaccess.ErrStop
		}
		fvals = fb.Ints[:cnt]
	}
	numProj := st.numProj
	var projSlices [8][]int64
	for c := range numProj {
		pb := &blocks[st.projCols[c]]
		if pb.Kind != storeio.ColumnBlockInts || pb.Count != cnt {
			st.declined = true
			return tableaccess.ErrStop
		}
		projSlices[c] = pb.Ints[:cnt]
	}
	ovals := ob.Ints[:cnt]
	baseOrd := st.rowsScanned
	heap := st.heap
	vals := st.vals
	k := st.k
	desc := st.desc
	full := st.full
	cutKey := st.cutKey
	hasFilter := st.hasFilter
	filterOp := st.filterOp
	filterVal := st.filterVal
	for i, v := range ovals {
		if hasFilter && !fastColumnSumMatches(filterOp, fvals[i], filterVal) {
			continue
		}
		if full {
			if desc {
				if v <= cutKey {
					continue
				}
			} else if v >= cutKey {
				continue
			}
			slot := heap[0].slot
			heap[0] = fileVecTopKEntry{key: v, ordinal: baseOrd + uint64(i), slot: slot}
			base := int(slot) * numProj
			for c := range numProj {
				vals[base+c] = projSlices[c][i]
			}
			fileVecTopKSiftDown(heap, 0, k, desc)
			cutKey = heap[0].key
			continue
		}
		slot := uint32(len(heap))
		heap = append(heap, fileVecTopKEntry{key: v, ordinal: baseOrd + uint64(i), slot: slot})
		base := int(slot) * numProj
		for c := range numProj {
			vals[base+c] = projSlices[c][i]
		}
		if len(heap) == k {
			for h := k/2 - 1; h >= 0; h-- {
				fileVecTopKSiftDown(heap, h, k, desc)
			}
			cutKey = heap[0].key
			full = true
		}
	}
	st.heap = heap
	st.full = full
	st.cutKey = cutKey
	st.rowsScanned += uint64(cnt)
	st.batches++
	if cnt > st.peakRows {
		st.peakRows = cnt
	}
	return nil
}

// tryRunFileVecTopK executes durable file-backed
// SELECT <int64 cols> [WHERE <int64> <cmp> imm] ORDER BY <int64> [ASC|DESC] LIMIT K
// directly over ColumnBlockInts with a register-cutoff VecTopK heap. Rejected
// rows never touch the heap or read projected columns.
func (p *plan) tryRunFileVecTopK(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	ordSpec := p.order[0]
	var desc bool
	switch ordSpec.dir {
	case Asc, AscNullsFirst:
		desc = false
	case Desc, DescNullsLast:
		desc = true
	default:
		return Result{}, ExecStats{}, false, nil
	}
	if ordSpec.value < 0 || ordSpec.value >= len(colPlan.values) || len(p.columns) == 0 || len(p.columns) > 8 {
		return Result{}, ExecStats{}, false, nil
	}
	st := &e.file.vecTopKState
	if st.sink == nil {
		st.sink = st.consume
	}
	st.orderCol = colPlan.values[ordSpec.value]
	st.numProj = len(p.columns)
	for i, c := range p.columns {
		if c.agg != aggNone || c.value < 0 || c.value >= len(colPlan.values) {
			return Result{}, ExecStats{}, false, nil
		}
		st.projCols[i] = colPlan.values[c.value]
	}
	st.hasFilter = false
	if p.where != nil {
		w := p.where
		if w.kind != predCmp || len(w.kids) != 0 || w.col < 0 || w.col >= len(colPlan.values) ||
			w.lit.kind != kindNumber || !w.lit.isInt {
			return Result{}, ExecStats{}, false, nil
		}
		if _, ok := opToVecCmp(w.op); !ok {
			return Result{}, ExecStats{}, false, nil
		}
		st.hasFilter = true
		st.filterCol = colPlan.values[w.col]
		st.filterOp = w.op
		st.filterVal = w.lit.ival
	}
	k := p.limit
	if cap(st.heap) < k {
		st.heap = make([]fileVecTopKEntry, 0, k)
	} else {
		st.heap = st.heap[:0]
	}
	needVals := k * st.numProj
	if cap(st.vals) < needVals {
		st.vals = make([]int64, needVals)
	} else {
		st.vals = st.vals[:needVals]
	}
	st.k = k
	st.desc = desc
	st.cutKey = 0
	st.full = false
	st.declined = false
	st.rowsScanned = 0
	st.batches = 0
	st.peakRows = 0

	r := p.fileSpanReader0(e)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = nil
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, st.sink)
	r.reader.Reset(nil)
	r.cancel.flag = nil
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if st.declined {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	heap := st.heap
	m := len(heap)
	if m > 1 {
		if !st.full {
			for h := m/2 - 1; h >= 0; h-- {
				fileVecTopKSiftDown(heap, h, m, desc)
			}
		}
		for end := m - 1; end > 0; end-- {
			heap[0], heap[end] = heap[end], heap[0]
			fileVecTopKSiftDown(heap, 0, end, desc)
		}
	}
	if err := prepareResult(&e.Result, p, m); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	vals := st.vals
	numProj := st.numProj
	for c := range numProj {
		cells := e.Result.Columns[c].Cells
		for row := range m {
			base := int(heap[row].slot) * numProj
			cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[base+c])}
		}
	}
	stats.Workers = 1
	stats.RowsScanned = st.rowsScanned
	stats.Batches = st.batches
	stats.PeakBatchRows = st.peakRows
	return e.Result, stats, true, nil
}

// tryFileRowsVecTopK accelerates single-key int64 ORDER BY ... LIMIT K over an
// already-materialized fileRow slice using the register-cutoff vecTopKInt64 kernel.
func (p *plan) tryFileRowsVecTopK(rows []fileRow, limit int, fw *fileWorkspace) ([]fileRow, bool) {
	if limit <= 0 || len(p.order) != 1 {
		return nil, false
	}
	var desc bool
	switch p.order[0].dir {
	case Asc, AscNullsFirst:
		desc = false
	case Desc, DescNullsLast:
		desc = true
	default:
		return nil, false
	}
	n := len(rows)
	if cap(fw.vecTopKI64) < n {
		fw.vecTopKI64 = make([]int64, n)
	}
	vals := fw.vecTopKI64[:n]
	for i := range n {
		s := rows[i].order[0]
		if s.kind != kindNumber || !s.isInt {
			return nil, false
		}
		vals[i] = s.ival
	}
	idx := vecTopKInt64(fw.vecTopKIdx, vals, limit, desc, &fw.vecTopKSc)
	fw.vecTopKIdx = idx
	if len(idx) != limit {
		return nil, false
	}
	// Permute winners in-place into rows[:limit] via a stack copy when limit <= 64.
	var tmp [64]fileRow
	if limit <= len(tmp) {
		for i, src := range idx {
			tmp[i] = rows[src]
		}
		copy(rows[:limit], tmp[:limit])
		return rows[:limit], true
	}
	return nil, false
}

type fileVecVMSumState struct {
	sink        func(*tableaccess.RowBatch) error
	vm          *VecVM
	prog        [2]VecInstr
	i64Cols     [2][]int64
	filterCol   int
	valCol      int
	rowsScanned uint64
	batches     uint64
	peakRows    int
	declined    bool
}

func (st *fileVecVMSumState) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	cnt := b.Len()
	if cnt == 0 {
		return nil
	}
	fb := &blocks[st.filterCol]
	vb := &blocks[st.valCol]
	if fb.Kind != storeio.ColumnBlockInts || fb.Count != cnt ||
		vb.Kind != storeio.ColumnBlockInts || vb.Count != cnt {
		st.declined = true
		return tableaccess.ErrStop
	}
	vvals := vb.Ints[:cnt]
	if st.rowsScanned+uint64(cnt) >= (1<<30) || !int64BlockFitsInt32Abs(vvals) {
		st.declined = true
		return tableaccess.ErrStop
	}
	st.i64Cols[0] = fb.Ints[:cnt]
	st.i64Cols[1] = vvals
	in := VecVMInput{I64: st.i64Cols[:]}
	if runErr := st.vm.Run(st.prog[:], &in, cnt); runErr != nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	st.rowsScanned += uint64(cnt)
	st.batches++
	if cnt > st.peakRows {
		st.peakRows = cnt
	}
	return nil
}

// tryRunFileVecVMSum executes durable single-table Filter+Sum(+Count) queries
// directly through VecVM (VecOpFilterAndSumI64) over 1024-row tiles of
// ColumnBlockInts with exact branchless overflow guarding.
func (p *plan) tryRunFileVecVMSum(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	fs, ok := p.fastColumnSum(colPlan)
	if !ok || !fs.hasFilter {
		return Result{}, ExecStats{}, false, nil
	}
	cmpOp, ok := opToVecCmp(fs.filterOp)
	if !ok {
		return Result{}, ExecStats{}, false, nil
	}
	sumIdx := -1
	for i, col := range p.columns {
		if col.agg == aggSum {
			if sumIdx >= 0 {
				return Result{}, ExecStats{}, false, nil
			}
			sumIdx = i
		}
	}
	if sumIdx < 0 {
		return Result{}, ExecStats{}, false, nil
	}
	st := &e.file.vecVMSumState
	if st.sink == nil {
		st.sink = st.consume
	}
	if st.vm == nil {
		st.vm = NewVecVM()
	}
	st.vm.Reset()
	st.filterCol = fs.filterCol
	st.valCol = colPlan.nums[p.columns[sumIdx].num]
	st.prog = [2]VecInstr{
		{
			Op:    VecOpFilterAndSumI64,
			Dst:   0,
			SrcA:  0,
			Aux:   1,
			Cmp:   cmpOp,
			Flags: VecFlagDirectCol,
			Imm:   fs.filterVal,
		},
		{Op: VecOpHalt},
	}
	st.rowsScanned = 0
	st.batches = 0
	st.peakRows = 0
	st.declined = false

	r := p.fileSpanReader0(e)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = nil
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, st.sink)
	r.reader.Reset(nil)
	r.cancel.flag = nil
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if st.declined {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	totalSum := st.vm.AccSum(0)
	totalCount := st.vm.AccCount(0)
	e.file.accs = resize(e.file.accs, len(p.columns))
	resetAggs(e.file.accs)
	for i, col := range p.columns {
		switch col.agg {
		case aggCount:
			e.file.accs[i].count = int(totalCount)
		case aggSum:
			if totalCount > 0 {
				if err := e.file.accs[i].addInt64Chunk(totalSum, int(totalCount), &e.Workspace.aggregateBudget); err != nil {
					return Result{}, ExecStats{}, true, err
				}
			}
		}
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, e.file.accs, nil, &e.Workspace); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	stats.Workers = 1
	stats.RowsScanned = st.rowsScanned
	stats.Batches = st.batches
	stats.PeakBatchRows = st.peakRows
	return e.Result, stats, true, nil
}

type fileAdaptiveGroupState struct {
	sink        func(*tableaccess.RowBatch) error
	forEach     func(int64, SwissAgg)
	groups      *AdaptiveInt64GroupBy
	out         []fastIntGroupEntry
	keyCol      int
	valCol      int
	hasSum      bool
	rowsScanned uint64
	batches     uint64
	peakRows    int
	declined    bool
}

func (st *fileAdaptiveGroupState) collect(key int64, agg SwissAgg) {
	st.out = append(st.out, fastIntGroupEntry{key: key, count: int(agg.Count), sum: agg.Sum})
}

func (st *fileAdaptiveGroupState) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	cnt := b.Len()
	if cnt == 0 {
		return nil
	}
	kb := &blocks[st.keyCol]
	if kb.Kind != storeio.ColumnBlockInts || kb.Count != cnt {
		st.declined = true
		return tableaccess.ErrStop
	}
	var vals []int64
	if st.hasSum {
		vb := &blocks[st.valCol]
		if vb.Kind != storeio.ColumnBlockInts || vb.Count != cnt {
			st.declined = true
			return tableaccess.ErrStop
		}
		vals = vb.Ints[:cnt]
		if st.rowsScanned+uint64(cnt) >= (1<<30) || !int64BlockFitsInt32Abs(vals) {
			st.declined = true
			return tableaccess.ErrStop
		}
	}
	st.groups.AddInt64Batch(kb.Ints[:cnt], vals, nil)
	st.rowsScanned += uint64(cnt)
	st.batches++
	if cnt > st.peakRows {
		st.peakRows = cnt
	}
	return nil
}

// tryRunFileAdaptiveIntGroups executes single-integer-key GROUP BY directly
// through AdaptiveInt64GroupBy (zero-hash L1d direct array for dense keys with
// automatic promotion to SIMD SwissTable) over ColumnBlockInts.
func (p *plan) tryRunFileAdaptiveIntGroups(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	skipFilter *durable.DataSkippingFilter,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	shape, ok := p.integerGroupsPlan()
	if !ok || (p.hasLimit && p.limit == 0) {
		return Result{}, ExecStats{}, false, nil
	}
	if n.memoryBytes > 0 && n.memoryBytes < 64*16+32 {
		return Result{}, ExecStats{}, false, nil
	}
	groupColIdx := p.groupCols[0]
	if groupColIdx < 0 || groupColIdx >= len(colPlan.values) {
		return Result{}, ExecStats{}, false, nil
	}
	keyCol := colPlan.values[groupColIdx]
	valCol := -1
	if shape.hasSum {
		sumNumIdx := -1
		for _, c := range p.columns {
			if c.agg == aggSum {
				sumNumIdx = c.num
				break
			}
		}
		if sumNumIdx < 0 || sumNumIdx >= len(colPlan.nums) {
			return Result{}, ExecStats{}, false, nil
		}
		valCol = colPlan.nums[sumNumIdx]
	}

	st := &e.file.adaptiveState
	if st.sink == nil {
		st.sink = st.consume
		st.forEach = st.collect
	}
	if st.groups == nil {
		st.groups = NewAdaptiveInt64GroupBy(2048, false)
	}
	st.groups.Reset()
	st.keyCol = keyCol
	st.valCol = valCol
	st.hasSum = shape.hasSum
	st.rowsScanned = 0
	st.batches = 0
	st.peakRows = 0
	st.declined = false

	r := p.fileSpanReader0(e)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = skipFilter
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, st.sink)
	r.reader.Reset(nil)
	r.reader.Narrow.Skip = nil
	r.cancel.flag = nil
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if st.declined || st.rowsScanned != snapshot.Len() ||
		(n.memoryBytes > 0 && int64(st.groups.BytesUsed()) > n.memoryBytes) {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	numGroups := st.groups.Len()
	if cap(st.out) < numGroups {
		st.out = make([]fastIntGroupEntry, 0, numGroups)
	} else {
		st.out = st.out[:0]
	}
	st.groups.ForEachInt64(st.forEach)
	out := st.out
	if len(p.order) > 0 {
		if p.order[0].dir.descending() {
			slices.SortFunc(out, compareFastIntGroupDesc)
		} else {
			slices.SortFunc(out, compareFastIntGroupAsc)
		}
	}
	outRows := len(out)
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	if shape.hasSum && outRows > 0 {
		if err := e.file.fastGroups.lease.reserve(&e.Workspace.aggregateBudget, int64(outRows)*aggregateAccBaseBytes); err != nil {
			return Result{}, ExecStats{}, true, err
		}
	}
	if err := prepareResult(&e.Result, p, outRows); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	for colIdx, col := range p.columns {
		cells := e.Result.Columns[colIdx].Cells
		switch col.agg {
		case aggNone:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(out[row].key)}
			}
		case aggCount:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(out[row].count)}
			}
		case aggSum:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(out[row].sum)}
			}
		}
	}
	stats.Workers = 1
	stats.RowsScanned = st.rowsScanned
	stats.GroupedIntegerRows = st.rowsScanned
	stats.BufferedBytes = int64(st.groups.BytesUsed())
	stats.Batches = st.batches
	stats.PeakBatchRows = st.peakRows
	return e.Result, stats, true, nil
}

// ============================================================================
// Live Wave F7 Execution Hooks (CDE, FSE1, UniversalVecVM)
// ============================================================================

// ExecFileCDERLEAgg evaluates exact SUM/COUNT/MIN/MAX directly over a
// run-length-encoded int64 column without decompressing runs. Zero allocs.
func ExecFileCDERLEAgg(rle *CDERLEInt64) (CDEAggI64, error) {
	if rle == nil {
		return CDEAggI64{}, nil
	}
	return rle.SumCountMinMax()
}

// ExecFileCDEDictFilterEq evaluates an exact equality count directly over a
// dictionary-encoded column without decoding row payloads. Zero allocs warm.
func ExecFileCDEDictFilterEq(col *CDEDictColumn, needle []byte, sc *CDEDictFilterScratch) (uint64, error) {
	if col == nil {
		return 0, nil
	}
	if err := col.PrepareEq(needle, sc); err != nil {
		return 0, err
	}
	return col.CountMatching(sc), nil
}

// ExecFileCDEFORSum computes an exact 128-bit sum directly over a FOR bit-packed
// int64 column without materializing per-row values. Zero allocs.
func ExecFileCDEFORSum(col *CDEFORColumn) (CDEInt128, uint64, error) {
	if col == nil {
		return CDEInt128{}, 0, nil
	}
	return col.Sum()
}

// ExecFileFSEStarJoinAgg dispatches a factorized star-join aggregate pushdown
// (A |><| B |><| C) without materializing the Cartesian join product.
// Zero allocs warm with caller-owned FSEScratch.
func ExecFileFSEStarJoinAgg(a, b, c *FSERelation, sc *FSEScratch) (FSEJoinAggResult, error) {
	return FSEStarJoinAgg(a, b, c, sc)
}

// ExecFileFSEChainJoinAgg dispatches a factorized chain-join aggregate pushdown
// without materializing intermediate join pairs. Zero allocs warm.
func ExecFileFSEChainJoinAgg(b *FSERelation, a *FSEChainBridge, c *FSERelation, sc *FSEScratch) (FSEJoinAggResult, error) {
	return FSEChainJoinAgg(b, a, c, sc)
}

// ExecFileUniversalVecVM executes a vectorized string/date/3-valued-NULL
// bytecode program over a 1,024-row batch and optionally extracts strictly
// TRUE rows into selDst[:0] when condReg >= 0. Zero allocs warm.
func ExecFileUniversalVecVM(
	vm *UniversalVecVM,
	prog *UVecProgram,
	batch *UVecBatch,
	condReg int,
	selDst []uint16,
) ([]uint16, error) {
	if err := vm.EvalBatch(prog, batch); err != nil {
		return selDst[:0], err
	}
	if condReg >= 0 {
		return vm.FilterInto(selDst, condReg, batch.Rows), nil
	}
	return selDst[:0], nil
}

// ExecFileUniversalGroupBy accumulates a 1,024-row batch across arbitrary
// composite (int64, float64, GermanString, date, timestamp, nullable) keys
// into the reusable 8-way SWAR noscan UniversalGroupBy table. Zero allocs warm.
func ExecFileUniversalGroupBy(
	gb *UniversalGroupBy,
	keyCols []UVecReg,
	valCol *UVecReg,
	rows int,
	sel []uint16,
	strArena []byte,
) {
	gb.AddBatch(keyCols, valCol, rows, sel, strArena)
}
