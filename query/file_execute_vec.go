package query

import (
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

func fileVecTopKHeapify(heap []fileVecTopKEntry, desc bool) {
	for h := len(heap)/2 - 1; h >= 0; h-- {
		fileVecTopKSiftDown(heap, h, len(heap), desc)
	}
}

func orderDirDesc(dir Direction) (desc, ok bool) {
	switch dir {
	case Asc, AscNullsFirst:
		return false, true
	case Desc, DescNullsLast:
		return true, true
	default:
		return false, false
	}
}

func (p *plan) scanFileVecSpan(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	skipFilter *durable.DataSkippingFilter,
	n normalizedFileOptions,
	sink func(*tableaccess.RowBatch) error,
) error {
	r := p.fileSpanReader0(e)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = skipFilter
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, sink)
	r.reader.Reset(nil)
	r.reader.Narrow.Skip = nil
	r.cancel.flag = nil
	return err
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

type fileVecTopKState struct {
	sink        func(*tableaccess.RowBatch) error
	heap        []fileVecTopKEntry
	vals        []int64
	orderCol    int
	projCols    [8]int
	numProj     int
	filterCol   int
	filterVal   int64
	k           int
	cutKey      int64
	rowsScanned uint64
	batches     uint64
	peakRows    int
	hasFilter   bool
	filterOp    Op
	desc        bool
	full        bool
	declined    bool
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
			fileVecTopKHeapify(heap, desc)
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
	desc, ok := orderDirDesc(ordSpec.dir)
	if !ok {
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

	err := p.scanFileVecSpan(e, snapshot, columns, nil, n, st.sink)
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if st.declined {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.cancel.err(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	heap := st.heap
	m := len(heap)
	if m > 1 {
		if !st.full {
			fileVecTopKHeapify(heap, desc)
		}
		for end := m - 1; end > 0; end-- {
			heap[0], heap[end] = heap[end], heap[0]
			fileVecTopKSiftDown(heap, 0, end, desc)
		}
	}
	if err := e.Result.prepare(p, m); err != nil {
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
	desc, ok := orderDirDesc(p.order[0].dir)
	if !ok {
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
