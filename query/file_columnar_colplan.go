package query

import (
	"bytes"
	"cmp"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Direct zero-JSON column plans over columnbatch.Batch and VerifiedStripe:
//   1. Full ORDER BY (file_columnar_colplan_order.go)
//   2. Single-row MIN(text) / MAX(text) (file_columnar_colplan_textagg.go)
//   3. COUNT(DISTINCT text) (file_columnar_colplan_distinct.go)
//   4. GROUP BY bytes merge (file_columnar_colplan_group.go)
//   5. Text JOIN (file_columnar_colplan_join.go)

const (
	colPlanTextRadixMin   = 32
	colPlanMaxParts       = 16
	colPlanRowWorkerShift = 24
	colPlanRowLocalMask   = (1 << colPlanRowWorkerShift) - 1
	colPlanDistinctTagSft = 32
	colPlanDistinctIdxSft = 40
	colPlanDistinctGenMsk = uint64(0xffffffff)
	colPlanDistinctMaxIdx = (1 << 24) - 1
	colPlanPoolSpinIters  = 4096
	colPlanProbeBatch     = 8
)

// colPlanHashBucketsFor returns a power-of-two bucket count (at least 64)
// keeping load factor <= 0.75 for n entries without rehashing.
func colPlanHashBucketsFor(n int) int {
	if n <= 48 {
		return 64
	}
	return max(64, colNextPow2((n*4+2)/3))
}

type colPlanWorkerState struct {
	epoch  atomic.Uint64
	parked atomic.Bool
	wake   chan struct{}
	_      [40]byte
}

// colPlanPool is a scratch-owned parked worker pool with bounded-spin epoch
// dispatch, stopped on release() and via runtime.AddCleanup. p.cs and p.fn are
// cleared after each run so parked goroutines never pin colPlanScratch.
type colPlanPool struct {
	closed      atomic.Bool
	done        atomic.Int32
	coordParked atomic.Bool
	doneCh      chan struct{}
	cs          *colPlanScratch
	fn          func(cs *colPlanScratch, workerIdx int)
	states      []*colPlanWorkerState
	exitWG      sync.WaitGroup
}

func (p *colPlanPool) ensureWorkers(n int) {
	for len(p.states) < n {
		id := len(p.states) + 1
		st := &colPlanWorkerState{wake: make(chan struct{}, 1)}
		p.states = append(p.states, st)
		p.exitWG.Add(1)
		go p.serve(id, st)
	}
}

func (p *colPlanPool) serve(id int, st *colPlanWorkerState) {
	defer p.exitWG.Done()
	var seen uint64
	for {
		cur := st.epoch.Load()
		if cur == seen {
			for range colPlanPoolSpinIters {
				cur = st.epoch.Load()
				if cur != seen {
					break
				}
			}
		}
		if cur == seen {
			st.parked.Store(true)
			cur = st.epoch.Load()
			if cur != seen {
				if !st.parked.Swap(false) {
					if _, ok := <-st.wake; !ok {
						return
					}
				}
			} else {
				if _, ok := <-st.wake; !ok {
					return
				}
				cur = st.epoch.Load()
			}
		}
		if p.closed.Load() {
			return
		}
		if cur == seen {
			continue
		}
		seen = cur
		p.fn(p.cs, id)
		if p.done.Add(-1) == 0 && p.coordParked.Swap(false) {
			p.doneCh <- struct{}{}
		}
	}
}

func (p *colPlanPool) stop() {
	p.closed.Store(true)
	for _, st := range p.states {
		st.epoch.Add(1)
		close(st.wake)
	}
	p.exitWG.Wait()
	p.states = nil
	p.cs = nil
	p.fn = nil
}

func (cs *colPlanScratch) ensurePool() *colPlanPool {
	if cs.pool == nil {
		p := &colPlanPool{doneCh: make(chan struct{}, 1)}
		cs.pool = p
		cs.poolCleanup = runtime.AddCleanup(cs, (*colPlanPool).stop, p)
		cs.poolHasCleanup = true
	}
	return cs.pool
}

func (cs *colPlanScratch) runParallel(n int, fn func(cs *colPlanScratch, workerIdx int)) {
	if n <= 1 {
		fn(cs, 0)
		return
	}
	p := cs.ensurePool()
	p.ensureWorkers(n - 1)
	p.cs = cs
	p.fn = fn
	p.done.Store(int32(n - 1))
	p.coordParked.Store(false)
	for i := 1; i < n; i++ {
		st := p.states[i-1]
		st.epoch.Add(1)
		if st.parked.Swap(false) {
			st.wake <- struct{}{}
		}
	}
	fn(cs, 0)
	for range colPlanPoolSpinIters {
		if p.done.Load() == 0 {
			p.cs = nil
			p.fn = nil
			return
		}
	}
	p.coordParked.Store(true)
	if p.done.Load() == 0 {
		if !p.coordParked.Swap(false) {
			<-p.doneCh
		}
	} else {
		<-p.doneCh
	}
	p.cs = nil
	p.fn = nil
}

func packColPlanRow(worker, localRow int) uint32 {
	return (uint32(worker) << colPlanRowWorkerShift) | uint32(localRow)
}

func unpackColPlanRow(packed uint32) (worker, localRow int) {
	return int(packed >> colPlanRowWorkerShift), int(packed & colPlanRowLocalMask)
}

type colPlanTextTask struct {
	lo, hi  int
	lcp     int
	step    uint8 // 0..7 byte within current 8-byte word; 8 means reload next word
	inSpare bool
	noShort bool
	diff    uint64
}

type colPlanOrderTask struct {
	lo, hi  int
	lcp     int
	step    uint8
	inSpare bool
	noShort bool
	diff    uint64
}

type colPlanKeyedRow struct {
	key uint64
	row uint32
}

// colPlanCol stores one typed column accumulated across batches with zero Go
// pointers per row.
type colPlanCol struct {
	typ      columnbatch.ColType
	scale    int8
	hasNulls bool
	nulls    []uint64
	i64      []int64
	f64      []float64
	bools    []uint64
	byteOff  []uint32
	byteLen  []uint32
	arena    []byte
}

func (c *colPlanCol) reset(typ columnbatch.ColType, scale int8) {
	c.typ = typ
	c.scale = scale
	c.hasNulls = false
	c.nulls = c.nulls[:0]
	c.i64 = c.i64[:0]
	c.f64 = c.f64[:0]
	c.bools = c.bools[:0]
	c.byteOff = c.byteOff[:0]
	c.byteLen = c.byteLen[:0]
	c.arena = c.arena[:0]
}

func (c *colPlanCol) release() {
	*c = colPlanCol{}
}

func (c *colPlanCol) isNull(row int) bool {
	if !c.hasNulls {
		return false
	}
	return (c.nulls[row>>6] & (uint64(1) << uint(row&63))) != 0
}

func (c *colPlanCol) boolAt(row int) bool {
	return (c.bools[row>>6] & (uint64(1) << uint(row&63))) != 0
}

func (c *colPlanCol) bytesAt(row int) []byte {
	off := uint64(c.byteOff[row])
	ln := uint64(c.byteLen[row])
	return c.arena[off : off+ln]
}

func (c *colPlanCol) cellAt(row int, r *Result) Cell {
	if c.isNull(row) {
		return nullCell()
	}
	switch c.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.i64[row])}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(c.f64[row])}
	case columnbatch.TypeBool:
		return columnarBoolCell(c.boolAt(row))
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(c.i64[row], c.scale, r)
	case columnbatch.TypeBytes:
		copied := r.fileData.appendBytes(c.bytesAt(row))
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}

func (c *colPlanCol) compareRows(a, b int, dir Direction) int {
	aNull := c.isNull(a)
	bNull := c.isNull(b)
	if aNull || bNull {
		return compareOrderedNulls(aNull, bNull, dir)
	}
	var d int
	switch c.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		d = cmp.Compare(c.i64[a], c.i64[b])
	case columnbatch.TypeFloat64:
		d = cmpFloat64PG(c.f64[a], c.f64[b])
	case columnbatch.TypeBool:
		d = cmpBool(c.boolAt(a), c.boolAt(b))
	case columnbatch.TypeBytes:
		d = bytes.Compare(c.bytesAt(a), c.bytesAt(b))
	}
	return applyOrderDir(d, dir)
}

func (c *colPlanCol) ensureNullWords(newRows int) {
	need := (newRows + 63) >> 6
	if cap(c.nulls) < need {
		grown := make([]uint64, need)
		copy(grown, c.nulls)
		c.nulls = grown
	} else if len(c.nulls) < need {
		old := len(c.nulls)
		c.nulls = c.nulls[:need]
		clear(c.nulls[old:need])
	}
}

func (c *colPlanCol) ensureBoolWords(newRows int) {
	need := (newRows + 63) >> 6
	if cap(c.bools) < need {
		grown := make([]uint64, need)
		copy(grown, c.bools)
		c.bools = grown
	} else if len(c.bools) < need {
		old := len(c.bools)
		c.bools = c.bools[:need]
		clear(c.bools[old:need])
	}
}

func (c *colPlanCol) appendFromBatch(src *columnbatch.Column, sel []uint16, baseRow int) bool {
	if src.Type == columnbatch.TypeDynamic {
		return false
	}
	add := src.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	newRows := baseRow + add
	if src.HasNulls() {
		c.hasNulls = true
	}
	if c.hasNulls {
		c.ensureNullWords(newRows)
	}
	switch src.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		c.i64 = slices.Grow(c.i64, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.i64 = append(c.i64, 0)
			} else {
				c.i64 = append(c.i64, src.I64[row])
			}
		}
	case columnbatch.TypeFloat64:
		c.f64 = slices.Grow(c.f64, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.f64 = append(c.f64, 0)
			} else {
				c.f64 = append(c.f64, src.F64[row])
			}
		}
	case columnbatch.TypeBool:
		c.ensureBoolWords(newRows)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
			} else if src.Bool(row) {
				c.bools[dstRow>>6] |= uint64(1) << uint(dstRow&63)
			}
		}
	case columnbatch.TypeBytes:
		c.byteOff = slices.Grow(c.byteOff, add)
		c.byteLen = slices.Grow(c.byteLen, add)
		for k := range add {
			row := k
			if sel != nil {
				row = int(sel[k])
			}
			dstRow := baseRow + k
			if src.HasNulls() && src.IsNull(row) {
				c.nulls[dstRow>>6] |= uint64(1) << uint(dstRow&63)
				c.byteOff = append(c.byteOff, 0)
				c.byteLen = append(c.byteLen, 0)
				continue
			}
			raw := src.Bytes(row)
			off := len(c.arena)
			if uint64(off)+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			c.arena = append(c.arena, raw...)
			c.byteOff = append(c.byteOff, uint32(off))
			c.byteLen = append(c.byteLen, uint32(len(raw)))
		}
	default:
		return false
	}
	return true
}

// colPlanScratch owns reusable buffers for zero-JSON full ORDER BY, text
// MIN/MAX, GROUP BY bytes merge, COUNT(DISTINCT text), and text hash JOIN.
type colPlanScratch struct {
	cols           []colPlanCol
	initialized    bool
	rows           int
	items          []colPlanKeyedRow
	spare          []colPlanKeyedRow
	txtStack       []colPlanTextTask
	textExtremes   []colPlanTextExtreme
	distinctWk     []colPlanDistinctWorker
	distinctMerge  [colPlanMaxParts]colPlanDistinctMergeSet
	distinctOK     [colPlanMaxParts]bool
	distinctCnt    [colPlanMaxParts]int64
	distinctN      int
	distinctP      int
	orderWk        []colPlanOrderWorker
	orderState     colPlanOrderParState
	textAggWk      []colPlanTextAggWorker
	grpMerge       colPlanGroupMergeState
	bytesJoin      colBytesJoinScratch
	vcsdDistinct   colPlanVCSDDistinctState
	vcsdTextAgg    colPlanVCSDTextAggState
	vcsdGroup      colPlanVCSDGroupState
	vcsdOrder      colPlanVCSDOrderState
	fullOrderCtx   columnarFullOrderCtx
	textAggCtx     columnarTextAggCtx
	distinctCtx    columnarCountDistinctCtx
	pool           *colPlanPool
	poolCleanup    runtime.Cleanup
	poolHasCleanup bool
}

func (cs *colPlanScratch) ensureDistinctWorkers(n int) []colPlanDistinctWorker {
	if cap(cs.distinctWk) < n {
		grown := make([]colPlanDistinctWorker, n)
		copy(grown, cs.distinctWk[:cap(cs.distinctWk)])
		cs.distinctWk = grown
	} else {
		cs.distinctWk = cs.distinctWk[:n]
	}
	return cs.distinctWk
}

func (cs *colPlanScratch) ensureOrderWorkers(n int) []colPlanOrderWorker {
	if cap(cs.orderWk) < n {
		grown := make([]colPlanOrderWorker, n)
		copy(grown, cs.orderWk[:cap(cs.orderWk)])
		cs.orderWk = grown
	} else {
		cs.orderWk = cs.orderWk[:n]
	}
	return cs.orderWk
}

func (cs *colPlanScratch) ensureTextAggWorkers(n int) []colPlanTextAggWorker {
	if cap(cs.textAggWk) < n {
		grown := make([]colPlanTextAggWorker, n)
		copy(grown, cs.textAggWk[:cap(cs.textAggWk)])
		cs.textAggWk = grown
	} else {
		cs.textAggWk = cs.textAggWk[:n]
	}
	return cs.textAggWk
}

func (cs *colPlanScratch) release() {
	if cs.poolHasCleanup {
		cs.poolCleanup.Stop()
		cs.poolHasCleanup = false
	}
	if cs.pool != nil {
		cs.pool.stop()
		cs.pool = nil
	}
	for i := range cs.cols {
		cs.cols[i].release()
	}
	dw := cs.distinctWk[:cap(cs.distinctWk)]
	for i := range dw {
		dw[i].release()
	}
	for i := range cs.distinctMerge {
		cs.distinctMerge[i].release()
	}
	ow := cs.orderWk[:cap(cs.orderWk)]
	for i := range ow {
		ow[i].release()
	}
	tw := cs.textAggWk[:cap(cs.textAggWk)]
	for i := range tw {
		tw[i].release()
	}
	cs.grpMerge.release()
	for i := range cs.fullOrderCtx.preds[:cap(cs.fullOrderCtx.preds)] {
		cs.fullOrderCtx.preds[i].release()
	}
	cs.bytesJoin.release()
	*cs = colPlanScratch{}
}

func (cs *colPlanScratch) resetTable(nCols int) {
	if cap(cs.cols) < nCols {
		cs.cols = make([]colPlanCol, nCols)
	} else {
		cs.cols = cs.cols[:nCols]
	}
	cs.initialized = false
	cs.rows = 0
}

func (cs *colPlanScratch) appendBatch(b *columnbatch.Batch, sel []uint16) bool {
	add := b.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	if len(b.Cols) != len(cs.cols) {
		return false
	}
	if !cs.initialized {
		for i := range cs.cols {
			t := b.Cols[i].Type
			if t == columnbatch.TypeDynamic {
				return false
			}
			cs.cols[i].reset(t, b.Cols[i].Scale)
		}
		cs.initialized = true
	}
	baseRow := cs.rows
	if baseRow+add > math.MaxInt32 {
		return false
	}
	for i := range cs.cols {
		if b.Cols[i].Type != cs.cols[i].typ {
			return false
		}
		if !cs.cols[i].appendFromBatch(&b.Cols[i], sel, baseRow) {
			return false
		}
	}
	cs.rows = baseRow + add
	return true
}
