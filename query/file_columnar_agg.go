package query

import (
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	vcsbCacheSlots    = 8
	vcsbCacheMaxRows  = 262144
	vcsbDenseGroupCap = 1024
)

type vcsbCachedCol struct {
	ref      atomic.Int64
	physCol  int
	valsOff  *exprjit.OffHeapInt64Slice
	nullsOff *exprjit.OffHeapUint64Slice
	vals     []int64
	nulls    []uint64
	hasNulls bool
	safeSum  bool
}

func (c *vcsbCachedCol) retain() {
	if c != nil {
		c.ref.Add(1)
	}
}

func (c *vcsbCachedCol) release() {
	if c != nil && c.ref.Add(-1) == 0 {
		if c.valsOff != nil {
			c.valsOff.Release()
		}
		if c.nullsOff != nil {
			c.nullsOff.Release()
		}
	}
}

func releaseVCSBCols(cols []*vcsbCachedCol) {
	for _, c := range cols {
		c.release()
	}
}

type vcsbSnapCacheEntry struct {
	router   *storeio.ResidentPrimaryRouter
	gen      uint64
	rows     uint64
	batches  uint64
	peakRows int
	cols     []*vcsbCachedCol
	badCols  uint64
}

var vcsbColCache struct {
	mu      sync.RWMutex
	nextIdx int
	entries [vcsbCacheSlots]*vcsbSnapCacheEntry
}

func (e *vcsbSnapCacheEntry) findCol(physCol int) (*vcsbCachedCol, bool, bool) {
	for _, c := range e.cols {
		if c.physCol == physCol {
			return c, true, false
		}
	}
	if physCol >= 0 && physCol < 64 && e.badCols&(uint64(1)<<uint(physCol)) != 0 {
		return nil, false, true
	}
	return nil, false, false
}

func findVCSBCacheEntryLocked(router *storeio.ResidentPrimaryRouter, gen, rows uint64) int {
	for i, e := range vcsbColCache.entries {
		if e != nil && e.router == router && e.gen == gen && e.rows == rows {
			return i
		}
	}
	return -1
}

func swapVCSBCacheEntryLocked(slot int, next *vcsbSnapCacheEntry) []*vcsbCachedCol {
	old := vcsbColCache.entries[slot]
	vcsbColCache.entries[slot] = next
	if old == nil {
		return nil
	}
	return old.cols
}

func markVCSBBadCol(router *storeio.ResidentPrimaryRouter, gen, rows uint64, badCol int) {
	if badCol < 0 || badCol >= 64 {
		return
	}
	mask := uint64(1) << uint(badCol)
	var evicted []*vcsbCachedCol
	vcsbColCache.mu.Lock()
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		next := *vcsbColCache.entries[i]
		next.badCols |= mask
		vcsbColCache.entries[i] = &next
		vcsbColCache.mu.Unlock()
		return
	}
	evicted = swapVCSBCacheEntryLocked(vcsbColCache.nextIdx, &vcsbSnapCacheEntry{router: router, gen: gen, rows: rows, badCols: mask})
	vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
	vcsbColCache.mu.Unlock()
	releaseVCSBCols(evicted)
}

func copyVCSBColChunk(dst []int64, nulls *[]uint64, nullsOff **exprjit.OffHeapUint64Slice, hasNulls *bool, col *columnbatch.Column, off, totalRows int) bool {
	if col.Type != columnbatch.TypeInt64 {
		return false
	}
	copy(dst[off:off+col.Rows], col.I64[:col.Rows])
	if col.HasNulls() {
		*hasNulls = true
		if *nulls == nil {
			words := (totalRows + 63) >> 6
			if oh, err := exprjit.NewOffHeapUint64Slice(nil, words); err == nil {
				_ = oh.SetLen(words)
				*nullsOff = oh
				*nulls = oh.Data()
			} else {
				*nulls = make([]uint64, words)
			}
		}
		nw := *nulls
		for r := 0; r < col.Rows; r++ {
			if col.IsNull(r) {
				pos := off + r
				nw[pos>>6] |= 1 << uint(pos&63)
			}
		}
	}
	return true
}

func vcsbInt64SliceSafeSum(vals []int64) bool {
	var posSat, negSat uint64
	for _, v := range vals {
		mask := uint64(v >> 63)
		uv := uint64(v)
		posSat += uv &^ mask
		negSat += (0 - uv) & mask
		if int64(posSat|negSat) < 0 {
			return false
		}
	}
	return true
}

func vcsbSnapshotCacheKey(snap *durable.Snapshot) (*storeio.ResidentPrimaryRouter, uint64, uint64, bool) {
	if snap == nil {
		return nil, 0, 0, false
	}
	rows := snap.Len()
	if rows == 0 || rows > vcsbCacheMaxRows {
		return nil, 0, 0, false
	}
	router := snap.PrimaryRouter()
	gen := snap.Generation()
	if router == nil || gen == 0 || router.Generation() != gen {
		return nil, 0, 0, false
	}
	return router, gen, rows, true
}

func lookupVCSBCachedCols(snap *durable.Snapshot, colA, colB int) (a, b *vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	router, gen, rows, eligible := vcsbSnapshotCacheKey(snap)
	if !eligible {
		return nil, nil, 0, 0, false
	}
	vcsbColCache.mu.RLock()
	var ent *vcsbSnapCacheEntry
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		ent = vcsbColCache.entries[i]
	}
	if ent != nil {
		var hitA, badA, hitB, badB bool
		a, hitA, badA = ent.findCol(colA)
		if colB >= 0 && colB != colA {
			b, hitB, badB = ent.findCol(colB)
		} else {
			b, hitB = a, hitA
		}
		batches, peakRows = ent.batches, ent.peakRows
		if !badA && !badB && hitA && hitB {
			a.retain()
			if b != a {
				b.retain()
			}
			vcsbColCache.mu.RUnlock()
			return a, b, batches, peakRows, true
		}
		vcsbColCache.mu.RUnlock()
		if badA || badB {
			return nil, nil, 0, 0, false
		}
	} else {
		vcsbColCache.mu.RUnlock()
	}

	// Build missing column(s) in a single VCSB scan.
	return buildVCSBCachedCols(snap, router, gen, rows, colA, colB)
}

func lookupVCSBCachedColsN(snap *durable.Snapshot, physCols []int, out []*vcsbCachedCol) (batches uint64, peakRows int, ok bool) {
	if len(physCols) == 0 || len(physCols) > len(out) {
		return 0, 0, false
	}
	for i := 0; i < len(physCols); i += 2 {
		colB := -1
		if i+1 < len(physCols) {
			colB = physCols[i+1]
		}
		a, b, bt, pr, hit := lookupVCSBCachedCols(snap, physCols[i], colB)
		if !hit {
			releaseVCSBCols(out[:i])
			clear(out[:i])
			return 0, 0, false
		}
		out[i], batches, peakRows = a, bt, pr
		if i+1 < len(physCols) {
			out[i+1] = b
		}
	}
	return batches, peakRows, true
}

func allocVCSBInt64(n int) (*exprjit.OffHeapInt64Slice, []int64) {
	if oh, err := exprjit.NewOffHeapInt64Slice(nil, n); err == nil {
		_ = oh.SetLen(n)
		return oh, oh.Data()
	}
	return nil, make([]int64, n)
}

func releaseVCSBOwned(v *exprjit.OffHeapInt64Slice, n *exprjit.OffHeapUint64Slice) {
	if v != nil {
		v.Release()
	}
	if n != nil {
		n.Release()
	}
}

func buildVCSBCachedCols(
	snap *durable.Snapshot,
	router *storeio.ResidentPrimaryRouter,
	gen, rows uint64,
	colA, colB int,
) (a, b *vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	n := int(rows)
	needB := colB >= 0 && colB != colA
	var proj [2]int
	projLen := 1
	proj[0] = colA
	if needB {
		proj[1] = colB
		projLen = 2
	}
	valsOffA, valsA := allocVCSBInt64(n)
	var valsOffB *exprjit.OffHeapInt64Slice
	var valsB []int64
	if needB {
		valsOffB, valsB = allocVCSBInt64(n)
	}
	var nullsA, nullsB []uint64
	var nullsOffA, nullsOffB *exprjit.OffHeapUint64Slice
	var hasNullsA, hasNullsB bool
	off := 0
	var batch columnbatch.Batch
	bad := false
	badCol := -1
	err := snap.ScanColumnarInto(proj[:projLen], &batch, func(bt *columnbatch.Batch) error {
		if bt.Rows == 0 {
			return nil
		}
		if off+bt.Rows > n || len(bt.Cols) < projLen {
			bad = true
			return errStopColumnarScan
		}
		batches++
		if bt.Rows > peakRows {
			peakRows = bt.Rows
		}
		if !copyVCSBColChunk(valsA, &nullsA, &nullsOffA, &hasNullsA, &bt.Cols[0], off, n) {
			bad, badCol = true, colA
			return errStopColumnarScan
		}
		if needB && !copyVCSBColChunk(valsB, &nullsB, &nullsOffB, &hasNullsB, &bt.Cols[1], off, n) {
			bad, badCol = true, colB
			return errStopColumnarScan
		}
		off += bt.Rows
		return nil
	})
	if err != nil || bad || off != n {
		releaseVCSBOwned(valsOffA, nullsOffA)
		releaseVCSBOwned(valsOffB, nullsOffB)
		if badCol >= 0 {
			markVCSBBadCol(router, gen, rows, badCol)
		}
		return nil, nil, 0, 0, false
	}
	a = &vcsbCachedCol{physCol: colA, valsOff: valsOffA, nullsOff: nullsOffA, vals: valsA, nulls: nullsA, hasNulls: hasNullsA, safeSum: vcsbInt64SliceSafeSum(valsA)}
	a.ref.Store(1) // caller ref
	if needB {
		b = &vcsbCachedCol{physCol: colB, valsOff: valsOffB, nullsOff: nullsOffB, vals: valsB, nulls: nullsB, hasNulls: hasNullsB, safeSum: vcsbInt64SliceSafeSum(valsB)}
		b.ref.Store(1) // caller ref
	} else {
		b = a
	}

	// Publish immutable entry (copy-on-write slice, deduplicated by physCol).
	var evicted []*vcsbCachedCol
	vcsbColCache.mu.Lock()
	targetIdx := findVCSBCacheEntryLocked(router, gen, rows)
	if targetIdx < 0 {
		a.retain()
		cols := []*vcsbCachedCol{a}
		if needB {
			b.retain()
			cols = append(cols, b)
		}
		evicted = swapVCSBCacheEntryLocked(vcsbColCache.nextIdx, &vcsbSnapCacheEntry{router: router, gen: gen, rows: rows, batches: batches, peakRows: peakRows, cols: cols})
		vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
		vcsbColCache.mu.Unlock()
		releaseVCSBCols(evicted)
		return a, b, batches, peakRows, true
	}
	cur := vcsbColCache.entries[targetIdx]
	next := *cur
	next.batches, next.peakRows = batches, peakRows
	nextCols := make([]*vcsbCachedCol, len(cur.cols), len(cur.cols)+2)
	for i, c := range cur.cols {
		c.retain()
		nextCols[i] = c
	}
	addCol := func(c *vcsbCachedCol) {
		for _, ec := range nextCols {
			if ec.physCol == c.physCol {
				return
			}
		}
		c.retain()
		nextCols = append(nextCols, c)
	}
	addCol(a)
	if needB {
		addCol(b)
	}
	next.cols = nextCols
	evicted = swapVCSBCacheEntryLocked(targetIdx, &next)
	vcsbColCache.mu.Unlock()
	releaseVCSBCols(evicted)
	return a, b, next.batches, next.peakRows, true
}

var (
	vcsbInstantOnce sync.Once
	vcsbInstantJIT  *TieredExprExecutor
)

func getVCSBInstantJIT() *TieredExprExecutor {
	vcsbInstantOnce.Do(func() {
		vcsbInstantJIT = NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	})
	return vcsbInstantJIT
}

func exprjitCmpOp(op Op) (exprjit.Op, bool) {
	switch op {
	case Eq:
		return exprjit.OpEq, true
	case Ne:
		return exprjit.OpNe, true
	case Lt:
		return exprjit.OpLt, true
	case Le:
		return exprjit.OpLe, true
	case Gt:
		return exprjit.OpGt, true
	case Ge:
		return exprjit.OpGe, true
	default:
		return exprjit.OpInvalid, false
	}
}

type vcsbSimpleFilterAgg struct {
	filterValPath int
	op            Op
	lit           int64
	hasVal        bool
	hasMinMax     bool
	hasCountStar  bool
	valNumPath    int
}

func (p *plan) matchVCSBAggSinks() (hasVal, hasMinMax, hasCountStar bool, valNumPath int, ok bool) {
	valNumPath = -1
	if p == nil || p.where == nil || len(p.columns) == 0 {
		return false, false, false, -1, false
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
			if pc.value >= 0 {
				return false, false, false, -1, false
			}
			hasCountStar = true
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false, false, false, -1, false
			}
			if !hasVal {
				hasVal = true
				valNumPath = pc.num
			} else if valNumPath != pc.num {
				return false, false, false, -1, false
			}
			if pc.agg == aggMin || pc.agg == aggMax {
				hasMinMax = true
			}
		default:
			return false, false, false, -1, false
		}
	}
	return hasVal, hasMinMax, hasCountStar, valNumPath, true
}

func (p *plan) matchVCSBSimpleFilterAgg() (vcsbSimpleFilterAgg, bool) {
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSBAggSinks()
	if !ok {
		return vcsbSimpleFilterAgg{}, false
	}
	w := p.where
	if w.sem != semanticDefault || w.kind != predCmp || len(w.kids) != 0 ||
		w.lit.kind != kindNumber || !w.lit.isInt || w.col < 0 || w.col >= len(p.valuePaths) {
		return vcsbSimpleFilterAgg{}, false
	}
	if _, ok := exprjitCmpOp(w.op); !ok {
		return vcsbSimpleFilterAgg{}, false
	}
	return vcsbSimpleFilterAgg{
		filterValPath: w.col,
		op:            w.op,
		lit:           w.lit.ival,
		hasVal:        hasVal,
		hasMinMax:     hasMinMax,
		hasCountStar:  hasCountStar,
		valNumPath:    valNumPath,
	}, true
}

func lowerVCSBWhereExpr(
	w *compiledPredicate,
	valToBatch []int,
	projCols []int,
	nodes []exprjit.Node,
	physCols []int,
	params *[exprjit.MaxParams]int64,
	nCols, nParams *int,
) (int32, []exprjit.Node, bool) {
	if w == nil || w.sem != semanticDefault {
		return -1, nodes, false
	}
	push := func(n exprjit.Node) (int32, bool) {
		if len(nodes) >= exprjit.MaxOps {
			return -1, false
		}
		nodes = append(nodes, n)
		return int32(len(nodes) - 1), true
	}
	switch w.kind {
	case predCmp:
		jOp, ok := exprjitCmpOp(w.op)
		if !ok || len(w.kids) != 0 || w.lit.kind != kindNumber || !w.lit.isInt || w.col < 0 || w.col >= len(valToBatch) {
			return -1, nodes, false
		}
		slot := valToBatch[w.col]
		if slot < 0 || slot >= len(projCols) || *nParams >= exprjit.MaxParams {
			return -1, nodes, false
		}
		phys := projCols[slot]
		colIdx := slices.Index(physCols[:*nCols], phys)
		if colIdx < 0 {
			if *nCols >= len(physCols) {
				return -1, nodes, false
			}
			colIdx = *nCols
			physCols[colIdx] = phys
			*nCols++
		}
		pSlot := *nParams
		params[pSlot] = w.lit.ival
		*nParams++
		cNode, ok1 := push(exprjit.ColRef(uint8(colIdx)))
		pNode, ok2 := push(exprjit.ParamI64(pSlot))
		if !ok1 || !ok2 {
			return -1, nodes, false
		}
		idx, ok := push(exprjit.Binary(jOp, cNode, pNode))
		return idx, nodes, ok
	case predNot:
		if len(w.kids) != 1 {
			return -1, nodes, false
		}
		sub, next, ok := lowerVCSBWhereExpr(w.kids[0], valToBatch, projCols, nodes, physCols, params, nCols, nParams)
		if !ok {
			return -1, next, false
		}
		nodes = next
		idx, ok := push(exprjit.Unary(exprjit.OpNot, sub))
		return idx, nodes, ok
	case predAnd, predOr:
		if len(w.kids) == 0 {
			return -1, nodes, false
		}
		comb := exprjit.OpAnd
		if w.kind == predOr {
			comb = exprjit.OpOr
		}
		var acc int32 = -1
		for _, kid := range w.kids {
			sub, next, ok := lowerVCSBWhereExpr(kid, valToBatch, projCols, nodes, physCols, params, nCols, nParams)
			if !ok {
				return -1, next, false
			}
			nodes = next
			if acc < 0 {
				acc = sub
			} else if acc, ok = push(exprjit.Binary(comb, acc, sub)); !ok {
				return -1, nodes, false
			}
		}
		return acc, nodes, true
	default:
		return -1, nodes, false
	}
}

func (p *plan) tryRunFileColumnarFilterAggJIT(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSBAggSinks()
	if !ok {
		return false, nil
	}
	var nodesBuf [exprjit.MaxOps]exprjit.Node
	var physBuf [4]int
	var in exprjit.EvalInput
	nCols, nParams := 0, 0
	filtNode, nodes, ok := lowerVCSBWhereExpr(p.where, sc.valToBatch, projCols, nodesBuf[:0], physBuf[:], &in.ParamsI64, &nCols, &nParams)
	if !ok || nCols == 0 {
		return false, nil
	}
	valIdx, valueNode, sink := -1, -1, exprjit.SinkCount
	if hasVal {
		vSlot := sc.numToBatch[valNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		}
		vPhys := projCols[vSlot]
		if valIdx = slices.Index(physBuf[:nCols], vPhys); valIdx < 0 {
			if nCols >= len(physBuf) || len(nodes) >= exprjit.MaxOps {
				return false, nil
			}
			valIdx = nCols
			physBuf[valIdx] = vPhys
			nCols++
		}
		if hasMinMax {
			sink = exprjit.SinkMinMaxSumCount
		} else {
			sink = exprjit.SinkSumI64
		}
		valueNode = len(nodes)
		nodes = append(nodes, exprjit.ColRef(uint8(valIdx)))
	}
	var cols [4]*vcsbCachedCol
	batches, peakRows, hit := lookupVCSBCachedColsN(snapshot, physBuf[:nCols], cols[:nCols])
	if !hit {
		return false, nil
	}
	defer releaseVCSBCols(cols[:nCols])
	if hasVal && (!cols[valIdx].safeSum || (hasCountStar && cols[valIdx].hasNulls)) {
		return false, nil
	}
	in.RowCount = len(cols[0].vals)
	for i := range nCols {
		in.Cols[i] = cols[i].vals
		if cols[i].hasNulls {
			in.ColNulls[i] = cols[i].nulls
		}
	}
	prog := exprjit.Program{Nodes: nodes, NumCols: nCols, FilterNode: int(filtNode), ValueNode: valueNode, Sink: sink}
	var res exprjit.EvalResult
	if err := getVCSBInstantJIT().Eval(&prog, &in, &res); err != nil {
		return false, nil
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	cnt := int64(res.Count)
	for ci, pc := range p.columns {
		st := &sc.aggs[ci]
		st.count = cnt
		if hasVal && pc.agg != aggCount {
			st.colType = columnbatch.TypeInt64
			st.sumI64 = res.Sum
			if res.HasMin {
				st.hasExtreme, st.minI64, st.maxI64 = true, res.Min, res.Max
			}
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(in.RowCount), batches, peakRows)
	return true, nil
}

func tryAccumulateColumnarFilterAggI64(
	p *plan, sc *fileColumnarScratch, b *columnbatch.Batch, aggs []columnarAggState,
) bool {
	spec, ok := p.matchVCSBSimpleFilterAgg()
	if !ok || b.Rows == 0 {
		return false
	}
	fSlot := sc.valToBatch[spec.filterValPath]
	if fSlot < 0 || fSlot >= len(b.Cols) {
		return false
	}
	fCol := &b.Cols[fSlot]
	if fCol.Type != columnbatch.TypeInt64 || fCol.HasNulls() {
		return false
	}
	fvals := fCol.I64[:b.Rows]
	target := spec.lit
	op := spec.op

	var count, sum int64
	if !spec.hasVal {
		for _, fv := range fvals {
			if fastColumnSumMatches(op, fv, target) {
				count++
			}
		}
		for ci, pc := range p.columns {
			if pc.agg == aggCount {
				aggs[ci].count += count
			}
		}
		return true
	}

	vSlot := sc.numToBatch[spec.valNumPath]
	if vSlot < 0 || vSlot >= len(b.Cols) {
		return false
	}
	vCol := &b.Cols[vSlot]
	if vCol.Type != columnbatch.TypeInt64 || vCol.HasNulls() {
		return false
	}
	vvals := vCol.I64[:b.Rows]
	_ = vvals[b.Rows-1]
	for r, fv := range fvals {
		if !fastColumnSumMatches(op, fv, target) {
			continue
		}
		v := vvals[r]
		s := sum + v
		if ((sum ^ s) & (v ^ s)) < 0 {
			return false
		}
		sum = s
		count++
	}
	if count > 0 {
		// Verify accumulated totals won't overflow existing agg state before mutating.
		for ci, pc := range p.columns {
			if pc.agg == aggSum || pc.agg == aggAvg {
				if _, ok := checkedAddInt64(aggs[ci].sumI64, sum); !ok {
					return false
				}
			}
		}
		for ci, pc := range p.columns {
			st := &aggs[ci]
			st.count += count
			if pc.agg == aggSum || pc.agg == aggAvg {
				st.colType = columnbatch.TypeInt64
				st.sumI64 += sum
			}
		}
	}
	return true
}

func (p *plan) allColumnarCountStar() bool {
	if len(p.columns) == 0 {
		return false
	}
	for _, pc := range p.columns {
		if pc.agg != aggCount || pc.value >= 0 {
			return false
		}
	}
	return true
}

// float64MinPG / float64MaxPG follow PostgreSQL's float8 ordering where NaN is
// greater than all non-NaN values (including +Inf), matching compareOrderedFloat64.
func float64MinPG(cur, v float64) float64 {
	if math.IsNaN(cur) {
		return v
	}
	if v < cur {
		return v
	}
	return cur
}

func float64MaxPG(cur, v float64) float64 {
	if math.IsNaN(cur) {
		return cur
	}
	if math.IsNaN(v) || v > cur {
		return v
	}
	return cur
}

func checkedAddFloat64(a, b float64) (float64, bool) {
	sum := a + b
	if math.IsInf(sum, 0) && !math.IsInf(a, 0) && !math.IsInf(b, 0) {
		return 0, false
	}
	return sum, true
}

func mergeExtremeI64(has *bool, mn, mx *int64, sMin, sMax int64) {
	if !*has {
		*mn, *mx, *has = sMin, sMax, true
		return
	}
	if sMin < *mn {
		*mn = sMin
	}
	if sMax > *mx {
		*mx = sMax
	}
}

func mergeExtremeF64(has *bool, mn, mx *float64, sMin, sMax float64) {
	if !*has {
		*mn, *mx, *has = sMin, sMax, true
		return
	}
	*mn = float64MinPG(*mn, sMin)
	*mx = float64MaxPG(*mx, sMax)
}

func columnarBoolCell(v bool) Cell {
	if v {
		return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
	}
	return Cell{kind: TypeBool, raw: falseBytes}
}

func (p *plan) prepareSingleRowAggShortcut(e *Exec, projCols int, totalRows uint64) (handled bool, usedCols int, err error) {
	if p.hasLimit && p.limit == 0 {
		return true, projCols, e.Result.prepare(p, 0)
	}
	// Metadata fast path: unfiltered SELECT COUNT(*) is answered from the exact
	// snapshot row count without scanning or decoding any columnar leaves.
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := r.prepare(p, 1); err != nil {
			return true, 0, err
		}
		cnt := int64(totalRows)
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		return true, 0, nil
	}
	return false, 0, nil
}

func (dst *columnarAggState) merge(src *columnarAggState) bool {
	if src.count == 0 && !src.hasExtreme {
		return true
	}
	switch dst.kind {
	case aggCount:
		dst.count += src.count
		return true
	case aggSum, aggAvg:
		if dst.count == 0 {
			*dst = *src
			return true
		}
		switch dst.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			total, ok := checkedAddInt64(dst.sumI64, src.sumI64)
			if !ok {
				return false
			}
			dst.sumI64 = total
		case columnbatch.TypeFloat64:
			sum, ok := checkedAddFloat64(dst.sumF64, src.sumF64)
			if !ok {
				return false
			}
			dst.sumF64 = sum
		}
		dst.count += src.count
		return true
	case aggMin, aggMax:
		if !src.hasExtreme {
			return true
		}
		if !dst.hasExtreme {
			*dst = *src
			return true
		}
		switch dst.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			mergeExtremeI64(&dst.hasExtreme, &dst.minI64, &dst.maxI64, src.minI64, src.maxI64)
		case columnbatch.TypeFloat64:
			mergeExtremeF64(&dst.hasExtreme, &dst.minF64, &dst.maxF64, src.minF64, src.maxF64)
		}
		dst.count += src.count
		return true
	}
	return true
}

func (p *plan) resetColumnarAggs(aggs []columnarAggState) []columnarAggState {
	aggs = resetSliceCap(aggs, len(p.columns))
	for i, col := range p.columns {
		aggs[i].reset(col.agg)
	}
	return aggs
}

func (p *plan) emitColumnarAggs(e *Exec, aggs []columnarAggState) error {
	r := &e.Result
	if err := r.prepare(p, 1); err != nil {
		return err
	}
	for i := range p.columns {
		cell, err := aggs[i].finalizeCell(&e.Workspace, r)
		if err != nil {
			return err
		}
		r.Columns[i].Cells[0] = cell
	}
	return nil
}

func (p *plan) accumulateColumnarSingleRowBatch(
	sc *fileColumnarScratch, b *columnbatch.Batch, aggs []columnarAggState,
	where *compiledPredicate, pred *columnarPredScratch, sel []uint16,
) error {
	if where != nil && sel == nil && tryAccumulateColumnarFilterAggI64(p, sc, b, aggs) {
		return nil
	}
	sel, active, err := where.filterColumnar(b, sc.valToBatch, sel, pred)
	if err != nil || active == 0 {
		return err
	}
	for ci, pc := range p.columns {
		st := &aggs[ci]
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				st.count += int64(active)
			} else if slot := sc.valToBatch[pc.value]; slot >= 0 {
				st.count += columnbatch.CountNonNull(&b.Cols[slot], sel)
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 {
				// Textual MIN/MAX folds in the row engine.
				return errColumnarNeedFallback
			}
			if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}

// runFileColumnarSingleRowAgg executes ungrouped aggregates (COUNT(*), COUNT(c),
// SUM, AVG, MIN, MAX) directly over ScanColumnarInto / ScanColumnarParallel
// with SIMD filter & agg kernels, plus an O(1) metadata fast path for
// unfiltered COUNT(*).
func (p *plan) runFileColumnarSingleRowAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if handled, usedCols, err := p.prepareSingleRowAggShortcut(e, len(projCols), snapshot.Len()); handled {
		if err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, usedCols, 0, 0, 0)
		return true, nil
	}

	if handled, err := p.tryRunFileColumnarFilterAggJIT(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
	}

	sc.aggs = p.resetColumnarAggs(sc.aggs)

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := columnarScanWorkerCount(stats.Workers, snapshot.Len())

	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowBatch(sc, b, sc.aggs, p.where, &sc.pred, nil)
		})
	} else {
		ws := sc.ensureWorkers(workers)
		resetColumnarWorkerStats(ws)
		for w := 0; w < workers; w++ {
			ws[w].aggs = p.resetColumnarAggs(ws[w].aggs)
		}
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowBatch(sc, b, ww.aggs, p.where, &ww.pred, nil)
		})
		if scanErr == nil {
			rowsScanned, batches, peakRows = sumColumnarWorkerStats(ws)
			if !p.mergeColumnarWorkerAggs(sc, ws, workers) {
				scanErr = errColumnarNeedFallback
			}
		}
	}
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}

	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}

	e.finishFileColumnarStats(stats, workers, len(projCols), rowsScanned, batches, peakRows)
	return true, nil
}

func (st *columnarAggState) accumulateBatch(col *columnbatch.Column, sel []uint16) bool {
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		st.colType = col.Type
		st.scale = col.Scale
		switch st.kind {
		case aggSum, aggAvg:
			s, cnt, ovf := columnbatch.SumInt64(col, sel)
			if !ovf {
				if total, ok := checkedAddInt64(st.sumI64, s); ok {
					st.sumI64 = total
					st.count += cnt
					return true
				}
			}
			// Overflow exact-decimal path: fall back to exact row accumulation.
			return false
		case aggMin, aggMax:
			mn, mx, cnt := columnbatch.MinMaxInt64(col, sel)
			if cnt == 0 {
				return true
			}
			mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, mn, mx)
			st.count += cnt
			return true
		}
	case columnbatch.TypeFloat64:
		st.colType = columnbatch.TypeFloat64
		switch st.kind {
		case aggSum, aggAvg:
			s, cnt := columnbatch.SumFloat64(col, sel)
			sum := st.sumF64 + s
			if math.IsInf(s, 0) || math.IsInf(sum, 0) {
				return false
			}
			st.sumF64 = sum
			st.count += cnt
			return true
		case aggMin, aggMax:
			mn, mx, cnt := minMaxFloat64(col, sel)
			if cnt == 0 {
				return true
			}
			mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, mn, mx)
			st.count += cnt
			return true
		}
	case columnbatch.TypeDynamic:
		// Dynamic (JSON/JSONB/union) columns may hold numeric values; fall back to exact path.
		return false
	default:
		// Non-numeric column (e.g. TypeBytes/TypeBool): numeric aggregates skip non-numbers.
		return true
	}
	return false
}

func (st *columnarAggState) finalizeCell(w *Workspace, r *Result) (Cell, error) {
	switch st.kind {
	case aggCount:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.count)}, nil
	case aggSum:
		if st.count == 0 {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64:
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.sumI64)}, nil
		case columnbatch.TypeDecimal:
			return columnarDecimalCell(st.sumI64, st.scale, r), nil
		case columnbatch.TypeFloat64:
			return columnarFloatSumCell(st.sumF64), nil
		default:
			return nullCell(), nil
		}
	case aggAvg:
		if st.count == 0 {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			acc := aggAcc{
				smallCoeff: st.sumI64,
				smallScale: -int64(st.scale),
				dscale:     int32(max(int64(st.scale), 0)),
				numN:       int(st.count),
			}
			cell, err := w.exactAverageCell(&acc)
			if err != nil {
				return Cell{}, err
			}
			return r.ownFileCell(cell), nil
		case columnbatch.TypeFloat64:
			return columnarFloatAvgCell(st.sumF64, st.count), nil
		default:
			return nullCell(), nil
		}
	case aggMin:
		return columnarExtremeCell(st.hasExtreme, st.colType, st.minI64, st.minF64, st.scale, r), nil
	case aggMax:
		return columnarExtremeCell(st.hasExtreme, st.colType, st.maxI64, st.maxF64, st.scale, r), nil
	default:
		return nullCell(), nil
	}
}

func minMaxFloat64(col *columnbatch.Column, sel []uint16) (mn, mx float64, cnt int64) {
	n := col.Rows
	if sel != nil {
		n = len(sel)
	}
	for k := range n {
		i := k
		if sel != nil {
			i = int(sel[k])
		}
		if col.IsNull(i) {
			continue
		}
		v := col.F64[i]
		if cnt == 0 {
			mn, mx = v, v
		} else {
			mn = float64MinPG(mn, v)
			mx = float64MaxPG(mx, v)
		}
		cnt++
	}
	return mn, mx, cnt
}

func columnarExtremeCell(has bool, typ columnbatch.ColType, iv int64, fv float64, scale int8, r *Result) Cell {
	if !has {
		return nullCell()
	}
	switch typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv)}
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(iv, scale, r)
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(fv)}
	default:
		return nullCell()
	}
}

// SUM(float8) remains float8 even when the sum is mathematically integral.
// A cellInteger flag would expose a different driver type for those rows.
func columnarFloatSumCell(f float64) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(f)}
}

// columnarFloatAvgCell is AVG over a float64 column: float8 division, as
// PostgreSQL's avg(float8) answers.
func columnarFloatAvgCell(sum float64, count int64) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(sum / float64(count))}
}

func columnarDecimalCell(unscaled int64, scale int8, r *Result) Cell {
	if scale <= 0 {
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(unscaled)}
	}
	var buf [160]byte
	formatted := appendScaledInt64(buf[:0], unscaled, int(scale))
	raw := r.fileData.appendBytes(formatted)
	f := float64(unscaled) / math.Pow10(int(scale))
	return Cell{kind: TypeNumber, word: math.Float64bits(f), raw: raw}
}

func appendScaledInt64(dst []byte, v int64, scale int) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	neg := v < 0
	var u uint64
	if neg {
		u = uint64(-v)
		dst = append(dst, '-')
	} else {
		u = uint64(v)
	}
	var digits [24]byte
	s := strconv.AppendUint(digits[:0], u, 10)
	if len(s) <= scale {
		dst = append(dst, '0', '.')
		for i := 0; i < scale-len(s); i++ {
			dst = append(dst, '0')
		}
		dst = append(dst, s...)
		return dst
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	dst = append(dst, s[split:]...)
	return dst
}
