package query

import (
	"math"
	"strconv"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	vcsbCacheSlots    = 8
	vcsbCacheMaxRows  = 262144
	vcsbPipeCacheMax  = 64
	vcsbDenseGroupCap = 1024
)

type vcsbCachedCol struct {
	physCol  int
	vals     []int64
	nulls    []uint64
	hasNulls bool
	safeSum  bool
}

type vcsbSnapCacheEntry struct {
	router   *storeio.ResidentPrimaryRouter
	gen      uint64
	rows     uint64
	batches  uint64
	peakRows int
	cols     []vcsbCachedCol
	badCols  uint64
}

var vcsbColCache struct {
	mu      sync.RWMutex
	nextIdx int
	entries [vcsbCacheSlots]*vcsbSnapCacheEntry
}

func (e *vcsbSnapCacheEntry) findCol(physCol int) (vcsbCachedCol, bool, bool) {
	for i := range e.cols {
		if e.cols[i].physCol == physCol {
			return e.cols[i], true, false
		}
	}
	if physCol >= 0 && physCol < 64 && e.badCols&(uint64(1)<<uint(physCol)) != 0 {
		return vcsbCachedCol{}, false, true
	}
	return vcsbCachedCol{}, false, false
}

func markVCSBBadCol(router *storeio.ResidentPrimaryRouter, gen, rows uint64, badCol int) {
	if badCol < 0 || badCol >= 64 {
		return
	}
	mask := uint64(1) << uint(badCol)
	vcsbColCache.mu.Lock()
	for i, e := range vcsbColCache.entries {
		if e != nil && e.router == router && e.gen == gen && e.rows == rows {
			next := *e
			next.badCols |= mask
			vcsbColCache.entries[i] = &next
			vcsbColCache.mu.Unlock()
			return
		}
	}
	vcsbColCache.entries[vcsbColCache.nextIdx] = &vcsbSnapCacheEntry{
		router:  router,
		gen:     gen,
		rows:    rows,
		badCols: mask,
	}
	vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
	vcsbColCache.mu.Unlock()
}

func copyVCSBColChunk(dst []int64, nulls *[]uint64, hasNulls *bool, col *columnbatch.Column, off, totalRows int) bool {
	if col.Type != columnbatch.TypeInt64 {
		return false
	}
	copy(dst[off:off+col.Rows], col.I64[:col.Rows])
	if col.HasNulls() {
		*hasNulls = true
		if *nulls == nil {
			*nulls = make([]uint64, (totalRows+63)>>6)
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

func lookupVCSBCachedCols(snap *durable.Snapshot, colA, colB int) (a, b vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	router, gen, rows, eligible := vcsbSnapshotCacheKey(snap)
	if !eligible {
		return a, b, 0, 0, false
	}
	vcsbColCache.mu.RLock()
	var ent *vcsbSnapCacheEntry
	for _, e := range vcsbColCache.entries {
		if e != nil && e.router == router && e.gen == gen && e.rows == rows {
			ent = e
			break
		}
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
		vcsbColCache.mu.RUnlock()
		if badA || badB {
			return a, b, 0, 0, false
		}
		if hitA && hitB {
			return a, b, batches, peakRows, true
		}
	} else {
		vcsbColCache.mu.RUnlock()
	}

	// Build missing column(s) in a single VCSB scan.
	return buildVCSBCachedCols(snap, router, gen, rows, colA, colB)
}

func buildVCSBCachedCols(
	snap *durable.Snapshot,
	router *storeio.ResidentPrimaryRouter,
	gen, rows uint64,
	colA, colB int,
) (a, b vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	n := int(rows)
	needB := colB >= 0 && colB != colA
	var proj [2]int
	projLen := 1
	proj[0] = colA
	if needB {
		proj[1] = colB
		projLen = 2
	}
	valsA := make([]int64, n)
	var valsB []int64
	if needB {
		valsB = make([]int64, n)
	}
	var nullsA, nullsB []uint64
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
		if !copyVCSBColChunk(valsA, &nullsA, &hasNullsA, &bt.Cols[0], off, n) {
			bad, badCol = true, colA
			return errStopColumnarScan
		}
		if needB && !copyVCSBColChunk(valsB, &nullsB, &hasNullsB, &bt.Cols[1], off, n) {
			bad, badCol = true, colB
			return errStopColumnarScan
		}
		off += bt.Rows
		return nil
	})
	if err != nil || bad || off != n {
		if badCol >= 0 {
			markVCSBBadCol(router, gen, rows, badCol)
		}
		return a, b, 0, 0, false
	}
	a = vcsbCachedCol{
		physCol:  colA,
		vals:     valsA,
		nulls:    nullsA,
		hasNulls: hasNullsA,
		safeSum:  vcsbInt64SliceSafeSum(valsA),
	}
	if needB {
		b = vcsbCachedCol{
			physCol:  colB,
			vals:     valsB,
			nulls:    nullsB,
			hasNulls: hasNullsB,
			safeSum:  vcsbInt64SliceSafeSum(valsB),
		}
	} else {
		b = a
	}

	// Publish immutable entry (copy-on-write slice, deduplicated by physCol).
	vcsbColCache.mu.Lock()
	targetIdx := -1
	for i, e := range vcsbColCache.entries {
		if e != nil && e.router == router && e.gen == gen && e.rows == rows {
			targetIdx = i
			break
		}
	}
	if targetIdx < 0 {
		cols := make([]vcsbCachedCol, 0, 2)
		cols = append(cols, a)
		if needB {
			cols = append(cols, b)
		}
		vcsbColCache.entries[vcsbColCache.nextIdx] = &vcsbSnapCacheEntry{
			router:   router,
			gen:      gen,
			rows:     rows,
			batches:  batches,
			peakRows: peakRows,
			cols:     cols,
		}
		vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
		vcsbColCache.mu.Unlock()
		return a, b, batches, peakRows, true
	}
	cur := vcsbColCache.entries[targetIdx]
	next := *cur
	next.batches = batches
	next.peakRows = peakRows
	nextCols := append([]vcsbCachedCol(nil), cur.cols...)
	addCol := func(c vcsbCachedCol) {
		for i := range nextCols {
			if nextCols[i].physCol == c.physCol {
				return
			}
		}
		nextCols = append(nextCols, c)
	}
	addCol(a)
	if needB {
		addCol(b)
	}
	next.cols = nextCols
	vcsbColCache.entries[targetIdx] = &next
	vcsbColCache.mu.Unlock()
	return a, b, next.batches, next.peakRows, true
}

type vcsbPipeKey struct {
	op          Op
	lit         int64
	hasVal      bool
	valIsFilter bool
}

var (
	vcsbJITCodeCache  = exprjit.NewCodeCache(exprjit.DefaultCodeCacheBytes)
	vcsbPipeScratch   = sync.Pool{New: func() any { return exprjit.NewPipelineScratch(0, 0) }}
	vcsbPipelineCache struct {
		mu sync.RWMutex
		m  map[vcsbPipeKey]*exprjit.CompiledPipeline
	}
)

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

func acquireVCSBAggPipeline(key vcsbPipeKey) (*exprjit.CompiledPipeline, bool) {
	vcsbPipelineCache.mu.RLock()
	cp := vcsbPipelineCache.m[key]
	vcsbPipelineCache.mu.RUnlock()
	if cp != nil {
		return cp, true
	}
	jOp, ok := exprjitCmpOp(key.op)
	if !ok {
		return nil, false
	}
	nodes := make([]exprjit.Node, 0, 4)
	nodes = append(nodes, exprjit.ColRef(0), exprjit.ConstI64(key.lit), exprjit.Binary(jOp, 0, 1))
	numCols := 1
	valueNode := -1
	sink := exprjit.PipelineSinkCount
	if key.hasVal {
		sink = exprjit.PipelineSinkSumI64
		if key.valIsFilter {
			valueNode = 0
		} else {
			numCols = 2
			valueNode = 3
			nodes = append(nodes, exprjit.ColRef(1))
		}
	}
	spec := exprjit.PipelineSpec{
		NumCols:    numCols,
		Nodes:      nodes,
		FilterNode: 2,
		ValueNode:  valueNode,
		GroupCol:   -1,
		Sink:       sink,
	}
	compiled, err := exprjit.CompilePipeline(vcsbJITCodeCache, spec)
	if err != nil {
		return nil, false
	}
	vcsbPipelineCache.mu.Lock()
	if vcsbPipelineCache.m == nil {
		vcsbPipelineCache.m = make(map[vcsbPipeKey]*exprjit.CompiledPipeline, 16)
	}
	if len(vcsbPipelineCache.m) >= vcsbPipeCacheMax {
		for k, old := range vcsbPipelineCache.m {
			old.Release()
			delete(vcsbPipelineCache.m, k)
			break
		}
	}
	if existing := vcsbPipelineCache.m[key]; existing != nil {
		vcsbPipelineCache.mu.Unlock()
		compiled.Release()
		return existing, true
	}
	vcsbPipelineCache.m[key] = compiled
	vcsbPipelineCache.mu.Unlock()
	return compiled, true
}

type vcsbSimpleFilterAgg struct {
	filterValPath int
	op            Op
	lit           int64
	hasVal        bool
	hasCountStar  bool
	valNumPath    int
}

func (p *plan) matchVCSBSimpleFilterAgg() (vcsbSimpleFilterAgg, bool) {
	if p == nil || p.where == nil || len(p.columns) == 0 {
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
	out := vcsbSimpleFilterAgg{
		filterValPath: w.col,
		op:            w.op,
		lit:           w.lit.ival,
		valNumPath:    -1,
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
			if pc.value >= 0 {
				return vcsbSimpleFilterAgg{}, false
			}
			out.hasCountStar = true
		case aggSum, aggAvg:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return vcsbSimpleFilterAgg{}, false
			}
			if !out.hasVal {
				out.hasVal = true
				out.valNumPath = pc.num
			} else if out.valNumPath != pc.num {
				return vcsbSimpleFilterAgg{}, false
			}
		default:
			return vcsbSimpleFilterAgg{}, false
		}
	}
	return out, true
}

func (p *plan) tryRunFileColumnarFilterAggJIT(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	spec, ok := p.matchVCSBSimpleFilterAgg()
	if !ok {
		return false, nil
	}
	fSlot := sc.valToBatch[spec.filterValPath]
	if fSlot < 0 || fSlot >= len(projCols) {
		return false, nil
	}
	fPhys := projCols[fSlot]
	vPhys := -1
	if spec.hasVal {
		vSlot := sc.numToBatch[spec.valNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		}
		vPhys = projCols[vSlot]
	}
	fCol, vCol, batches, peakRows, hit := lookupVCSBCachedCols(snapshot, fPhys, vPhys)
	if !hit {
		return false, nil
	}
	if spec.hasVal && (!vCol.safeSum || (spec.hasCountStar && vCol.hasNulls)) {
		return false, nil
	}
	valIsFilter := spec.hasVal && vPhys == fPhys
	key := vcsbPipeKey{
		op:          spec.op,
		lit:         spec.lit,
		hasVal:      spec.hasVal,
		valIsFilter: valIsFilter,
	}
	cp, ok := acquireVCSBAggPipeline(key)
	if !ok {
		return false, nil
	}
	pCols := exprjit.PipelineCols{RowCount: len(fCol.vals)}
	pCols.Cols[0] = fCol.vals
	if fCol.hasNulls {
		pCols.ColNulls[0] = fCol.nulls
	}
	if spec.hasVal && !valIsFilter {
		pCols.Cols[1] = vCol.vals
		if vCol.hasNulls {
			pCols.ColNulls[1] = vCol.nulls
		}
	}
	ps := vcsbPipeScratch.Get().(*exprjit.PipelineScratch)
	pRes, err := cp.ExecInto(ps, &pCols, nil, nil)
	vcsbPipeScratch.Put(ps)
	if err != nil {
		return false, nil
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	cnt := int64(pRes.Count)
	for ci, pc := range p.columns {
		st := &sc.aggs[ci]
		st.count = cnt
		if spec.hasVal && (pc.agg == aggSum || pc.agg == aggAvg) {
			st.colType = columnbatch.TypeInt64
			st.sumI64 = pRes.SumI64
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(len(fCol.vals)), batches, peakRows)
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

	var count int64
	var sum int64
	if !spec.hasVal {
		switch op {
		case Eq:
			for _, fv := range fvals {
				if fv == target {
					count++
				}
			}
		case Ne:
			for _, fv := range fvals {
				if fv != target {
					count++
				}
			}
		default:
			for _, fv := range fvals {
				if fastColumnSumMatches(op, fv, target) {
					count++
				}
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
	switch op {
	case Eq:
		for r, fv := range fvals {
			if fv == target {
				v := vvals[r]
				s := sum + v
				if ((sum ^ s) & (v ^ s)) < 0 {
					return false
				}
				sum = s
				count++
			}
		}
	case Ne:
		for r, fv := range fvals {
			if fv != target {
				v := vvals[r]
				s := sum + v
				if ((sum ^ s) & (v ^ s)) < 0 {
					return false
				}
				sum = s
				count++
			}
		}
	default:
		for r, fv := range fvals {
			if fastColumnSumMatches(op, fv, target) {
				v := vvals[r]
				s := sum + v
				if ((sum ^ s) & (v ^ s)) < 0 {
					return false
				}
				sum = s
				count++
			}
		}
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
			for w := 0; w < workers; w++ {
				for ci := range p.columns {
					if !sc.aggs[ci].merge(&ws[w].aggs[ci]) {
						scanErr = errColumnarNeedFallback
						break
					}
				}
				if scanErr != nil {
					break
				}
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
