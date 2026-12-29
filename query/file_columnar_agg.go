package query

import (
	"math"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	vcsbCacheSlots      = 8
	vcsbCacheMaxRows    = 262144
	vcsbPipeCacheMax    = 64
	vcsbDenseGroupCap   = 1024
	vcsbMorselRows      = 4096
	vcsbAdaptiveMinRows = 65536
)

type vcsbOffHeapBuf struct {
	slice *exprjit.OffHeapInt64Slice
	refs  atomic.Int64
}

func newVCSBOffHeapBuf(s *exprjit.OffHeapInt64Slice) *vcsbOffHeapBuf {
	b := &vcsbOffHeapBuf{slice: s}
	b.refs.Store(1)
	return b
}

func (b *vcsbOffHeapBuf) retain() {
	if b != nil {
		b.refs.Add(1)
	}
}

func (b *vcsbOffHeapBuf) release() {
	if b != nil && b.refs.Add(-1) == 0 && b.slice != nil {
		b.slice.Release()
	}
}

type vcsbEntryCol struct {
	physCol       int
	offHeap       *vcsbOffHeapBuf
	heapVals      []int64 // lazily populated only for non-refcounted lookupVCSBCachedCols callers
	nulls         []uint64
	hasNulls      bool
	safeSum       bool
	zoneMaps      []exprjit.ZoneMap
	morselAllNull []bool
}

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
	cols     []vcsbEntryCol
	badCols  uint64
}

var vcsbColCache struct {
	mu      sync.RWMutex
	nextIdx int
	entries [vcsbCacheSlots]*vcsbSnapCacheEntry
}

func (e *vcsbSnapCacheEntry) findEntryCol(physCol int) (vcsbEntryCol, bool, bool) {
	for i := range e.cols {
		if e.cols[i].physCol == physCol {
			return e.cols[i], true, false
		}
	}
	if physCol >= 0 && physCol < 64 && e.badCols&(uint64(1)<<uint(physCol)) != 0 {
		return vcsbEntryCol{}, false, true
	}
	return vcsbEntryCol{}, false, false
}

func releaseUnsharedOffHeap(old, next *vcsbSnapCacheEntry) {
	if old == nil {
		return
	}
	for i := range old.cols {
		buf := old.cols[i].offHeap
		if buf == nil {
			continue
		}
		shared := false
		if next != nil {
			for j := range next.cols {
				if next.cols[j].offHeap == buf {
					shared = true
					break
				}
			}
		}
		if !shared {
			buf.release()
		}
	}
}

func findVCSBCacheEntryLocked(router *storeio.ResidentPrimaryRouter, gen, rows uint64) int {
	for i, e := range vcsbColCache.entries {
		if e != nil && e.router == router && e.gen == gen && e.rows == rows {
			return i
		}
	}
	return -1
}

func markVCSBBadCol(router *storeio.ResidentPrimaryRouter, gen, rows uint64, badCol int) {
	if badCol < 0 || badCol >= 64 {
		return
	}
	mask := uint64(1) << uint(badCol)
	vcsbColCache.mu.Lock()
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		next := *vcsbColCache.entries[i]
		next.badCols |= mask
		vcsbColCache.entries[i] = &next
		vcsbColCache.mu.Unlock()
		return
	}
	evicted := vcsbColCache.entries[vcsbColCache.nextIdx]
	vcsbColCache.entries[vcsbColCache.nextIdx] = &vcsbSnapCacheEntry{
		router:  router,
		gen:     gen,
		rows:    rows,
		badCols: mask,
	}
	vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
	vcsbColCache.mu.Unlock()
	releaseUnsharedOffHeap(evicted, nil)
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

func vcsbAnalyzeInt64(vals []int64, nulls []uint64, hasNulls bool) (safeSum bool, zms []exprjit.ZoneMap, allNull []bool) {
	var posSat, negSat uint64
	safeSum = true
	n := len(vals)
	nMorsels := (n + vcsbMorselRows - 1) / vcsbMorselRows
	if nMorsels > 0 {
		zms = make([]exprjit.ZoneMap, nMorsels)
		allNull = make([]bool, nMorsels)
	}
	for m := range nMorsels {
		start := m * vcsbMorselRows
		end := min(start+vcsbMorselRows, n)
		var mn, mx int64
		mHasNull := false
		mHasVal := false
		for i := start; i < end; i++ {
			if hasNulls && (nulls[i>>6]&(uint64(1)<<uint(i&63))) != 0 {
				mHasNull = true
				continue
			}
			v := vals[i]
			if safeSum {
				mask := uint64(v >> 63)
				uv := uint64(v)
				posSat += uv &^ mask
				negSat += (0 - uv) & mask
				if int64(posSat|negSat) < 0 {
					safeSum = false
				}
			}
			if !mHasVal {
				mn, mx, mHasVal = v, v, true
			} else {
				if v < mn {
					mn = v
				}
				if v > mx {
					mx = v
				}
			}
		}
		if !mHasVal {
			allNull[m] = true
			continue
		}
		zms[m].Cols = []exprjit.ColRange{{Min: mn, Max: mx, HasNulls: mHasNull}}
	}
	return safeSum, zms, allNull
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

func acquireVCSBCachedCols(snap *durable.Snapshot, colA, colB int) (a, b vcsbEntryCol, batches uint64, peakRows int, ok bool) {
	router, gen, rows, eligible := vcsbSnapshotCacheKey(snap)
	if !eligible {
		return a, b, 0, 0, false
	}
	vcsbColCache.mu.RLock()
	var ent *vcsbSnapCacheEntry
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		ent = vcsbColCache.entries[i]
	}
	if ent != nil {
		var hitA, badA, hitB, badB bool
		a, hitA, badA = ent.findEntryCol(colA)
		if colB >= 0 && colB != colA {
			b, hitB, badB = ent.findEntryCol(colB)
		} else {
			b, hitB = a, hitA
		}
		batches, peakRows = ent.batches, ent.peakRows
		if badA || badB {
			vcsbColCache.mu.RUnlock()
			return a, b, 0, 0, false
		}
		if hitA && hitB {
			a.offHeap.retain()
			if colB >= 0 && colB != colA {
				b.offHeap.retain()
			}
			vcsbColCache.mu.RUnlock()
			return a, b, batches, peakRows, true
		}
	}
	vcsbColCache.mu.RUnlock()

	return buildVCSBCachedCols(snap, router, gen, rows, colA, colB)
}

func ensureVCSBEntryHeapVals(router *storeio.ResidentPrimaryRouter, gen, rows uint64, col *vcsbEntryCol) []int64 {
	if col.heapVals != nil {
		return col.heapVals
	}
	vcsbColCache.mu.Lock()
	defer vcsbColCache.mu.Unlock()
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		ent := vcsbColCache.entries[i]
		for j := range ent.cols {
			if ent.cols[j].physCol == col.physCol {
				if ent.cols[j].heapVals == nil {
					src := ent.cols[j].offHeap.slice.Data()
					hv := make([]int64, len(src))
					copy(hv, src)
					nextCols := append([]vcsbEntryCol(nil), ent.cols...)
					nextCols[j].heapVals = hv
					next := *ent
					next.cols = nextCols
					vcsbColCache.entries[i] = &next
					return hv
				}
				return ent.cols[j].heapVals
			}
		}
	}
	src := col.offHeap.slice.Data()
	hv := make([]int64, len(src))
	copy(hv, src)
	return hv
}

// lookupVCSBCachedCols preserves the GC-managed slice contract for external
// callers (file_columnar_group_result.go) while backing the cache off-heap.
func lookupVCSBCachedCols(snap *durable.Snapshot, colA, colB int) (a, b vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	router, gen, rows, eligible := vcsbSnapshotCacheKey(snap)
	if !eligible {
		return a, b, 0, 0, false
	}
	ea, eb, batches, peakRows, hit := acquireVCSBCachedCols(snap, colA, colB)
	if !hit {
		return a, b, 0, 0, false
	}
	defer func() {
		ea.offHeap.release()
		if colB >= 0 && colB != colA {
			eb.offHeap.release()
		}
	}()
	a = vcsbCachedCol{
		physCol:  ea.physCol,
		vals:     ensureVCSBEntryHeapVals(router, gen, rows, &ea),
		nulls:    ea.nulls,
		hasNulls: ea.hasNulls,
		safeSum:  ea.safeSum,
	}
	if colB >= 0 && colB != colA {
		b = vcsbCachedCol{
			physCol:  eb.physCol,
			vals:     ensureVCSBEntryHeapVals(router, gen, rows, &eb),
			nulls:    eb.nulls,
			hasNulls: eb.hasNulls,
			safeSum:  eb.safeSum,
		}
	} else {
		b = a
	}
	return a, b, batches, peakRows, true
}

func buildVCSBCachedCols(
	snap *durable.Snapshot,
	router *storeio.ResidentPrimaryRouter,
	gen, rows uint64,
	colA, colB int,
) (a, b vcsbEntryCol, batches uint64, peakRows int, ok bool) {
	n := int(rows)
	needB := colB >= 0 && colB != colA
	var proj [2]int
	projLen := 1
	proj[0] = colA
	if needB {
		proj[1] = colB
		projLen = 2
	}
	valsASlice, err := exprjit.NewOffHeapInt64Slice(nil, n)
	if err != nil {
		return a, b, 0, 0, false
	}
	if err := valsASlice.SetLen(n); err != nil {
		valsASlice.Release()
		return a, b, 0, 0, false
	}
	valsA := valsASlice.Data()
	var valsBSlice *exprjit.OffHeapInt64Slice
	var valsB []int64
	if needB {
		valsBSlice, err = exprjit.NewOffHeapInt64Slice(nil, n)
		if err != nil {
			valsASlice.Release()
			return a, b, 0, 0, false
		}
		if err := valsBSlice.SetLen(n); err != nil {
			valsASlice.Release()
			valsBSlice.Release()
			return a, b, 0, 0, false
		}
		valsB = valsBSlice.Data()
	}
	var nullsA, nullsB []uint64
	var hasNullsA, hasNullsB bool
	off := 0
	var batch columnbatch.Batch
	bad := false
	badCol := -1
	err = snap.ScanColumnarInto(proj[:projLen], &batch, func(bt *columnbatch.Batch) error {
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
		valsASlice.Release()
		if valsBSlice != nil {
			valsBSlice.Release()
		}
		if badCol >= 0 {
			markVCSBBadCol(router, gen, rows, badCol)
		}
		return a, b, 0, 0, false
	}
	safeA, zmA, allNullA := vcsbAnalyzeInt64(valsA, nullsA, hasNullsA)
	a = vcsbEntryCol{
		physCol:       colA,
		offHeap:       newVCSBOffHeapBuf(valsASlice),
		nulls:         nullsA,
		hasNulls:      hasNullsA,
		safeSum:       safeA,
		zoneMaps:      zmA,
		morselAllNull: allNullA,
	}
	if needB {
		safeB, zmB, allNullB := vcsbAnalyzeInt64(valsB, nullsB, hasNullsB)
		b = vcsbEntryCol{
			physCol:       colB,
			offHeap:       newVCSBOffHeapBuf(valsBSlice),
			nulls:         nullsB,
			hasNulls:      hasNullsB,
			safeSum:       safeB,
			zoneMaps:      zmB,
			morselAllNull: allNullB,
		}
	} else {
		b = a
	}

	// Publish immutable entry (copy-on-write slice, deduplicated by physCol).
	return publishVCSBCachedCols(router, gen, rows, batches, peakRows, a, b, needB)
}

func publishVCSBCachedCols(
	router *storeio.ResidentPrimaryRouter,
	gen, rows, batches uint64,
	peakRows int,
	a, b vcsbEntryCol,
	needB bool,
) (vcsbEntryCol, vcsbEntryCol, uint64, int, bool) {
	// Retain one caller ref on returned buffers before releasing the lock.
	var toRelease [2]*vcsbOffHeapBuf
	var evicted *vcsbSnapCacheEntry
	var replaced *vcsbSnapCacheEntry
	vcsbColCache.mu.Lock()
	targetIdx := findVCSBCacheEntryLocked(router, gen, rows)
	if targetIdx < 0 {
		cols := make([]vcsbEntryCol, 0, 2)
		cols = append(cols, a)
		if needB {
			cols = append(cols, b)
		}
		a.offHeap.retain()
		if needB {
			b.offHeap.retain()
		}
		evicted = vcsbColCache.entries[vcsbColCache.nextIdx]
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
		releaseUnsharedOffHeap(evicted, nil)
		return a, b, batches, peakRows, true
	}
	cur := vcsbColCache.entries[targetIdx]
	next := *cur
	next.batches = batches
	next.peakRows = peakRows
	nextCols := append([]vcsbEntryCol(nil), cur.cols...)
	addCol := func(c vcsbEntryCol, slot int) vcsbEntryCol {
		for i := range nextCols {
			if nextCols[i].physCol == c.physCol {
				toRelease[slot] = c.offHeap
				c = nextCols[i]
				c.offHeap.retain()
				return c
			}
		}
		nextCols = append(nextCols, c)
		c.offHeap.retain()
		return c
	}
	a = addCol(a, 0)
	if needB {
		b = addCol(b, 1)
	} else {
		b = a
	}
	next.cols = nextCols
	replaced = cur
	vcsbColCache.entries[targetIdx] = &next
	vcsbColCache.mu.Unlock()
	releaseUnsharedOffHeap(replaced, &next)
	toRelease[0].release()
	toRelease[1].release()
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
	vcsbPipeScratch   = exprjit.NewOffHeapScratchPool(nil, 0, 0)
	vcsbPipeFastSlot  atomic.Pointer[exprjit.PipelineScratch]
	vcsbAdaptivePool  = exprjit.NewOffHeapMultiAggScratchPool(nil, 8192, exprjit.MaxAggs, 0)
	vcsbPipelineCache struct {
		mu sync.RWMutex
		m  map[vcsbPipeKey]*exprjit.CompiledPipeline
	}
)

func getVCSBPipeScratch() (*exprjit.PipelineScratch, error) {
	if ps := vcsbPipeFastSlot.Swap(nil); ps != nil {
		return ps, nil
	}
	return vcsbPipeScratch.Get()
}

func putVCSBPipeScratch(ps *exprjit.PipelineScratch) {
	if ps == nil {
		return
	}
	ps.EvalIn = exprjit.EvalInput{}
	ps.EvalRes = exprjit.EvalResult{}
	if vcsbPipeFastSlot.CompareAndSwap(nil, ps) {
		return
	}
	vcsbPipeScratch.Put(ps)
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

func vcsbAllMorselsSkipped(col *vcsbEntryCol, op Op, lit int64) bool {
	if len(col.zoneMaps) == 0 {
		return false
	}
	for m, zm := range col.zoneMaps {
		if col.morselAllNull[m] {
			continue
		}
		if len(zm.Cols) == 0 {
			return false
		}
		mn, mx := zm.Cols[0].Min, zm.Cols[0].Max
		switch op {
		case Eq:
			if lit >= mn && lit <= mx {
				return false
			}
		case Ne:
			if mn != lit || mx != lit {
				return false
			}
		case Lt:
			if mn < lit {
				return false
			}
		case Le:
			if mn <= lit {
				return false
			}
		case Gt:
			if mx > lit {
				return false
			}
		case Ge:
			if mx >= lit {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func runVCSBAdaptiveFilterAgg(
	spec vcsbSimpleFilterAgg,
	fCol, vCol *vcsbEntryCol,
	valIsFilter bool,
) (res exprjit.EvalResult, stats exprjit.AdaptiveStats, ok bool) {
	jOp, jOK := exprjitCmpOp(spec.op)
	if !jOK {
		return res, stats, false
	}
	fVals := fCol.offHeap.slice.Data()
	in := exprjit.EvalInput{RowCount: len(fVals)}
	in.Cols[0] = fVals
	if fCol.hasNulls {
		in.ColNulls[0] = fCol.nulls
	}
	filterProg := exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(spec.lit),
			exprjit.Binary(jOp, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  -1,
		Sink:       exprjit.SinkFilterIndices,
	}
	aggProg := exprjit.Program{
		NumCols:    1,
		FilterNode: -1,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkCount,
	}
	if spec.hasVal {
		aggProg.Sink = exprjit.SinkSumI64
		if valIsFilter {
			aggProg.Nodes = []exprjit.Node{exprjit.ColRef(0)}
			aggProg.ValueNode = 0
		} else {
			vVals := vCol.offHeap.slice.Data()
			aggProg.NumCols = 2
			aggProg.Nodes = []exprjit.Node{exprjit.ColRef(1)}
			aggProg.ValueNode = 0
			in.Cols[1] = vVals
			if vCol.hasNulls {
				in.ColNulls[1] = vCol.nulls
			}
		}
	}
	ae, err := exprjit.NewAdaptiveExecutor(exprjit.AdaptiveConfig{
		Cache:              vcsbJITCodeCache,
		ScratchPool:        vcsbAdaptivePool,
		LateMatSelectivity: 0.10,
		DenseMaxGroups:     vcsbDenseGroupCap,
		MorselRows:         vcsbMorselRows,
		ZoneMaps:           fCol.zoneMaps,
	})
	if err != nil {
		return res, stats, false
	}
	defer func() { _ = ae.Close() }()
	if err := ae.EvalFilterAgg(&filterProg, &aggProg, &in, &res); err != nil {
		return res, stats, false
	}
	return res, ae.Stats(), true
}

func runVCSBAdaptiveGroupedAgg(
	gCol, vCol *vcsbEntryCol,
	hasSum bool,
	denseMaxGroups int,
) (out exprjit.AdaptiveGroupResult, stats exprjit.AdaptiveStats, err error) {
	gVals := gCol.offHeap.slice.Data()
	prog := exprjit.Program{
		NumCols:    1,
		GroupCol:   0,
		FilterNode: -1,
		ValueNode:  -1,
		Sink:       exprjit.SinkGroupMultiAgg,
		MaxGroups:  denseMaxGroups,
		Aggs:       []exprjit.AggSpec{{Op: exprjit.AggCount, ValueNode: -1}},
	}
	in := exprjit.EvalInput{RowCount: len(gVals)}
	in.Cols[0] = gVals
	if gCol.hasNulls {
		in.ColNulls[0] = gCol.nulls
	}
	if hasSum {
		prog.NumCols = 2
		prog.Nodes = []exprjit.Node{exprjit.ColRef(1)}
		prog.Aggs = append(prog.Aggs, exprjit.AggSpec{Op: exprjit.AggSumI64, ValueNode: 0})
		in.Cols[1] = vCol.offHeap.slice.Data()
		if vCol.hasNulls {
			in.ColNulls[1] = vCol.nulls
		}
	}
	ae, err := exprjit.NewAdaptiveExecutor(exprjit.AdaptiveConfig{
		Cache:          vcsbJITCodeCache,
		ScratchPool:    vcsbAdaptivePool,
		DenseMaxGroups: denseMaxGroups,
		MorselRows:     vcsbMorselRows,
	})
	if err != nil {
		return out, stats, err
	}
	defer func() { _ = ae.Close() }()
	var res exprjit.EvalResult
	if err := ae.EvalGroupedMultiAgg(&prog, &in, &res, &out); err != nil {
		return out, ae.Stats(), err
	}
	return out, ae.Stats(), nil
}

func runVCSBRadixGroupedAgg(
	gCol, vCol *vcsbEntryCol,
	hasVal bool,
	fn func(exprjit.RadixGroupAggResult) error,
) error {
	gVals := gCol.offHeap.slice.Data()
	vVals := gVals
	var vNulls []uint64
	if hasVal {
		vVals = vCol.offHeap.slice.Data()
		if vCol.hasNulls {
			vNulls = vCol.nulls
		}
	}
	var gNulls []uint64
	if gCol.hasNulls {
		gNulls = gCol.nulls
	}
	return WithRadixGroupAgg(gVals, vVals, gNulls, vNulls, fn)
}

func (p *plan) tryRunFileColumnarRLEAggFast(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.where != nil || len(projCols) == 0 || snapshot.Len() == 0 {
		return false, nil
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	var batches uint64
	var rowsScanned uint64
	err := snapshot.ScanColumnarRawStripesInto(&sc.cSc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, merr := v.MaterializeStripeInto(sc.cSc.stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			sc.cSc.stripeBuf = stripe
		}
		if !tryAccumulateStripeRLEAggs(p, projCols, sc.valToBatch, sc.numToBatch, stripe, v.Rows(), sc.aggs) {
			return errColumnarNeedFallback
		}
		batches++
		rowsScanned += uint64(v.Rows())
		return nil
	})
	if err != nil {
		return false, nil
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), rowsScanned, batches, 0)
	return true, nil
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
	fCol, vCol, batches, peakRows, hit := acquireVCSBCachedCols(snapshot, fPhys, vPhys)
	if !hit {
		return false, nil
	}
	releaseBoth := vPhys >= 0 && vPhys != fPhys
	if spec.hasVal && (!vCol.safeSum || (spec.hasCountStar && vCol.hasNulls)) {
		fCol.offHeap.release()
		if releaseBoth {
			vCol.offHeap.release()
		}
		return false, nil
	}
	fVals := fCol.offHeap.slice.Data()
	valIsFilter := spec.hasVal && vPhys == fPhys

	var cnt, sumI64 int64
	if vcsbAllMorselsSkipped(&fCol, spec.op, spec.lit) {
		cnt, sumI64 = 0, 0
	} else if len(fVals) >= vcsbAdaptiveMinRows {
		if aRes, _, aOK := runVCSBAdaptiveFilterAgg(spec, &fCol, &vCol, valIsFilter); aOK {
			cnt, sumI64 = int64(aRes.Count), aRes.Sum
		} else {
			fCol.offHeap.release()
			if releaseBoth {
				vCol.offHeap.release()
			}
			return false, nil
		}
	} else {
		key := vcsbPipeKey{
			op:          spec.op,
			lit:         spec.lit,
			hasVal:      spec.hasVal,
			valIsFilter: valIsFilter,
		}
		cp, ok := acquireVCSBAggPipeline(key)
		if !ok {
			fCol.offHeap.release()
			if releaseBoth {
				vCol.offHeap.release()
			}
			return false, nil
		}
		pCols := exprjit.PipelineCols{RowCount: len(fVals)}
		pCols.Cols[0] = fVals
		if fCol.hasNulls {
			pCols.ColNulls[0] = fCol.nulls
		}
		if spec.hasVal && !valIsFilter {
			pCols.Cols[1] = vCol.offHeap.slice.Data()
			if vCol.hasNulls {
				pCols.ColNulls[1] = vCol.nulls
			}
		}
		ps, err := getVCSBPipeScratch()
		if err != nil {
			fCol.offHeap.release()
			if releaseBoth {
				vCol.offHeap.release()
			}
			return false, nil
		}
		pRes, err := cp.ExecInto(ps, &pCols, nil, nil)
		putVCSBPipeScratch(ps)
		if err != nil {
			fCol.offHeap.release()
			if releaseBoth {
				vCol.offHeap.release()
			}
			return false, nil
		}
		cnt, sumI64 = int64(pRes.Count), pRes.SumI64
	}
	fCol.offHeap.release()
	if releaseBoth {
		vCol.offHeap.release()
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	for ci, pc := range p.columns {
		st := &sc.aggs[ci]
		st.count = cnt
		if spec.hasVal && (pc.agg == aggSum || pc.agg == aggAvg) {
			st.colType = columnbatch.TypeInt64
			st.sumI64 = sumI64
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(len(fVals)), batches, peakRows)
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

	if handled, err := p.tryRunFileColumnarRLEAggFast(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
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
