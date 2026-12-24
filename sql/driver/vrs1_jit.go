package driver

import (
	"encoding/binary"
	"math"
	"math/bits"
	"sync"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/exprjit"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// vrs1JITCodeCacheBytes bounds total executable W^X memory retained for
	// compiled VRS1 expression DAGs (2 MiB max; demand-paged per program).
	vrs1JITCodeCacheBytes = 2 << 20
	// vrs1JITMinRows avoids native trampoline overhead on tiny slices.
	vrs1JITMinRows = 256
	// vrs1JITHashMinCap is the initial power-of-two capacity for SinkHashGroupSum.
	vrs1JITHashMinCap = 512
	// vrs1JITHashMaxCap bounds flat hash scratch memory per pooled cursor.
	vrs1JITHashMaxCap = 1 << 18
	// vrs1PipelineCacheMax caps retained CompiledPipeline entries (never deletes
	// entries in flight, keeping concurrent lookups race-free without ref loops).
	vrs1PipelineCacheMax = 256
)

var (
	vrs1JITCacheOnce sync.Once
	vrs1JITCache     *exprjit.CodeCache

	vrs1PipelineMu    sync.RWMutex
	vrs1PipelineCache = make(map[uint64]*exprjit.CompiledPipeline, 32)

	vrs1PipelineScratchPool = sync.Pool{
		New: func() any {
			return exprjit.NewPipelineScratch(vrs1JITHashMinCap, 0)
		},
	}
)

func getVRS1JITCache() *exprjit.CodeCache {
	vrs1JITCacheOnce.Do(func() {
		vrs1JITCache = exprjit.NewCodeCache(vrs1JITCodeCacheBytes)
	})
	return vrs1JITCache
}

func getVRS1PipelineScratch() *exprjit.PipelineScratch {
	return vrs1PipelineScratchPool.Get().(*exprjit.PipelineScratch)
}

func putVRS1PipelineScratch(sc *exprjit.PipelineScratch) {
	if sc == nil {
		return
	}
	// Never pin oversized hash scratch buffers back into the shared pool.
	if len(sc.HashKeys) > vrs1JITHashMaxCap {
		return
	}
	vrs1PipelineScratchPool.Put(sc)
}

func fnvMixU64Pipeline(h, v uint64) uint64 {
	const prime = 1099511628211
	h ^= v
	h *= prime
	return h
}

func vrs1PipelineFingerprint(prog *exprjit.Program, sink exprjit.PipelineSinkKind, wireCols []exprjit.PipelineWireCol) uint64 {
	h := uint64(14695981039346656037)
	h = fnvMixU64Pipeline(h, prog.Fingerprint())
	h = fnvMixU64Pipeline(h, uint64(sink))
	h = fnvMixU64Pipeline(h, uint64(len(wireCols)))
	for _, wc := range wireCols {
		v := uint64(uint32(wc.ColIdx)) | (uint64(wc.Kind) << 32)
		if wc.Binary {
			v |= 1 << 40
		}
		h = fnvMixU64Pipeline(h, v)
	}
	return h
}

// lookupOrCompileVRS1Pipeline returns a cached immutable CompiledPipeline for
// spec/fp. When cached==false the caller must call cp.Release() after use.
func lookupOrCompileVRS1Pipeline(spec exprjit.PipelineSpec, fp uint64) (cp *exprjit.CompiledPipeline, cached bool, err error) {
	vrs1PipelineMu.RLock()
	cp = vrs1PipelineCache[fp]
	vrs1PipelineMu.RUnlock()
	if cp != nil {
		return cp, true, nil
	}
	cp, err = exprjit.CompilePipeline(getVRS1JITCache(), spec)
	if err != nil {
		return nil, false, err
	}
	vrs1PipelineMu.Lock()
	if existing := vrs1PipelineCache[fp]; existing != nil {
		vrs1PipelineMu.Unlock()
		cp.Release()
		return existing, true, nil
	}
	if len(vrs1PipelineCache) < vrs1PipelineCacheMax {
		vrs1PipelineCache[fp] = cp
		cached = true
	}
	vrs1PipelineMu.Unlock()
	return cp, cached, nil
}

// lookupVRS1PipelineFast checks the immutable cache with zero spec slice allocs.
func lookupVRS1PipelineFast(fp uint64) *exprjit.CompiledPipeline {
	vrs1PipelineMu.RLock()
	cp := vrs1PipelineCache[fp]
	vrs1PipelineMu.RUnlock()
	return cp
}

// ExecVRS1ColViewPipeline runs a verified exprjit.CompiledPipeline directly over
// an in-memory colview.TableView (zero copies, 0 B/op warm when sc and dst are
// pre-sized). Returns ErrInvalidIR/ErrBounds cleanly for unsupported column kinds.
func ExecVRS1ColViewPipeline(
	view colview.TableView,
	spec exprjit.PipelineSpec,
	sc *exprjit.PipelineScratch,
	dst []byte,
) (exprjit.PipelineResult, error) {
	var out exprjit.PipelineResult
	n := view.Len()
	if n < 0 {
		return out, exprjit.ErrBounds
	}
	if sc == nil {
		sc = getVRS1PipelineScratch()
		defer putVRS1PipelineScratch(sc)
	}
	prog := exprjit.Program{
		Nodes:      spec.Nodes,
		NumCols:    spec.NumCols,
		FilterNode: spec.FilterNode,
		ValueNode:  spec.ValueNode,
		GroupCol:   spec.GroupCol,
		MaxGroups:  spec.MaxGroups,
	}
	fp := vrs1PipelineFingerprint(&prog, spec.Sink, spec.WireCols)
	cp, cached, err := lookupOrCompileVRS1Pipeline(spec, fp)
	if err != nil {
		return out, err
	}
	if !cached {
		defer cp.Release()
	}
	var pCols exprjit.PipelineCols
	pCols.RowCount = n
	for c := range spec.NumCols {
		switch view.Kind(c) {
		case colview.ColInt64:
			sl, ok := view.Int64Slice(c)
			if !ok {
				return out, exprjit.ErrBounds
			}
			pCols.Cols[c] = sl
		case colview.ColFloat64:
			sl, ok := view.Float64Slice(c)
			if !ok {
				return out, exprjit.ErrBounds
			}
			pCols.F64Cols[c] = sl
		default:
			return out, exprjit.ErrInvalidIR
		}
		if nm := view.NullBitmap(c); len(nm) > 0 {
			pCols.ColNulls[c] = nm
		}
	}
	return cp.ExecInto(sc, &pCols, nil, dst)
}

func vrs1EnsurePipeHash(sc *exprjit.PipelineScratch, capSize int) {
	if cap(sc.HashKeys) < capSize {
		sc.HashKeys = make([]int64, capSize)
		sc.HashSums = make([]int64, capSize)
		sc.HashCounts = make([]uint64, capSize)
		return
	}
	sc.HashKeys = sc.HashKeys[:capSize]
	sc.HashSums = sc.HashSums[:capSize]
	sc.HashCounts = sc.HashCounts[:capSize]
	clear(sc.HashCounts)
}

// packVRS1NullsToU64 converts a byte-oriented LSB-first null bitmap into the
// uint64-word LSB-first layout expected by exprjit.EvalInput.ColNulls.
func packVRS1NullsToU64(dst []uint64, nulls []byte, n int) []uint64 {
	if len(nulls) == 0 || n <= 0 {
		return nil
	}
	words := (n + 63) >> 6
	if cap(dst) < words {
		dst = make([]uint64, words)
	} else {
		dst = dst[:words]
	}
	needBytes := (n + 7) >> 3
	if len(nulls) < needBytes {
		return nil
	}
	for w := range words {
		off := w << 3
		if off+8 <= len(nulls) {
			dst[w] = binary.LittleEndian.Uint64(nulls[off : off+8])
		} else {
			var tmp [8]byte
			copy(tmp[:], nulls[off:needBytes])
			dst[w] = binary.LittleEndian.Uint64(tmp[:])
		}
	}
	return dst
}

// ensureCachedWorkCol retrieves an immutable decoded column from vrs1FactColCache
// (keyed by immutable *durable.TableVRS1Index) and caches its packed null bitmap
// and overflow-safety flag on vc. Single-goroutine per prepared statement.
func (vc *stmtVRS1Cache) ensureCachedWorkCol(idx *durable.TableVRS1Index, col int, kind durable.TypedColumnKind) (*vrs1ColBuf, []uint64, bool, error) {
	if vc.jitColsOwner != idx {
		vc.jitFactCache = getOrBuildVRS1FactCache(idx)
		vc.jitColsOwner = idx
		vc.jitWorkMap = vc.jitWorkMap[:0]
		clear(vc.jitWorkCols)
		vc.jitWorkCols = vc.jitWorkCols[:0]
		vc.jitNullWords = vc.jitNullWords[:0]
		vc.jitSafeSum = vc.jitSafeSum[:0]
	}
	for i, c := range vc.jitWorkMap {
		if c == col {
			return vc.jitWorkCols[i], vc.jitNullWords[i], vc.jitSafeSum[i], nil
		}
	}
	cb, err := vc.jitFactCache.getCol(col, kind)
	if err != nil {
		return nil, nil, false, err
	}
	var nullWords []uint64
	if len(cb.nulls) != 0 {
		nullWords = packVRS1NullsToU64(nil, cb.nulls, idx.RowCount)
	}
	safeSum := false
	if (kind == durable.TypedColInt64 || kind == durable.TypedColTimestamp) && len(cb.ints) == idx.RowCount {
		safeSum = vrs1Int64SliceSafeSum(cb.ints)
	}
	vc.jitWorkMap = append(vc.jitWorkMap, col)
	vc.jitWorkCols = append(vc.jitWorkCols, cb)
	vc.jitNullWords = append(vc.jitNullWords, nullWords)
	vc.jitSafeSum = append(vc.jitSafeSum, safeSum)
	return cb, nullWords, safeSum, nil
}

// vrs1Int64SliceSafeSum reports whether the sum of any subset of vals is
// guaranteed never to overflow signed int64.
func vrs1Int64SliceSafeSum(vals []int64) bool {
	if len(vals) == 0 {
		return true
	}
	var maxAbs uint64
	for _, v := range vals {
		var a uint64
		if v < 0 {
			a = uint64(-v)
		} else {
			a = uint64(v)
		}
		if a > maxAbs {
			maxAbs = a
		}
	}
	if maxAbs == 0 {
		return true
	}
	hi, lo := bits.Mul64(maxAbs, uint64(len(vals)))
	return hi == 0 && lo <= math.MaxInt64
}

func vrs1SafeAddI64(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

func vrs1SafeSubI64(a, b int64) (int64, bool) {
	if (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b) {
		return 0, false
	}
	return a - b, true
}

// vrs1CompileFilterDAG compiles eligible int64/float64 WHERE predicates into
// an exprjit SSA DAG using caller-owned node and column-slot buffers.
// Returns filterNode=-1 when there are no active predicates.
func vrs1CompileFilterDAG(
	preds []vrs1BoundPred,
	dstNodes []exprjit.Node,
	colSlots *[exprjit.MaxCols]int,
	slotCount *int,
) (nodes []exprjit.Node, filterNode int, ok bool) {
	nodes = dstNodes[:0]
	addCol := func(col int) (uint8, bool) {
		for s := range *slotCount {
			if colSlots[s] == col {
				return uint8(s), true
			}
		}
		if *slotCount >= exprjit.MaxCols {
			return 0, false
		}
		s := uint8(*slotCount)
		colSlots[*slotCount] = col
		*slotCount++
		return s, true
	}
	filterNode = -1
	for i := range preds {
		bp := &preds[i]
		if bp.skip {
			continue
		}
		if bp.kind != durable.TypedColInt64 && bp.kind != durable.TypedColTimestamp && bp.kind != durable.TypedColFloat64 {
			return nil, -1, false
		}
		isFloat := bp.kind == durable.TypedColFloat64
		if isFloat && (math.IsNaN(bp.f1) || math.IsNaN(bp.f2)) {
			return nil, -1, false
		}
		slot, sOK := addCol(bp.col)
		if !sOK {
			return nil, -1, false
		}
		if len(nodes)+6 > cap(nodes) {
			return nil, -1, false
		}
		var colRef int32
		if isFloat {
			colRef = int32(len(nodes))
			nodes = append(nodes, exprjit.Node{Op: exprjit.OpF64ColRef, Col: slot, A: -1, B: -1, C: -1})
		} else {
			colRef = int32(len(nodes))
			nodes = append(nodes, exprjit.Node{Op: exprjit.OpColRef, Col: slot, A: -1, B: -1, C: -1})
		}
		var pNode int32
		switch bp.exprKind {
		case sqlast.ExprIsNull:
			var op exprjit.Op
			if isFloat {
				if bp.negated {
					op = exprjit.OpF64IsNotNull
				} else {
					op = exprjit.OpF64IsNull
				}
			} else {
				if bp.negated {
					op = exprjit.OpIsNotNull
				} else {
					op = exprjit.OpIsNull
				}
			}
			pNode = int32(len(nodes))
			nodes = append(nodes, exprjit.Node{Op: op, A: colRef, B: -1, C: -1})
		case sqlast.ExprCompare:
			var cNode int32
			var op exprjit.Op
			if isFloat {
				cNode = int32(len(nodes))
				nodes = append(nodes, exprjit.Node{Op: exprjit.OpF64Const, Imm: int64(math.Float64bits(bp.f1)), A: -1, B: -1, C: -1})
				switch bp.op {
				case sqlast.OpEq:
					op = exprjit.OpF64Eq
				case sqlast.OpNe:
					op = exprjit.OpF64Ne
				case sqlast.OpLt:
					op = exprjit.OpF64Lt
				case sqlast.OpLe:
					op = exprjit.OpF64Le
				case sqlast.OpGt:
					op = exprjit.OpF64Gt
				case sqlast.OpGe:
					op = exprjit.OpF64Ge
				default:
					return nil, -1, false
				}
			} else {
				cNode = int32(len(nodes))
				nodes = append(nodes, exprjit.Node{Op: exprjit.OpConstI64, Imm: bp.i1, A: -1, B: -1, C: -1})
				switch bp.op {
				case sqlast.OpEq:
					op = exprjit.OpEq
				case sqlast.OpNe:
					op = exprjit.OpNe
				case sqlast.OpLt:
					op = exprjit.OpLt
				case sqlast.OpLe:
					op = exprjit.OpLe
				case sqlast.OpGt:
					op = exprjit.OpGt
				case sqlast.OpGe:
					op = exprjit.OpGe
				default:
					return nil, -1, false
				}
			}
			pNode = int32(len(nodes))
			nodes = append(nodes, exprjit.Node{Op: op, A: colRef, B: cNode, C: -1})
		case sqlast.ExprBetween:
			var loNode, hiNode int32
			var op exprjit.Op
			if isFloat {
				loNode = int32(len(nodes))
				nodes = append(nodes, exprjit.Node{Op: exprjit.OpF64Const, Imm: int64(math.Float64bits(bp.f1)), A: -1, B: -1, C: -1})
				hiNode = int32(len(nodes))
				nodes = append(nodes, exprjit.Node{Op: exprjit.OpF64Const, Imm: int64(math.Float64bits(bp.f2)), A: -1, B: -1, C: -1})
				op = exprjit.OpF64Between
			} else {
				loNode = int32(len(nodes))
				nodes = append(nodes, exprjit.Node{Op: exprjit.OpConstI64, Imm: bp.i1, A: -1, B: -1, C: -1})
				hiNode = int32(len(nodes))
				nodes = append(nodes, exprjit.Node{Op: exprjit.OpConstI64, Imm: bp.i2, A: -1, B: -1, C: -1})
				op = exprjit.OpBetween
			}
			pNode = int32(len(nodes))
			nodes = append(nodes, exprjit.Node{Op: op, A: colRef, B: loNode, C: hiNode})
			if bp.negated {
				notNode := int32(len(nodes))
				nodes = append(nodes, exprjit.Node{Op: exprjit.OpNot, A: pNode, B: -1, C: -1})
				pNode = notNode
			}
		default:
			return nil, -1, false
		}
		if filterNode < 0 {
			filterNode = int(pNode)
		} else {
			andNode := int32(len(nodes))
			nodes = append(nodes, exprjit.Node{Op: exprjit.OpAnd, A: int32(filterNode), B: pNode, C: -1})
			filterNode = int(andNode)
		}
		if len(nodes) > exprjit.MaxOps-4 {
			return nil, -1, false
		}
	}
	return nodes, filterNode, true
}

func (vc *stmtVRS1Cache) compileAggJIT(p *exprjit.Program) (*exprjit.CompiledProgram, error) {
	fp := p.Fingerprint()
	if vc.jitAggProg != nil && vc.jitAggFP == fp {
		return vc.jitAggProg, nil
	}
	cp, err := getVRS1JITCache().Compile(p)
	if err != nil {
		return nil, err
	}
	vc.jitAggProg = cp
	vc.jitAggFP = fp
	return cp, nil
}

func (vc *stmtVRS1Cache) compileFilterJIT(p *exprjit.Program) (*exprjit.CompiledProgram, error) {
	fp := p.Fingerprint()
	if vc.jitFilterProg != nil && vc.jitFilterFP == fp {
		return vc.jitFilterProg, nil
	}
	cp, err := getVRS1JITCache().Compile(p)
	if err != nil {
		return nil, err
	}
	vc.jitFilterProg = cp
	vc.jitFilterFP = fp
	return cp, nil
}

func (r *vrs1Rows) ensureJITHash(capSize int) {
	if len(r.jitHashKeys) < capSize {
		r.jitHashKeys = make([]int64, capSize)
		r.jitHashSums = make([]int64, capSize)
		r.jitHashCounts = make([]uint64, capSize)
	} else {
		r.jitHashKeys = r.jitHashKeys[:capSize]
		r.jitHashSums = r.jitHashSums[:capSize]
		r.jitHashCounts = r.jitHashCounts[:capSize]
		clear(r.jitHashCounts)
	}
}

// tryExecVRS1AggJIT executes eligible ungrouped aggregates and single-column
// int64 GROUP BY SUM/COUNT/AVG queries through internal/exprjit (ARM64 NEON /
// x86_64 AVX2) directly over cached TableVRS1Index columns.
//
// When delta != nil, the base stripe is JIT-scanned in full and exact O(D)
// delta compensation removes deleted/updated base rows and adds live delta rows
// (falling back cleanly for MIN/MAX or potential int64 overflow).
func (r *vrs1Rows) tryExecVRS1AggJIT(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
	limit int64,
) (bool, error) {
	if vc == nil || hi-lo < vrs1JITMinRows {
		return false, nil
	}
	if !plan.hasGroupBy {
		return r.execVRS1UngroupedAggJIT(vc, idx, delta, plan, preds, activePreds, lo, hi)
	}
	return r.execVRS1GroupByAggJIT(vc, idx, delta, plan, preds, activePreds, lo, hi, limit)
}

func (r *vrs1Rows) execVRS1UngroupedAggJIT(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
) (bool, error) {
	nAgg := len(plan.aggOutputs)
	if nAgg == 0 {
		return false, nil
	}
	hasCountStar := false
	hasMinMax := false
	valCol := -1
	valKind := durable.TypedColumnKind(0)
	for _, ao := range plan.aggOutputs {
		switch ao.agg {
		case sqlast.AggCount:
			if ao.col < 0 {
				hasCountStar = true
				continue
			}
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		case sqlast.AggSum, sqlast.AggAvg:
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		case sqlast.AggMin, sqlast.AggMax:
			if delta != nil {
				// Deleting or replacing a base row could invalidate MIN/MAX.
				return false, nil
			}
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			hasMinMax = true
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		default:
			return false, nil
		}
	}

	// Ensure work columns are loaded from the immutable fact cache.
	var colSlotMap [exprjit.MaxCols]int
	var slotCount int
	findOrAddSlot := func(col int, kind durable.TypedColumnKind) (uint8, *vrs1ColBuf, []uint64, bool, bool) {
		for s := range slotCount {
			if colSlotMap[s] == col {
				cb, nw, safe, err := vc.ensureCachedWorkCol(idx, col, kind)
				if err != nil {
					return 0, nil, nil, false, false
				}
				return uint8(s), cb, nw, safe, true
			}
		}
		if slotCount >= exprjit.MaxCols {
			return 0, nil, nil, false, false
		}
		cb, nw, safe, err := vc.ensureCachedWorkCol(idx, col, kind)
		if err != nil {
			return 0, nil, nil, false, false
		}
		s := uint8(slotCount)
		colSlotMap[slotCount] = col
		slotCount++
		return s, cb, nw, safe, true
	}

	// Compile predicates if present (zero-alloc via fixed arrays on r).
	var in exprjit.EvalInput
	in.RowCount = hi - lo
	nodes := r.jitNodes[:0]
	filterNode := -1
	if activePreds > 0 {
		var ok bool
		nodes, filterNode, ok = vrs1CompileFilterDAG(preds, r.jitNodes[:0], &colSlotMap, &slotCount)
		if !ok {
			return false, nil
		}
		for i := range preds {
			if preds[i].skip {
				continue
			}
			var s uint8
			for k := range slotCount {
				if colSlotMap[k] == preds[i].col {
					s = uint8(k)
					break
				}
			}
			cb, nw, _, err := vc.ensureCachedWorkCol(idx, preds[i].col, preds[i].kind)
			if err != nil {
				return false, nil
			}
			if preds[i].kind == durable.TypedColFloat64 {
				in.F64Cols[s] = cb.floats[lo:hi]
			} else {
				in.Cols[s] = cb.ints[lo:hi]
			}
			if len(nw) != 0 {
				if lo != 0 {
					return false, nil
				}
				in.ColNulls[s] = nw
			}
		}
	}

	var valCB *vrs1ColBuf
	var valNulls []uint64
	var valSafe bool
	var sink exprjit.SinkKind
	valueNode := -1
	if valCol < 0 {
		// Pure COUNT(*) query.
		sink = exprjit.SinkCount
		if len(nodes) == 0 {
			// Ensure program has >= 1 node (VerifyIR requires len(Nodes) >= 1).
			nodes = append(nodes, exprjit.Node{Op: exprjit.OpConstI64, Imm: 1, A: -1, B: -1, C: -1})
		}
	} else {
		var ok bool
		var vSlot uint8
		vSlot, valCB, valNulls, valSafe, ok = findOrAddSlot(valCol, valKind)
		if !ok {
			return false, nil
		}
		if hasCountStar && len(valNulls) != 0 {
			// SinkMinMaxSumCount counts non-NULL value rows, not COUNT(*).
			return false, nil
		}
		if !valSafe {
			return false, nil
		}
		if lo != 0 && len(valNulls) != 0 {
			return false, nil
		}
		in.Cols[vSlot] = valCB.ints[lo:hi]
		if len(valNulls) != 0 {
			in.ColNulls[vSlot] = valNulls
		}
		if len(nodes) >= cap(nodes) {
			return false, nil
		}
		valueNode = len(nodes)
		nodes = append(nodes, exprjit.Node{Op: exprjit.OpColRef, Col: vSlot, A: -1, B: -1, C: -1})
		if hasMinMax {
			sink = exprjit.SinkMinMaxSumCount
		} else {
			sink = exprjit.SinkSumI64
		}
	}

	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    slotCount,
		FilterNode: filterNode,
		ValueNode:  valueNode,
		GroupCol:   -1,
		Sink:       sink,
	}
	var res exprjit.EvalResult
	if sink == exprjit.SinkCount || sink == exprjit.SinkSumI64 {
		pSink := exprjit.PipelineSinkCount
		if sink == exprjit.SinkSumI64 {
			pSink = exprjit.PipelineSinkSumI64
		}
		fp := vrs1PipelineFingerprint(&prog, pSink, nil)
		pipeCP := lookupVRS1PipelineFast(fp)
		cached := true
		if pipeCP == nil {
			spec := exprjit.PipelineSpec{
				NumCols:    slotCount,
				Nodes:      nodes,
				FilterNode: filterNode,
				ValueNode:  valueNode,
				GroupCol:   -1,
				Sink:       pSink,
			}
			var perr error
			pipeCP, cached, perr = lookupOrCompileVRS1Pipeline(spec, fp)
			if perr != nil {
				return false, nil
			}
		}
		if !cached {
			defer pipeCP.Release()
		}
		sc := getVRS1PipelineScratch()
		defer putVRS1PipelineScratch(sc)
		pCols := exprjit.PipelineCols{
			RowCount: in.RowCount,
			Cols:     in.Cols,
			F64Cols:  in.F64Cols,
			ColNulls: in.ColNulls,
		}
		pRes, perr := pipeCP.ExecInto(sc, &pCols, nil, nil)
		if perr != nil {
			return false, nil
		}
		res.Count = pRes.Count
		res.Sum = pRes.SumI64
	} else {
		cp, err := vc.compileAggJIT(&prog)
		if err != nil {
			return false, nil
		}
		if err := cp.Eval(&in, &res); err != nil {
			return false, nil
		}
	}

	sumI64 := res.Sum
	countI64 := int64(res.Count)
	minI64 := res.Min
	maxI64 := res.Max
	hasVal := res.Count > 0 && valCol >= 0

	// Apply exact O(D) delta compensation when buffered writes are pending.
	if delta != nil {
		// Ensure predicate columns point at cached slices for evalPredAt on base rows.
		for i := range preds {
			if preds[i].skip {
				continue
			}
			slot, err := r.loadCachedOrWorkCol(vc, idx, preds[i].col, preds[i].kind)
			if err != nil {
				return false, nil
			}
			preds[i].bufIdx = slot
		}
		subtractBase := func(br int) bool {
			if br < lo || br >= hi {
				return true
			}
			if activePreds > 0 && !r.rowMatches(preds, br) {
				return true
			}
			if valCol < 0 {
				countI64--
				return true
			}
			if len(valCB.nulls) != 0 && (valCB.nulls[br>>3]&(1<<(uint(br)&7))) != 0 {
				return true
			}
			var ok bool
			sumI64, ok = vrs1SafeSubI64(sumI64, valCB.ints[br])
			if !ok {
				return false
			}
			countI64--
			return true
		}
		for _, br := range delta.DeletedBase {
			if !subtractBase(int(br)) {
				return false, nil
			}
		}
		for _, br := range delta.PatchedBase {
			if !subtractBase(int(br)) {
				return false, nil
			}
		}
		for dr := range delta.RowCount {
			if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
				continue
			}
			if lo != 0 || hi != idx.RowCount {
				// Narrowed PK range must also check PK bounds on delta rows.
				if !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
					continue
				}
			}
			if valCol < 0 {
				countI64++
				continue
			}
			if delta.IsNull(valCol, dr) {
				continue
			}
			var ok bool
			sumI64, ok = vrs1SafeAddI64(sumI64, delta.Ints[valCol][dr])
			if !ok {
				return false, nil
			}
			countI64++
		}
		hasVal = countI64 > 0 && valCol >= 0
	}

	r.allocGroup(vrs1GroupKey{})
	for ai, ao := range plan.aggOutputs {
		acc := &r.groupAggs[ai]
		acc.count = countI64
		switch ao.agg {
		case sqlast.AggCount:
			// count already set
		case sqlast.AggSum, sqlast.AggAvg:
			acc.sumI64 = sumI64
			acc.hasVal = hasVal
		case sqlast.AggMin:
			acc.minI64 = minI64
			acc.hasVal = hasVal && res.HasMin
		case sqlast.AggMax:
			acc.maxI64 = maxI64
			acc.hasVal = hasVal && res.HasMin
		}
	}
	r.groupOrder = append(r.groupOrder, 0)
	r.cur, r.end = 0, 1
	return true, nil
}

func (r *vrs1Rows) execVRS1GroupByAggJIT(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
	limit int64,
) (bool, error) {
	if plan.groupKind != durable.TypedColInt64 && plan.groupKind != durable.TypedColTimestamp {
		return false, nil
	}
	if activePreds > 0 {
		// Delegate filtered GROUP BY to the Go loop for now (keeps cache compact).
		return false, nil
	}
	valCol := -1
	valKind := durable.TypedColumnKind(0)
	for _, ao := range plan.aggOutputs {
		switch ao.agg {
		case sqlast.AggNone:
			continue
		case sqlast.AggCount:
			if ao.col < 0 {
				continue
			}
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		case sqlast.AggSum, sqlast.AggAvg:
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		default:
			return false, nil
		}
	}
	if valCol < 0 {
		// Pure GROUP BY COUNT(*) without a SUM/AVG value column.
		return false, nil
	}

	gCB, gNulls, _, err := vc.ensureCachedWorkCol(idx, plan.groupCol, plan.groupKind)
	if err != nil || len(gNulls) != 0 {
		return false, nil
	}
	vCB, vNulls, vSafe, err := vc.ensureCachedWorkCol(idx, valCol, valKind)
	if err != nil || len(vNulls) != 0 || !vSafe {
		return false, nil
	}

	numCols := 2
	vSlot := uint8(1)
	if plan.groupCol == valCol {
		numCols = 1
		vSlot = 0
	}
	nodes := r.jitNodes[:1]
	nodes[0] = exprjit.Node{Op: exprjit.OpColRef, Col: vSlot, A: -1, B: -1, C: -1}
	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    numCols,
		FilterNode: -1,
		ValueNode:  0,
		GroupCol:   0,
		Sink:       exprjit.SinkHashGroupSum,
	}

	fp := vrs1PipelineFingerprint(&prog, exprjit.PipelineSinkHashGroupSum, nil)
	pipeCP := lookupVRS1PipelineFast(fp)
	cached := true
	if pipeCP == nil {
		spec := exprjit.PipelineSpec{
			NumCols:    numCols,
			Nodes:      nodes,
			FilterNode: -1,
			ValueNode:  0,
			GroupCol:   0,
			Sink:       exprjit.PipelineSinkHashGroupSum,
		}
		var perr error
		pipeCP, cached, perr = lookupOrCompileVRS1Pipeline(spec, fp)
		if perr != nil {
			return false, nil
		}
	}
	if !cached {
		defer pipeCP.Release()
	}

	sc := getVRS1PipelineScratch()
	defer putVRS1PipelineScratch(sc)

	hashCap := vrs1JITHashMinCap
	pCols := exprjit.PipelineCols{
		RowCount: hi - lo,
	}
	pCols.Cols[0] = gCB.ints[lo:hi]
	if numCols == 2 {
		pCols.Cols[1] = vCB.ints[lo:hi]
	}

	for {
		vrs1EnsurePipeHash(sc, hashCap)
		pRes, perr := pipeCP.ExecInto(sc, &pCols, nil, nil)
		if perr != nil {
			return false, nil
		}
		if !pRes.HashOverflow {
			break
		}
		hashCap *= 2
		if hashCap > vrs1JITHashMaxCap {
			return false, nil
		}
	}

	hashKeys := sc.HashKeys[:hashCap]
	hashSums := sc.HashSums[:hashCap]
	hashCounts := sc.HashCounts[:hashCap]

	// Apply exact O(D) delta compensation directly on the pooled hash table.
	if delta != nil {
		mask := uint64(hashCap - 1)
		subEntry := func(key, val int64) bool {
			slot := exprjit.HashMix64(uint64(key)) & mask
			for range hashCap {
				if hashCounts[slot] == 0 {
					return false
				}
				if hashKeys[slot] == key {
					next, ok := vrs1SafeSubI64(hashSums[slot], val)
					if !ok {
						return false
					}
					hashSums[slot] = next
					hashCounts[slot]--
					return true
				}
				slot = (slot + 1) & mask
			}
			return false
		}
		addEntry := func(key, val int64) bool {
			for {
				slot := exprjit.HashMix64(uint64(key)) & mask
				for range hashCap {
					if hashCounts[slot] == 0 {
						hashKeys[slot] = key
						hashSums[slot] = val
						hashCounts[slot] = 1
						return true
					}
					if hashKeys[slot] == key {
						next, ok := vrs1SafeAddI64(hashSums[slot], val)
						if !ok {
							return false
						}
						hashSums[slot] = next
						hashCounts[slot]++
						return true
					}
					slot = (slot + 1) & mask
				}
				return false
			}
		}
		for _, br := range delta.DeletedBase {
			i := int(br)
			if i >= lo && i < hi {
				if !subEntry(gCB.ints[i], vCB.ints[i]) {
					return false, nil
				}
			}
		}
		for _, br := range delta.PatchedBase {
			i := int(br)
			if i >= lo && i < hi {
				if !subEntry(gCB.ints[i], vCB.ints[i]) {
					return false, nil
				}
			}
		}
		for dr := range delta.RowCount {
			if delta.IsNull(plan.groupCol, dr) || delta.IsNull(valCol, dr) {
				// NULL group or NULL value in delta: fall back to general Go path.
				return false, nil
			}
			if !addEntry(delta.Ints[plan.groupCol][dr], delta.Ints[valCol][dr]) {
				return false, nil
			}
		}
	}

	// Copy active groups (count > 0) into r.groupKeys / r.groupAggs for ordering & output.
	nAgg := len(plan.aggOutputs)
	for slot := range hashCap {
		cnt := hashCounts[slot]
		if cnt == 0 {
			continue
		}
		gi := r.allocGroup(vrs1GroupKey{i64: hashKeys[slot]})
		base := gi * nAgg
		s := hashSums[slot]
		c := int64(cnt)
		for ai := range nAgg {
			agg := plan.aggOutputs[ai].agg
			if agg == sqlast.AggNone {
				continue
			}
			acc := &r.groupAggs[base+ai]
			acc.count = c
			if agg == sqlast.AggSum || agg == sqlast.AggAvg {
				acc.sumI64 = s
				acc.hasVal = true
			}
		}
	}
	r.finishAggOrder(plan, limit)
	return true, nil
}

// tryExecVRS1FilterJIT evaluates eligible int64/float64 WHERE predicates via
// internal/exprjit SinkFilterIndices over cached TableVRS1Index columns.
func (r *vrs1Rows) tryExecVRS1FilterJIT(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	preds []vrs1BoundPred,
	lo, hi int,
) ([]int, bool, error) {
	if vc == nil || delta != nil || hi-lo < vrs1JITMinRows {
		return nil, false, nil
	}
	if lo != 0 {
		for _, nw := range vc.jitNullWords {
			if len(nw) != 0 {
				return nil, false, nil
			}
		}
	}
	var colSlotMap [exprjit.MaxCols]int
	var slotCount int
	nodes, filterNode, ok := vrs1CompileFilterDAG(preds, r.jitNodes[:0], &colSlotMap, &slotCount)
	if !ok || filterNode < 0 || slotCount > exprjit.MaxCols {
		return nil, false, nil
	}
	var in exprjit.EvalInput
	in.RowCount = hi - lo
	in.RowBase = lo
	for i := range preds {
		if preds[i].skip {
			continue
		}
		var s uint8
		for k := range slotCount {
			if colSlotMap[k] == preds[i].col {
				s = uint8(k)
				break
			}
		}
		cb, nw, _, err := vc.ensureCachedWorkCol(idx, preds[i].col, preds[i].kind)
		if err != nil {
			return nil, false, nil
		}
		if len(nw) != 0 && lo != 0 {
			return nil, false, nil
		}
		if preds[i].kind == durable.TypedColFloat64 {
			in.F64Cols[s] = cb.floats[lo:hi]
		} else {
			in.Cols[s] = cb.ints[lo:hi]
		}
		if len(nw) != 0 {
			in.ColNulls[s] = nw
		}
	}
	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    slotCount,
		FilterNode: filterNode,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkFilterIndices,
	}
	cp, err := vc.compileFilterJIT(&prog)
	if err != nil {
		return nil, false, nil
	}
	if cap(r.jitOutIdx) < in.RowCount {
		r.jitOutIdx = make([]uint32, in.RowCount)
	} else {
		r.jitOutIdx = r.jitOutIdx[:in.RowCount]
	}
	in.OutIndices = r.jitOutIdx
	var res exprjit.EvalResult
	if err := cp.Eval(&in, &res); err != nil {
		return nil, false, nil
	}
	rows := r.rowList[:0]
	n := int(res.Count)
	if cap(rows) < n {
		rows = make([]int, n)
	} else {
		rows = rows[:n]
	}
	for i := range n {
		rows[i] = int(r.jitOutIdx[i])
	}
	return rows, true, nil
}

func (r *vrs1Rows) loadCachedOrWorkCol(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, col int, kind durable.TypedColumnKind) (int, error) {
	for i, existing := range r.workMap {
		if existing == col {
			return i, nil
		}
	}
	if vc != nil {
		if cb, _, _, err := vc.ensureCachedWorkCol(idx, col, kind); err == nil && cb != nil {
			slot := len(r.workMap)
			r.workMap = append(r.workMap, col)
			if cap(r.workCols) <= slot {
				r.workCols = append(r.workCols, *cb)
			} else {
				r.workCols = r.workCols[:slot+1]
				r.workCols[slot] = *cb
			}
			if slot < 64 {
				r.workBorrowedMask |= 1 << uint(slot)
			}
			r.workFromCache = true
			return slot, nil
		}
	}
	return r.loadWorkCol(idx, col, kind)
}

func vrs1DeltaRowMatches(delta *durable.VRS1DeltaOverlay, preds []vrs1BoundPred, dr int) bool {
	for i := range preds {
		bp := &preds[i]
		if bp.skip {
			continue
		}
		isNull := delta.IsNull(bp.col, dr)
		if bp.exprKind == sqlast.ExprIsNull {
			if bp.negated {
				if isNull {
					return false
				}
			} else {
				if !isNull {
					return false
				}
			}
			continue
		}
		if isNull {
			return false
		}
		if !vrs1EvalDeltaPredVal(bp, delta, dr) {
			return false
		}
	}
	return true
}

func vrs1DeltaRowInPKRange(delta *durable.VRS1DeltaOverlay, dr int, idx *durable.TableVRS1Index, preds []vrs1BoundPred) bool {
	if idx.PKCol < 0 {
		return true
	}
	pk := delta.PKVals[dr]
	for i := range preds {
		bp := &preds[i]
		if bp.col != idx.PKCol || bp.negated {
			continue
		}
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				if pk != bp.i1 {
					return false
				}
			case sqlast.OpGe:
				if pk < bp.i1 {
					return false
				}
			case sqlast.OpGt:
				if pk <= bp.i1 {
					return false
				}
			case sqlast.OpLe:
				if pk > bp.i1 {
					return false
				}
			case sqlast.OpLt:
				if pk >= bp.i1 {
					return false
				}
			}
		case sqlast.ExprBetween:
			if pk < bp.i1 || pk > bp.i2 {
				return false
			}
		}
	}
	return true
}

func vrs1EvalDeltaPredVal(bp *vrs1BoundPred, delta *durable.VRS1DeltaOverlay, dr int) bool {
	switch bp.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v := delta.Ints[bp.col][dr]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.i1
			case sqlast.OpNe:
				return v != bp.i1
			case sqlast.OpLt:
				return v < bp.i1
			case sqlast.OpLe:
				return v <= bp.i1
			case sqlast.OpGt:
				return v > bp.i1
			case sqlast.OpGe:
				return v >= bp.i1
			}
		case sqlast.ExprBetween:
			in := v >= bp.i1 && v <= bp.i2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.iList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColFloat64:
		v := delta.Floats[bp.col][dr]
		if math.IsNaN(v) {
			return false
		}
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.f1
			case sqlast.OpNe:
				return v != bp.f1
			case sqlast.OpLt:
				return v < bp.f1
			case sqlast.OpLe:
				return v <= bp.f1
			case sqlast.OpGt:
				return v > bp.f1
			case sqlast.OpGe:
				return v >= bp.f1
			}
		case sqlast.ExprBetween:
			in := v >= bp.f1 && v <= bp.f2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.fList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColBool:
		v := delta.Bools[bp.col][dr]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			if bp.op == sqlast.OpEq {
				return v == bp.b1
			}
			return v != bp.b1
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.bList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColText:
		raw := delta.Texts[bp.col][dr]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return string(raw) == bp.s1
			case sqlast.OpNe:
				return string(raw) != bp.s1
			case sqlast.OpLt:
				return string(raw) < bp.s1
			case sqlast.OpLe:
				return string(raw) <= bp.s1
			case sqlast.OpGt:
				return string(raw) > bp.s1
			case sqlast.OpGe:
				return string(raw) >= bp.s1
			}
		case sqlast.ExprBetween:
			in := string(raw) >= bp.s1 && string(raw) <= bp.s2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.sList {
				if string(raw) == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	}
	return false
}

func (r *vrs1Rows) preparePointDelta(delta *durable.VRS1DeltaOverlay, dIdx int) error {
	r.isPoint = true
	n := len(r.plan.projCols)
	if cap(r.pointTxt) < n {
		r.pointTxt = make([][]byte, n)
		r.pointInt = make([]int64, n)
		r.pointNul = make([]bool, n)
		r.pointFlt = make([]float64, n)
		r.pointBol = make([]bool, n)
	} else {
		r.pointTxt = r.pointTxt[:n]
		r.pointInt = r.pointInt[:n]
		r.pointNul = r.pointNul[:n]
		r.pointFlt = r.pointFlt[:n]
		r.pointBol = r.pointBol[:n]
	}
	r.pointFromCache = true // clear borrowed delta byte slices on close
	for i, col := range r.plan.projCols {
		if delta.IsNull(col, dIdx) {
			r.pointNul[i] = true
			continue
		}
		r.pointNul[i] = false
		switch r.plan.colKinds[i] {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			r.pointInt[i] = delta.Ints[col][dIdx]
		case durable.TypedColFloat64:
			r.pointFlt[i] = delta.Floats[col][dIdx]
		case durable.TypedColBool:
			r.pointBol[i] = delta.Bools[col][dIdx]
		case durable.TypedColText:
			r.pointTxt[i] = delta.Texts[col][dIdx]
		default:
			return durable.ErrTableVRS1Schema
		}
	}
	return nil
}

func (r *vrs1Rows) prepareRangeDelta(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	lo, hi int,
	loVal, hiVal int64,
	desc bool,
) error {
	type pkTagged struct {
		pk  int64
		tag int
	}
	items := make([]pkTagged, 0, (hi-lo)+delta.RowCount)
	for row := lo; row < hi; row++ {
		if _, st := delta.LookupBasePatch(row); st != durable.VRS1PatchNone {
			continue
		}
		pk, _, err := idx.ReadRowInt64(idx.PKCol, row)
		if err != nil {
			return err
		}
		items = append(items, pkTagged{pk: pk, tag: row})
	}
	for dr := range delta.RowCount {
		pk := delta.PKVals[dr]
		if pk >= loVal && pk <= hiVal {
			items = append(items, pkTagged{pk: pk, tag: idx.RowCount + dr})
		}
	}
	if len(items) == 0 {
		r.cur, r.end = 0, 0
		return nil
	}
	if desc {
		for i := 1; i < len(items); i++ {
			cur := items[i]
			j := i - 1
			for j >= 0 && items[j].pk < cur.pk {
				items[j+1] = items[j]
				j--
			}
			items[j+1] = cur
		}
	} else {
		for i := 1; i < len(items); i++ {
			cur := items[i]
			j := i - 1
			for j >= 0 && items[j].pk > cur.pk {
				items[j+1] = items[j]
				j--
			}
			items[j+1] = cur
		}
	}
	rows := r.rowList[:0]
	for _, it := range items {
		rows = append(rows, it.tag)
	}
	r.rowList = rows
	return r.prepareTaggedRowOutput(idx, delta, r.plan, rows)
}

func (r *vrs1Rows) prepareScanDelta(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	hasLimit bool,
	limit int64,
) error {
	if hasLimit && limit == 0 {
		r.cur, r.end = 0, 0
		return nil
	}
	rows := r.rowList[:0]
	for row := range idx.RowCount {
		if _, st := delta.LookupBasePatch(row); st != durable.VRS1PatchNone {
			continue
		}
		rows = append(rows, row)
		if hasLimit && int64(len(rows)) >= limit {
			break
		}
	}
	if !hasLimit || int64(len(rows)) < limit {
		for dr := range delta.RowCount {
			rows = append(rows, idx.RowCount+dr)
			if hasLimit && int64(len(rows)) >= limit {
				break
			}
		}
	}
	r.rowList = rows
	if len(rows) == 0 {
		r.cur, r.end = 0, 0
		return nil
	}
	return r.prepareTaggedRowOutput(idx, delta, r.plan, rows)
}

func (r *vrs1Rows) prepareTaggedRowOutput(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	tags []int,
) error {
	nRows := len(tags)
	nCols := len(plan.projCols)
	if cap(r.cols) < nCols {
		r.cols = make([]vrs1ColBuf, nCols)
	} else {
		r.cols = r.cols[:nCols]
	}
	baseCount := idx.RowCount
	nb := (nRows + 7) / 8
	for i, col := range plan.projCols {
		kind := plan.colKinds[i]
		var baseCB vrs1ColBuf
		var err error
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			baseCB.ints, baseCB.nulls, err = idx.ProjectInt64ColumnInto(nil, nil, col)
		case durable.TypedColFloat64:
			baseCB.floats, baseCB.nulls, err = idx.ProjectFloat64ColumnInto(nil, nil, col, &r.scratch)
		case durable.TypedColBool:
			baseCB.bools, baseCB.nulls, err = idx.ProjectBoolColumnInto(nil, nil, col)
		case durable.TypedColText:
			baseCB.tBytes, baseCB.tSpans, baseCB.nulls, err = idx.ProjectTextColumnInto(nil, nil, nil, col, &r.scratch)
		default:
			return durable.ErrTableVRS1Schema
		}
		if err != nil {
			return err
		}

		dst := vrs1ColBuf{kind: kind}
		var nullBuf []byte
		hasNull := false
		markNull := func(pos int) {
			if nullBuf == nil {
				nullBuf = make([]byte, nb)
			}
			nullBuf[pos>>3] |= 1 << (uint(pos) & 7)
			hasNull = true
		}
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			vals := make([]int64, nRows)
			for pos, tag := range tags {
				if tag >= baseCount {
					dr := tag - baseCount
					if delta.IsNull(col, dr) {
						markNull(pos)
					} else {
						vals[pos] = delta.Ints[col][dr]
					}
				} else if len(baseCB.nulls) != 0 && (baseCB.nulls[tag>>3]&(1<<(uint(tag)&7))) != 0 {
					markNull(pos)
				} else {
					vals[pos] = baseCB.ints[tag]
				}
			}
			dst.ints = vals
		case durable.TypedColFloat64:
			vals := make([]float64, nRows)
			for pos, tag := range tags {
				if tag >= baseCount {
					dr := tag - baseCount
					if delta.IsNull(col, dr) {
						markNull(pos)
					} else {
						vals[pos] = delta.Floats[col][dr]
					}
				} else if len(baseCB.nulls) != 0 && (baseCB.nulls[tag>>3]&(1<<(uint(tag)&7))) != 0 {
					markNull(pos)
				} else {
					vals[pos] = baseCB.floats[tag]
				}
			}
			dst.floats = vals
		case durable.TypedColBool:
			vals := make([]bool, nRows)
			for pos, tag := range tags {
				if tag >= baseCount {
					dr := tag - baseCount
					if delta.IsNull(col, dr) {
						markNull(pos)
					} else {
						vals[pos] = delta.Bools[col][dr]
					}
				} else if len(baseCB.nulls) != 0 && (baseCB.nulls[tag>>3]&(1<<(uint(tag)&7))) != 0 {
					markNull(pos)
				} else {
					vals[pos] = baseCB.bools[tag]
				}
			}
			dst.bools = vals
		case durable.TypedColText:
			spans := make([][]byte, nRows)
			var arena []byte
			type sp struct{ off, n int }
			offs := make([]sp, nRows)
			for pos, tag := range tags {
				var raw []byte
				if tag >= baseCount {
					dr := tag - baseCount
					if delta.IsNull(col, dr) {
						markNull(pos)
						continue
					}
					raw = delta.Texts[col][dr]
				} else if len(baseCB.nulls) != 0 && (baseCB.nulls[tag>>3]&(1<<(uint(tag)&7))) != 0 {
					markNull(pos)
					continue
				} else {
					raw = baseCB.tSpans[tag]
				}
				offs[pos] = sp{off: len(arena), n: len(raw)}
				arena = append(arena, raw...)
			}
			for pos := range nRows {
				if !hasNull || (nullBuf[pos>>3]&(1<<(uint(pos)&7))) == 0 {
					spans[pos] = arena[offs[pos].off : offs[pos].off+offs[pos].n]
				}
			}
			dst.tBytes = arena
			dst.tSpans = spans
		}
		if hasNull {
			dst.nulls = nullBuf
		}
		r.cols[i] = dst
	}
	r.useRowList = false
	r.reverseSeq = false
	r.lateMat = false
	r.cur = 0
	r.end = nRows
	return nil
}

func vrs1CompareTaggedOrder(
	a, b, baseCount int,
	orderCB *vrs1ColBuf,
	delta *durable.VRS1DeltaOverlay,
	orderCol int,
	desc, nullsFirst bool,
) int {
	aNull := false
	if a >= baseCount {
		aNull = delta.IsNull(orderCol, a-baseCount)
	} else {
		aNull = len(orderCB.nulls) != 0 && (orderCB.nulls[a>>3]&(1<<(uint(a)&7))) != 0
	}
	bNull := false
	if b >= baseCount {
		bNull = delta.IsNull(orderCol, b-baseCount)
	} else {
		bNull = len(orderCB.nulls) != 0 && (orderCB.nulls[b>>3]&(1<<(uint(b)&7))) != 0
	}
	if aNull || bNull {
		if aNull == bNull {
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		}
		if aNull == nullsFirst {
			return -1
		}
		return 1
	}
	var c int
	switch orderCB.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		var va, vb int64
		if a >= baseCount {
			va = delta.Ints[orderCol][a-baseCount]
		} else {
			va = orderCB.ints[a]
		}
		if b >= baseCount {
			vb = delta.Ints[orderCol][b-baseCount]
		} else {
			vb = orderCB.ints[b]
		}
		if va < vb {
			c = -1
		} else if va > vb {
			c = 1
		}
	case durable.TypedColFloat64:
		var va, vb float64
		if a >= baseCount {
			va = delta.Floats[orderCol][a-baseCount]
		} else {
			va = orderCB.floats[a]
		}
		if b >= baseCount {
			vb = delta.Floats[orderCol][b-baseCount]
		} else {
			vb = orderCB.floats[b]
		}
		if va < vb {
			c = -1
		} else if va > vb {
			c = 1
		}
	case durable.TypedColBool:
		var va, vb bool
		if a >= baseCount {
			va = delta.Bools[orderCol][a-baseCount]
		} else {
			va = orderCB.bools[a]
		}
		if b >= baseCount {
			vb = delta.Bools[orderCol][b-baseCount]
		} else {
			vb = orderCB.bools[b]
		}
		if va != vb {
			if !va {
				c = -1
			} else {
				c = 1
			}
		}
	case durable.TypedColText:
		var va, vb []byte
		if a >= baseCount {
			va = delta.Texts[orderCol][a-baseCount]
		} else {
			va = orderCB.tSpans[a]
		}
		if b >= baseCount {
			vb = delta.Texts[orderCol][b-baseCount]
		} else {
			vb = orderCB.tSpans[b]
		}
		sa, sb := string(va), string(vb)
		if sa < sb {
			c = -1
		} else if sa > sb {
			c = 1
		}
	}
	if c != 0 {
		if desc {
			return -c
		}
		return c
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func (r *vrs1Rows) foldDeltaAggRows(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
) error {
	for dr := range delta.RowCount {
		if (lo != 0 || hi != idx.RowCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
			continue
		}
		if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
			continue
		}
		gi := 0
		if plan.hasGroupBy {
			var key vrs1GroupKey
			var rawGroupText []byte
			if delta.IsNull(plan.groupCol, dr) {
				key.isNull = true
			} else {
				switch plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					key.i64 = delta.Ints[plan.groupCol][dr]
				case durable.TypedColFloat64:
					v := delta.Floats[plan.groupCol][dr]
					if math.IsNaN(v) {
						return durable.ErrTableVRS1Schema
					}
					if v == 0 {
						v = 0
					}
					key.f64 = v
				case durable.TypedColBool:
					key.bol = delta.Bools[plan.groupCol][dr]
				case durable.TypedColText:
					rawGroupText = delta.Texts[plan.groupCol][dr]
				}
			}
			gi = r.ensureGroup(key, plan.groupKind, rawGroupText)
		}
		base := gi * r.numAggOutputs
		for ai, ao := range plan.aggOutputs {
			if ao.agg == sqlast.AggNone {
				continue
			}
			acc := &r.groupAggs[base+ai]
			if ao.agg == sqlast.AggCount && ao.col < 0 {
				acc.count++
				continue
			}
			if delta.IsNull(ao.col, dr) {
				continue
			}
			acc.count++
			switch ao.agg {
			case sqlast.AggCount:
			case sqlast.AggSum, sqlast.AggAvg:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					next, ok := vrs1SafeAddI64(acc.sumI64, delta.Ints[ao.col][dr])
					if !ok {
						return durable.ErrTableVRS1Schema
					}
					acc.sumI64 = next
					acc.hasVal = true
				} else {
					acc.sumF64 += delta.Floats[ao.col][dr]
					acc.hasVal = true
				}
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v := delta.Ints[ao.col][dr]
					if !acc.hasVal || v < acc.minI64 {
						acc.minI64 = v
						acc.hasVal = true
					}
				case durable.TypedColFloat64:
					v := delta.Floats[ao.col][dr]
					if !acc.hasVal || v < acc.minF64 {
						acc.minF64 = v
						acc.hasVal = true
					}
				case durable.TypedColBool:
					v := delta.Bools[ao.col][dr]
					if !acc.hasVal || (!v && acc.minBol) {
						acc.minBol = v
						acc.hasVal = true
					}
				case durable.TypedColText:
					raw := delta.Texts[ao.col][dr]
					if !acc.hasVal || string(raw) < string(r.groupTextArena[acc.minOff:acc.minOff+acc.minLen]) {
						acc.minOff = uint32(len(r.groupTextArena))
						acc.minLen = uint32(len(raw))
						r.groupTextArena = append(r.groupTextArena, raw...)
						acc.hasVal = true
					}
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v := delta.Ints[ao.col][dr]
					if !acc.hasVal || v > acc.maxI64 {
						acc.maxI64 = v
						acc.hasVal = true
					}
				case durable.TypedColFloat64:
					v := delta.Floats[ao.col][dr]
					if !acc.hasVal || v > acc.maxF64 {
						acc.maxF64 = v
						acc.hasVal = true
					}
				case durable.TypedColBool:
					v := delta.Bools[ao.col][dr]
					if !acc.hasVal || (v && !acc.maxBol) {
						acc.maxBol = v
						acc.hasVal = true
					}
				case durable.TypedColText:
					raw := delta.Texts[ao.col][dr]
					if !acc.hasVal || string(raw) > string(r.groupTextArena[acc.maxOff:acc.maxOff+acc.maxLen]) {
						acc.maxOff = uint32(len(r.groupTextArena))
						acc.maxLen = uint32(len(raw))
						r.groupTextArena = append(r.groupTextArena, raw...)
						acc.hasVal = true
					}
				}
			}
		}
	}
	return nil
}
