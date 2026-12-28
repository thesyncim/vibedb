package driver

import (
	"encoding/binary"
	"math"
	"math/bits"
	"sync"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/memlife"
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
	vrs1PipelineCache [512]struct {
		fp uint64
		cp *exprjit.CompiledPipeline
	}
	vrs1PipelineCount int

	vrs1PipelineScratchPool = memlife.NewPool[exprjit.PipelineScratch](func() *exprjit.PipelineScratch {
		return exprjit.NewPipelineScratch(vrs1JITHashMinCap, 0)
	}, func(sc *exprjit.PipelineScratch) bool {
		sc.EvalIn = exprjit.EvalInput{}
		sc.EvalRes = exprjit.EvalResult{}
		return max(cap(sc.HashKeys), cap(sc.HashSums), cap(sc.HashCounts), cap(sc.TopKIdx), cap(sc.TopKScore), cap(sc.Indices)) <= vrs1JITHashMaxCap
	})
)

func getVRS1JITCache() *exprjit.CodeCache {
	vrs1JITCacheOnce.Do(func() {
		vrs1JITCache = exprjit.NewCodeCache(vrs1JITCodeCacheBytes)
	})
	return vrs1JITCache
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
	if existing := lookupVRS1PipelineFast(fp); existing != nil {
		return existing, true, nil
	}
	cp, err = exprjit.CompilePipeline(getVRS1JITCache(), spec)
	if err != nil {
		return nil, false, err
	}
	const mask = len(vrs1PipelineCache) - 1
	idx := int(driverMix64(fp)) & mask
	vrs1PipelineMu.Lock()
	for {
		slot := &vrs1PipelineCache[idx]
		if slot.cp == nil {
			if vrs1PipelineCount < vrs1PipelineCacheMax {
				slot.fp = fp
				slot.cp = cp
				vrs1PipelineCount++
				cached = true
			}
			break
		}
		if slot.fp == fp {
			existing := slot.cp
			vrs1PipelineMu.Unlock()
			cp.Release()
			return existing, true, nil
		}
		idx = (idx + 1) & mask
	}
	vrs1PipelineMu.Unlock()
	return cp, cached, nil
}

// lookupVRS1PipelineFast checks the immutable cache with zero spec slice allocs.
func lookupVRS1PipelineFast(fp uint64) *exprjit.CompiledPipeline {
	const mask = len(vrs1PipelineCache) - 1
	idx := int(driverMix64(fp)) & mask
	vrs1PipelineMu.RLock()
	var cp *exprjit.CompiledPipeline
	for {
		slot := vrs1PipelineCache[idx]
		if slot.cp == nil {
			break
		}
		if slot.fp == fp {
			cp = slot.cp
			break
		}
		idx = (idx + 1) & mask
	}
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
		sc = vrs1PipelineScratchPool.Get()
		defer vrs1PipelineScratchPool.Put(sc)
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
			return &vc.jitWorkCols[i], vc.jitNullWords[i], vc.jitSafeSum[i], nil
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
	slot := len(vc.jitWorkCols)
	vc.jitWorkMap = append(vc.jitWorkMap, col)
	vc.jitWorkCols = append(vc.jitWorkCols, *cb)
	vc.jitNullWords = append(vc.jitNullWords, nullWords)
	vc.jitSafeSum = append(vc.jitSafeSum, safeSum)
	return &vc.jitWorkCols[slot], nullWords, safeSum, nil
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
