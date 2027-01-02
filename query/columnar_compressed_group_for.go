package query

import (
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	denseFORGroupMaxBW         = 8
	denseFORGroupMaxSlots      = 1 << denseFORGroupMaxBW
	denseFORGroupMaxAggs       = 8
	denseFORGroupChunk         = columnbatch.MaxBatchRows
	compressedGroupInitHashCap = 512
	compressedGroupMaxHashCap  = 1 << 20
)

type denseFORGroupScratch struct {
	grp  [denseFORGroupChunk]int64
	vals [denseFORGroupMaxAggs][denseFORGroupChunk]int64
}

var denseFORGroupPool = memlife.NewPool(
	func() *denseFORGroupScratch { return &denseFORGroupScratch{} },
	func(*denseFORGroupScratch) bool { return true },
)

type denseFORValCol struct {
	phys       int
	typ        columnbatch.ColType
	base       int64
	bw         uint8
	fac        uint8
	scale      float64
	packed     []byte
	needSum    bool
	needMinMax bool
}

type denseFORPlanAgg struct {
	planIdx int
	kind    aggKind
	valIdx  int
}

func unpackGroupFORChunk(dst []int64, gv columnbatch.RawFORView, start, n int, base int64) bool {
	bw := int(gv.BitWidth)
	if bw == 0 {
		if base == 0 {
			clear(dst[:n])
		} else {
			for i := range n {
				dst[i] = base
			}
		}
		return true
	}
	gOff := (start * bw) >> 3
	gLen := (n*bw + 7) >> 3
	if gOff+gLen > len(gv.Packed) {
		return false
	}
	columnbatch.UnpackFORInt64(dst[:n], gv.Packed[gOff:gOff+gLen], base, bw)
	return true
}

func validateDenseFORCountCol(vs *columnbatch.VerifiedStripe, phys int) bool {
	switch vs.ColType(phys) {
	case columnbatch.TypeInt64:
		fv, ok := vs.RawFORCol(phys)
		return ok && !fv.HasNulls && !fv.AllNull
	case columnbatch.TypeFloat64:
		av, ok := vs.RawALPCol(phys)
		return ok && !av.HasNulls && !av.AllNull
	default:
		return false
	}
}

func resolveDenseFORValCol(vs *columnbatch.VerifiedStripe, phys, blockRows int) (denseFORValCol, bool) {
	ct := vs.ColType(phys)
	vc := denseFORValCol{phys: phys, typ: ct}
	switch ct {
	case columnbatch.TypeInt64:
		fv, ok := vs.RawFORCol(phys)
		if !ok || fv.HasNulls || fv.AllNull || !forRangeSafeSum(fv.Base, fv.BitWidth, blockRows) {
			return denseFORValCol{}, false
		}
		vc.base, vc.bw, vc.packed = fv.Base, fv.BitWidth, fv.Packed
		return vc, true
	case columnbatch.TypeFloat64:
		av, ok := vs.RawALPCol(phys)
		if !ok || av.HasNulls || av.AllNull || av.Exp != 0 || av.ExcCount != 0 ||
			!alpRangeSafeInt53Sum(av.Base, av.BitWidth, av.Fac, blockRows) {
			return denseFORValCol{}, false
		}
		vc.base, vc.bw, vc.fac, vc.scale, vc.packed = av.Base, av.BitWidth, av.Fac, av.Scale, av.Packed
		return vc, true
	default:
		return denseFORValCol{}, false
	}
}

func collectDenseFORGroupAggs(
	p *plan,
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	projCols []int,
	uniqueVals []denseFORValCol,
	planAggs []denseFORPlanAgg,
) (nVals, nPlanAggs int, ok bool) {
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.value != p.groupCols[0] {
				return 0, 0, false
			}
		case aggCount:
			if pc.value >= 0 {
				vSlot := sc.valToBatch[pc.value]
				if vSlot < 0 || vSlot >= len(projCols) || !validateDenseFORCountCol(vs, projCols[vSlot]) {
					return 0, 0, false
				}
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return 0, 0, false
			}
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return 0, 0, false
			}
			phys := projCols[vSlot]
			vi := -1
			for j := range nVals {
				if uniqueVals[j].phys == phys {
					vi = j
					break
				}
			}
			if vi < 0 {
				vc, vok := resolveDenseFORValCol(vs, phys, blockRows)
				if !vok {
					return 0, 0, false
				}
				vi = nVals
				uniqueVals[nVals] = vc
				nVals++
			}
			if pc.agg == aggSum || pc.agg == aggAvg {
				uniqueVals[vi].needSum = true
			} else {
				uniqueVals[vi].needMinMax = true
			}
			planAggs[nPlanAggs] = denseFORPlanAgg{planIdx: ci, kind: pc.agg, valIdx: vi}
			nPlanAggs++
		default:
			return 0, 0, false
		}
	}
	return nVals, nPlanAggs, true
}

func checkDenseFORGroupMerge(
	grpBase int64,
	numSlots int,
	counts *[denseFORGroupMaxSlots]int64,
	sums *[denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64,
	uniqueVals []denseFORValCol,
	planAggs []denseFORPlanAgg,
	ww *fileColumnarWorker,
) bool {
	for g := range numSlots {
		cnt := counts[g]
		if cnt == 0 {
			continue
		}
		ei := ww.groups.findInt64(grpBase + int64(g))
		for ai := range planAggs {
			pa := &planAggs[ai]
			if pa.kind != aggSum && pa.kind != aggAvg {
				continue
			}
			vc := &uniqueVals[pa.valIdx]
			sumI64 := sums[pa.valIdx][g] + cnt*vc.base
			if vc.typ == columnbatch.TypeFloat64 {
				sumF := float64(sumI64) * vc.scale
				if math.IsInf(sumF, 0) {
					return false
				}
				if ei >= 0 {
					st := &ww.groups.aggs[ww.groups.entries[ei].aggStart+pa.planIdx]
					if _, ok := checkedAddFloat64(st.sumF64, sumF); !ok {
						return false
					}
				}
			} else if ei >= 0 {
				st := &ww.groups.aggs[ww.groups.entries[ei].aggStart+pa.planIdx]
				if _, ok := checkedAddInt64(st.sumI64, sumI64); !ok {
					return false
				}
			}
		}
	}
	return true
}

func applyDenseFORGroupMerge(
	p *plan,
	grpBase int64,
	numSlots int,
	counts *[denseFORGroupMaxSlots]int64,
	sums, mins, maxs *[denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64,
	uniqueVals []denseFORValCol,
	planAggs []denseFORPlanAgg,
	ww *fileColumnarWorker,
) {
	for g := range numSlots {
		cnt := counts[g]
		if cnt == 0 {
			continue
		}
		ei := ww.groups.findOrInsertInt64(grpBase+int64(g), columnbatch.TypeInt64, 0, p.columns)
		aggStart := ww.groups.entries[ei].aggStart
		for ci, pc := range p.columns {
			if pc.agg == aggCount {
				ww.groups.aggs[aggStart+ci].count += cnt
			}
		}
		for ai := range planAggs {
			pa := &planAggs[ai]
			vc := &uniqueVals[pa.valIdx]
			st := &ww.groups.aggs[aggStart+pa.planIdx]
			st.colType = vc.typ
			st.count += cnt
			switch pa.kind {
			case aggSum, aggAvg:
				sumI64 := sums[pa.valIdx][g] + cnt*vc.base
				if vc.typ == columnbatch.TypeFloat64 {
					st.sumF64 += float64(sumI64) * vc.scale
				} else {
					st.sumI64 += sumI64
				}
			case aggMin:
				minI64 := mins[pa.valIdx][g] + vc.base
				if vc.typ == columnbatch.TypeFloat64 {
					minF := float64(minI64) * vc.scale
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, minF, minF)
				} else {
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, minI64, minI64)
				}
			case aggMax:
				maxI64 := maxs[pa.valIdx][g] + vc.base
				if vc.typ == columnbatch.TypeFloat64 {
					maxF := float64(maxI64) * vc.scale
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, maxF, maxF)
				} else {
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, maxI64, maxI64)
				}
			}
		}
	}
}

// tryEvalCompressedDenseFORGroupAgg runs zero-decode compressed GROUP BY
// multi-aggregate JIT (dense SinkGroupMultiAgg or sparse/2-col
// SinkHashGroupMultiAgg) over RawFORCol / exact RawALPCol views of one
// VerifiedStripe, falling back to a compact sel-filtered dense loop when a
// pre-filtered predicate cannot be lowered into the JIT IR.
func (p *plan) tryEvalCompressedDenseFORGroupAgg(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	hasUnhandled bool,
	residual []CompressedPredicate,
	ww *fileColumnarWorker,
) bool {
	if p == nil || !p.grouped || blockRows <= 0 || len(p.columns) == 0 || len(p.columns) > exprjit.MaxAggs {
		return false
	}
	if !hasUnhandled && len(residual) == 0 && hasSel && len(sel) == 0 {
		ww.batches++
		ww.rowsScanned += uint64(blockRows)
		if blockRows > ww.peakRows {
			ww.peakRows = blockRows
		}
		return true
	}
	needWhere := hasUnhandled || len(residual) != 0 || (hasSel && p.where != nil)
	// When scanWideBlocksParallel already produced a selective row list (sel),
	// reuse sel directly instead of re-evaluating the predicate over all rows.
	preferSelDense := !hasUnhandled && len(residual) == 0 && hasSel && len(sel)*2 < blockRows && len(p.groupCols) == 1
	if !preferSelDense && p.tryEvalCompressedGroupMultiAggJIT(sc, vs, blockRows, projCols, needWhere, ww) {
		return true
	}
	if len(p.groupCols) != 1 || hasUnhandled || len(residual) != 0 || len(p.columns) > denseFORGroupMaxAggs {
		return false
	}
	grpBatchSlot := sc.valToBatch[p.groupCols[0]]
	if grpBatchSlot < 0 || grpBatchSlot >= len(projCols) {
		return false
	}
	grpView, gok := vs.RawFORCol(projCols[grpBatchSlot])
	if !gok || grpView.HasNulls || grpView.AllNull || grpView.BitWidth > denseFORGroupMaxBW {
		return false
	}

	var uniqueVals [denseFORGroupMaxAggs]denseFORValCol
	var planAggs [denseFORGroupMaxAggs]denseFORPlanAgg
	nVals, nPlanAggs, ok := collectDenseFORGroupAggs(p, sc, vs, blockRows, projCols, uniqueVals[:], planAggs[:])
	if !ok {
		return false
	}

	numSlots := 1 << grpView.BitWidth
	var counts [denseFORGroupMaxSlots]int64
	var sums [denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64
	var mins [denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64
	var maxs [denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64
	for vi := range nVals {
		if uniqueVals[vi].needMinMax {
			for g := range numSlots {
				mins[vi][g] = math.MaxInt64
				maxs[vi][g] = math.MinInt64
			}
		}
	}

	ds := denseFORGroupPool.Get()
	defer denseFORGroupPool.Put(ds)

	if !accumulateDenseFORChunks(ds, grpView, uniqueVals[:nVals], blockRows, sel, hasSel, &counts, &sums, &mins, &maxs) {
		return false
	}
	if !checkDenseFORGroupMerge(grpView.Base, numSlots, &counts, &sums, uniqueVals[:nVals], planAggs[:nPlanAggs], ww) {
		return false
	}
	applyDenseFORGroupMerge(p, grpView.Base, numSlots, &counts, &sums, &mins, &maxs, uniqueVals[:nVals], planAggs[:nPlanAggs], ww)
	ww.batches++
	ww.rowsScanned += uint64(blockRows)
	if blockRows > ww.peakRows {
		ww.peakRows = blockRows
	}
	return true
}

func accumulateDenseFORChunks(
	ds *denseFORGroupScratch,
	grpView columnbatch.RawFORView,
	uniqueVals []denseFORValCol,
	blockRows int,
	sel []uint32,
	hasSel bool,
	counts *[denseFORGroupMaxSlots]int64,
	sums *[denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64,
	mins *[denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64,
	maxs *[denseFORGroupMaxAggs][denseFORGroupMaxSlots]int64,
) bool {
	nVals := len(uniqueVals)
	si := 0
	for start := 0; start < blockRows; start += denseFORGroupChunk {
		n := min(denseFORGroupChunk, blockRows-start)
		end := start + n
		if hasSel {
			if si >= len(sel) {
				break
			}
			if int(sel[si]) >= end {
				continue
			}
		}
		if !unpackGroupFORChunk(ds.grp[:], grpView, start, n, 0) {
			return false
		}
		for vi := range nVals {
			vc := &uniqueVals[vi]
			vbw := int(vc.bw)
			if vbw == 0 {
				clear(ds.vals[vi][:n])
				continue
			}
			vOff := (start * vbw) >> 3
			vLen := (n*vbw + 7) >> 3
			if vOff+vLen > len(vc.packed) {
				return false
			}
			columnbatch.UnpackFORInt64(ds.vals[vi][:n], vc.packed[vOff:vOff+vLen], 0, vbw)
		}
		grp := ds.grp[:n]
		if !hasSel {
			for r, gv := range grp {
				g := int(gv)
				counts[g]++
				for vi := range nVals {
					v := ds.vals[vi][r]
					if uniqueVals[vi].needSum {
						sums[vi][g] += v
					}
					if uniqueVals[vi].needMinMax {
						if v < mins[vi][g] {
							mins[vi][g] = v
						}
						if v > maxs[vi][g] {
							maxs[vi][g] = v
						}
					}
				}
			}
		} else {
			for si < len(sel) && int(sel[si]) < end {
				r := int(sel[si]) - start
				si++
				g := int(grp[r])
				counts[g]++
				for vi := range nVals {
					v := ds.vals[vi][r]
					if uniqueVals[vi].needSum {
						sums[vi][g] += v
					}
					if uniqueVals[vi].needMinMax {
						if v < mins[vi][g] {
							mins[vi][g] = v
						}
						if v > maxs[vi][g] {
							maxs[vi][g] = v
						}
					}
				}
			}
		}
	}
	return true
}

func (b *compressedGroupBuilder) reset() {
	b.nodes = b.s.nodesBuf[:0]
	b.s.colNodeIdx = vcsdColNodeIdxInit
	b.s.rawColNodeIdx = vcsdColNodeIdxInit
	clear(b.s.in.ParamsI64[:b.s.nI64P])
	clear(b.s.in.ParamsF64[:b.s.nF64P])
	clear(b.s.in.CompressedBase[:b.spec.nCompCols])
	b.s.nI64P, b.s.nF64P = 0, 0
}

func (b *compressedGroupBuilder) push(n exprjit.Node) (int32, bool) {
	if len(b.nodes) >= exprjit.MaxOps {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *compressedGroupBuilder) paramVal(isF64 bool, i64 int64, f64 float64) (int32, bool) {
	slot := max(b.s.nI64P, b.s.nF64P)
	if slot >= exprjit.MaxParams {
		return -1, false
	}
	if isF64 {
		if math.IsNaN(f64) || math.IsInf(f64, 0) {
			return -1, false
		}
		b.s.in.ParamsF64[slot] = f64
		b.s.nF64P = slot + 1
		return b.push(exprjit.ParamF64(slot))
	}
	b.s.in.ParamsI64[slot] = i64
	b.s.nI64P = slot + 1
	return b.push(exprjit.ParamI64(slot))
}

func (b *compressedGroupBuilder) paramLit(isF64 bool, lit scalar) (int32, bool) {
	if lit.kind != kindNumber {
		return -1, false
	}
	if isF64 {
		f, ok := lit.float64OfNumber()
		if !ok {
			return -1, false
		}
		return b.paramVal(true, 0, f)
	}
	if !lit.isInt {
		return -1, false
	}
	return b.paramVal(false, lit.ival, 0)
}

func (b *compressedGroupBuilder) emitColRef(idx int) (int32, bool) {
	if idx < 0 || idx >= b.spec.nCompCols {
		return -1, false
	}
	if b.s.isALP[idx] {
		b.s.in.CompressedBase[idx] = b.s.forBase[idx]
		return b.push(exprjit.ColRefALP(uint8(idx), uint64(b.s.forBW[idx]), 0))
	}
	if b.s.rawColNodeIdx[idx] < 0 {
		b.s.in.CompressedBase[idx] = b.s.forBase[idx]
		return b.push(forOrBitPacked(uint8(idx), uint64(b.s.forBW[idx]), b.s.forBase[idx]))
	}
	ni := b.s.rawColNodeIdx[idx]
	if b.s.forBase[idx] != 0 {
		pn, okP := b.paramVal(false, b.s.forBase[idx], 0)
		if !okP {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAdd, ni, pn))
	}
	return ni, true
}

func (b *compressedGroupBuilder) colRef(vp int) (int32, columnbatch.ColType, bool) {
	if vp < 0 || vp >= len(b.spec.valToBatch) {
		return -1, 0, false
	}
	idx := slices.Index(b.spec.slots[:b.spec.nCompCols], b.spec.valToBatch[vp])
	if idx < 0 {
		return -1, 0, false
	}
	t := b.s.types[idx]
	if t != columnbatch.TypeInt64 && t != columnbatch.TypeFloat64 {
		return -1, 0, false
	}
	if b.s.colNodeIdx[idx] >= 0 {
		return b.s.colNodeIdx[idx], t, true
	}
	ni, ok := b.emitColRef(idx)
	if !ok {
		return -1, 0, false
	}
	b.s.colNodeIdx[idx] = ni
	return ni, t, true
}

func (b *compressedGroupBuilder) lowerCmpLit(vp int, op Op, lit scalar) (int32, bool) {
	if vp >= 0 && vp < len(b.spec.valToBatch) && lit.kind == kindNumber && lit.isInt {
		if idx := slices.Index(b.spec.slots[:b.spec.nCompCols], b.spec.valToBatch[vp]); idx >= 0 &&
			b.s.colNodeIdx[idx] < 0 &&
			b.s.types[idx] == columnbatch.TypeInt64 && !b.s.isALP[idx] && b.s.forBase[idx] != 0 {
			if adj, okSub := checkedSubInt64(lit.ival, b.s.forBase[idx]); okSub {
				if jOp, okOp := exprjitCmpOp(op, false); okOp {
					rn := b.s.rawColNodeIdx[idx]
					if rn < 0 {
						var okR bool
						rn, okR = b.push(exprjit.ColRefBitPacked(uint8(idx), uint64(b.s.forBW[idx])))
						if !okR {
							return -1, false
						}
						b.s.rawColNodeIdx[idx] = rn
					}
					pn, okP := b.paramVal(false, adj, 0)
					if !okP {
						return -1, false
					}
					return b.push(exprjit.Binary(jOp, rn, pn))
				}
			}
		}
	}
	cn, t, ok := b.colRef(vp)
	isF64 := t == columnbatch.TypeFloat64
	jOp, okOp := exprjitCmpOp(op, isF64)
	if !ok || !okOp {
		return -1, false
	}
	pn, ok := b.paramLit(isF64, lit)
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(jOp, cn, pn))
}

func (b *compressedGroupBuilder) lower(w *compiledPredicate) (int32, bool) {
	if w == nil || w.sem != semanticDefault {
		return -1, false
	}
	switch w.kind {
	case predCmp:
		if len(w.kids) != 0 || w.lit.kind == kindString {
			return -1, false
		}
		return b.lowerCmpLit(w.col, w.op, w.lit)
	case predCmpPath:
		ln, lt, ok1 := b.colRef(w.col)
		rn, rt, ok2 := b.colRef(w.slot)
		if !ok1 || !ok2 || lt != rt {
			return -1, false
		}
		jOp, ok := exprjitCmpOp(w.op, lt == columnbatch.TypeFloat64)
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(jOp, ln, rn))
	case predIsNull:
		cn, t, ok := b.colRef(w.col)
		if !ok {
			return -1, false
		}
		op := exprjit.OpIsNull
		if t == columnbatch.TypeFloat64 {
			op = exprjit.OpF64IsNull
		}
		return b.push(exprjit.Unary(op, cn))
	case predIn:
		if len(w.lits) == 0 {
			return -1, false
		}
		cn, t, ok := b.colRef(w.col)
		if !ok {
			return -1, false
		}
		if t == columnbatch.TypeInt64 {
			var minV, maxV int64
			allInt := true
			for i, l := range w.lits {
				if l.kind != kindNumber || !l.isInt {
					allInt = false
					break
				}
				if i == 0 || l.ival < minV {
					minV = l.ival
				}
				if i == 0 || l.ival > maxV {
					maxV = l.ival
				}
			}
			if allInt && uint64(maxV)-uint64(minV) < 64 {
				var mask uint64
				for _, l := range w.lits {
					mask |= 1 << (uint64(l.ival) - uint64(minV))
				}
				return b.push(exprjit.InBitset64(cn, minV, mask))
			}
		}
		if len(w.lits) > 8 {
			return -1, false
		}
		acc := int32(-1)
		for _, l := range w.lits {
			eq, ok := b.lowerCmpLit(w.col, Eq, l)
			if !ok {
				return -1, false
			}
			if acc < 0 {
				acc = eq
			} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
				return -1, false
			}
		}
		return acc, true
	case predNot:
		if len(w.kids) != 1 {
			return -1, false
		}
		if w.kids[0].kind == predIsNull {
			cn, t, ok := b.colRef(w.kids[0].col)
			if !ok {
				return -1, false
			}
			op := exprjit.OpIsNotNull
			if t == columnbatch.TypeFloat64 {
				op = exprjit.OpF64IsNotNull
			}
			return b.push(exprjit.Unary(op, cn))
		}
		sub, ok := b.lower(w.kids[0])
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Unary(exprjit.OpNot, sub))
	case predAnd, predOr:
		if len(w.kids) == 0 {
			return -1, false
		}
		if w.kind == predAnd && len(w.kids) == 2 {
			k0, k1 := w.kids[0], w.kids[1]
			if k0.kind == predCmp && k1.kind == predCmp && k0.col == k1.col {
				if k1.op == Ge && k0.op == Le {
					k0, k1 = k1, k0
				}
				if k0.op == Ge && k1.op == Le {
					cn, t, ok := b.colRef(k0.col)
					isF64 := t == columnbatch.TypeFloat64
					ln, ok1 := b.paramLit(isF64, k0.lit)
					hn, ok2 := b.paramLit(isF64, k1.lit)
					if ok && ok1 && ok2 {
						op := exprjit.OpBetween
						if isF64 {
							op = exprjit.OpF64Between
						}
						return b.push(exprjit.Ternary(op, cn, ln, hn))
					}
				}
			}
		}
		comb := exprjit.OpAnd
		if w.kind == predOr {
			comb = exprjit.OpOr
		}
		acc := int32(-1)
		for _, kid := range w.kids {
			sub, ok := b.lower(kid)
			if !ok {
				return -1, false
			}
			if acc < 0 {
				acc = sub
			} else if acc, ok = b.push(exprjit.Binary(comb, acc, sub)); !ok {
				return -1, false
			}
		}
		return acc, true
	}
	return -1, false
}
