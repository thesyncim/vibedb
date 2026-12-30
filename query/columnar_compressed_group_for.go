package query

import (
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	denseFORGroupMaxBW    = 8
	denseFORGroupMaxSlots = 1 << denseFORGroupMaxBW
	denseFORGroupMaxAggs  = 8
	denseFORGroupChunk    = columnbatch.MaxBatchRows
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

// tryEvalCompressedDenseFORGroupAgg runs a zero-hash dense [<=256] GROUP BY
// directly over RawFORCol / exact RawALPCol views of one VerifiedStripe, then
// merges the <= 256 active slots into ww.groups.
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
	if p == nil || !p.grouped || len(p.groupCols) != 1 || hasUnhandled || len(residual) != 0 {
		return false
	}
	if len(p.columns) == 0 || len(p.columns) > denseFORGroupMaxAggs || blockRows <= 0 {
		return false
	}
	grpBatchSlot := sc.valToBatch[p.groupCols[0]]
	if grpBatchSlot < 0 || grpBatchSlot >= len(projCols) {
		return false
	}
	grpPhys := projCols[grpBatchSlot]
	grpView, gok := vs.RawFORCol(grpPhys)
	if !gok || grpView.HasNulls || grpView.AllNull || grpView.BitWidth > denseFORGroupMaxBW {
		return false
	}

	var uniqueVals [denseFORGroupMaxAggs]denseFORValCol
	var planAggs [denseFORGroupMaxAggs]denseFORPlanAgg
	nVals := 0
	nPlanAggs := 0
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.value != p.groupCols[0] {
				return false
			}
		case aggCount:
			if pc.value >= 0 {
				vSlot := sc.valToBatch[pc.value]
				if vSlot < 0 || vSlot >= len(projCols) {
					return false
				}
				phys := projCols[vSlot]
				ct := vs.ColType(phys)
				switch ct {
				case columnbatch.TypeInt64:
					fv, ok := vs.RawFORCol(phys)
					if !ok || fv.HasNulls || fv.AllNull {
						return false
					}
				case columnbatch.TypeFloat64:
					av, ok := vs.RawALPCol(phys)
					if !ok || av.HasNulls || av.AllNull {
						return false
					}
				default:
					return false
				}
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false
			}
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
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
				ct := vs.ColType(phys)
				vc := denseFORValCol{phys: phys, typ: ct}
				switch ct {
				case columnbatch.TypeInt64:
					fv, ok := vs.RawFORCol(phys)
					if !ok || fv.HasNulls || fv.AllNull || !forRangeSafeSum(fv.Base, fv.BitWidth, blockRows) {
						return false
					}
					vc.base, vc.bw, vc.packed = fv.Base, fv.BitWidth, fv.Packed
				case columnbatch.TypeFloat64:
					av, ok := vs.RawALPCol(phys)
					if !ok || av.HasNulls || av.AllNull || av.Exp != 0 || av.ExcCount != 0 ||
						!alpRangeSafeInt53Sum(av.Base, av.BitWidth, av.Fac, blockRows) {
						return false
					}
					vc.base, vc.bw, vc.fac, vc.scale, vc.packed = av.Base, av.BitWidth, av.Fac, av.Scale, av.Packed
				default:
					return false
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
			return false
		}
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

	// Pre-check overflow and float64 Inf against existing worker groups before mutating ww.groups.
	for g := range numSlots {
		cnt := counts[g]
		if cnt == 0 {
			continue
		}
		key := grpView.Base + int64(g)
		ei := ww.groups.findInt64(key)
		for ai := range nPlanAggs {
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

	// Merge <= 256 active dense slots into ww.groups.
	for g := range numSlots {
		cnt := counts[g]
		if cnt == 0 {
			continue
		}
		key := grpView.Base + int64(g)
		ei := ww.groups.findOrInsertInt64(key, columnbatch.TypeInt64, 0, p.columns)
		aggStart := ww.groups.entries[ei].aggStart
		for ci, pc := range p.columns {
			if pc.agg == aggCount {
				ww.groups.aggs[aggStart+ci].count += cnt
			}
		}
		for ai := range nPlanAggs {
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
					if !st.hasExtreme || minF < st.minF64 {
						st.minF64 = minF
						st.maxF64 = max(st.maxF64, minF)
						if !st.hasExtreme {
							st.maxF64 = minF
						}
						st.hasExtreme = true
					}
				} else {
					if !st.hasExtreme {
						st.minI64, st.maxI64, st.hasExtreme = minI64, minI64, true
					} else if minI64 < st.minI64 {
						st.minI64 = minI64
					}
				}
			case aggMax:
				maxI64 := maxs[pa.valIdx][g] + vc.base
				if vc.typ == columnbatch.TypeFloat64 {
					maxF := float64(maxI64) * vc.scale
					if !st.hasExtreme {
						st.minF64, st.maxF64, st.hasExtreme = maxF, maxF, true
					} else if maxF > st.maxF64 {
						st.maxF64 = maxF
					}
				} else {
					if !st.hasExtreme {
						st.minI64, st.maxI64, st.hasExtreme = maxI64, maxI64, true
					} else if maxI64 > st.maxI64 {
						st.maxI64 = maxI64
					}
				}
			}
		}
	}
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
	grpBW := int(grpView.BitWidth)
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
		if grpBW == 0 {
			clear(ds.grp[:n])
		} else {
			gOff := (start * grpBW) >> 3
			gLen := (n*grpBW + 7) >> 3
			if gOff+gLen > len(grpView.Packed) {
				return false
			}
			columnbatch.UnpackFORInt64(ds.grp[:n], grpView.Packed[gOff:gOff+gLen], 0, grpBW)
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

		if nVals == 1 {
			grp := ds.grp[:n]
			v0 := ds.vals[0][:n]
			_ = v0[n-1]
			sum0 := &sums[0]
			min0 := &mins[0]
			max0 := &maxs[0]
			needMM := uniqueVals[0].needMinMax
			if !hasSel {
				if !needMM {
					for r, gv := range grp {
						g := int(gv)
						counts[g]++
						sum0[g] += v0[r]
					}
				} else {
					for r, gv := range grp {
						g := int(gv)
						v := v0[r]
						counts[g]++
						sum0[g] += v
						if v < min0[g] {
							min0[g] = v
						}
						if v > max0[g] {
							max0[g] = v
						}
					}
				}
			} else {
				if !needMM {
					for si < len(sel) && int(sel[si]) < end {
						r := int(sel[si]) - start
						si++
						g := int(grp[r])
						counts[g]++
						sum0[g] += v0[r]
					}
				} else {
					for si < len(sel) && int(sel[si]) < end {
						r := int(sel[si]) - start
						si++
						g := int(grp[r])
						v := v0[r]
						counts[g]++
						sum0[g] += v
						if v < min0[g] {
							min0[g] = v
						}
						if v > max0[g] {
							max0[g] = v
						}
					}
				}
			}
			continue
		}

		// General path for nVals == 0 (COUNT(*)) or nVals >= 2 distinct value columns.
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
