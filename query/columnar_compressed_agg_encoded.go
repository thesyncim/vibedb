package query

import (
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// tryEvalCompressedDirectScalarAgg evaluates an unfiltered (or already
// compressed-filtered with zero residual) single-row aggregate directly over
// encoded TypeInt64 columns via VerifiedStripe.AggEncodedInt64, caching per
// physical column so SUM/MIN/MAX/AVG/COUNT on the same column scan it once.
// Returns (false, nil) without mutating ww.aggs if any column declines or
// overflows.
func (p *plan) tryEvalCompressedDirectScalarAgg(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	ww *fileColumnarWorker,
) (bool, error) {
	if p == nil || !p.singleRow || len(p.columns) == 0 || len(p.columns) > 16 || blockRows <= 0 {
		return false, nil
	}

	var wantSum [16]bool
	var colPhys [16]int
	var colType [16]columnbatch.ColType
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				colPhys[ci] = -1
				continue
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 || slot >= len(projCols) {
				return false, nil
			}
			phys := projCols[slot]
			ct := vs.ColType(phys)
			if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
				return false, nil
			}
			colPhys[ci] = phys
			colType[ci] = ct
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false, nil
			}
			slot := sc.numToBatch[pc.num]
			if slot < 0 || slot >= len(projCols) {
				return false, nil
			}
			phys := projCols[slot]
			ct := vs.ColType(phys)
			if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
				return false, nil
			}
			colPhys[ci] = phys
			colType[ci] = ct
			if pc.agg == aggSum || pc.agg == aggAvg {
				wantSum[ci] = true
			}
		default:
			return false, nil
		}
	}

	// Deduplicate physical columns and determine whether each needs checked SUM.
	var uniquePhys [16]int
	var uniqueType [16]columnbatch.ColType
	var uniqueWantSum [16]bool
	var uniqueRes [16]columnbatch.EncodedInt64AggResult
	var uniqueF64Res [16]columnbatch.EncodedFloat64AggResult
	nUnique := 0
	for ci := range p.columns {
		phys := colPhys[ci]
		if phys < 0 {
			continue
		}
		ui := -1
		for j := range nUnique {
			if uniquePhys[j] == phys {
				ui = j
				break
			}
		}
		if ui < 0 {
			ui = nUnique
			uniquePhys[ui] = phys
			uniqueType[ui] = colType[ci]
			nUnique++
		}
		if wantSum[ci] {
			uniqueWantSum[ui] = true
		}
	}

	var unpacked uint64
	for ui := range nUnique {
		phys := uniquePhys[ui]
		if uniqueType[ui] == columnbatch.TypeFloat64 {
			if uniqueWantSum[ui] {
				if vs.ColEncoding(phys) != columnbatch.EncALP {
					return false, nil
				}
				av, aok := vs.RawALPCol(phys)
				if !aok || (av.Exp != 0 && av.ExcCount == 0) {
					return false, nil
				}
			}
			fres, ok, err := vs.AggEncodedFloat64(phys, sel, hasSel, uniqueWantSum[ui], &ww.cSc.opScratch)
			if err != nil {
				return false, err
			}
			if !ok || fres.Overflow || fres.Count > math.MaxInt64 {
				return false, nil
			}
			uniqueF64Res[ui] = fres
			unpacked += fres.Unpacked
			continue
		}
		res, ok, err := vs.AggEncodedInt64(phys, sel, hasSel, uniqueWantSum[ui], &ww.cSc.opScratch)
		if err != nil {
			return false, err
		}
		if !ok || res.Overflow || res.Count > math.MaxInt64 {
			return false, nil
		}
		uniqueRes[ui] = res
		unpacked += res.Unpacked
	}

	matched := int64(blockRows)
	if hasSel {
		matched = int64(len(sel))
	}

	// Pre-merge into a stack copy so ww.aggs is untouched on overflow.
	var nextAggs [16]columnarAggState
	for ci, pc := range p.columns {
		nextAggs[ci] = ww.aggs[ci]
		var tmp columnarAggState
		tmp.reset(pc.agg)
		if colPhys[ci] < 0 {
			tmp.count = matched
		} else {
			ui := 0
			for j := range nUnique {
				if uniquePhys[j] == colPhys[ci] {
					ui = j
					break
				}
			}
			if uniqueType[ui] == columnbatch.TypeFloat64 {
				fres := uniqueF64Res[ui]
				tmp.colType = columnbatch.TypeFloat64
				tmp.count = int64(fres.Count)
				switch pc.agg {
				case aggSum, aggAvg:
					tmp.sumF64 = fres.Sum
				case aggMin, aggMax:
					if fres.HasValue {
						tmp.hasExtreme = true
						tmp.minF64 = fres.Min
						tmp.maxF64 = fres.Max
					}
				}
			} else {
				res := uniqueRes[ui]
				tmp.colType = columnbatch.TypeInt64
				tmp.count = int64(res.Count)
				switch pc.agg {
				case aggSum, aggAvg:
					tmp.sumI64 = res.Sum
				case aggMin, aggMax:
					if res.HasValue {
						tmp.hasExtreme = true
						tmp.minI64 = res.Min
						tmp.maxI64 = res.Max
					}
				}
			}
		}
		if !nextAggs[ci].merge(&tmp) {
			return false, nil
		}
	}

	copy(ww.aggs[:len(p.columns)], nextAggs[:len(p.columns)])
	ww.directEncodedAggStripes++
	ww.numericUnpacked += unpacked
	ww.batches++
	return true, nil
}

// tryEvalCompressedEncodedDictGroupAgg runs single-column GROUP BY directly
// over EncDict/EncRLE/EncConst group keys without decoding group-key strings:
//   - Single COUNT(*)/int64 SUM/MIN/MAX uses VerifiedStripe.GroupByEncodedDict.
//   - General multi-aggregate queries (COUNT/SUM/AVG/MIN/MAX over int64/float64
//     with exact PostgreSQL NaN ordering) gather local dict codes + measure
//     values column-at-a-time into generation-stamped local accumulators, then
//     merge only touched slots into ww.groups.
//
// Returns (false, nil) before mutating ww.groups if unsupported or overflowing.
// Returns (false, errColumnarNeedFallback) if merging into ww.groups overflows.
func (p *plan) tryEvalCompressedEncodedDictGroupAgg(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	ww *fileColumnarWorker,
) (bool, error) {
	if p == nil || !p.grouped || (len(p.groupCols) != 1 && len(p.groupCols) != 2) || len(p.columns) == 0 || blockRows <= 0 {
		return false, nil
	}
	if len(p.groupCols) == 2 {
		return p.tryFusedEncodedDict2ColGroupAggInt64(sc, vs, projCols, sel, hasSel, ww)
	}
	grpSlot := sc.valToBatch[p.groupCols[0]]
	if grpSlot < 0 || grpSlot >= len(projCols) {
		return false, nil
	}
	grpPhys := projCols[grpSlot]

	// Validate outputs and check eligibility for the single-agg kernel.
	nAggs := 0
	singleAggIdx := -1
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.value != p.groupCols[0] {
				return false, nil
			}
		case aggCount:
			if pc.value >= 0 {
				slot := sc.valToBatch[pc.value]
				if slot < 0 || slot >= len(projCols) {
					return false, nil
				}
			}
			nAggs++
			singleAggIdx = ci
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false, nil
			}
			slot := sc.numToBatch[pc.num]
			if slot < 0 || slot >= len(projCols) {
				return false, nil
			}
			ct := vs.ColType(projCols[slot])
			if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
				return false, nil
			}
			nAggs++
			singleAggIdx = ci
		default:
			return false, nil
		}
	}

	// Check if all non-group aggregate columns reference zero or one
	// TypeInt64 physical measure column for the fused kernel.
	fusedValPhys := -1
	fusedEligible := true
	wantSum, wantMinMax, wantValCount := false, false, false
	for _, pc := range p.columns {
		switch pc.agg {
		case aggNone:
		case aggCount:
			if pc.value >= 0 {
				phys := projCols[sc.valToBatch[pc.value]]
				if vs.ColType(phys) != columnbatch.TypeInt64 {
					fusedEligible = false
					break
				}
				if fusedValPhys < 0 {
					fusedValPhys = phys
				} else if fusedValPhys != phys {
					fusedEligible = false
					break
				}
				wantValCount = true
			}
		case aggSum, aggAvg, aggMin, aggMax:
			phys := projCols[sc.numToBatch[pc.num]]
			if vs.ColType(phys) != columnbatch.TypeInt64 {
				fusedEligible = false
				break
			}
			if fusedValPhys < 0 {
				fusedValPhys = phys
			} else if fusedValPhys != phys {
				fusedEligible = false
				break
			}
			switch pc.agg {
			case aggSum, aggAvg:
				wantSum = true
				wantValCount = true
			case aggMin, aggMax:
				wantMinMax = true
			}
		default:
			fusedEligible = false
		}
		if !fusedEligible {
			break
		}
	}
	if fusedEligible {
		if handled, err := p.tryFusedEncodedDictGroupAggInt64(
			vs, grpPhys, fusedValPhys, sel, hasSel,
			wantSum, wantMinMax, wantValCount, ww,
		); handled || err != nil {
			return handled, err
		}
	}

	if nAggs == 1 && len(p.columns) <= 2 {
		if handled, err := p.trySingleEncodedDictGroupAgg(sc, vs, grpPhys, singleAggIdx, projCols, sel, hasSel, ww); handled || err != nil {
			return handled, err
		}
	}

	return p.tryMultiEncodedDictGroupAgg(sc, vs, grpPhys, blockRows, projCols, sel, hasSel, ww)
}

func (p *plan) tryFusedEncodedDictGroupAggInt64(
	vs *columnbatch.VerifiedStripe,
	grpPhys int,
	valPhys int,
	sel []uint32,
	hasSel bool,
	wantSum, wantMinMax, wantValCount bool,
	ww *fileColumnarWorker,
) (bool, error) {
	slots, touched, gView, hasNullGroup, nullSlot, unpacked, overflow, ok, err := vs.FusedEncodedDictGroupAggInt64(
		grpPhys, valPhys, sel, hasSel,
		wantSum, wantMinMax, wantValCount,
		ww.fusedGroupSlots, ww.fusedGroupTouched, &ww.cSc.opScratch,
	)
	ww.fusedGroupSlots = slots
	ww.fusedGroupTouched = touched
	if err != nil {
		return false, err
	}
	if !ok || overflow {
		return false, nil
	}
	if len(touched) > 0 && gView.ColType != columnbatch.TypeBytes && gView.ColType != columnbatch.TypeInt64 && gView.ColType != columnbatch.TypeDecimal {
		return false, nil
	}
	var valType columnbatch.ColType
	if valPhys >= 0 {
		valType = vs.ColType(valPhys)
	}
	isBytes := gView.ColType == columnbatch.TypeBytes
	for _, sl := range touched {
		fs := slots[sl]
		if fs.RowCount == 0 {
			continue
		}
		if fs.RowCount > math.MaxInt64 || fs.ValCount > math.MaxInt64 {
			return false, errColumnarNeedFallback
		}
		var kv columnarGroupKeyVal
		var raw []byte
		kv.typ = gView.ColType
		kv.scale = gView.Scale
		if hasNullGroup && sl == nullSlot {
			kv.isNull = true
		} else if isBytes {
			raw = gView.BytesAt(sl)
		} else {
			kv.i64 = gView.Int64At(sl)
		}
		gIdx, gOK := ww.groups.findOrInsertEncodedKey(kv, raw, p.columns)
		if !gOK {
			return false, errColumnarNeedFallback
		}
		dst := ww.groups.aggs[ww.groups.entries[gIdx].aggStart:]
		for ci, pc := range p.columns {
			if pc.agg == aggNone {
				continue
			}
			var src columnarAggState
			src.reset(pc.agg)
			switch pc.agg {
			case aggCount:
				if pc.value < 0 {
					src.count = int64(fs.RowCount)
				} else {
					src.count = int64(fs.ValCount)
				}
			case aggSum, aggAvg:
				src.colType = valType
				src.count = int64(fs.ValCount)
				src.sumI64 = fs.Sum
			case aggMin, aggMax:
				src.colType = valType
				if fs.HasVal {
					src.count = 1
					src.hasExtreme = true
					src.minI64 = fs.Min
					src.maxI64 = fs.Max
				}
			}
			if !dst[ci].merge(&src) {
				return false, errColumnarNeedFallback
			}
		}
	}
	ww.dictEntriesEval += uint64(gView.DictCount())
	ww.numericUnpacked += unpacked
	ww.directEncodedAggStripes++
	ww.batches++
	return true, nil
}

func (p *plan) tryFusedEncodedDict2ColGroupAggInt64(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	projCols []int,
	sel []uint32,
	hasSel bool,
	ww *fileColumnarWorker,
) (bool, error) {
	gs0 := sc.valToBatch[p.groupCols[0]]
	gs1 := sc.valToBatch[p.groupCols[1]]
	if gs0 < 0 || gs0 >= len(projCols) || gs1 < 0 || gs1 >= len(projCols) {
		return false, nil
	}
	grpPhys0, grpPhys1 := projCols[gs0], projCols[gs1]
	fusedValPhys := -1
	wantSum, wantMinMax, wantValCount := false, false, false
	for _, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.value != p.groupCols[0] && pc.value != p.groupCols[1] {
				return false, nil
			}
		case aggCount:
			if pc.value >= 0 {
				slot := sc.valToBatch[pc.value]
				if slot < 0 || slot >= len(projCols) {
					return false, nil
				}
				phys := projCols[slot]
				if vs.ColType(phys) != columnbatch.TypeInt64 {
					return false, nil
				}
				if fusedValPhys < 0 {
					fusedValPhys = phys
				} else if fusedValPhys != phys {
					return false, nil
				}
				wantValCount = true
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false, nil
			}
			slot := sc.numToBatch[pc.num]
			if slot < 0 || slot >= len(projCols) {
				return false, nil
			}
			phys := projCols[slot]
			if vs.ColType(phys) != columnbatch.TypeInt64 {
				return false, nil
			}
			if fusedValPhys < 0 {
				fusedValPhys = phys
			} else if fusedValPhys != phys {
				return false, nil
			}
			switch pc.agg {
			case aggSum, aggAvg:
				wantSum = true
				wantValCount = true
			case aggMin, aggMax:
				wantMinMax = true
			}
		default:
			return false, nil
		}
	}

	slots, touched, gView0, gView1, hn0, hn1, ns0, ns1, stride1, unpacked, overflow, ok, err := vs.FusedEncodedDict2ColGroupAggInt64(
		grpPhys0, grpPhys1, fusedValPhys, sel, hasSel,
		wantSum, wantMinMax, wantValCount,
		ww.fusedGroupSlots, ww.fusedGroupTouched, &ww.cSc.opScratch,
	)
	ww.fusedGroupSlots = slots
	ww.fusedGroupTouched = touched
	if err != nil {
		return false, err
	}
	if !ok || overflow {
		return false, nil
	}
	if len(touched) > 0 {
		if (gView0.ColType != columnbatch.TypeBytes && gView0.ColType != columnbatch.TypeInt64 && gView0.ColType != columnbatch.TypeDecimal) ||
			(gView1.ColType != columnbatch.TypeBytes && gView1.ColType != columnbatch.TypeInt64 && gView1.ColType != columnbatch.TypeDecimal) {
			return false, nil
		}
	}
	var valType columnbatch.ColType
	if fusedValPhys >= 0 {
		valType = vs.ColType(fusedValPhys)
	}
	isBytes0 := gView0.ColType == columnbatch.TypeBytes
	isBytes1 := gView1.ColType == columnbatch.TypeBytes
	for _, sl := range touched {
		fs := slots[sl]
		if fs.RowCount == 0 {
			continue
		}
		if fs.RowCount > math.MaxInt64 || fs.ValCount > math.MaxInt64 {
			return false, errColumnarNeedFallback
		}
		c0, c1 := sl/stride1, sl%stride1
		var kv0, kv1 columnarGroupKeyVal
		var raw0, raw1 []byte
		kv0.typ, kv0.scale = gView0.ColType, gView0.Scale
		if hn0 && c0 == ns0 {
			kv0.isNull = true
		} else if isBytes0 {
			raw0 = gView0.BytesAt(c0)
		} else {
			kv0.i64 = gView0.Int64At(c0)
		}
		kv1.typ, kv1.scale = gView1.ColType, gView1.Scale
		if hn1 && c1 == ns1 {
			kv1.isNull = true
		} else if isBytes1 {
			raw1 = gView1.BytesAt(c1)
		} else {
			kv1.i64 = gView1.Int64At(c1)
		}
		gIdx, gOK := ww.groups.findOrInsertEncodedKey2(kv0, kv1, raw0, raw1, p.columns)
		if !gOK {
			return false, errColumnarNeedFallback
		}
		dst := ww.groups.aggs[ww.groups.entries[gIdx].aggStart:]
		for ci, pc := range p.columns {
			if pc.agg == aggNone {
				continue
			}
			var src columnarAggState
			src.reset(pc.agg)
			switch pc.agg {
			case aggCount:
				if pc.value < 0 {
					src.count = int64(fs.RowCount)
				} else {
					src.count = int64(fs.ValCount)
				}
			case aggSum, aggAvg:
				src.colType = valType
				src.count = int64(fs.ValCount)
				src.sumI64 = fs.Sum
			case aggMin, aggMax:
				src.colType = valType
				if fs.HasVal {
					src.count = 1
					src.hasExtreme = true
					src.minI64 = fs.Min
					src.maxI64 = fs.Max
				}
			}
			if !dst[ci].merge(&src) {
				return false, errColumnarNeedFallback
			}
		}
	}
	ww.dictEntriesEval += uint64(gView0.DictCount() + gView1.DictCount())
	ww.numericUnpacked += unpacked
	ww.directEncodedAggStripes++
	ww.batches++
	return true, nil
}

func (p *plan) trySingleEncodedDictGroupAgg(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	grpPhys int,
	aggIdx int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	ww *fileColumnarWorker,
) (bool, error) {
	pc := p.columns[aggIdx]
	aggCol := -1
	var op columnbatch.DictAggOp
	switch pc.agg {
	case aggCount:
		if pc.value >= 0 {
			return false, nil
		}
		op = columnbatch.DictAggCount
	case aggSum:
		slot := sc.numToBatch[pc.num]
		aggCol = projCols[slot]
		if vs.ColType(aggCol) != columnbatch.TypeInt64 {
			return false, nil
		}
		op = columnbatch.DictAggSumInt64
	case aggMin:
		slot := sc.numToBatch[pc.num]
		aggCol = projCols[slot]
		if vs.ColType(aggCol) != columnbatch.TypeInt64 {
			return false, nil
		}
		op = columnbatch.DictAggMinInt64
	case aggMax:
		slot := sc.numToBatch[pc.num]
		aggCol = projCols[slot]
		if vs.ColType(aggCol) != columnbatch.TypeInt64 {
			return false, nil
		}
		op = columnbatch.DictAggMaxInt64
	default:
		return false, nil
	}

	if pc.agg != aggCount {
		_, _, hasNulls, allNull, _, layoutOK := vs.ColLayout(aggCol)
		if !layoutOK || hasNulls || allNull {
			return false, nil
		}
	}

	out, gView, nullGroup, hasNull, overflow, ok, err := vs.GroupByEncodedDict(grpPhys, aggCol, op, sel, hasSel, ww.dictGroupAggs, &ww.cSc.opScratch)
	ww.dictGroupAggs = out
	if err != nil {
		return false, err
	}
	if !ok || overflow {
		return false, nil
	}
	if gView.ColType != columnbatch.TypeBytes && gView.ColType != columnbatch.TypeInt64 && gView.ColType != columnbatch.TypeDecimal {
		return false, nil
	}

	mergeOne := func(kv columnarGroupKeyVal, raw []byte, ga columnbatch.DictGroupAgg) error {
		if ga.Count == 0 {
			return nil
		}
		if ga.Count > math.MaxInt64 {
			return errColumnarNeedFallback
		}
		gIdx, gOK := ww.groups.findOrInsertEncodedKey(kv, raw, p.columns)
		if !gOK {
			return errColumnarNeedFallback
		}
		var src columnarAggState
		src.reset(pc.agg)
		src.count = int64(ga.Count)
		if pc.agg != aggCount {
			src.colType = columnbatch.TypeInt64
			switch pc.agg {
			case aggSum:
				src.sumI64 = ga.IntVal
			case aggMin, aggMax:
				src.hasExtreme = true
				src.minI64 = ga.IntVal
				src.maxI64 = ga.IntVal
			}
		}
		dst := &ww.groups.aggs[ww.groups.entries[gIdx].aggStart+aggIdx]
		if !dst.merge(&src) {
			return errColumnarNeedFallback
		}
		return nil
	}

	isBytes := gView.ColType == columnbatch.TypeBytes
	for _, ga := range out {
		if ga.Count == 0 {
			continue
		}
		var kv columnarGroupKeyVal
		var raw []byte
		kv.typ = gView.ColType
		kv.scale = gView.Scale
		if isBytes {
			raw = gView.BytesAt(ga.Code)
		} else {
			kv.i64 = gView.Int64At(ga.Code)
		}
		if merr := mergeOne(kv, raw, ga); merr != nil {
			return false, merr
		}
	}
	if hasNull && nullGroup.Count > 0 {
		kv := columnarGroupKeyVal{isNull: true, typ: gView.ColType, scale: gView.Scale}
		if merr := mergeOne(kv, nil, nullGroup); merr != nil {
			return false, merr
		}
	}
	ww.dictEntriesEval += uint64(gView.DictCount())
	ww.directEncodedAggStripes++
	ww.batches++
	return true, nil
}

func ensureGrpRows(ww *fileColumnarWorker, blockRows int, sel []uint32, hasSel bool) []uint32 {
	if hasSel {
		return sel
	}
	if cap(ww.grpRows) < blockRows {
		ww.grpRows = make([]uint32, blockRows)
		for i := range blockRows {
			ww.grpRows[i] = uint32(i)
		}
	} else {
		prev := len(ww.grpRows)
		ww.grpRows = ww.grpRows[:blockRows]
		for i := prev; i < blockRows; i++ {
			ww.grpRows[i] = uint32(i)
		}
	}
	return ww.grpRows
}

func initMultiDictGroupSlots(
	ww *fileColumnarWorker,
	numSlots int,
	rows []uint32,
	gCodes []uint32,
	gNulls []uint8,
	gHasNull bool,
	nullSlot uint32,
	cols []planColumn,
) {
	nCols := len(cols)
	ww.grpLocalGen++
	if ww.grpLocalGen == 0 {
		clear(ww.grpLocalSeen)
		ww.grpLocalGen = 1
	}
	gen := ww.grpLocalGen
	ww.grpLocalSeen = resize(ww.grpLocalSeen, numSlots)
	ww.grpLocalAggs = resize(ww.grpLocalAggs, numSlots*nCols)
	ww.grpLocalTouched = ww.grpLocalTouched[:0]
	localAggs := ww.grpLocalAggs
	seen := ww.grpLocalSeen

	needCountStar := false
	for _, pc := range cols {
		if pc.agg == aggCount && pc.value < 0 {
			needCountStar = true
			break
		}
	}
	for i := range rows {
		slot := gCodes[i]
		if gHasNull && gNulls[i] != 0 {
			slot = nullSlot
		}
		if seen[slot] != gen {
			seen[slot] = gen
			ww.grpLocalTouched = append(ww.grpLocalTouched, slot)
			base := int(slot) * nCols
			for k, pc := range cols {
				localAggs[base+k].reset(pc.agg)
			}
		}
		if needCountStar {
			base := int(slot) * nCols
			for k, pc := range cols {
				if pc.agg == aggCount && pc.value < 0 {
					localAggs[base+k].count++
				}
			}
		}
	}
}

type multiDictMeasure struct {
	physCol  int
	colType  columnbatch.ColType
	hasNulls bool
	nulls    []uint8
	i64      []int64
	f64      []float64
}

func gatherMultiDictMeasure(
	vs *columnbatch.VerifiedStripe,
	physCol int,
	agg aggKind,
	rows []uint32,
	ww *fileColumnarWorker,
) (m multiDictMeasure, unpacked uint64, ok bool, err error) {
	ct := vs.ColType(physCol)
	m.physCol = physCol
	m.colType = ct
	switch ct {
	case columnbatch.TypeInt64:
		m.i64, m.nulls, m.hasNulls, unpacked, ok, err = vs.GatherEncodedInt64Into(physCol, rows, ww.grpMeasureI64, ww.grpMeasureNulls, &ww.cSc.opScratch)
		ww.grpMeasureI64 = m.i64
		ww.grpMeasureNulls = m.nulls
	case columnbatch.TypeFloat64:
		m.f64, m.nulls, m.hasNulls, unpacked, ok, err = vs.GatherEncodedFloat64Into(physCol, rows, ww.grpMeasureF64, ww.grpMeasureNulls, &ww.cSc.opScratch)
		ww.grpMeasureF64 = m.f64
		ww.grpMeasureNulls = m.nulls
	default:
		if agg != aggCount {
			return multiDictMeasure{}, 0, false, nil
		}
		var mCodes []uint32
		_, mCodes, m.nulls, m.hasNulls, ok, err = vs.GatherDictLikeCodesInto(physCol, rows, ww.grpMeasureCodes, ww.grpMeasureNulls, &ww.cSc.opScratch)
		ww.grpMeasureCodes = mCodes
		ww.grpMeasureNulls = m.nulls
	}
	return m, unpacked, ok, err
}

func accumulateMultiDictMeasure(
	agg aggKind,
	localAggs []columnarAggState,
	nCols, ci int,
	rows []uint32,
	gCodes []uint32,
	gNulls []uint8,
	gHasNull bool,
	nullSlot uint32,
	m *multiDictMeasure,
) bool {
	for i := range rows {
		if m.hasNulls && m.nulls[i] != 0 {
			continue
		}
		slot := gCodes[i]
		if gHasNull && gNulls[i] != 0 {
			slot = nullSlot
		}
		st := &localAggs[int(slot)*nCols+ci]
		switch agg {
		case aggCount:
			st.count++
		case aggSum, aggAvg:
			if m.colType == columnbatch.TypeInt64 {
				st.colType = columnbatch.TypeInt64
				total, okAdd := checkedAddInt64(st.sumI64, m.i64[i])
				if !okAdd {
					return false
				}
				st.sumI64 = total
				st.count++
			} else {
				st.colType = columnbatch.TypeFloat64
				sum, okAdd := checkedAddFloat64(st.sumF64, m.f64[i])
				if !okAdd {
					return false
				}
				st.sumF64 = sum
				st.count++
			}
		case aggMin, aggMax:
			if m.colType == columnbatch.TypeInt64 {
				st.colType = columnbatch.TypeInt64
				mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, m.i64[i], m.i64[i])
			} else {
				st.colType = columnbatch.TypeFloat64
				mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, m.f64[i], m.f64[i])
			}
			st.count++
		}
	}
	return true
}

func mergeMultiDictLocalGroups(
	ww *fileColumnarWorker,
	gView columnbatch.DictLikeView,
	gHasNull bool,
	nullSlot uint32,
	cols []planColumn,
) error {
	localAggs := ww.grpLocalAggs
	nCols := len(cols)
	isBytes := gView.ColType == columnbatch.TypeBytes
	for _, slot := range ww.grpLocalTouched {
		var kv columnarGroupKeyVal
		var raw []byte
		kv.typ = gView.ColType
		kv.scale = gView.Scale
		if gHasNull && slot == nullSlot {
			kv.isNull = true
		} else if isBytes {
			raw = gView.BytesAt(slot)
		} else {
			kv.i64 = gView.Int64At(slot)
		}
		gIdx, ok := ww.groups.findOrInsertEncodedKey(kv, raw, cols)
		if !ok {
			return errColumnarNeedFallback
		}
		dst := ww.groups.aggs[ww.groups.entries[gIdx].aggStart:]
		src := localAggs[int(slot)*nCols : (int(slot)+1)*nCols]
		for ci, pc := range cols {
			if pc.agg == aggNone {
				continue
			}
			if !dst[ci].merge(&src[ci]) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}

func (p *plan) tryMultiEncodedDictGroupAgg(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	grpPhys int,
	blockRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	ww *fileColumnarWorker,
) (bool, error) {
	rows := ensureGrpRows(ww, blockRows, sel, hasSel)
	if len(rows) == 0 {
		ww.directEncodedAggStripes++
		ww.batches++
		return true, nil
	}

	gView, gCodes, gNulls, gHasNull, gOK, err := vs.GatherDictLikeCodesInto(grpPhys, rows, ww.grpCodes, ww.grpNulls, &ww.cSc.opScratch)
	ww.grpCodes = gCodes
	ww.grpNulls = gNulls
	if err != nil {
		return false, err
	}
	if !gOK || (gView.ColType != columnbatch.TypeBytes && gView.ColType != columnbatch.TypeInt64 && gView.ColType != columnbatch.TypeDecimal) {
		return false, nil
	}

	numSlots := gView.DictCount()
	nullSlot := uint32(numSlots)
	if gHasNull {
		numSlots++
	}
	if numSlots == 0 {
		return true, nil
	}

	initMultiDictGroupSlots(ww, numSlots, rows, gCodes, gNulls, gHasNull, nullSlot, p.columns)
	localAggs := ww.grpLocalAggs
	nCols := len(p.columns)
	last := multiDictMeasure{physCol: -1}
	var stripeUnpacked uint64

	for ci, pc := range p.columns {
		if pc.agg == aggNone || (pc.agg == aggCount && pc.value < 0) {
			continue
		}
		var physCol int
		if pc.agg == aggCount {
			physCol = projCols[sc.valToBatch[pc.value]]
		} else {
			physCol = projCols[sc.numToBatch[pc.num]]
		}
		if physCol != last.physCol {
			var unpacked uint64
			var ok bool
			last, unpacked, ok, err = gatherMultiDictMeasure(vs, physCol, pc.agg, rows, ww)
			if err != nil {
				return false, err
			}
			if !ok {
				return false, nil
			}
			stripeUnpacked += unpacked
		}
		if !accumulateMultiDictMeasure(pc.agg, localAggs, nCols, ci, rows, gCodes, gNulls, gHasNull, nullSlot, &last) {
			return false, nil
		}
	}

	if merr := mergeMultiDictLocalGroups(ww, gView, gHasNull, nullSlot, p.columns); merr != nil {
		return false, merr
	}
	ww.dictEntriesEval += uint64(gView.DictCount())
	ww.numericUnpacked += stripeUnpacked
	ww.directEncodedAggStripes++
	ww.batches++
	return true, nil
}
