package query

import (
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// checkedMulAddInt64 computes sum + val*weight in exact signed 128-bit
// arithmetic and reports false if the result overflows int64.
func checkedMulAddInt64(sum, val int64, weight uint64) (int64, bool) {
	if weight == 0 || val == 0 {
		return sum, true
	}
	if weight == 1 {
		return checkedAddInt64(sum, val)
	}
	neg := val < 0
	mag := uint64(val)
	if neg {
		mag = uint64(^val) + 1
	}
	hi, lo := bits.Mul64(mag, weight)
	var sHi uint64
	if sum < 0 {
		sHi = ^uint64(0)
	}
	var rLo, rHi uint64
	if neg {
		var borrow uint64
		rLo, borrow = bits.Sub64(uint64(sum), lo, 0)
		rHi, _ = bits.Sub64(sHi, hi, borrow)
	} else {
		var carry uint64
		rLo, carry = bits.Add64(uint64(sum), lo, 0)
		rHi, _ = bits.Add64(sHi, hi, carry)
	}
	if rHi != uint64(int64(rLo)>>63) {
		return 0, false
	}
	return int64(rLo), true
}

// checkedWeightedAddFloat64 computes sum + v added wt times with strict
// IEEE-754 floating-point equivalence to sequential runtime addition.
func checkedWeightedAddFloat64(sum, v float64, wt uint64) (float64, bool) {
	if wt == 0 {
		return sum, true
	}
	if wt == 1 || math.IsNaN(v) || math.IsNaN(sum) || v == 0 || math.IsInf(v, 0) {
		return checkedAddFloat64(sum, v)
	}
	if !math.IsInf(sum, 0) && math.Trunc(v) == v && math.Trunc(sum) == sum {
		const maxExactInt = uint64(1) << 53
		const maxExact = float64(maxExactInt)
		absV, absSum := math.Abs(v), math.Abs(sum)
		if wt <= maxExactInt && absV <= maxExact && absSum <= maxExact && absV <= (maxExact-absSum)/float64(wt) {
			return checkedAddFloat64(sum, v*float64(wt))
		}
	}
	const maxRepeatedAdd = 1024
	if wt > maxRepeatedAdd {
		return 0, false
	}
	acc := sum
	for range wt {
		next, ok := checkedAddFloat64(acc, v)
		if !ok {
			return 0, false
		}
		acc = next
	}
	return acc, true
}

type fusedWeightedInt64Plan struct {
	valCol       int
	wantSum      bool
	wantMinMax   bool
	wantValCount bool
}

func (j *compressedJoin) matchFusedWeightedInt64Plan(vs *columnbatch.VerifiedStripe) (fusedWeightedInt64Plan, bool) {
	pl := fusedWeightedInt64Plan{valCol: -1}
	for _, out := range j.spec.Outputs {
		switch out.Kind {
		case JoinOutputGroupKey, JoinOutputCountStar:
		case JoinOutputCountCol, JoinOutputSum, JoinOutputAvg, JoinOutputMin, JoinOutputMax:
			if out.Kind == JoinOutputCountCol && j.isJoinKeyCol(out.Side, out.Col) {
				continue
			}
			if out.Side != 0 {
				return fusedWeightedInt64Plan{}, false
			}
			if ct := vs.ColType(out.Col); ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal {
				return fusedWeightedInt64Plan{}, false
			}
			if pl.valCol < 0 {
				pl.valCol = out.Col
			} else if pl.valCol != out.Col {
				return fusedWeightedInt64Plan{}, false
			}
			pl.wantValCount = true
			if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
				pl.wantSum = true
			} else if out.Kind == JoinOutputMin || out.Kind == JoinOutputMax {
				pl.wantMinMax = true
			}
		default:
			return fusedWeightedInt64Plan{}, false
		}
	}
	return pl, true
}

func (j *compressedJoin) findOrInsertDictViewGroup(
	w *joinExecScratch,
	gView *columnbatch.DictLikeView,
	isNull bool,
	slot uint32,
) int {
	var kb []byte
	var iv int64
	if !isNull {
		if gView.ColType == columnbatch.TypeBytes {
			kb = gView.BytesAt(slot)
		} else {
			iv = gView.Int64At(slot)
		}
	}
	return j.findOrInsertScalarOrBytesGroup(w, gView.ColType, gView.Scale, isNull, kb, iv)
}

func (j *compressedJoin) mergeFusedWeightedSlots(
	w *joinExecScratch,
	grouped bool,
	gView *columnbatch.DictLikeView,
	hasNullGrp bool,
	nullSlot uint32,
	slots []columnbatch.FusedWeightedGroupSlot,
	touched []uint32,
) error {
	outputs := j.spec.Outputs
	for _, s := range touched {
		fs := slots[s]
		dst := w.single
		if grouped {
			gIdx := j.findOrInsertDictViewGroup(w, gView, hasNullGrp && s == nullSlot, s)
			dst = w.groupAggs[w.groups[gIdx].aggStart:]
		}
		for k, out := range outputs {
			if out.Kind == JoinOutputGroupKey {
				continue
			}
			var tmp columnarAggState
			tmp.reset(joinAggKindToQuery(out.Kind))
			switch out.Kind {
			case JoinOutputCountStar:
				tmp.count = int64(fs.RowCount)
			case JoinOutputCountCol:
				if j.isJoinKeyCol(out.Side, out.Col) {
					tmp.count = int64(fs.RowCount)
				} else {
					tmp.colType, tmp.count = columnbatch.TypeInt64, int64(fs.ValCount)
				}
			case JoinOutputSum, JoinOutputAvg:
				tmp.colType, tmp.count, tmp.sumI64 = columnbatch.TypeInt64, int64(fs.ValCount), fs.Sum
			case JoinOutputMin, JoinOutputMax:
				tmp.colType, tmp.count = columnbatch.TypeInt64, int64(fs.ValCount)
				if fs.HasVal {
					tmp.hasExtreme, tmp.minI64, tmp.maxI64 = true, fs.Min, fs.Max
				}
			}
			if !dst[k].merge(&tmp) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}

func (j *compressedJoin) probeFreqWeighted(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	if len(residual) > 0 {
		return errColumnarNeedFallback
	}
	if rows == 0 || (hasSel && len(sel) == 0) {
		return nil
	}
	sc := j.workers[worker]
	w := &sc.join
	freq := &j.coord.freq
	if freq.keyCount() == 0 {
		return nil
	}
	ok, err := j.openFactDictView(sc, vs, freq, false)
	if err != nil {
		return err
	}
	if !ok {
		return errColumnarNeedFallback
	}
	if w.probeDict.DictCount() == 0 {
		return nil
	}
	touchedJoin, sparseJoin, tOK, terr := j.translateFactJoinCodes(vs, sc, w, freq, sel, hasSel)
	if terr != nil {
		return terr
	}
	if !tOK {
		return errColumnarNeedFallback
	}
	clearSparse := func() {
		if sparseJoin {
			for _, c := range touchedJoin {
				w.probeCodeFreq[c] = 0
			}
		}
	}
	gCol := -1
	if j.spec.Grouped {
		gCol = j.spec.GroupCol
		if j.spec.GroupSide == 1 {
			gCol = j.spec.FactCol
		}
	}
	if fpl, fok := j.matchFusedWeightedInt64Plan(vs); fok {
		fSlots, fTouched, fView, fHasNull, fNullSlot, fUnpacked, fOv, fOK, ferr := vs.FusedWeightedJoinGroupAggInt64(
			j.spec.FactCol, gCol, fpl.valCol, sel, hasSel, w.probeCodeFreq,
			fpl.wantSum, fpl.wantMinMax, fpl.wantValCount, w.wFusedSlots, w.wFusedTouched, &sc.opScratch,
		)
		w.wFusedSlots, w.wFusedTouched = fSlots, fTouched
		if ferr != nil {
			clearSparse()
			return ferr
		}
		if fOK {
			clearSparse()
			if fOv {
				return errColumnarNeedFallback
			}
			w.numericUnpacked += fUnpacked
			if len(fTouched) > 0 {
				if merr := j.mergeFusedWeightedSlots(w, j.spec.Grouped, &fView, fHasNull, fNullSlot, fSlots, fTouched); merr != nil {
					return merr
				}
			}
			w.freqFastPath++
			return nil
		}
	}
	mRows, mWeights, _, mOK, merr := vs.ExtractFactJoinWeightsInto(j.spec.FactCol, sel, hasSel, w.probeCodeFreq, w.wMatchedRows, w.wMatchedWeights, &sc.opScratch)
	clearSparse()
	w.wMatchedRows, w.wMatchedWeights = mRows, mWeights
	if merr != nil {
		return merr
	}
	if !mOK {
		return errColumnarNeedFallback
	}
	if len(mRows) == 0 {
		w.freqFastPath++
		return nil
	}
	return j.finishWeightedRows(sc, vs, mRows, mWeights)
}

func (j *compressedJoin) finishWeightedRows(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	mRows []uint32,
	mWeights []uint64,
) error {
	w := &sc.join
	outputs := j.spec.Outputs
	nOut := len(outputs)
	grouped := j.spec.Grouped
	var (
		gView    columnbatch.DictLikeView
		gCodes   []uint32
		gNulls   []uint8
		gHasNull bool
		nullSlot uint32
		numSlots = 1
		err      error
	)
	if grouped {
		gCol := j.spec.GroupCol
		if j.spec.GroupSide == 1 {
			gCol = j.spec.FactCol
		}
		var gOK bool
		gView, gCodes, gNulls, gHasNull, gOK, err = vs.GatherDictLikeCodesInto(gCol, mRows, w.wGroupCodes, w.wGroupNulls, &sc.opScratch)
		w.wGroupCodes, w.wGroupNulls = gCodes, gNulls
		if err != nil {
			return err
		}
		if !gOK {
			return errColumnarNeedFallback
		}
		numSlots = gView.DictCount()
		nullSlot = uint32(numSlots)
		if gHasNull {
			numSlots++
		}
		if numSlots == 0 {
			return nil
		}
	}
	w.wLocalGen++
	if w.wLocalGen == 0 {
		clear(w.wLocalSeen)
		w.wLocalGen = 1
	}
	gen := w.wLocalGen
	w.wLocalSeen = resize(w.wLocalSeen, numSlots)
	w.wLocalAggs = resize(w.wLocalAggs, numSlots*nOut)
	w.wLocalTouched = w.wLocalTouched[:0]
	initSlot := func(s uint32) {
		if w.wLocalSeen[s] == gen {
			return
		}
		w.wLocalSeen[s] = gen
		w.wLocalTouched = append(w.wLocalTouched, s)
		base := int(s) * nOut
		for k := range nOut {
			w.wLocalAggs[base+k].reset(joinAggKindToQuery(outputs[k].Kind))
		}
	}
	if !grouped {
		initSlot(0)
	}
	if err := j.accumulateWeightedMeasures(sc, vs, mRows, mWeights, grouped, gCodes, gNulls, gHasNull, nullSlot, initSlot); err != nil {
		return err
	}
	if err := j.mergeWeightedLocalGroups(w, grouped, &gView, gHasNull, nullSlot); err != nil {
		return err
	}
	w.freqFastPath++
	return nil
}

func (j *compressedJoin) translateFactSemiAntiCodes(
	vs *columnbatch.VerifiedStripe,
	sc *CompressedExecScratch,
	w *joinExecScratch,
	freq *joinFreqTable,
	sel []uint32,
	hasSel bool,
) (touched []uint32, sparse, ok bool, err error) {
	dc := w.probeDict.DictCount()
	w.probeCodePresent = resize(w.probeCodePresent, dc)
	if freq.keyCount() == 0 {
		if w.probeCodePresentDirtyLen > 0 {
			clear(w.probeCodePresent[:min(cap(w.probeCodePresent), w.probeCodePresentDirtyLen)])
			w.probeCodePresentDirtyLen = 0
		}
		return nil, false, true, nil
	}
	present := func(u uint32) uint8 {
		var cnt uint64
		if freq.colType == columnbatch.TypeBytes {
			cnt = freq.lookupBytes(w.probeDict.BytesAt(u), w.probeDict.HashAt(u))
		} else {
			cnt = freq.lookupI64(w.probeDict.Int64At(u), w.probeDict.HashAt(u))
		}
		if cnt > 0 {
			return 1
		}
		return 0
	}
	if hasSel && shouldSparseDictTranslate(len(sel), dc) {
		if w.probeCodePresentDirtyLen > 0 {
			clear(w.probeCodePresent[:min(cap(w.probeCodePresent), w.probeCodePresentDirtyLen)])
			w.probeCodePresentDirtyLen = 0
		}
		touched, ok, err = vs.CollectTouchedDictCodes(j.spec.FactCol, sel, w.wTouchedJoinCodes, &sc.opScratch)
		w.wTouchedJoinCodes = touched
		if err != nil || !ok {
			return touched, false, ok, err
		}
		for _, u := range touched {
			w.probeCodePresent[u] = present(u)
		}
		w.dictEntriesEval += uint64(len(touched))
		return touched, true, true, nil
	}
	for d := range dc {
		w.probeCodePresent[d] = present(uint32(d))
	}
	if dc > w.probeCodePresentDirtyLen {
		w.probeCodePresentDirtyLen = dc
	}
	w.dictEntriesEval += uint64(dc)
	return nil, false, true, nil
}

func (j *compressedJoin) probeFreqSemiAnti(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	if len(residual) > 0 {
		return errColumnarNeedFallback
	}
	if rows == 0 || (hasSel && len(sel) == 0) {
		return nil
	}
	sc := j.workers[worker]
	w := &sc.join
	freq := &j.coord.freq
	isAnti := j.spec.JoinMode == columnbatch.JoinAnti
	if freq.keyCount() == 0 && !isAnti {
		w.freqFastPath++
		return nil
	}
	ok, err := j.openFactDictView(sc, vs, freq, true)
	if err != nil {
		return err
	}
	if !ok {
		return errColumnarNeedFallback
	}
	var mRows []uint32
	var mOK bool
	if w.probeDict.DictCount() == 0 {
		if !isAnti {
			w.freqFastPath++
			return nil
		}
		var emptyPresent [0]uint8
		mRows, _, mOK, err = vs.ExtractFactSemiAntiRowsInto(j.spec.FactCol, sel, hasSel, emptyPresent[:], true, w.wMatchedRows, &sc.opScratch)
	} else {
		touchedJoin, sparseJoin, tOK, terr := j.translateFactSemiAntiCodes(vs, sc, w, freq, sel, hasSel)
		if terr != nil {
			return terr
		}
		if !tOK {
			return errColumnarNeedFallback
		}
		mRows, _, mOK, err = vs.ExtractFactSemiAntiRowsInto(j.spec.FactCol, sel, hasSel, w.probeCodePresent, isAnti, w.wMatchedRows, &sc.opScratch)
		if sparseJoin {
			for _, c := range touchedJoin {
				w.probeCodePresent[c] = 0
			}
		}
	}
	w.wMatchedRows = mRows
	if err != nil {
		return err
	}
	if !mOK {
		return errColumnarNeedFallback
	}
	if len(mRows) == 0 {
		w.freqFastPath++
		return nil
	}
	if !j.spec.Grouped && j.countOnly {
		if !addSingleCount(w.single, int64(len(mRows))) {
			return errColumnarNeedFallback
		}
		w.freqFastPath++
		return nil
	}
	w.wMatchedWeights = resize(w.wMatchedWeights, len(mRows))
	for i := range w.wMatchedWeights {
		w.wMatchedWeights[i] = 1
	}
	return j.finishWeightedRows(sc, vs, mRows, w.wMatchedWeights)
}

type gatheredWeightedCol struct {
	physCol int
	ct      columnbatch.ColType
	hasNull bool
	nulls   []uint8
	i64     []int64
	f64     []float64
}

func (j *compressedJoin) gatherWeightedMeasureCol(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	physCol int,
	kind CompressedJoinAggKind,
	mRows []uint32,
	dst *gatheredWeightedCol,
) error {
	w := &sc.join
	ct := vs.ColType(physCol)
	switch ct {
	case columnbatch.TypeInt64:
		vals, nulls, hasNull, unpacked, gOK, err := vs.GatherEncodedInt64Into(physCol, mRows, w.wMeasureI64, w.wMeasureNulls, &sc.opScratch)
		w.wMeasureI64, w.wMeasureNulls = vals, nulls
		if err != nil {
			return err
		}
		if !gOK {
			return errColumnarNeedFallback
		}
		w.numericUnpacked += unpacked
		*dst = gatheredWeightedCol{physCol: physCol, ct: ct, hasNull: hasNull, nulls: nulls, i64: vals}
		return nil
	case columnbatch.TypeFloat64:
		vals, nulls, hasNull, unpacked, gOK, err := vs.GatherEncodedFloat64Into(physCol, mRows, w.wMeasureF64, w.wMeasureNulls, &sc.opScratch)
		w.wMeasureF64, w.wMeasureNulls = vals, nulls
		if err != nil {
			return err
		}
		if !gOK {
			return errColumnarNeedFallback
		}
		w.numericUnpacked += unpacked
		*dst = gatheredWeightedCol{physCol: physCol, ct: ct, hasNull: hasNull, nulls: nulls, f64: vals}
		return nil
	default:
		if kind != JoinOutputCountCol {
			return errColumnarNeedFallback
		}
		_, mCodes, nulls, hasNull, gOK, err := vs.GatherDictLikeCodesInto(physCol, mRows, w.wMeasureCodes, w.wMeasureNulls, &sc.opScratch)
		w.wMeasureCodes, w.wMeasureNulls = mCodes, nulls
		if err != nil {
			return err
		}
		if !gOK {
			return errColumnarNeedFallback
		}
		*dst = gatheredWeightedCol{physCol: physCol, ct: ct, hasNull: hasNull, nulls: nulls}
		return nil
	}
}

func accumulateWeightedMeasureOutput(
	st *columnarAggState,
	kind CompressedJoinAggKind,
	gc *gatheredWeightedCol,
	row int,
	wt uint64,
) bool {
	if wt > math.MaxInt64 {
		return false
	}
	next, okAdd := checkedAddInt64(st.count, int64(wt))
	if !okAdd {
		return false
	}
	switch kind {
	case JoinOutputCountCol:
		st.count = next
		return true
	case JoinOutputSum, JoinOutputAvg:
		st.colType = gc.ct
		if gc.ct == columnbatch.TypeInt64 {
			total, okMul := checkedMulAddInt64(st.sumI64, gc.i64[row], wt)
			if !okMul {
				return false
			}
			st.sumI64 = total
		} else {
			sum, okF := checkedWeightedAddFloat64(st.sumF64, gc.f64[row], wt)
			if !okF {
				return false
			}
			st.sumF64 = sum
		}
		st.count = next
		return true
	case JoinOutputMin, JoinOutputMax:
		st.colType = gc.ct
		if gc.ct == columnbatch.TypeInt64 {
			mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, gc.i64[row], gc.i64[row])
		} else {
			mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, gc.f64[row], gc.f64[row])
		}
		st.count = next
		return true
	}
	return false
}

func (j *compressedJoin) accumulateWeightedMeasures(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	mRows []uint32,
	mWeights []uint64,
	grouped bool,
	gCodes []uint32,
	gNulls []uint8,
	gHasNull bool,
	nullSlot uint32,
	initSlot func(uint32),
) error {
	w := &sc.join
	outputs := j.spec.Outputs
	nOut := len(outputs)
	localAggs := w.wLocalAggs
	slotOf := func(i int) uint32 {
		if !grouped {
			return 0
		}
		if gHasNull && gNulls[i] != 0 {
			return nullSlot
		}
		return gCodes[i]
	}

	needCountPass := false
	for k := range outputs {
		if outputs[k].Kind == JoinOutputCountStar || (outputs[k].Kind == JoinOutputCountCol && j.isJoinKeyCol(outputs[k].Side, outputs[k].Col)) {
			needCountPass = true
			break
		}
	}
	if needCountPass {
		for i, wt := range mWeights {
			if wt > math.MaxInt64 {
				return errColumnarNeedFallback
			}
			slot := slotOf(i)
			if grouped {
				initSlot(slot)
			}
			base := int(slot) * nOut
			add := int64(wt)
			for k := range outputs {
				if outputs[k].Kind == JoinOutputCountStar || (outputs[k].Kind == JoinOutputCountCol && j.isJoinKeyCol(outputs[k].Side, outputs[k].Col)) {
					next, okAdd := checkedAddInt64(localAggs[base+k].count, add)
					if !okAdd {
						return errColumnarNeedFallback
					}
					localAggs[base+k].count = next
				}
			}
		}
	} else if grouped {
		for i := range mRows {
			initSlot(slotOf(i))
		}
	}

	gc := gatheredWeightedCol{physCol: -1}
	for outIdx, out := range outputs {
		if out.Kind == JoinOutputGroupKey || out.Kind == JoinOutputCountStar {
			continue
		}
		if out.Kind == JoinOutputCountCol && j.isJoinKeyCol(out.Side, out.Col) {
			continue
		}
		if out.Col != gc.physCol {
			if err := j.gatherWeightedMeasureCol(sc, vs, out.Col, out.Kind, mRows, &gc); err != nil {
				return err
			}
		}
		for i, wt := range mWeights {
			if gc.hasNull && gc.nulls[i] != 0 {
				continue
			}
			if !accumulateWeightedMeasureOutput(&localAggs[int(slotOf(i))*nOut+outIdx], out.Kind, &gc, i, wt) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}

func (j *compressedJoin) mergeWeightedLocalGroups(
	w *joinExecScratch,
	grouped bool,
	gView *columnbatch.DictLikeView,
	gHasNull bool,
	nullSlot uint32,
) error {
	outputs := j.spec.Outputs
	nOut := len(outputs)
	localAggs := w.wLocalAggs
	if !grouped {
		for k := range outputs {
			if !w.single[k].merge(&localAggs[k]) {
				return errColumnarNeedFallback
			}
		}
		return nil
	}
	for _, slot := range w.wLocalTouched {
		gIdx := j.findOrInsertDictViewGroup(w, gView, gHasNull && slot == nullSlot, slot)
		dst := w.groupAggs[w.groups[gIdx].aggStart:]
		src := localAggs[int(slot)*nOut : (int(slot)+1)*nOut]
		for k, out := range outputs {
			if out.Kind == JoinOutputGroupKey {
				continue
			}
			if !dst[k].merge(&src[k]) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}
