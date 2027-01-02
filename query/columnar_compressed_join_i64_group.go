package query

import (
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (j *compressedJoin) tryProbeFORGroupedAgg(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	ap *i64HashAggPlan,
) (bool, error) {
	grpFV, gok := vs.RawFORCol(ap.groupCol)
	if !gok || !isValidFORALPWidth(grpFV.BitWidth) || grpFV.AllNull {
		return false, nil
	}
	dense := grpFV.BitWidth <= 8
	if !grpFV.HasNulls && i64JoinGroupMultiAggNativeOK(dense) {
		ok, err := j.evalI64JoinGroupedNative(sc, vs, rows, ap, grpFV, dense)
		if err != nil || ok {
			return ok, err
		}
	}
	return j.evalI64JoinGroupedFilterIndices(sc, vs, rows, ap, grpFV)
}

func (j *compressedJoin) bindI64GroupedTargets(
	vs *columnbatch.VerifiedStripe,
	rows int,
	s *i64JoinAggScratch,
	ap *i64HashAggPlan,
	keyFV columnbatch.RawFORView,
	keyNode int32,
	colPhys *[exprjit.MaxCols]int,
	colNode *[exprjit.MaxCols]int32,
	nCols *int,
	nNodes *int,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
	targetNode *[exprjit.MaxAggs]int32,
) bool {
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			if !j.checkDimTargetOverflow(t, rows) {
				return false
			}
			vn, vok := pushJITNode(s.nodesBuf[:], nNodes, exprjit.HashProbeSlotI64(uint8(t.probeSlot), keyNode))
			if !vok {
				return false
			}
			targetType[ti], targetNode[ti] = columnbatch.TypeInt64, vn
			continue
		}
		if t.col == j.spec.FactCol {
			if vs.ColType(t.col) != columnbatch.TypeInt64 || (t.hasSumAvg && !forRangeSafeSum(keyFV.Base, keyFV.BitWidth, rows)) {
				return false
			}
			targetType[ti], targetNode[ti] = columnbatch.TypeInt64, keyNode
			continue
		}
		slot := -1
		for ci := 2; ci < *nCols; ci++ {
			if colPhys[ci] == t.col {
				slot = ci
				break
			}
		}
		if slot < 0 {
			if *nCols >= exprjit.MaxCols {
				return false
			}
			slot = *nCols
			*nCols++
		}
		ct, bw, _, ia, tok := j.tryBindFactTarget(vs, rows, slot, t, &s.in, &s.nullBufs)
		if !tok {
			return false
		}
		colPhys[slot] = t.col
		targetType[ti] = ct
		if colNode[slot] >= 0 {
			targetNode[ti] = colNode[slot]
			continue
		}
		var nd exprjit.Node
		if ia {
			nd = exprjit.ColRefALP(uint8(slot), uint64(bw), 0)
		} else {
			nd = forOrBitPacked(uint8(slot), uint64(bw), s.in.CompressedBase[slot])
		}
		vn, vok := pushJITNode(s.nodesBuf[:], nNodes, nd)
		if !vok {
			return false
		}
		targetNode[ti], colNode[slot] = vn, vn
	}
	return true
}

func initI64GroupedTables(
	s *i64JoinAggScratch,
	rows, grpBW, nAggs int,
	dense bool,
) (sink exprjit.SinkKind, tableCap int) {
	sink = exprjit.SinkHashGroupMultiAgg
	tableCap = 256
	if dense {
		sink = exprjit.SinkGroupMultiAgg
		tableCap = 1 << grpBW
	} else {
		want := min(max(rows*2, 256), exprjit.MaxGroups)
		for tableCap < want {
			tableCap <<= 1
		}
		s.hashKeys = resize(s.hashKeys, tableCap)
		s.hashCounts = resize(s.hashCounts, tableCap)
		s.hashTouched = resize(s.hashTouched, tableCap)
		clear(s.hashKeys[:tableCap])
		clear(s.hashCounts[:tableCap])
		clear(s.hashTouched[:tableCap])
		s.in.HashKeys = s.hashKeys[:tableCap]
		s.in.HashCounts = s.hashCounts[:tableCap]
		s.in.HashTouched = s.hashTouched[:tableCap]
	}
	for ai := range nAggs {
		s.hashAggCnts[ai] = resize(s.hashAggCnts[ai], tableCap)
		clear(s.hashAggCnts[ai][:tableCap])
		s.in.HashAggCounts[ai] = s.hashAggCnts[ai][:tableCap]
		if s.aggsBuf[ai].Op != exprjit.AggCount {
			s.hashAggVals[ai] = resize(s.hashAggVals[ai], tableCap)
			// AggSumI64 adds unconditionally to HashAggVals[ai][slot] without checking
			// HashAggCounts[ai][slot] == 0 (across AMD64, ARM64, and EvalInterpreted).
			clear(s.hashAggVals[ai][:tableCap])
			s.in.HashAggVals[ai] = s.hashAggVals[ai][:tableCap]
		}
	}
	return sink, tableCap
}

func (j *compressedJoin) evalI64JoinGroupedNative(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	ap *i64HashAggPlan,
	grpFV columnbatch.RawFORView,
	dense bool,
) (bool, error) {
	grpBW := int(grpFV.BitWidth)
	if (rows*grpBW+7)>>3 > len(grpFV.Packed) {
		return false, nil
	}
	s := i64JoinAggScratchPool.Get()
	defer i64JoinAggScratchPool.Put(s)
	s.resetEval()
	s.in.RowCount = rows

	keyFV, ok := bindJoinFORCol(vs, j.spec.FactCol, 0, rows, &s.in, &s.nullBufs)
	if !ok {
		return false, nil
	}
	j.bindAllI64DimProbeSlots(&s.in, ap)

	// GroupCol uses uncompressed slot 1; base=0 for dense so keys map directly to 0..MaxGroups-1.
	s.grpBuf = resize(s.grpBuf, rows)
	grpBase := grpFV.Base
	if dense {
		grpBase = 0
	}
	columnbatch.UnpackFORInt64(s.grpBuf[:rows], grpFV.Packed, grpBase, grpBW)
	s.in.Cols[1] = s.grpBuf[:rows]
	s.in.ColNulls[1] = nil

	var colPhys [exprjit.MaxCols]int
	var colNode [exprjit.MaxCols]int32
	for i := range colNode {
		colNode[i] = -1
	}
	colPhys[0], colPhys[1] = j.spec.FactCol, -1
	nNodes := 0
	keyNode, kok := pushJITNode(s.nodesBuf[:], &nNodes, forOrBitPacked(0, uint64(keyFV.BitWidth), keyFV.Base))
	if !kok {
		return false, nil
	}
	colNode[0] = keyNode
	nCols, nParams := 2, 0

	var targetType [exprjit.MaxAggs]columnbatch.ColType
	var targetNode [exprjit.MaxAggs]int32
	if !j.bindI64GroupedTargets(vs, rows, s, ap, keyFV, keyNode, &colPhys, &colNode, &nCols, &nNodes, &targetType, &targetNode) {
		return false, nil
	}
	predNode, alwaysFalse, pok := emitFactPredsJIT(
		j.spec.FactPreds, vs, rows, &colPhys, &colNode, &nCols,
		s.nodesBuf[:], &nNodes, &s.in, &s.nullBufs, &nParams,
	)
	if !pok {
		return false, nil
	}
	if alwaysFalse {
		return true, nil
	}
	filterNode, fok := emitJoinProbeFilter(s.nodesBuf[:], &nNodes, predNode, keyNode, true)
	if !fok {
		return false, nil
	}

	nOut := len(j.spec.Outputs)
	nAggs := 0
	var outToAgg [exprjit.MaxAggs]int
	for k, out := range j.spec.Outputs {
		if out.Kind == JoinOutputGroupKey {
			outToAgg[k] = -1
			continue
		}
		outToAgg[k] = nAggs
		if out.Kind == JoinOutputCountStar {
			s.aggsBuf[nAggs] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
		} else {
			ti := ap.outTarget[k]
			s.aggsBuf[nAggs] = exprjit.AggSpec{Op: joinAggOp(out.Kind, targetType[ti] == columnbatch.TypeFloat64), ValueNode: targetNode[ti]}
		}
		nAggs++
	}
	sink, tableCap := initI64GroupedTables(s, rows, grpBW, nAggs, dense)
	prog := exprjit.Program{
		NumCols: nCols, FilterNode: int(filterNode), ValueNode: -1, GroupCol: 1,
		MaxGroups: tableCap, Sink: sink, Aggs: s.aggsBuf[:nAggs], FloatMode: exprjit.FloatStrict,
		Nodes: s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil || (!dense && s.res.HashOverflow) {
		return false, nil
	}
	if s.res.Count == 0 {
		return true, nil
	}
	if ok, err := j.visitI64GroupedNativeSlots(sc, s, ap, dense, tableCap, grpFV.Base, nOut, nAggs, &outToAgg, &targetType, false); err != nil || !ok {
		return ok, err
	}
	if ok, err := j.visitI64GroupedNativeSlots(sc, s, ap, dense, tableCap, grpFV.Base, nOut, nAggs, &outToAgg, &targetType, true); err != nil || !ok {
		return ok, err
	}
	sc.join.pairs += s.res.Count
	return true, nil
}

func (j *compressedJoin) visitI64GroupedNativeSlots(
	sc *CompressedExecScratch,
	s *i64JoinAggScratch,
	ap *i64HashAggPlan,
	dense bool,
	tableCap int,
	grpBase int64,
	nOut, nAggs int,
	outToAgg *[exprjit.MaxAggs]int,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
	merge bool,
) (bool, error) {
	if dense {
		for g := range tableCap {
			active := false
			for ai := range nAggs {
				if s.hashAggCnts[ai][g] > 0 {
					active = true
					break
				}
			}
			if !active {
				continue
			}
			if ok, err := j.checkOrMergeI64GroupSlot(sc, s, ap, g, grpBase+int64(g), nOut, outToAgg, targetType, merge); err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	}
	if s.res.HashTouchedLen <= uint64(len(s.hashTouched)) && s.res.HashTouchedLen > 0 {
		for _, slotU := range s.hashTouched[:s.res.HashTouchedLen] {
			slot := int(slotU)
			if s.hashCounts[slot] == 0 {
				continue
			}
			if ok, err := j.checkOrMergeI64GroupSlot(sc, s, ap, slot, s.hashKeys[slot], nOut, outToAgg, targetType, merge); err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	}
	for slot := range tableCap {
		if s.hashCounts[slot] == 0 {
			continue
		}
		if ok, err := j.checkOrMergeI64GroupSlot(sc, s, ap, slot, s.hashKeys[slot], nOut, outToAgg, targetType, merge); err != nil || !ok {
			return ok, err
		}
	}
	return true, nil
}

func (j *compressedJoin) checkOrMergeI64GroupSlot(
	sc *CompressedExecScratch,
	s *i64JoinAggScratch,
	ap *i64HashAggPlan,
	slot int,
	key int64,
	nOut int,
	outToAgg *[exprjit.MaxAggs]int,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
	merge bool,
) (bool, error) {
	w := &sc.join
	kv := columnarGroupKeyVal{typ: columnbatch.TypeInt64, i64: key}
	h := hashJoinKeyVal(kv, nil)
	if !merge {
		_, existing := probeOpenTable(&w.groupTab, len(w.groups), 32, h,
			func(i int) uint64 { return w.groups[i].hash },
			func(i int) bool { return w.groups[i].hash == h && joinKeyEqual(w.groups[i].key, kv, w.arena, nil) },
		)
		for k := range nOut {
			out := j.spec.Outputs[k]
			if out.Kind != JoinOutputSum && out.Kind != JoinOutputAvg {
				continue
			}
			ai := outToAgg[k]
			if s.hashAggCnts[ai][slot] == 0 {
				continue
			}
			isF64 := targetType[ap.outTarget[k]] == columnbatch.TypeFloat64
			if isF64 {
				sv := math.Float64frombits(uint64(s.hashAggVals[ai][slot]))
				if math.IsInf(sv, 0) || math.IsNaN(sv) {
					return false, errColumnarNeedFallback
				}
				if existing >= 0 {
					if _, ok := checkedAddFloat64(w.groupAggs[w.groups[existing].aggStart+k].sumF64, sv); !ok {
						return false, errColumnarNeedFallback
					}
				}
			} else if existing >= 0 {
				if _, ok := checkedAddInt64(w.groupAggs[w.groups[existing].aggStart+k].sumI64, s.hashAggVals[ai][slot]); !ok {
					return false, errColumnarNeedFallback
				}
			}
		}
		return true, nil
	}
	gIdx, _ := joinFindOrInsertGroup(&w.groups, &w.groupAggs, &w.groupTab, w.arena, nil, nil, kv, h, j.spec.Outputs)
	aggs := w.groupAggs[w.groups[gIdx].aggStart:]
	for k := range nOut {
		out := j.spec.Outputs[k]
		if out.Kind == JoinOutputGroupKey {
			continue
		}
		ai := outToAgg[k]
		cnt := s.hashAggCnts[ai][slot]
		if cnt == 0 {
			continue
		}
		st := &aggs[k]
		st.count += int64(cnt)
		if out.Kind == JoinOutputCountStar || out.Kind == JoinOutputCountCol {
			continue
		}
		ti := ap.outTarget[k]
		isF64 := targetType[ti] == columnbatch.TypeFloat64
		st.colType = targetType[ti]
		raw := s.hashAggVals[ai][slot]
		switch out.Kind {
		case JoinOutputSum, JoinOutputAvg:
			if isF64 {
				st.sumF64 += math.Float64frombits(uint64(raw))
			} else {
				st.sumI64 += raw
			}
		case JoinOutputMin, JoinOutputMax:
			if isF64 {
				f := math.Float64frombits(uint64(raw))
				mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, f, f)
			} else {
				mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, raw, raw)
			}
		}
	}
	return true, nil
}

// evalI64JoinGroupedFilterIndices executes FactPreds + BloomProbe + HashProbeSlotExists
// natively via SinkFilterIndices (used for nullable GROUP BY keys, hash overflow,
// and unsupported shapes), then accumulates only the matching rows into w.groups.
func (j *compressedJoin) evalI64JoinGroupedFilterIndices(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	ap *i64HashAggPlan,
	grpFV columnbatch.RawFORView,
) (bool, error) {
	grpBW := int(grpFV.BitWidth)
	if (rows*grpBW+7)>>3 > len(grpFV.Packed) {
		return false, nil
	}
	s := i64JoinAggScratchPool.Get()
	defer i64JoinAggScratchPool.Put(s)
	s.resetEval()
	s.in.RowCount = rows

	keyFV, ok := bindJoinFORCol(vs, j.spec.FactCol, 0, rows, &s.in, &s.nullBufs)
	if !ok {
		return false, nil
	}
	j.bindI64ProbeTables(&s.in)

	var colPhys [exprjit.MaxCols]int
	var colNode [exprjit.MaxCols]int32
	for i := range colNode {
		colNode[i] = -1
	}
	nNodes := 0
	keyNode, kok := pushJITNode(s.nodesBuf[:], &nNodes, forOrBitPacked(0, uint64(keyFV.BitWidth), keyFV.Base))
	if !kok {
		return false, nil
	}
	colPhys[0], colNode[0] = j.spec.FactCol, keyNode
	nCols, nParams := 1, 0

	var targetType [exprjit.MaxAggs]columnbatch.ColType
	var targetFOR [exprjit.MaxAggs]columnbatch.RawFORView
	var targetALP [exprjit.MaxAggs]columnbatch.RawALPView
	if !validateI64FilterTargets(vs, rows, ap, true, &targetType, &targetFOR, &targetALP, j) {
		return false, nil
	}

	predNode, alwaysFalse, pok := emitFactPredsJIT(
		j.spec.FactPreds, vs, rows, &colPhys, &colNode, &nCols,
		s.nodesBuf[:], &nNodes, &s.in, &s.nullBufs, &nParams,
	)
	if !pok {
		return false, nil
	}
	if alwaysFalse {
		return true, nil
	}
	filterNode, fok := emitJoinProbeFilter(s.nodesBuf[:], &nNodes, predNode, keyNode, true)
	if !fok {
		return false, nil
	}

	s.hitBuf = resize(s.hitBuf, rows)
	s.in.OutIndices = s.hitBuf[:rows]
	prog := exprjit.Program{
		NumCols: nCols, FilterNode: int(filterNode), ValueNode: -1, GroupCol: -1,
		Sink: exprjit.SinkFilterIndices, Nodes: s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}
	if s.res.Count == 0 {
		return true, nil
	}
	return j.accumulateI64GroupedHits(sc, s, rows, ap, keyFV, grpFV, &targetType, &targetFOR, &targetALP)
}

func (j *compressedJoin) accumulateI64GroupedHits(
	sc *CompressedExecScratch,
	s *i64JoinAggScratch,
	rows int,
	ap *i64HashAggPlan,
	keyFV, grpFV columnbatch.RawFORView,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
	targetFOR *[exprjit.MaxAggs]columnbatch.RawFORView,
	targetALP *[exprjit.MaxAggs]columnbatch.RawALPView,
) (bool, error) {
	keyBW, grpBW := int(keyFV.BitWidth), int(grpFV.BitWidth)
	if ap.hasDimTarget && (rows*keyBW+7)>>3 > len(keyFV.Packed) {
		return false, nil
	}
	var grpNulls []uint64
	if grpFV.HasNulls {
		s.grpNullBuf = columnbatch.DecodeNullWordsInto(s.grpNullBuf, grpFV.NullData, rows)
		if len(s.grpNullBuf) < columnbatch.NullWords(rows) {
			return false, nil
		}
		grpNulls = s.grpNullBuf
	}
	var targetNulls [exprjit.MaxAggs][]uint64
	decodeI64TargetNulls(rows, ap, targetType, targetFOR, targetALP, s, &targetNulls)

	hits := s.hitBuf[:s.res.Count]
	w := &sc.join
	nOut := len(j.spec.Outputs)
	for _, li := range hits {
		r := int(li)
		var kv columnarGroupKeyVal
		if grpNulls != nil && (grpNulls[r>>6]>>(uint(r)&63))&1 != 0 {
			kv = columnarGroupKeyVal{isNull: true, typ: columnbatch.TypeInt64}
		} else {
			kv = columnarGroupKeyVal{typ: columnbatch.TypeInt64, i64: grpFV.Base + int64(readFORAt(grpFV.Packed, r, grpBW))}
		}
		h := hashJoinKeyVal(kv, nil)
		gIdx, _ := joinFindOrInsertGroup(&w.groups, &w.groupAggs, &w.groupTab, w.arena, nil, nil, kv, h, j.spec.Outputs)
		aggs := w.groupAggs[w.groups[gIdx].aggStart:]
		dimSlot := -1
		if ap.hasDimTarget {
			var found bool
			dimSlot, found = j.lookupI64Slot(keyFV.Base + int64(readFORAt(keyFV.Packed, r, keyBW)))
			if !found {
				return false, nil
			}
		}
		for k := range nOut {
			out := j.spec.Outputs[k]
			switch out.Kind {
			case JoinOutputGroupKey:
			case JoinOutputCountStar:
				aggs[k].count++
			default:
				ti := ap.outTarget[k]
				t := &ap.targetsBuf[ti]
				if t.side == 0 && targetNulls[ti] != nil && (targetNulls[ti][r>>6]>>(uint(r)&63))&1 != 0 {
					continue
				}
				if ok, err := accumulateI64FilterCell(&aggs[k], out.Kind, targetType[ti], r, t, dimSlot, &targetFOR[ti], &targetALP[ti]); !ok || err != nil {
					return ok, err
				}
			}
		}
	}
	w.pairs += s.res.Count
	return true, nil
}
