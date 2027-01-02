package query

import (
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
)

func canPushFactPredsToJIT(preds []CompressedPredicate) bool {
	for i := range preds {
		p := &preds[i]
		switch p.Kind {
		case PredInt64Range:
		case PredInt64In:
			if len(p.I64In) > 8 {
				mn, mx := p.I64In[0], p.I64In[0]
				for _, v := range p.I64In[1:] {
					if v < mn {
						mn = v
					} else if v > mx {
						mx = v
					}
				}
				if uint64(mx)-uint64(mn) >= 64 {
					return false
				}
			}
		default:
			return false
		}
	}
	return true
}

func bindJoinFORCol(
	vs *columnbatch.VerifiedStripe,
	physCol, slot, rows int,
	in *exprjit.EvalInput,
	nullBufs *[exprjit.MaxCols][]uint64,
) (columnbatch.RawFORView, bool) {
	fv, ok := vs.RawFORCol(physCol)
	if !ok || !isValidFORALPWidth(fv.BitWidth) {
		return columnbatch.RawFORView{}, false
	}
	in.CompressedCols[slot] = fv.Packed
	in.CompressedBase[slot] = fv.Base
	if fv.HasNulls {
		nullBufs[slot] = columnbatch.DecodeNullWordsInto(nullBufs[slot], fv.NullData, rows)
		if len(nullBufs[slot]) < columnbatch.NullWords(rows) {
			return columnbatch.RawFORView{}, false
		}
		in.ColNulls[slot] = nullBufs[slot]
	} else {
		in.ColNulls[slot] = nil
	}
	return fv, true
}

func bindJoinALPCol(
	vs *columnbatch.VerifiedStripe,
	physCol, slot, rows int,
	in *exprjit.EvalInput,
	nullBufs *[exprjit.MaxCols][]uint64,
) (columnbatch.RawALPView, bool) {
	av, ok := vs.RawALPCol(physCol)
	if !ok || av.Exp != 0 || av.ExcCount != 0 || !isValidFORALPWidth(av.BitWidth) {
		return columnbatch.RawALPView{}, false
	}
	in.CompressedCols[slot] = av.Packed
	in.CompressedBase[slot] = av.Base
	in.ALPScale[slot] = av.Scale
	if av.HasNulls {
		nullBufs[slot] = columnbatch.DecodeNullWordsInto(nullBufs[slot], av.NullData, rows)
		if len(nullBufs[slot]) < columnbatch.NullWords(rows) {
			return columnbatch.RawALPView{}, false
		}
		in.ColNulls[slot] = nullBufs[slot]
	} else {
		in.ColNulls[slot] = nil
	}
	return av, true
}

func pushJITNode(nodes []exprjit.Node, nNodes *int, nd exprjit.Node) (int32, bool) {
	if *nNodes >= len(nodes) {
		return -1, false
	}
	idx := int32(*nNodes)
	nodes[*nNodes] = nd
	*nNodes++
	return idx, true
}

func pushJITConstOrParam(nodes []exprjit.Node, nNodes *int, in *exprjit.EvalInput, nParams *int, v int64) (int32, bool) {
	if *nParams < exprjit.MaxParams {
		p := *nParams
		in.ParamsI64[p] = v
		*nParams++
		return pushJITNode(nodes, nNodes, exprjit.ParamI64(p))
	}
	return pushJITNode(nodes, nNodes, exprjit.ConstI64(v))
}

type jitPredEmitter struct {
	vs       *columnbatch.VerifiedStripe
	rows     int
	colPhys  *[exprjit.MaxCols]int
	colNode  *[exprjit.MaxCols]int32
	nCols    *int
	nodes    []exprjit.Node
	nNodes   *int
	in       *exprjit.EvalInput
	nullBufs *[exprjit.MaxCols][]uint64
	nParams  *int
	predNode int32
}

func (em *jitPredEmitter) colNodeFor(phys int) (int32, bool) {
	for i := range *em.nCols {
		if em.colPhys[i] == phys && em.colNode[i] >= 0 {
			return em.colNode[i], true
		}
	}
	if *em.nCols >= exprjit.MaxCols {
		return -1, false
	}
	slot := *em.nCols
	fv, fok := bindJoinFORCol(em.vs, phys, slot, em.rows, em.in, em.nullBufs)
	if !fok {
		return -1, false
	}
	cn, cok := pushJITNode(em.nodes, em.nNodes, exprjit.ColRefFOR(uint8(slot), uint64(fv.BitWidth), 0))
	if !cok {
		return -1, false
	}
	em.colPhys[slot] = phys
	em.colNode[slot] = cn
	*em.nCols++
	return cn, true
}

func (em *jitPredEmitter) combine(next int32) bool {
	if em.predNode < 0 {
		em.predNode = next
		return true
	}
	comb, cok := pushJITNode(em.nodes, em.nNodes, exprjit.Binary(exprjit.OpAnd, em.predNode, next))
	if !cok {
		return false
	}
	em.predNode = comb
	return true
}

func (em *jitPredEmitter) emitRange(p *CompressedPredicate) (alwaysFalse, ok bool) {
	if p.HasLo && p.HasHi && (p.LoI64 > p.HiI64 || (p.LoI64 == p.HiI64 && (p.StrictLo || p.StrictHi))) {
		return true, true
	}
	if !p.HasLo && !p.HasHi {
		return false, true
	}
	cn, cok := em.colNodeFor(p.Col)
	if !cok {
		return false, false
	}
	if p.HasLo && p.HasHi && p.LoI64 == p.HiI64 {
		loN, lok := pushJITConstOrParam(em.nodes, em.nNodes, em.in, em.nParams, p.LoI64)
		if !lok {
			return false, false
		}
		cmpN, mok := pushJITNode(em.nodes, em.nNodes, exprjit.Binary(exprjit.OpEq, cn, loN))
		return false, mok && em.combine(cmpN)
	}
	if p.HasLo && p.HasHi && !p.StrictLo && !p.StrictHi {
		loN, lok := pushJITConstOrParam(em.nodes, em.nNodes, em.in, em.nParams, p.LoI64)
		hiN, hok := pushJITConstOrParam(em.nodes, em.nNodes, em.in, em.nParams, p.HiI64)
		if !lok || !hok {
			return false, false
		}
		bn, bok := pushJITNode(em.nodes, em.nNodes, exprjit.Ternary(exprjit.OpBetween, cn, loN, hiN))
		return false, bok && em.combine(bn)
	}
	if p.HasLo {
		op := exprjit.OpGe
		if p.StrictLo {
			op = exprjit.OpGt
		}
		loN, lok := pushJITConstOrParam(em.nodes, em.nNodes, em.in, em.nParams, p.LoI64)
		if !lok {
			return false, false
		}
		cmpN, mok := pushJITNode(em.nodes, em.nNodes, exprjit.Binary(op, cn, loN))
		if !mok || !em.combine(cmpN) {
			return false, false
		}
	}
	if p.HasHi {
		op := exprjit.OpLe
		if p.StrictHi {
			op = exprjit.OpLt
		}
		hiN, hok := pushJITConstOrParam(em.nodes, em.nNodes, em.in, em.nParams, p.HiI64)
		if !hok {
			return false, false
		}
		cmpN, mok := pushJITNode(em.nodes, em.nNodes, exprjit.Binary(op, cn, hiN))
		if !mok || !em.combine(cmpN) {
			return false, false
		}
	}
	return false, true
}

func (em *jitPredEmitter) emitIn(p *CompressedPredicate) (alwaysFalse, ok bool) {
	if len(p.I64In) == 0 {
		return true, true
	}
	cn, cok := em.colNodeFor(p.Col)
	if !cok {
		return false, false
	}
	mn, mx := p.I64In[0], p.I64In[0]
	for _, v := range p.I64In[1:] {
		if v < mn {
			mn = v
		} else if v > mx {
			mx = v
		}
	}
	if uint64(mx)-uint64(mn) < 64 {
		var mask uint64
		for _, v := range p.I64In {
			mask |= uint64(1) << (uint64(v) - uint64(mn))
		}
		inN, iok := pushJITNode(em.nodes, em.nNodes, exprjit.InBitset64(cn, mn, mask))
		return false, iok && em.combine(inN)
	}
	if len(p.I64In) > 8 {
		return false, false
	}
	chain := int32(-1)
	for _, v := range p.I64In {
		cN, vcok := pushJITNode(em.nodes, em.nNodes, exprjit.ConstI64(v))
		if !vcok {
			return false, false
		}
		eqN, eqok := pushJITNode(em.nodes, em.nNodes, exprjit.Binary(exprjit.OpEq, cn, cN))
		if !eqok {
			return false, false
		}
		if chain < 0 {
			chain = eqN
		} else {
			orN, orok := pushJITNode(em.nodes, em.nNodes, exprjit.Binary(exprjit.OpOr, chain, eqN))
			if !orok {
				return false, false
			}
			chain = orN
		}
	}
	return false, em.combine(chain)
}

func emitFactPredsJIT(
	preds []CompressedPredicate,
	vs *columnbatch.VerifiedStripe,
	rows int,
	colPhys *[exprjit.MaxCols]int,
	colNode *[exprjit.MaxCols]int32,
	nCols *int,
	nodes []exprjit.Node,
	nNodes *int,
	in *exprjit.EvalInput,
	nullBufs *[exprjit.MaxCols][]uint64,
	nParams *int,
) (predNode int32, alwaysFalse, ok bool) {
	if len(preds) == 0 {
		return -1, false, true
	}
	em := jitPredEmitter{
		vs: vs, rows: rows, colPhys: colPhys, colNode: colNode, nCols: nCols,
		nodes: nodes, nNodes: nNodes, in: in, nullBufs: nullBufs, nParams: nParams,
		predNode: -1,
	}
	for i := range preds {
		p := &preds[i]
		var af, pok bool
		switch p.Kind {
		case PredInt64Range:
			af, pok = em.emitRange(p)
		case PredInt64In:
			af, pok = em.emitIn(p)
		default:
			return -1, false, false
		}
		if !pok {
			return -1, false, false
		}
		if af {
			return -1, true, true
		}
	}
	return em.predNode, false, true
}

func readFORAt(packed []byte, row, bw int) uint64 {
	switch bw {
	case 2:
		return uint64((packed[row>>2] >> (uint(row&3) * 2)) & 3)
	case 4:
		return uint64((packed[row>>1] >> (uint(row&1) * 4)) & 0xF)
	case 8:
		return uint64(packed[row])
	case 16:
		off := row << 1
		return uint64(packed[off]) | uint64(packed[off+1])<<8
	case 32:
		off := row << 2
		return uint64(packed[off]) | uint64(packed[off+1])<<8 | uint64(packed[off+2])<<16 | uint64(packed[off+3])<<24
	default:
		return 0
	}
}

func (j *compressedJoin) bindAllI64DimProbeSlots(in *exprjit.EvalInput, ap *i64HashAggPlan) {
	coord := j.coord
	j.bindI64ProbeTables(in)
	for i := range ap.nTargets {
		t := &ap.targetsBuf[i]
		if t.side == 1 {
			ps := t.probeSlot
			in.ProbeSlotKeys[ps] = coord.i64SlotKeys
			in.ProbeSlotOccupied[ps] = coord.i64SlotOcc
			in.ProbeSlotVals[ps] = t.slotVals
		}
	}
}

func (j *compressedJoin) tryBindFactTarget(
	vs *columnbatch.VerifiedStripe,
	rows, slot int,
	t *i64JoinTarget,
	in *exprjit.EvalInput,
	nullBufs *[exprjit.MaxCols][]uint64,
) (ct columnbatch.ColType, bw uint8, hasNulls, isALP, ok bool) {
	ct = vs.ColType(t.col)
	switch ct {
	case columnbatch.TypeInt64:
		fv, fok := bindJoinFORCol(vs, t.col, slot, rows, in, nullBufs)
		if !fok || (t.hasSumAvg && !forRangeSafeSum(fv.Base, fv.BitWidth, rows)) {
			return 0, 0, false, false, false
		}
		return ct, fv.BitWidth, fv.HasNulls, false, true
	case columnbatch.TypeFloat64:
		av, aok := bindJoinALPCol(vs, t.col, slot, rows, in, nullBufs)
		if !aok {
			return 0, 0, false, false, false
		}
		return ct, av.BitWidth, av.HasNulls, true, true
	default:
		return 0, 0, false, false, false
	}
}

func (j *compressedJoin) checkDimTargetOverflow(t *i64JoinTarget, rows int) bool {
	if !t.hasSumAvg || rows <= 0 {
		return true
	}
	maxAbs := max(absUint64I64(t.dimValMin), absUint64I64(t.dimValMax))
	return maxAbs <= uint64(math.MaxInt64)/uint64(rows)
}

func emitJoinProbeFilter(nodes []exprjit.Node, nNodes *int, predNode, keyNode int32, includeHashExists bool) (int32, bool) {
	filterNode, ok := pushJITNode(nodes, nNodes, exprjit.BloomProbe(0, keyNode))
	if !ok {
		return -1, false
	}
	if includeHashExists {
		hp, hok := pushJITNode(nodes, nNodes, exprjit.HashProbeSlotExists(0, keyNode))
		if !hok {
			return -1, false
		}
		bh, bhok := pushJITNode(nodes, nNodes, exprjit.Binary(exprjit.OpAnd, filterNode, hp))
		if !bhok {
			return -1, false
		}
		filterNode = bh
	}
	if predNode >= 0 {
		fn, fok := pushJITNode(nodes, nNodes, exprjit.Binary(exprjit.OpAnd, predNode, filterNode))
		if !fok {
			return -1, false
		}
		filterNode = fn
	}
	return filterNode, true
}

func joinAggOp(kind CompressedJoinAggKind, isF64 bool) exprjit.AggOp {
	switch kind {
	case JoinOutputCountCol:
		return exprjit.AggCount
	case JoinOutputSum, JoinOutputAvg:
		if isF64 {
			return exprjit.AggSumF64
		}
		return exprjit.AggSumI64
	case JoinOutputMin:
		if isF64 {
			return exprjit.AggMinF64
		}
		return exprjit.AggMinI64
	default:
		if isF64 {
			return exprjit.AggMaxF64
		}
		return exprjit.AggMaxI64
	}
}

func (j *compressedJoin) tryProbeFORAgg(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	ap *i64HashAggPlan,
) (bool, error) {
	if !ap.ready || !j.coord.i64DimUnique || !exprjit.NativeJITSupported() {
		return false, nil
	}
	if ap.grouped {
		return j.tryProbeFORGroupedAgg(sc, vs, rows, ap)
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
	colPhys[0] = j.spec.FactCol
	colNode[0] = keyNode
	nCols := 1
	nParams := 0

	var targetSlot [exprjit.MaxAggs]int
	var targetType [exprjit.MaxAggs]columnbatch.ColType
	var targetBW [exprjit.MaxAggs]uint8
	var targetHasNull [exprjit.MaxAggs]bool
	var targetIsALP [exprjit.MaxAggs]bool
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			if !j.checkDimTargetOverflow(t, rows) {
				return false, nil
			}
			targetType[ti] = columnbatch.TypeInt64
			continue
		}
		if t.col == j.spec.FactCol {
			ct := vs.ColType(t.col)
			if ct != columnbatch.TypeInt64 || (t.hasSumAvg && !forRangeSafeSum(keyFV.Base, keyFV.BitWidth, rows)) {
				return false, nil
			}
			targetSlot[ti], targetType[ti], targetBW[ti], targetHasNull[ti] = 0, ct, keyFV.BitWidth, keyFV.HasNulls
			continue
		}
		slot := -1
		for ci := range nCols {
			if colPhys[ci] == t.col {
				slot = ci
				break
			}
		}
		if slot < 0 {
			if nCols >= exprjit.MaxCols {
				return false, nil
			}
			slot = nCols
			nCols++
		}
		ct, bw, hn, ia, tok := j.tryBindFactTarget(vs, rows, slot, t, &s.in, &s.nullBufs)
		if !tok {
			return false, nil
		}
		colPhys[slot] = t.col
		targetSlot[ti], targetType[ti], targetBW[ti], targetHasNull[ti], targetIsALP[ti] = slot, ct, bw, hn, ia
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

	if ap.nTargets == 1 && (!ap.hasCountStar || ap.targetsBuf[0].side == 1 || !targetHasNull[0]) && (ap.targetsBuf[0].hasSumAvg || ap.targetsBuf[0].hasMinMax) {
		return j.evalI64JoinSingleTarget(sc, s, ap, predNode, keyNode, nCols, nNodes, targetSlot[0], targetType[0], targetBW[0], targetIsALP[0])
	}
	if i64JoinMultiAggNativeOK() {
		if ok, err := j.evalI64JoinMultiAgg(sc, s, ap, predNode, keyNode, nCols, nNodes, &targetSlot, &targetType, &targetBW, &targetIsALP, &colNode); err != nil || ok {
			return ok, err
		}
	}
	return j.evalI64JoinFilterIndices(sc, vs, rows, s, ap, keyFV, predNode, keyNode, nCols, nNodes)
}

func (j *compressedJoin) evalI64JoinSingleTarget(
	sc *CompressedExecScratch,
	s *i64JoinAggScratch,
	ap *i64HashAggPlan,
	predNode, keyNode int32,
	nCols, nNodes int,
	tSlot int,
	tType columnbatch.ColType,
	tBW uint8,
	tIsALP bool,
) (bool, error) {
	t := &ap.targetsBuf[0]
	filterNode, ok := emitJoinProbeFilter(s.nodesBuf[:], &nNodes, predNode, keyNode, t.side != 1)
	if !ok {
		return false, nil
	}
	var valNode int32
	if t.side == 1 {
		vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotI64(uint8(t.probeSlot), keyNode))
		if !vok {
			return false, nil
		}
		valNode = vn
	} else if tSlot == 0 {
		valNode = keyNode
	} else if tIsALP {
		vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefALP(uint8(tSlot), uint64(tBW), 0))
		if !vok {
			return false, nil
		}
		valNode = vn
	} else {
		vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, forOrBitPacked(uint8(tSlot), uint64(tBW), s.in.CompressedBase[tSlot]))
		if !vok {
			return false, nil
		}
		valNode = vn
	}
	prog := exprjit.Program{
		NumCols:    nCols,
		FilterNode: int(filterNode),
		ValueNode:  int(valNode),
		GroupCol:   -1,
		Sink:       columnarAggJITSink(tType, t.hasMinMax),
		FloatMode:  exprjit.FloatStrict,
		Nodes:      s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}
	w := &sc.join
	if t.hasSumAvg && s.res.Count > 0 {
		for k, out := range j.spec.Outputs {
			if out.Kind != JoinOutputSum && out.Kind != JoinOutputAvg {
				continue
			}
			if tType == columnbatch.TypeFloat64 {
				if math.IsInf(s.res.SumF64, 0) || math.IsNaN(s.res.SumF64) {
					return false, errColumnarNeedFallback
				}
				if _, ok := checkedAddFloat64(w.single[k].sumF64, s.res.SumF64); !ok {
					return false, errColumnarNeedFallback
				}
			} else if _, ok := checkedAddInt64(w.single[k].sumI64, s.res.Sum); !ok {
				return false, errColumnarNeedFallback
			}
		}
	}
	w.pairs += s.res.Count
	for k, out := range j.spec.Outputs {
		st := &w.single[k]
		st.count += int64(s.res.Count)
		if out.Kind == JoinOutputCountStar || out.Kind == JoinOutputCountCol {
			continue
		}
		st.colType = tType
		if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
			if tType == columnbatch.TypeFloat64 {
				st.sumF64 += s.res.SumF64
			} else {
				st.sumI64 += s.res.Sum
			}
		} else if s.res.HasMin {
			if tType == columnbatch.TypeFloat64 {
				mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, s.res.MinF64, s.res.MaxF64)
			} else {
				mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, s.res.Min, s.res.Max)
			}
		}
	}
	return true, nil
}

func (j *compressedJoin) evalI64JoinMultiAgg(
	sc *CompressedExecScratch,
	s *i64JoinAggScratch,
	ap *i64HashAggPlan,
	predNode, keyNode int32,
	nCols, nNodes int,
	targetSlot *[exprjit.MaxAggs]int,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
	targetBW *[exprjit.MaxAggs]uint8,
	targetIsALP *[exprjit.MaxAggs]bool,
	colNode *[exprjit.MaxCols]int32,
) (bool, error) {
	filterNode, fok := emitJoinProbeFilter(s.nodesBuf[:], &nNodes, predNode, keyNode, true)
	if !fok {
		return false, nil
	}
	var tNode [exprjit.MaxAggs]int32
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotI64(uint8(t.probeSlot), keyNode))
			if !vok {
				return false, nil
			}
			tNode[ti] = vn
		} else if colNode[targetSlot[ti]] >= 0 {
			tNode[ti] = colNode[targetSlot[ti]]
		} else if targetIsALP[ti] {
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefALP(uint8(targetSlot[ti]), uint64(targetBW[ti]), 0))
			if !vok {
				return false, nil
			}
			tNode[ti] = vn
			colNode[targetSlot[ti]] = vn
		} else {
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, forOrBitPacked(uint8(targetSlot[ti]), uint64(targetBW[ti]), s.in.CompressedBase[targetSlot[ti]]))
			if !vok {
				return false, nil
			}
			tNode[ti] = vn
			colNode[targetSlot[ti]] = vn
		}
	}
	nOut := len(j.spec.Outputs)
	for k, out := range j.spec.Outputs {
		ti := ap.outTarget[k]
		if out.Kind == JoinOutputCountStar {
			s.aggsBuf[k] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			continue
		}
		s.aggsBuf[k] = exprjit.AggSpec{Op: joinAggOp(out.Kind, targetType[ti] == columnbatch.TypeFloat64), ValueNode: tNode[ti]}
	}
	prog := exprjit.Program{
		NumCols:    nCols,
		FilterNode: int(filterNode),
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkMultiAgg,
		Aggs:       s.aggsBuf[:nOut],
		FloatMode:  exprjit.FloatStrict,
		Nodes:      s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}
	return j.commitI64MultiAggResults(sc, s, ap, targetType)
}

func (j *compressedJoin) commitI64MultiAggResults(
	sc *CompressedExecScratch,
	s *i64JoinAggScratch,
	ap *i64HashAggPlan,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
) (bool, error) {
	w := &sc.join
	for k, out := range j.spec.Outputs {
		if out.Kind != JoinOutputSum && out.Kind != JoinOutputAvg {
			continue
		}
		ar := &s.res.AggResults[k]
		if ar.Count == 0 {
			continue
		}
		if targetType[ap.outTarget[k]] == columnbatch.TypeFloat64 {
			if math.IsInf(ar.SumF64, 0) || math.IsNaN(ar.SumF64) {
				return false, errColumnarNeedFallback
			}
			if _, ok := checkedAddFloat64(w.single[k].sumF64, ar.SumF64); !ok {
				return false, errColumnarNeedFallback
			}
		} else if _, ok := checkedAddInt64(w.single[k].sumI64, ar.SumI64); !ok {
			return false, errColumnarNeedFallback
		}
	}
	w.pairs += s.res.Count
	for k, out := range j.spec.Outputs {
		st := &w.single[k]
		ar := &s.res.AggResults[k]
		st.count += int64(ar.Count)
		if out.Kind == JoinOutputCountStar || out.Kind == JoinOutputCountCol {
			continue
		}
		isF64 := targetType[ap.outTarget[k]] == columnbatch.TypeFloat64
		st.colType = targetType[ap.outTarget[k]]
		switch out.Kind {
		case JoinOutputSum, JoinOutputAvg:
			if isF64 {
				st.sumF64 += ar.SumF64
			} else {
				st.sumI64 += ar.SumI64
			}
		case JoinOutputMin:
			if ar.HasVal {
				if isF64 {
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, ar.MinF64, ar.MinF64)
				} else {
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, ar.MinI64, ar.MinI64)
				}
			}
		case JoinOutputMax:
			if ar.HasVal {
				if isF64 {
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, ar.MaxF64, ar.MaxF64)
				} else {
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, ar.MaxI64, ar.MaxI64)
				}
			}
		}
	}
	return true, nil
}

func validateI64FilterTargets(
	vs *columnbatch.VerifiedStripe,
	rows int,
	ap *i64HashAggPlan,
	checkSumSafe bool,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
	targetFOR *[exprjit.MaxAggs]columnbatch.RawFORView,
	targetALP *[exprjit.MaxAggs]columnbatch.RawALPView,
	j *compressedJoin,
) bool {
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			if checkSumSafe && !j.checkDimTargetOverflow(t, rows) {
				return false
			}
			targetType[ti] = columnbatch.TypeInt64
			continue
		}
		ct := vs.ColType(t.col)
		targetType[ti] = ct
		switch ct {
		case columnbatch.TypeInt64:
			fv, fok := vs.RawFORCol(t.col)
			if !fok || !isValidFORALPWidth(fv.BitWidth) || (rows*int(fv.BitWidth)+7)>>3 > len(fv.Packed) {
				return false
			}
			if checkSumSafe && t.hasSumAvg && !forRangeSafeSum(fv.Base, fv.BitWidth, rows) {
				return false
			}
			targetFOR[ti] = fv
		case columnbatch.TypeFloat64:
			av, aok := vs.RawALPCol(t.col)
			if !aok || av.Exp != 0 || av.ExcCount != 0 || !isValidFORALPWidth(av.BitWidth) || (rows*int(av.BitWidth)+7)>>3 > len(av.Packed) {
				return false
			}
			targetALP[ti] = av
		default:
			return false
		}
	}
	return true
}

func accumulateI64FilterCell(
	st *columnarAggState,
	kind CompressedJoinAggKind,
	ct columnbatch.ColType,
	row int,
	t *i64JoinTarget,
	dimSlot int,
	fv *columnbatch.RawFORView,
	av *columnbatch.RawALPView,
) (bool, error) {
	st.count++
	if kind == JoinOutputCountCol {
		return true, nil
	}
	st.colType = ct
	if ct == columnbatch.TypeFloat64 {
		v := float64(av.Base+int64(readFORAt(av.Packed, row, int(av.BitWidth)))) * av.Scale
		if kind == JoinOutputSum || kind == JoinOutputAvg {
			ns, ok := checkedAddFloat64(st.sumF64, v)
			if !ok {
				return false, errColumnarNeedFallback
			}
			st.sumF64 = ns
		} else {
			mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, v, v)
		}
		return true, nil
	}
	var v int64
	if t.side == 1 {
		v = t.slotVals[dimSlot]
	} else {
		v = fv.Base + int64(readFORAt(fv.Packed, row, int(fv.BitWidth)))
	}
	if kind == JoinOutputSum || kind == JoinOutputAvg {
		ns, ok := checkedAddInt64(st.sumI64, v)
		if !ok {
			return false, errColumnarNeedFallback
		}
		st.sumI64 = ns
	} else {
		mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, v, v)
	}
	return true, nil
}

func decodeI64TargetNulls(
	rows int,
	ap *i64HashAggPlan,
	targetType *[exprjit.MaxAggs]columnbatch.ColType,
	targetFOR *[exprjit.MaxAggs]columnbatch.RawFORView,
	targetALP *[exprjit.MaxAggs]columnbatch.RawALPView,
	s *i64JoinAggScratch,
	targetNulls *[exprjit.MaxAggs][]uint64,
) {
	for ti := range ap.nTargets {
		if ap.targetsBuf[ti].side == 1 {
			continue
		}
		var hasNulls bool
		var nullData []byte
		if targetType[ti] == columnbatch.TypeInt64 {
			hasNulls, nullData = targetFOR[ti].HasNulls, targetFOR[ti].NullData
		} else {
			hasNulls, nullData = targetALP[ti].HasNulls, targetALP[ti].NullData
		}
		if hasNulls {
			s.valNulls[ti] = columnbatch.DecodeNullWordsInto(s.valNulls[ti], nullData, rows)
			targetNulls[ti] = s.valNulls[ti]
		} else {
			targetNulls[ti] = nil
		}
	}
}

func (j *compressedJoin) evalI64JoinFilterIndices(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	s *i64JoinAggScratch,
	ap *i64HashAggPlan,
	keyFV columnbatch.RawFORView,
	predNode, keyNode int32,
	nCols, nNodes int,
) (bool, error) {
	keyBW := int(keyFV.BitWidth)
	if ap.hasDimTarget && (rows*keyBW+7)>>3 > len(keyFV.Packed) {
		return false, nil
	}
	var targetType [exprjit.MaxAggs]columnbatch.ColType
	var targetFOR [exprjit.MaxAggs]columnbatch.RawFORView
	var targetALP [exprjit.MaxAggs]columnbatch.RawALPView
	var targetNulls [exprjit.MaxAggs][]uint64
	if !validateI64FilterTargets(vs, rows, ap, false, &targetType, &targetFOR, &targetALP, j) {
		return false, nil
	}
	decodeI64TargetNulls(rows, ap, &targetType, &targetFOR, &targetALP, s, &targetNulls)

	filterNode, fok := emitJoinProbeFilter(s.nodesBuf[:], &nNodes, predNode, keyNode, true)
	if !fok {
		return false, nil
	}
	s.hitBuf = resize(s.hitBuf, rows)
	s.in.OutIndices = s.hitBuf[:rows]
	prog := exprjit.Program{
		NumCols:    nCols,
		FilterNode: int(filterNode),
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkFilterIndices,
		Nodes:      s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}
	if s.res.Count == 0 {
		return true, nil
	}
	hits := s.hitBuf[:s.res.Count]
	nOut := len(j.spec.Outputs)
	copy(s.tmpSingle[:nOut], sc.join.single[:nOut])

	for _, li := range hits {
		r := int(li)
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
			if out.Kind == JoinOutputCountStar {
				s.tmpSingle[k].count++
				continue
			}
			ti := ap.outTarget[k]
			t := &ap.targetsBuf[ti]
			if t.side == 0 && targetNulls[ti] != nil && (targetNulls[ti][r>>6]>>(uint(r)&63))&1 != 0 {
				continue
			}
			if ok, err := accumulateI64FilterCell(&s.tmpSingle[k], out.Kind, targetType[ti], r, t, dimSlot, &targetFOR[ti], &targetALP[ti]); !ok || err != nil {
				return ok, err
			}
		}
	}
	copy(sc.join.single[:nOut], s.tmpSingle[:nOut])
	sc.join.pairs += s.res.Count
	return true, nil
}
