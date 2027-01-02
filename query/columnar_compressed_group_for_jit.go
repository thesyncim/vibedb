package query

import (
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
)

type compressedGroupJITScratch struct {
	spec          compressedGroupAggSpec
	grp           [denseFORGroupChunk]int64
	grp2          [denseFORGroupChunk]int64
	nodesBuf      [exprjit.MaxOps]exprjit.Node
	types         [exprjit.MaxCols]columnbatch.ColType
	forBase       [exprjit.MaxCols]int64
	forBW         [exprjit.MaxCols]uint8
	isALP         [exprjit.MaxCols]bool
	alpFac        [exprjit.MaxCols]uint8
	hasNulls      [exprjit.MaxCols]bool
	nullBuf       [exprjit.MaxCols][]uint64
	colNodeIdx    [exprjit.MaxCols]int32
	rawColNodeIdx [exprjit.MaxCols]int32
	aggs          [exprjit.MaxAggs]exprjit.AggSpec
	hashKeys      []int64
	hashKeys2     []int64
	hashCounts    []uint64
	hashTouched   []uint32
	hashAggVals   [exprjit.MaxAggs][]int64
	hashAggCounts [exprjit.MaxAggs][]uint64
	in            exprjit.EvalInput
	res           exprjit.EvalResult
	nI64P         int
	nF64P         int
}

func (s *compressedGroupJITScratch) reset() {
	// The spec borrows the plan, batch mapping and two FOR views.
	s.spec.p, s.spec.valToBatch = nil, nil
	clear(s.spec.grpViews[:])
	s.in = exprjit.EvalInput{}
	s.res = exprjit.EvalResult{}
	s.nI64P = 0
	s.nF64P = 0
}

func (s *compressedGroupJITScratch) ensureDenseBufs(slots, nAggs int) {
	for ai := range nAggs {
		if cap(s.hashAggCounts[ai]) < slots {
			s.hashAggCounts[ai] = make([]uint64, slots)
		} else {
			s.hashAggCounts[ai] = s.hashAggCounts[ai][:slots]
		}
		if s.aggs[ai].Op != exprjit.AggCount {
			if cap(s.hashAggVals[ai]) < slots {
				s.hashAggVals[ai] = make([]int64, slots)
			} else {
				s.hashAggVals[ai] = s.hashAggVals[ai][:slots]
			}
		}
	}
}

func (s *compressedGroupJITScratch) ensureHashBufs(hCap, nAggs int, needKey2 bool) {
	if cap(s.hashKeys) < hCap {
		s.hashKeys = make([]int64, hCap)
	} else {
		s.hashKeys = s.hashKeys[:hCap]
	}
	if needKey2 {
		if cap(s.hashKeys2) < hCap {
			s.hashKeys2 = make([]int64, hCap)
		} else {
			s.hashKeys2 = s.hashKeys2[:hCap]
		}
	}
	if cap(s.hashCounts) < hCap {
		s.hashCounts = make([]uint64, hCap)
	} else {
		s.hashCounts = s.hashCounts[:hCap]
	}
	if cap(s.hashTouched) < hCap {
		s.hashTouched = make([]uint32, hCap)
	} else {
		s.hashTouched = s.hashTouched[:hCap]
	}
	for ai := range nAggs {
		if cap(s.hashAggCounts[ai]) < hCap {
			s.hashAggCounts[ai] = make([]uint64, hCap)
		} else {
			s.hashAggCounts[ai] = s.hashAggCounts[ai][:hCap]
		}
		if s.aggs[ai].Op != exprjit.AggCount {
			if cap(s.hashAggVals[ai]) < hCap {
				s.hashAggVals[ai] = make([]int64, hCap)
			} else {
				s.hashAggVals[ai] = s.hashAggVals[ai][:hCap]
			}
		}
	}
}

func (s *compressedGroupJITScratch) clearHashTouched(touched []uint32, nAggs int) {
	for _, sl := range touched {
		s.hashCounts[sl] = 0
		for ai := range nAggs {
			s.hashAggCounts[ai][sl] = 0
			if s.aggs[ai].Op != exprjit.AggCount {
				s.hashAggVals[ai][sl] = 0
			}
		}
	}
}

func (s *compressedGroupJITScratch) clearHashFull(hCap, nAggs int) {
	clear(s.hashCounts[:hCap])
	for ai := range nAggs {
		clear(s.hashAggCounts[ai][:hCap])
		if s.aggs[ai].Op != exprjit.AggCount {
			clear(s.hashAggVals[ai][:hCap])
		}
	}
}

var (
	compressedGroupMultiAggProbeOnce sync.Once
	compressedGroupMultiAggNativeRes bool
)

func compressedGroupMultiAggNativeOK() bool {
	compressedGroupMultiAggProbeOnce.Do(func() {
		if !exprjit.NativeJITSupported() {
			return
		}
		cc := getVCSDInstantJIT().Cache()
		if cc == nil {
			return
		}
		for _, sink := range []exprjit.SinkKind{exprjit.SinkGroupMultiAgg, exprjit.SinkHashGroupMultiAgg} {
			mg := 0
			if sink == exprjit.SinkGroupMultiAgg {
				mg = 8
			}
			prog := exprjit.Program{
				NumCols: 3,
				Nodes: []exprjit.Node{
					exprjit.ColRefFOR(0, 8, 0),
					exprjit.ColRefALP(1, 8, 0),
				},
				FilterNode: -1,
				ValueNode:  -1,
				GroupCol:   2,
				MaxGroups:  mg,
				Sink:       sink,
				Aggs: []exprjit.AggSpec{
					{Op: exprjit.AggCount, ValueNode: -1},
					{Op: exprjit.AggSumI64, ValueNode: 0},
					{Op: exprjit.AggSumF64, ValueNode: 1},
				},
				FloatMode: exprjit.FloatStrict,
			}
			cp, err := cc.Compile(&prog)
			if err != nil || cp == nil {
				return
			}
			native := cp.Info().Native
			cp.Release()
			if !native {
				return
			}
		}
		compressedGroupMultiAggNativeRes = true
	})
	return compressedGroupMultiAggNativeRes
}

type compressedGroupAggSpec struct {
	p            *plan
	valToBatch   []int
	slots        [exprjit.MaxCols]int
	physCols     [exprjit.MaxCols]int
	nCompCols    int
	nGroupCols   int
	grpPhys      [2]int
	grpViews     [2]columnbatch.RawFORView
	nPlanAggs    int
	planColIdx   [exprjit.MaxAggs]int
	aggColIdx    [exprjit.MaxAggs]int
	aggKind      [exprjit.MaxAggs]aggKind
	aggIsSumAvg  [exprjit.MaxAggs]bool
	aggIsMinMax  [exprjit.MaxAggs]bool
	hasCountStar bool
	presenceSlot int
}

type compressedGroupBuilder struct {
	spec  *compressedGroupAggSpec
	s     *compressedGroupJITScratch
	nodes []exprjit.Node
}

func bindGroupStripeColFORALP(
	vs *columnbatch.VerifiedStripe,
	physCol, slot, blockRows int,
	s *compressedGroupJITScratch,
) (hasNulls, ok bool) {
	ct := vs.ColType(physCol)
	switch ct {
	case columnbatch.TypeInt64:
		fv, fok := vs.RawFORCol(physCol)
		if !fok || !isValidFORALPWidth(fv.BitWidth) {
			return false, false
		}
		s.types[slot] = ct
		s.forBase[slot], s.forBW[slot], s.isALP[slot] = fv.Base, fv.BitWidth, false
		s.in.CompressedCols[slot] = fv.Packed
		if fv.HasNulls {
			s.nullBuf[slot] = columnbatch.DecodeNullWordsInto(s.nullBuf[slot], fv.NullData, blockRows)
			if len(s.nullBuf[slot]) < columnbatch.NullWords(blockRows) {
				return false, false
			}
			s.in.ColNulls[slot] = s.nullBuf[slot]
		}
		s.hasNulls[slot] = fv.HasNulls
		return fv.HasNulls, true
	case columnbatch.TypeFloat64:
		av, aok := vs.RawALPCol(physCol)
		if !aok || av.Exp != 0 || av.ExcCount != 0 || !isValidFORALPWidth(av.BitWidth) {
			return false, false
		}
		s.types[slot] = ct
		s.forBase[slot], s.forBW[slot], s.isALP[slot], s.alpFac[slot] = av.Base, av.BitWidth, true, av.Fac
		s.in.CompressedCols[slot] = av.Packed
		s.in.ALPScale[slot] = av.Scale
		if av.HasNulls {
			s.nullBuf[slot] = columnbatch.DecodeNullWordsInto(s.nullBuf[slot], av.NullData, blockRows)
			if len(s.nullBuf[slot]) < columnbatch.NullWords(blockRows) {
				return false, false
			}
			s.in.ColNulls[slot] = s.nullBuf[slot]
		}
		s.hasNulls[slot] = av.HasNulls
		return av.HasNulls, true
	default:
		return false, false
	}
}

func (p *plan) matchCompressedGroupAgg(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	projCols []int,
	needWhere bool,
) (compressedGroupAggSpec, bool) {
	nGrp := len(p.groupCols)
	if nGrp < 1 || nGrp > 2 || len(p.columns) == 0 || len(p.columns) > exprjit.MaxAggs {
		return compressedGroupAggSpec{}, false
	}
	spec := compressedGroupAggSpec{
		p:            p,
		valToBatch:   sc.valToBatch,
		nGroupCols:   nGrp,
		presenceSlot: -1,
	}
	for gi := range nGrp {
		vc := p.groupCols[gi]
		if vc < 0 || vc >= len(sc.valToBatch) {
			return compressedGroupAggSpec{}, false
		}
		bs := sc.valToBatch[vc]
		if bs < 0 || bs >= len(projCols) {
			return compressedGroupAggSpec{}, false
		}
		phys := projCols[bs]
		gv, gok := vs.RawFORCol(phys)
		if !gok || gv.HasNulls || gv.AllNull || (gv.BitWidth != 0 && !isValidFORALPWidth(gv.BitWidth)) {
			return compressedGroupAggSpec{}, false
		}
		spec.grpPhys[gi] = phys
		spec.grpViews[gi] = gv
	}
	maxComp := exprjit.MaxCols - nGrp
	addSlot := func(s int) (int, bool) {
		if s < 0 || s >= len(projCols) {
			return -1, false
		}
		if idx := slices.Index(spec.slots[:spec.nCompCols], s); idx >= 0 {
			return idx, true
		}
		if spec.nCompCols >= maxComp {
			return -1, false
		}
		idx := spec.nCompCols
		spec.slots[idx] = s
		spec.nCompCols++
		return idx, true
	}
	if needWhere {
		if !collectVCSDWhereSlots(p.where, sc.valToBatch, spec.slots[:maxComp], &spec.nCompCols) {
			return compressedGroupAggSpec{}, false
		}
	}
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if slices.Index(p.groupCols, pc.value) < 0 {
				return compressedGroupAggSpec{}, false
			}
		case aggCount:
			ai := spec.nPlanAggs
			spec.planColIdx[ai] = ci
			spec.aggKind[ai] = aggCount
			if pc.value < 0 {
				spec.hasCountStar = true
				spec.aggColIdx[ai] = -1
				if spec.presenceSlot < 0 {
					spec.presenceSlot = ai
				}
			} else {
				if pc.value >= len(sc.valToBatch) {
					return compressedGroupAggSpec{}, false
				}
				idx, ok := addSlot(sc.valToBatch[pc.value])
				if !ok {
					return compressedGroupAggSpec{}, false
				}
				spec.aggColIdx[ai] = idx
			}
			spec.nPlanAggs++
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return compressedGroupAggSpec{}, false
			}
			idx, ok := addSlot(sc.numToBatch[pc.num])
			if !ok {
				return compressedGroupAggSpec{}, false
			}
			ai := spec.nPlanAggs
			spec.planColIdx[ai] = ci
			spec.aggColIdx[ai] = idx
			spec.aggKind[ai] = pc.agg
			if pc.agg == aggSum || pc.agg == aggAvg {
				spec.aggIsSumAvg[ai] = true
			} else {
				spec.aggIsMinMax[ai] = true
			}
			spec.nPlanAggs++
		default:
			return compressedGroupAggSpec{}, false
		}
	}
	if spec.nPlanAggs == 0 || !resolveVCSDPhysCols(spec.slots[:spec.nCompCols], projCols, spec.physCols[:spec.nCompCols]) {
		return compressedGroupAggSpec{}, false
	}
	return spec, true
}

func sliceCompressedGroupChunk(
	s *compressedGroupJITScratch,
	spec *compressedGroupAggSpec,
	fullComp [exprjit.MaxCols][]byte,
	fullNull [exprjit.MaxCols][]uint64,
	start, n int,
) {
	if start == 0 && n == s.in.RowCount {
		return
	}
	wOff := start >> 6
	wEnd := (start + n + 63) >> 6
	for i := range spec.nCompCols {
		bw := int(s.forBW[i])
		bOff := (start * bw) >> 3
		bLen := (n*bw + 7) >> 3
		s.in.CompressedCols[i] = fullComp[i][bOff : bOff+bLen]
		if s.hasNulls[i] {
			s.in.ColNulls[i] = fullNull[i][wOff:wEnd]
		}
	}
}

func findInt64Pair(g *columnarGroupTable, k1, k2 int64) int {
	if len(g.buckets) == 0 {
		return -1
	}
	h := columnbatch.MixHash64(columnbatch.MixHash64(0, uint64(k1)), uint64(k2))
	mask := uint64(len(g.buckets) - 1)
	slot := h & mask
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			return -1
		}
		e := &g.entries[idx-1]
		if e.hash == h && !g.keys[e.keyStart].isNull && g.keys[e.keyStart].i64 == k1 &&
			!g.keys[e.keyStart+1].isNull && g.keys[e.keyStart+1].i64 == k2 {
			return int(idx - 1)
		}
		slot = (slot + 1) & mask
	}
}

func findOrInsertInt64Pair(g *columnarGroupTable, k1, k2 int64, planCols []planColumn) int {
	h := columnbatch.MixHash64(columnbatch.MixHash64(0, uint64(k1)), uint64(k2))
	slot, existing := g.probeBucket(h, func(e *columnarGroupEntry) bool {
		return !g.keys[e.keyStart].isNull && g.keys[e.keyStart].i64 == k1 &&
			!g.keys[e.keyStart+1].isNull && g.keys[e.keyStart+1].i64 == k2
	})
	if existing >= 0 {
		return existing
	}
	keyStart := len(g.keys)
	g.keys = append(g.keys,
		columnarGroupKeyVal{typ: columnbatch.TypeInt64, i64: k1},
		columnarGroupKeyVal{typ: columnbatch.TypeInt64, i64: k2},
	)
	g.keyStrs = append(g.keyStrs, germanString{}, germanString{})
	return g.insertEntry(slot, h, keyStart, g.initAggStates(planCols))
}

func checkAndMergeCompressedGroupSlot(
	spec *compressedGroupAggSpec,
	s *compressedGroupJITScratch,
	promotedALP *[exprjit.MaxCols]bool,
	hoistedFORBase *[exprjit.MaxCols]bool,
	slot int,
	ei int,
	ww *fileColumnarWorker,
	apply bool,
) bool {
	aggStart := 0
	if apply {
		aggStart = ww.groups.entries[ei].aggStart
	}
	for ai := range spec.nPlanAggs {
		cnt := s.hashAggCounts[ai][slot]
		if cnt == 0 {
			continue
		}
		kind := spec.aggKind[ai]
		planIdx := spec.planColIdx[ai]
		if kind == aggCount {
			if apply {
				ww.groups.aggs[aggStart+planIdx].count += int64(cnt)
			}
			continue
		}
		tIdx := spec.aggColIdx[ai]
		tType := s.types[tIdx]
		rawVal := s.hashAggVals[ai][slot]
		if promotedALP[tIdx] {
			base := s.forBase[tIdx]
			scale := s.in.ALPScale[tIdx]
			if spec.aggIsSumAvg[ai] {
				sumF := float64(rawVal+int64(cnt)*base) * scale
				if math.IsInf(sumF, 0) || math.IsNaN(sumF) {
					return false
				}
				if ei >= 0 {
					st := &ww.groups.aggs[ww.groups.entries[ei].aggStart+planIdx]
					if _, ok := checkedAddFloat64(st.sumF64, sumF); !ok {
						return false
					}
				}
				if apply {
					st := &ww.groups.aggs[aggStart+planIdx]
					st.colType = tType
					st.count += int64(cnt)
					st.sumF64 += sumF
				}
			} else if apply {
				vF := float64(rawVal+base) * scale
				st := &ww.groups.aggs[aggStart+planIdx]
				st.colType = tType
				st.count += int64(cnt)
				mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, vF, vF)
			}
			continue
		}
		if tType == columnbatch.TypeFloat64 {
			vF := math.Float64frombits(uint64(rawVal))
			if spec.aggIsSumAvg[ai] {
				if math.IsInf(vF, 0) || math.IsNaN(vF) {
					return false
				}
				if ei >= 0 {
					st := &ww.groups.aggs[ww.groups.entries[ei].aggStart+planIdx]
					if _, ok := checkedAddFloat64(st.sumF64, vF); !ok {
						return false
					}
				}
				if apply {
					st := &ww.groups.aggs[aggStart+planIdx]
					st.colType = tType
					st.count += int64(cnt)
					st.sumF64 += vF
				}
			} else if apply {
				st := &ww.groups.aggs[aggStart+planIdx]
				st.colType = tType
				st.count += int64(cnt)
				mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, vF, vF)
			}
			continue
		}
		base := int64(0)
		if hoistedFORBase[tIdx] {
			base = s.forBase[tIdx]
		}
		if spec.aggIsSumAvg[ai] {
			sumI := rawVal + int64(cnt)*base
			if ei >= 0 {
				st := &ww.groups.aggs[ww.groups.entries[ei].aggStart+planIdx]
				if _, ok := checkedAddInt64(st.sumI64, sumI); !ok {
					return false
				}
			}
			if apply {
				st := &ww.groups.aggs[aggStart+planIdx]
				st.colType = tType
				st.count += int64(cnt)
				st.sumI64 += sumI
			}
		} else if apply {
			vI := rawVal + base
			st := &ww.groups.aggs[aggStart+planIdx]
			st.colType = tType
			st.count += int64(cnt)
			mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, vI, vI)
		}
	}
	return true
}

func (p *plan) tryEvalCompressedGroupMultiAggJIT(
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	projCols []int,
	needWhere bool,
	ww *fileColumnarWorker,
) bool {
	if !exprjit.NativeJITSupported() || !compressedGroupMultiAggNativeOK() {
		return false
	}
	s := ww.ensureGroupJIT()
	defer s.reset()
	spec, ok := p.matchCompressedGroupAgg(sc, vs, projCols, needWhere)
	if !ok {
		return false
	}
	s.spec = spec
	sp := &s.spec

	var fullComp [exprjit.MaxCols][]byte
	var fullNull [exprjit.MaxCols][]uint64
	s.in.ColNoNullMask = 0
	anyAggNulls := false
	for i := range sp.nCompCols {
		s.in.CompressedCols[i] = nil
		s.in.CompressedBase[i] = 0
		s.in.ColNulls[i] = nil
		s.in.ALPScale[i] = 0
		s.hasNulls[i] = false
		hasNulls, bindOK := bindGroupStripeColFORALP(vs, sp.physCols[i], i, blockRows, s)
		if !bindOK {
			return false
		}
		fullComp[i] = s.in.CompressedCols[i]
		fullNull[i] = s.in.ColNulls[i]
		if !hasNulls {
			s.in.ColNoNullMask |= uint32(1) << uint(i)
		}
	}
	for ai := range sp.nPlanAggs {
		cIdx := sp.aggColIdx[ai]
		if cIdx < 0 {
			continue
		}
		if s.hasNulls[cIdx] {
			anyAggNulls = true
		}
		if sp.aggIsSumAvg[ai] && s.types[cIdx] == columnbatch.TypeInt64 &&
			!forRangeSafeSum(s.forBase[cIdx], s.forBW[cIdx], blockRows) {
			return false
		}
	}

	b := compressedGroupBuilder{spec: sp, s: s}
	b.reset()
	filtNode := -1
	if needWhere {
		fn, okW := b.lower(p.where)
		if !okW {
			return false
		}
		filtNode = int(fn)
	}

	var promotedALP [exprjit.MaxCols]bool
	var hoistedFORBase [exprjit.MaxCols]bool
	var hoistedNode [exprjit.MaxCols]int32
	for i := range sp.nCompCols {
		hoistedNode[i] = -1
	}
	for ai := range sp.nPlanAggs {
		tIdx := sp.aggColIdx[ai]
		if tIdx < 0 {
			s.aggs[ai] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			continue
		}
		tType := s.types[tIdx]
		vn := s.colNodeIdx[tIdx]
		if hoistedNode[tIdx] >= 0 {
			vn = hoistedNode[tIdx]
		} else if vn < 0 && tType == columnbatch.TypeFloat64 && s.isALP[tIdx] &&
			alpRangeSafeInt53Sum(s.forBase[tIdx], s.forBW[tIdx], s.alpFac[tIdx], blockRows) &&
			forRawSumSafe(s.forBW[tIdx], blockRows) {
			var okV bool
			vn, okV = b.push(exprjit.ColRefBitPacked(uint8(tIdx), uint64(s.forBW[tIdx])))
			if !okV {
				return false
			}
			promotedALP[tIdx] = true
			hoistedNode[tIdx] = vn
		} else if vn < 0 && tType == columnbatch.TypeInt64 && !s.isALP[tIdx] && s.forBase[tIdx] != 0 &&
			forRangeSafeSum(s.forBase[tIdx], s.forBW[tIdx], blockRows) &&
			forRawSumSafe(s.forBW[tIdx], blockRows) {
			if s.rawColNodeIdx[tIdx] >= 0 {
				vn = s.rawColNodeIdx[tIdx]
			} else {
				var okV bool
				vn, okV = b.push(exprjit.ColRefBitPacked(uint8(tIdx), uint64(s.forBW[tIdx])))
				if !okV {
					return false
				}
			}
			hoistedFORBase[tIdx] = true
			hoistedNode[tIdx] = vn
		} else if vn < 0 {
			var okV bool
			vn, okV = b.emitColRef(tIdx)
			if !okV {
				return false
			}
			s.colNodeIdx[tIdx] = vn
		}
		opType := tType
		if promotedALP[tIdx] {
			opType = columnbatch.TypeInt64
		}
		op, okOp := multiAggOpOf(sp.aggKind[ai], opType)
		if !okOp {
			return false
		}
		s.aggs[ai] = exprjit.AggSpec{Op: op, ValueNode: vn}
	}

	useDense := sp.nGroupCols == 1 && sp.grpViews[0].BitWidth <= denseFORGroupMaxBW
	nAggs := sp.nPlanAggs
	if useDense && anyAggNulls && sp.presenceSlot < 0 {
		if nAggs >= exprjit.MaxAggs {
			return false
		}
		sp.presenceSlot = nAggs
		s.aggs[nAggs] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
		nAggs++
	}

	grpSlot := sp.nCompCols
	grpSlot2 := sp.nCompCols + 1
	numCols := sp.nCompCols + sp.nGroupCols
	s.in.ColNoNullMask |= uint32(1) << uint(grpSlot)
	if sp.nGroupCols == 2 {
		s.in.ColNoNullMask |= uint32(1) << uint(grpSlot2)
	}
	if len(b.nodes) == 0 {
		if _, okD := b.push(exprjit.ColRef(uint8(grpSlot))); !okD {
			return false
		}
	}

	if useDense {
		return p.runCompressedDenseGroupJIT(s, sp, b.nodes, numCols, grpSlot, filtNode, nAggs, blockRows, fullComp, fullNull, &promotedALP, &hoistedFORBase, ww)
	}
	return p.runCompressedHashGroupJIT(s, sp, b.nodes, numCols, grpSlot, grpSlot2, filtNode, nAggs, blockRows, fullComp, fullNull, &promotedALP, &hoistedFORBase, ww)
}

func (p *plan) runCompressedDenseGroupJIT(
	s *compressedGroupJITScratch,
	spec *compressedGroupAggSpec,
	nodes []exprjit.Node,
	numCols, grpSlot, filtNode, nAggs, blockRows int,
	fullComp [exprjit.MaxCols][]byte,
	fullNull [exprjit.MaxCols][]uint64,
	promotedALP *[exprjit.MaxCols]bool,
	hoistedFORBase *[exprjit.MaxCols]bool,
	ww *fileColumnarWorker,
) bool {
	numSlots := 1 << spec.grpViews[0].BitWidth
	s.ensureDenseBufs(numSlots, nAggs)
	defer func() {
		for ai := range nAggs {
			clear(s.hashAggCounts[ai][:numSlots])
			if s.aggs[ai].Op != exprjit.AggCount {
				clear(s.hashAggVals[ai][:numSlots])
			}
		}
	}()
	for ai := range nAggs {
		s.in.HashAggCounts[ai] = s.hashAggCounts[ai][:numSlots]
		if s.aggs[ai].Op != exprjit.AggCount {
			s.in.HashAggVals[ai] = s.hashAggVals[ai][:numSlots]
		}
	}
	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    numCols,
		FilterNode: filtNode,
		ValueNode:  -1,
		GroupCol:   grpSlot,
		MaxGroups:  numSlots,
		Sink:       exprjit.SinkGroupMultiAgg,
		Aggs:       s.aggs[:nAggs],
		FloatMode:  exprjit.FloatStrict,
	}
	jit := getVCSDInstantJIT()
	for start := 0; start < blockRows; start += denseFORGroupChunk {
		n := min(denseFORGroupChunk, blockRows-start)
		if !unpackGroupFORChunk(s.grp[:], spec.grpViews[0], start, n, 0) {
			return false
		}
		s.in.RowCount = n
		s.in.Cols[grpSlot] = s.grp[:n]
		sliceCompressedGroupChunk(s, spec, fullComp, fullNull, start, n)
		s.res = exprjit.EvalResult{}
		if err := jit.Eval(&prog, &s.in, &s.res); err != nil {
			return false
		}
	}

	grpBase := spec.grpViews[0].Base
	slotPresent := func(g int) bool {
		if spec.presenceSlot >= 0 {
			return s.hashAggCounts[spec.presenceSlot][g] > 0
		}
		for ai := range spec.nPlanAggs {
			if s.hashAggCounts[ai][g] > 0 {
				return true
			}
		}
		return false
	}
	for g := range numSlots {
		if !slotPresent(g) {
			continue
		}
		ei := ww.groups.findInt64(grpBase + int64(g))
		if !checkAndMergeCompressedGroupSlot(spec, s, promotedALP, hoistedFORBase, g, ei, ww, false) {
			return false
		}
	}
	for g := range numSlots {
		if !slotPresent(g) {
			continue
		}
		ei := ww.groups.findOrInsertInt64(grpBase+int64(g), columnbatch.TypeInt64, 0, p.columns)
		checkAndMergeCompressedGroupSlot(spec, s, promotedALP, hoistedFORBase, g, ei, ww, true)
	}
	ww.batches++
	ww.rowsScanned += uint64(blockRows)
	if blockRows > ww.peakRows {
		ww.peakRows = blockRows
	}
	return true
}

func (p *plan) runCompressedHashGroupJIT(
	s *compressedGroupJITScratch,
	spec *compressedGroupAggSpec,
	nodes []exprjit.Node,
	numCols, grpSlot, grpSlot2, filtNode, nAggs, blockRows int,
	fullComp [exprjit.MaxCols][]byte,
	fullNull [exprjit.MaxCols][]uint64,
	promotedALP *[exprjit.MaxCols]bool,
	hoistedFORBase *[exprjit.MaxCols]bool,
	ww *fileColumnarWorker,
) bool {
	needKey2 := spec.nGroupCols == 2
	hCap := compressedGroupInitHashCap
	if cap(s.hashKeys) >= compressedGroupInitHashCap {
		hCap = cap(s.hashKeys)
		if hCap&(hCap-1) != 0 {
			hCap = compressedGroupInitHashCap
		}
	}
	prog := exprjit.Program{
		Nodes:        nodes,
		NumCols:      numCols,
		FilterNode:   filtNode,
		ValueNode:    -1,
		GroupCol:     grpSlot,
		HasGroupCol2: needKey2,
		Sink:         exprjit.SinkHashGroupMultiAgg,
		Aggs:         s.aggs[:nAggs],
		FloatMode:    exprjit.FloatStrict,
	}
	if needKey2 {
		prog.GroupCol2 = grpSlot2
	}
	jit := getVCSDInstantJIT()
	for {
		s.ensureHashBufs(hCap, nAggs, needKey2)
		s.in.HashKeys = s.hashKeys[:hCap]
		if needKey2 {
			s.in.HashKeys2 = s.hashKeys2[:hCap]
		} else {
			s.in.HashKeys2 = nil
		}
		s.in.HashCounts = s.hashCounts[:hCap]
		s.in.HashTouched = s.hashTouched[:hCap]
		for ai := range nAggs {
			s.in.HashAggCounts[ai] = s.hashAggCounts[ai][:hCap]
			if s.aggs[ai].Op != exprjit.AggCount {
				s.in.HashAggVals[ai] = s.hashAggVals[ai][:hCap]
			}
		}
		s.res = exprjit.EvalResult{}
		overflow := false
		for start := 0; start < blockRows; start += denseFORGroupChunk {
			n := min(denseFORGroupChunk, blockRows-start)
			if !unpackGroupFORChunk(s.grp[:], spec.grpViews[0], start, n, spec.grpViews[0].Base) {
				s.clearHashFull(hCap, nAggs)
				return false
			}
			s.in.Cols[grpSlot] = s.grp[:n]
			if needKey2 {
				if !unpackGroupFORChunk(s.grp2[:], spec.grpViews[1], start, n, spec.grpViews[1].Base) {
					s.clearHashFull(hCap, nAggs)
					return false
				}
				s.in.Cols[grpSlot2] = s.grp2[:n]
			}
			s.in.RowCount = n
			sliceCompressedGroupChunk(s, spec, fullComp, fullNull, start, n)
			if err := jit.Eval(&prog, &s.in, &s.res); err != nil {
				s.clearHashFull(hCap, nAggs)
				return false
			}
			if s.res.HashOverflow {
				overflow = true
				break
			}
		}
		if !overflow {
			break
		}
		s.clearHashFull(hCap, nAggs)
		if hCap >= compressedGroupMaxHashCap {
			return false
		}
		hCap <<= 1
	}

	touchedValid := int(s.res.HashTouchedLen) <= len(s.hashTouched)
	if touchedValid {
		defer s.clearHashTouched(s.hashTouched[:s.res.HashTouchedLen], nAggs)
	} else {
		defer s.clearHashFull(hCap, nAggs)
	}

	checkSlot := func(sl int) bool {
		if s.hashCounts[sl] == 0 {
			return true
		}
		var ei int
		if needKey2 {
			ei = findInt64Pair(&ww.groups, s.hashKeys[sl], s.hashKeys2[sl])
		} else {
			ei = ww.groups.findInt64(s.hashKeys[sl])
		}
		return checkAndMergeCompressedGroupSlot(spec, s, promotedALP, hoistedFORBase, sl, ei, ww, false)
	}
	applySlot := func(sl int) {
		if s.hashCounts[sl] == 0 {
			return
		}
		var ei int
		if needKey2 {
			ei = findOrInsertInt64Pair(&ww.groups, s.hashKeys[sl], s.hashKeys2[sl], p.columns)
		} else {
			ei = ww.groups.findOrInsertInt64(s.hashKeys[sl], columnbatch.TypeInt64, 0, p.columns)
		}
		checkAndMergeCompressedGroupSlot(spec, s, promotedALP, hoistedFORBase, sl, ei, ww, true)
	}

	if touchedValid {
		for _, u := range s.hashTouched[:s.res.HashTouchedLen] {
			if !checkSlot(int(u)) {
				return false
			}
		}
		for _, u := range s.hashTouched[:s.res.HashTouchedLen] {
			applySlot(int(u))
		}
	} else {
		for sl := range hCap {
			if !checkSlot(sl) {
				return false
			}
		}
		for sl := range hCap {
			applySlot(sl)
		}
	}
	ww.batches++
	ww.rowsScanned += uint64(blockRows)
	if blockRows > ww.peakRows {
		ww.peakRows = blockRows
	}
	return true
}
