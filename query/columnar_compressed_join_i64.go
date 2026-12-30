package query

import (
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

var (
	colI64JoinOnce       sync.Once
	colI64JoinCC         *exprjit.CodeCache
	colI64SemiCountProg  *exprjit.CompiledProgram
	colI64SemiFilterProg *exprjit.CompiledProgram
	i64JoinMultiAggOnce  sync.Once
	i64JoinMultiAggOK    bool
	i64JoinDenseGrpOnce  sync.Once
	i64JoinDenseGrpOK    bool
	i64JoinHashGrpOnce   sync.Once
	i64JoinHashGrpOK     bool
	colI64JoinInputPool  = memlife.NewPool(
		func() *exprjit.EvalInput { return &exprjit.EvalInput{} },
		func(in *exprjit.EvalInput) bool {
			*in = exprjit.EvalInput{}
			return true
		},
	)
	i64JoinDimValsPool = memlife.NewPool(
		func() *i64JoinDimVals { return &i64JoinDimVals{} },
		func(*i64JoinDimVals) bool { return true },
	)
	i64JoinAggScratchPool = memlife.NewPool(
		func() *i64JoinAggScratch { return &i64JoinAggScratch{} },
		func(s *i64JoinAggScratch) bool {
			s.in = exprjit.EvalInput{}
			s.res = exprjit.EvalResult{}
			return true
		},
	)
)

type i64JoinDimVals struct {
	slots [exprjit.MaxProbeTables][]int64
}

type i64JoinAggScratch struct {
	nodesBuf     [exprjit.MaxOps]exprjit.Node
	aggsBuf      [exprjit.MaxAggs]exprjit.AggSpec
	nullBufs     [exprjit.MaxCols][]uint64
	in           exprjit.EvalInput
	res          exprjit.EvalResult
	grpBuf       []int64
	grpNullBuf   []uint64
	keyBuf       []int64
	hitBuf       []uint32
	tmpSingle    [exprjit.MaxAggs]columnarAggState
	hashKeys     []int64
	hashCounts   []uint64
	hashTouched  []uint32
	hashAggVals  [exprjit.MaxAggs][]int64
	hashAggCnts  [exprjit.MaxAggs][]uint64
	valUnpackI64 [exprjit.MaxAggs][]int64
	valUnpackF64 [exprjit.MaxAggs][]float64
	valNulls     [exprjit.MaxAggs][]uint64
}

func (s *i64JoinAggScratch) resetEval() {
	s.in = exprjit.EvalInput{}
	s.res = exprjit.EvalResult{}
}

func i64JoinMultiAggNativeOK() bool {
	i64JoinMultiAggOnce.Do(func() {
		if !exprjit.NativeJITSupported() {
			return
		}
		cc := getVCSBInstantJIT().Cache()
		if cc == nil {
			return
		}
		prog := exprjit.Program{
			NumCols: 2,
			Nodes: []exprjit.Node{
				exprjit.ColRefFOR(0, 8, 0),
				exprjit.ColRefALP(1, 8, 0),
				exprjit.BloomProbe(0, 0),
				exprjit.HashProbeSlotExists(0, 0),
				exprjit.Binary(exprjit.OpAnd, 2, 3),
				exprjit.HashProbeSlotI64(0, 0),
			},
			FilterNode: 4,
			ValueNode:  -1,
			GroupCol:   -1,
			Sink:       exprjit.SinkMultiAgg,
			Aggs: []exprjit.AggSpec{
				{Op: exprjit.AggCount, ValueNode: -1},
				{Op: exprjit.AggSumI64, ValueNode: 5},
				{Op: exprjit.AggSumF64, ValueNode: 1},
			},
			FloatMode: exprjit.FloatStrict,
		}
		cp, err := cc.Compile(&prog)
		if err != nil || cp == nil {
			return
		}
		i64JoinMultiAggOK = cp.Info().Native
		cp.Release()
	})
	return i64JoinMultiAggOK
}

func probeI64JoinGroupNative(dense bool) bool {
	if !exprjit.NativeJITSupported() {
		return false
	}
	cc := getVCSBInstantJIT().Cache()
	if cc == nil {
		return false
	}
	sink := exprjit.SinkHashGroupMultiAgg
	maxGroups := 0
	if dense {
		sink = exprjit.SinkGroupMultiAgg
		maxGroups = 16
	}
	prog := exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRefFOR(0, 8, 0),
			exprjit.BloomProbe(0, 0),
			exprjit.HashProbeSlotExists(0, 0),
			exprjit.Binary(exprjit.OpAnd, 1, 2),
			exprjit.HashProbeSlotI64(0, 0),
		},
		FilterNode: 3,
		ValueNode:  -1,
		GroupCol:   1,
		MaxGroups:  maxGroups,
		Sink:       sink,
		Aggs: []exprjit.AggSpec{
			{Op: exprjit.AggCount, ValueNode: -1},
			{Op: exprjit.AggSumI64, ValueNode: 4},
		},
	}
	cp, err := cc.Compile(&prog)
	if err != nil || cp == nil {
		return false
	}
	ok := cp.Info().Native
	cp.Release()
	return ok
}

func i64JoinGroupMultiAggNativeOK(dense bool) bool {
	if dense {
		i64JoinDenseGrpOnce.Do(func() { i64JoinDenseGrpOK = probeI64JoinGroupNative(true) })
		return i64JoinDenseGrpOK
	}
	i64JoinHashGrpOnce.Do(func() { i64JoinHashGrpOK = probeI64JoinGroupNative(false) })
	return i64JoinHashGrpOK
}

func getColI64JoinProgs() (countProg, filterProg *exprjit.CompiledProgram) {
	colI64JoinOnce.Do(func() {
		colI64JoinCC = exprjit.NewCodeCache(0)
		nodes := []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.BloomProbe(0, 0),
			exprjit.HashProbeSlotExists(0, 0),
			exprjit.Binary(exprjit.OpAnd, 1, 2),
		}
		if cp, err := colI64JoinCC.Compile(&exprjit.Program{
			NumCols: 1, FilterNode: 3, ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkCount, Nodes: nodes,
		}); err == nil {
			colI64SemiCountProg = cp
		}
		if fp, err := colI64JoinCC.Compile(&exprjit.Program{
			NumCols: 1, FilterNode: 3, ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkFilterIndices, Nodes: nodes,
		}); err == nil {
			colI64SemiFilterProg = fp
		}
	})
	return colI64SemiCountProg, colI64SemiFilterProg
}

func (sc *CompressedExecScratch) ensureI64FactKeys() *columnbatch.Batch {
	if sc.i64FactKeys == nil {
		sc.i64FactKeys = columnbatch.GetBatch()
	}
	return sc.i64FactKeys
}

func (j *compressedJoin) canRunInt64HashJoin(sc *CompressedExecScratch) bool {
	if len(j.coord.dimBlocks) == 0 {
		return j.spec.JoinMode == columnbatch.JoinAnti
	}
	for i := range j.coord.dimBlocks {
		if j.coord.dimVerified[i].ColType(j.spec.DimCol) != columnbatch.TypeInt64 {
			return false
		}
	}
	return true
}

type i64JoinTarget struct {
	side      uint8 // 0 = fact, 1 = dim
	col       int
	dimSlot   int // slot in dimDecoded for side == 1
	probeSlot int // slot in ProbeSlotVals[0..3] for side == 1
	colType   columnbatch.ColType
	hasSumAvg bool
	hasMinMax bool
	hasCntCol bool
	slotVals  []int64
	dimValMin int64
	dimValMax int64
}

type i64HashAggPlan struct {
	grouped      bool
	groupCol     int // fact column index for GROUP BY f.grp
	nTargets     int
	targetsBuf   [exprjit.MaxAggs]i64JoinTarget
	outTarget    [exprjit.MaxAggs]int // index into targetsBuf, or -1 for CountStar / GroupKey
	hasCountStar bool
	hasDimTarget bool
	hasSumOrAvg  bool
	hasMinMax    bool
	nDimTargets  int
	factPredsOK  bool
	ready        bool
	dimPoolBuf   *i64JoinDimVals
}

func (ap *i64HashAggPlan) release() {
	if ap.dimPoolBuf != nil {
		i64JoinDimValsPool.Put(ap.dimPoolBuf)
		ap.dimPoolBuf = nil
	}
}

func canPushFactPredsToJIT(preds []CompressedPredicate) bool {
	if len(preds) == 0 {
		return true
	}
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

func (j *compressedJoin) matchI64HashAggPlan() (i64HashAggPlan, bool) {
	if !exprjit.NativeJITSupported() {
		return i64HashAggPlan{}, false
	}
	if j.spec.JoinMode != columnbatch.JoinInner || !j.aggregate || j.countOnly {
		return i64HashAggPlan{}, false
	}
	if j.spec.Grouped && j.spec.GroupSide != 0 {
		return i64HashAggPlan{}, false
	}
	if len(j.spec.Outputs) == 0 || len(j.spec.Outputs) > exprjit.MaxAggs {
		return i64HashAggPlan{}, false
	}
	if len(j.spec.FactPreds) > 0 && !canPushFactPredsToJIT(j.spec.FactPreds) {
		return i64HashAggPlan{}, false
	}
	ap := i64HashAggPlan{
		grouped:     j.spec.Grouped,
		groupCol:    j.spec.GroupCol,
		factPredsOK: len(j.spec.FactPreds) == 0 || canPushFactPredsToJIT(j.spec.FactPreds),
	}
	for i := range ap.outTarget {
		ap.outTarget[i] = -1
	}
	nTargets := 0
	for k, out := range j.spec.Outputs {
		switch out.Kind {
		case JoinOutputGroupKey:
			if !ap.grouped || out.Side != 0 || out.Col != ap.groupCol {
				return i64HashAggPlan{}, false
			}
		case JoinOutputCountStar:
			ap.hasCountStar = true
		case JoinOutputCountCol, JoinOutputSum, JoinOutputAvg, JoinOutputMin, JoinOutputMax:
			ti := -1
			for i := range nTargets {
				if ap.targetsBuf[i].side == out.Side && ap.targetsBuf[i].col == out.Col {
					ti = i
					break
				}
			}
			if ti < 0 {
				if nTargets >= len(ap.targetsBuf) {
					return i64HashAggPlan{}, false
				}
				ti = nTargets
				t := i64JoinTarget{side: out.Side, col: out.Col, dimSlot: -1, probeSlot: -1}
				if out.Side == 1 {
					if ap.nDimTargets >= exprjit.MaxProbeTables {
						return i64HashAggPlan{}, false
					}
					t.dimSlot = joinColPos(j.coord.dimCols, out.Col)
					if t.dimSlot < 0 {
						return i64HashAggPlan{}, false
					}
					for bi := range j.coord.dimBlocks {
						if j.coord.dimVerified[bi].ColType(out.Col) != columnbatch.TypeInt64 {
							return i64HashAggPlan{}, false
						}
					}
					t.colType = columnbatch.TypeInt64
					t.probeSlot = ap.nDimTargets
					ap.nDimTargets++
					ap.hasDimTarget = true
				}
				ap.targetsBuf[ti] = t
				nTargets++
			}
			ap.outTarget[k] = ti
			switch out.Kind {
			case JoinOutputCountCol:
				ap.targetsBuf[ti].hasCntCol = true
			case JoinOutputSum, JoinOutputAvg:
				ap.targetsBuf[ti].hasSumAvg = true
				ap.hasSumOrAvg = true
			case JoinOutputMin, JoinOutputMax:
				ap.targetsBuf[ti].hasMinMax = true
				ap.hasMinMax = true
			}
		default:
			return i64HashAggPlan{}, false
		}
	}
	if !ap.grouped && nTargets == 0 {
		return i64HashAggPlan{}, false
	}
	ap.nTargets = nTargets
	return ap, true
}

func (j *compressedJoin) initI64HashAggPlan(ap *i64HashAggPlan) bool {
	coord := j.coord
	if coord.i64UseBitset || !coord.i64DimUnique || coord.i64DimNonNull == 0 || len(coord.i64SlotKeys) == 0 {
		return false
	}
	if !ap.hasDimTarget {
		ap.ready = true
		return true
	}
	capSz := len(coord.i64SlotKeys)
	if len(coord.i64SlotFirst) != capSz {
		return false
	}
	dimBuf := i64JoinDimValsPool.Get()
	var dimTargetIdxs [exprjit.MaxProbeTables]int
	nDim := 0
	for i := range ap.nTargets {
		if ap.targetsBuf[i].side == 1 {
			ps := ap.targetsBuf[i].probeSlot
			dimBuf.slots[ps] = resize(dimBuf.slots[ps], capSz)
			dimTargetIdxs[nDim] = i
			nDim++
		}
	}
	first := true
	for s := range capSz {
		if (coord.i64SlotOcc[s>>6]>>(uint(s)&63))&1 == 0 {
			continue
		}
		eIdx := coord.i64SlotFirst[s]
		if eIdx < 0 || int(eIdx) >= len(coord.i64Entries) {
			i64JoinDimValsPool.Put(dimBuf)
			return false
		}
		ent := coord.i64Entries[eIdx]
		if ent.next != -1 {
			i64JoinDimValsPool.Put(dimBuf)
			return false
		}
		db := &coord.dimBlocks[ent.dimBlock]
		batch := coord.dimDecoded[db.decodedOff+int(ent.buildRow)/columnbatch.MaxBatchRows]
		local := int(ent.buildRow) % columnbatch.MaxBatchRows
		for di := range nDim {
			t := &ap.targetsBuf[dimTargetIdxs[di]]
			col := &batch.Cols[t.dimSlot]
			if col.Type != columnbatch.TypeInt64 || col.IsNull(local) {
				// OpHashProbeSlotI64 has no per-slot NULL bitmap; fall back cleanly.
				i64JoinDimValsPool.Put(dimBuf)
				return false
			}
			v := col.I64[local]
			dimBuf.slots[t.probeSlot][s] = v
			if first {
				t.dimValMin, t.dimValMax = v, v
			} else if v < t.dimValMin {
				t.dimValMin = v
			} else if v > t.dimValMax {
				t.dimValMax = v
			}
		}
		first = false
	}
	if first {
		i64JoinDimValsPool.Put(dimBuf)
		return false
	}
	for di := range nDim {
		t := &ap.targetsBuf[dimTargetIdxs[di]]
		t.slotVals = dimBuf.slots[t.probeSlot][:capSz]
	}
	ap.dimPoolBuf = dimBuf
	ap.ready = true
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
	predNode = -1
	if len(preds) == 0 {
		return -1, false, true
	}
	getColNode := func(phys int) (int32, bool) {
		for i := range *nCols {
			if colPhys[i] == phys && colNode[i] >= 0 {
				return colNode[i], true
			}
		}
		if *nCols >= exprjit.MaxCols {
			return -1, false
		}
		slot := *nCols
		fv, fok := bindJoinFORCol(vs, phys, slot, rows, in, nullBufs)
		if !fok {
			return -1, false
		}
		cn, cok := pushJITNode(nodes, nNodes, exprjit.ColRefFOR(uint8(slot), uint64(fv.BitWidth), 0))
		if !cok {
			return -1, false
		}
		colPhys[slot] = phys
		colNode[slot] = cn
		*nCols++
		return cn, true
	}
	combine := func(next int32) bool {
		if predNode < 0 {
			predNode = next
			return true
		}
		comb, cok := pushJITNode(nodes, nNodes, exprjit.Binary(exprjit.OpAnd, predNode, next))
		if !cok {
			return false
		}
		predNode = comb
		return true
	}

	for i := range preds {
		p := &preds[i]
		switch p.Kind {
		case PredInt64Range:
			if p.HasLo && p.HasHi && (p.LoI64 > p.HiI64 || (p.LoI64 == p.HiI64 && (p.StrictLo || p.StrictHi))) {
				return -1, true, true
			}
			if !p.HasLo && !p.HasHi {
				continue
			}
			cn, cok := getColNode(p.Col)
			if !cok {
				return -1, false, false
			}
			if p.HasLo && p.HasHi && p.LoI64 == p.HiI64 {
				loN, lok := pushJITConstOrParam(nodes, nNodes, in, nParams, p.LoI64)
				if !lok {
					return -1, false, false
				}
				cmpN, mok := pushJITNode(nodes, nNodes, exprjit.Binary(exprjit.OpEq, cn, loN))
				if !mok || !combine(cmpN) {
					return -1, false, false
				}
				continue
			}
			if p.HasLo && p.HasHi && !p.StrictLo && !p.StrictHi {
				loN, lok := pushJITConstOrParam(nodes, nNodes, in, nParams, p.LoI64)
				hiN, hok := pushJITConstOrParam(nodes, nNodes, in, nParams, p.HiI64)
				if !lok || !hok {
					return -1, false, false
				}
				bn, bok := pushJITNode(nodes, nNodes, exprjit.Ternary(exprjit.OpBetween, cn, loN, hiN))
				if !bok || !combine(bn) {
					return -1, false, false
				}
				continue
			}
			if p.HasLo {
				op := exprjit.OpGe
				if p.StrictLo {
					op = exprjit.OpGt
				}
				loN, lok := pushJITConstOrParam(nodes, nNodes, in, nParams, p.LoI64)
				if !lok {
					return -1, false, false
				}
				cmpN, mok := pushJITNode(nodes, nNodes, exprjit.Binary(op, cn, loN))
				if !mok || !combine(cmpN) {
					return -1, false, false
				}
			}
			if p.HasHi {
				op := exprjit.OpLe
				if p.StrictHi {
					op = exprjit.OpLt
				}
				hiN, hok := pushJITConstOrParam(nodes, nNodes, in, nParams, p.HiI64)
				if !hok {
					return -1, false, false
				}
				cmpN, mok := pushJITNode(nodes, nNodes, exprjit.Binary(op, cn, hiN))
				if !mok || !combine(cmpN) {
					return -1, false, false
				}
			}
		case PredInt64In:
			if len(p.I64In) == 0 {
				return -1, true, true
			}
			cn, cok := getColNode(p.Col)
			if !cok {
				return -1, false, false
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
				inN, iok := pushJITNode(nodes, nNodes, exprjit.InBitset64(cn, mn, mask))
				if !iok || !combine(inN) {
					return -1, false, false
				}
				continue
			}
			if len(p.I64In) > 8 {
				return -1, false, false
			}
			var chain int32 = -1
			for _, v := range p.I64In {
				cN, vcok := pushJITNode(nodes, nNodes, exprjit.ConstI64(v))
				if !vcok {
					return -1, false, false
				}
				eqN, eqok := pushJITNode(nodes, nNodes, exprjit.Binary(exprjit.OpEq, cn, cN))
				if !eqok {
					return -1, false, false
				}
				if chain < 0 {
					chain = eqN
				} else {
					orN, orok := pushJITNode(nodes, nNodes, exprjit.Binary(exprjit.OpOr, chain, eqN))
					if !orok {
						return -1, false, false
					}
					chain = orN
				}
			}
			if !combine(chain) {
				return -1, false, false
			}
		default:
			return -1, false, false
		}
	}
	return predNode, false, true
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
		if !fok {
			return 0, 0, false, false, false
		}
		if t.hasSumAvg && !forRangeSafeSum(fv.Base, fv.BitWidth, rows) {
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
	keyNode, kok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefFOR(0, uint64(keyFV.BitWidth), 0))
	if !kok {
		return false, nil
	}
	colPhys[0] = j.spec.FactCol
	colNode[0] = keyNode
	nCols := 1
	nParams := 0

	// Pre-validate targets and overflow safety before compiling/evaluating.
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
			targetSlot[ti] = 0
			targetType[ti] = ct
			targetBW[ti] = keyFV.BitWidth
			targetHasNull[ti] = keyFV.HasNulls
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
		targetSlot[ti] = slot
		targetType[ti] = ct
		targetBW[ti] = bw
		targetHasNull[ti] = hn
		targetIsALP[ti] = ia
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

	// Fast path A: single target (uses EmitAMD64StarJoin / EmitARM64StarJoin with earlyExit).
	if ap.nTargets == 1 && (!ap.hasCountStar || ap.targetsBuf[0].side == 1 || !targetHasNull[0]) && (ap.targetsBuf[0].hasSumAvg || ap.targetsBuf[0].hasMinMax) {
		return j.evalI64JoinSingleTarget(sc, s, ap, predNode, keyNode, nCols, nNodes, targetSlot[0], targetType[0], targetBW[0], targetIsALP[0])
	}

	// Fast path B: fused single-pass native SinkMultiAgg across all fact+dim targets (AMD64 now, ARM64 when supported).
	if i64JoinMultiAggNativeOK() {
		return j.evalI64JoinMultiAgg(sc, s, ap, predNode, keyNode, nCols, nNodes, &targetSlot, &targetType, &targetBW, &targetHasNull, &targetIsALP, &colNode)
	}

	// Fast path C: single native SinkFilterIndices pass + sparse FOR/ALP/dim accumulation (ARM64 v0.6.1).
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
	bp, ok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.BloomProbe(0, keyNode))
	if !ok {
		return false, nil
	}
	var filterNode, valNode int32
	if t.side == 1 {
		filterNode = bp
		if predNode >= 0 {
			fn, fok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, predNode, bp))
			if !fok {
				return false, nil
			}
			filterNode = fn
		}
		vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotI64(uint8(t.probeSlot), keyNode))
		if !vok {
			return false, nil
		}
		valNode = vn
	} else {
		hp, hok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotExists(0, keyNode))
		if !hok {
			return false, nil
		}
		bh, bhok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, bp, hp))
		if !bhok {
			return false, nil
		}
		filterNode = bh
		if predNode >= 0 {
			fn, fok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, predNode, bh))
			if !fok {
				return false, nil
			}
			filterNode = fn
		}
		if tSlot == 0 {
			valNode = keyNode
		} else if tIsALP {
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefALP(uint8(tSlot), uint64(tBW), 0))
			if !vok {
				return false, nil
			}
			valNode = vn
		} else {
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefFOR(uint8(tSlot), uint64(tBW), 0))
			if !vok {
				return false, nil
			}
			valNode = vn
		}
	}
	sink := columnarAggJITSink(tType, t.hasMinMax)
	prog := exprjit.Program{
		NumCols:    nCols,
		FilterNode: int(filterNode),
		ValueNode:  int(valNode),
		GroupCol:   -1,
		Sink:       sink,
		FloatMode:  exprjit.FloatStrict,
		Nodes:      s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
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
	cnt := int64(s.res.Count)
	w.pairs += s.res.Count
	for k, out := range j.spec.Outputs {
		st := &w.single[k]
		st.count += cnt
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
	targetHasNull *[exprjit.MaxAggs]bool,
	targetIsALP *[exprjit.MaxAggs]bool,
	colNode *[exprjit.MaxCols]int32,
) (bool, error) {
	bp, bok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.BloomProbe(0, keyNode))
	hp, hok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotExists(0, keyNode))
	bh, bhok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, bp, hp))
	if !bok || !hok || !bhok {
		return false, nil
	}
	filterNode := bh
	if predNode >= 0 {
		fn, fok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, predNode, bh))
		if !fok {
			return false, nil
		}
		filterNode = fn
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
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefFOR(uint8(targetSlot[ti]), uint64(targetBW[ti]), 0))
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
		isF64 := targetType[ti] == columnbatch.TypeFloat64
		var op exprjit.AggOp
		switch out.Kind {
		case JoinOutputCountCol:
			op = exprjit.AggCount
		case JoinOutputSum, JoinOutputAvg:
			if isF64 {
				op = exprjit.AggSumF64
			} else {
				op = exprjit.AggSumI64
			}
		case JoinOutputMin:
			if isF64 {
				op = exprjit.AggMinF64
			} else {
				op = exprjit.AggMinI64
			}
		case JoinOutputMax:
			if isF64 {
				op = exprjit.AggMaxF64
			} else {
				op = exprjit.AggMaxI64
			}
		}
		s.aggsBuf[k] = exprjit.AggSpec{Op: op, ValueNode: tNode[ti]}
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
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}
	w := &sc.join
	// Pre-check overflow across all outputs before mutating worker state.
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
	_ = targetHasNull
	return true, nil
}

// evalI64JoinFilterIndices runs ONE native SinkFilterIndices pass over
// OpAnd(factPred, OpAnd(BloomProbe, HashProbeSlotExists)), then reads ONLY
// the matching rows directly out of compressed FOR/ALP packed bytes and dim
// probe slots. Eliminates 3x-4x redundant Bloom/Hash/FactPred passes on ARM64.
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
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			targetType[ti] = columnbatch.TypeInt64
			continue
		}
		ct := vs.ColType(t.col)
		targetType[ti] = ct
		if ct == columnbatch.TypeInt64 {
			fv, fok := vs.RawFORCol(t.col)
			if !fok || !isValidFORALPWidth(fv.BitWidth) || (rows*int(fv.BitWidth)+7)>>3 > len(fv.Packed) {
				return false, nil
			}
			targetFOR[ti] = fv
			if fv.HasNulls {
				s.valNulls[ti] = columnbatch.DecodeNullWordsInto(s.valNulls[ti], fv.NullData, rows)
				targetNulls[ti] = s.valNulls[ti]
			}
		} else if ct == columnbatch.TypeFloat64 {
			av, aok := vs.RawALPCol(t.col)
			if !aok || av.Exp != 0 || av.ExcCount != 0 || !isValidFORALPWidth(av.BitWidth) || (rows*int(av.BitWidth)+7)>>3 > len(av.Packed) {
				return false, nil
			}
			targetALP[ti] = av
			if av.HasNulls {
				s.valNulls[ti] = columnbatch.DecodeNullWordsInto(s.valNulls[ti], av.NullData, rows)
				targetNulls[ti] = s.valNulls[ti]
			}
		} else {
			return false, nil
		}
	}

	bp, bok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.BloomProbe(0, keyNode))
	hp, hok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotExists(0, keyNode))
	bh, bhok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, bp, hp))
	if !bok || !hok || !bhok {
		return false, nil
	}
	filterNode := bh
	if predNode >= 0 {
		fn, fok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, predNode, bh))
		if !fok {
			return false, nil
		}
		filterNode = fn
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
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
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
			st := &s.tmpSingle[k]
			st.count++
			if out.Kind == JoinOutputCountCol {
				continue
			}
			if targetType[ti] == columnbatch.TypeFloat64 {
				st.colType = columnbatch.TypeFloat64
				av := &targetALP[ti]
				v := float64(av.Base+int64(readFORAt(av.Packed, r, int(av.BitWidth)))) * av.Scale
				if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
					ns, ok := checkedAddFloat64(st.sumF64, v)
					if !ok {
						return false, errColumnarNeedFallback
					}
					st.sumF64 = ns
				} else {
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, v, v)
				}
			} else {
				st.colType = columnbatch.TypeInt64
				var v int64
				if t.side == 1 {
					v = t.slotVals[dimSlot]
				} else {
					fv := &targetFOR[ti]
					v = fv.Base + int64(readFORAt(fv.Packed, r, int(fv.BitWidth)))
				}
				if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
					ns, ok := checkedAddInt64(st.sumI64, v)
					if !ok {
						return false, errColumnarNeedFallback
					}
					st.sumI64 = ns
				} else {
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, v, v)
				}
			}
		}
	}
	copy(sc.join.single[:nOut], s.tmpSingle[:nOut])
	sc.join.pairs += s.res.Count
	return true, nil
}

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
	colPhys[0] = j.spec.FactCol
	colPhys[1] = -1 // reserved for uncompressed GroupCol
	nNodes := 0
	keyNode, kok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefFOR(0, uint64(keyFV.BitWidth), 0))
	if !kok {
		return false, nil
	}
	colNode[0] = keyNode
	nCols := 2
	nParams := 0

	var targetSlot [exprjit.MaxAggs]int
	var targetType [exprjit.MaxAggs]columnbatch.ColType
	var targetBW [exprjit.MaxAggs]uint8
	var targetIsALP [exprjit.MaxAggs]bool
	var targetNode [exprjit.MaxAggs]int32
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			if !j.checkDimTargetOverflow(t, rows) {
				return false, nil
			}
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotI64(uint8(t.probeSlot), keyNode))
			if !vok {
				return false, nil
			}
			targetType[ti] = columnbatch.TypeInt64
			targetNode[ti] = vn
			continue
		}
		if t.col == j.spec.FactCol {
			if vs.ColType(t.col) != columnbatch.TypeInt64 || (t.hasSumAvg && !forRangeSafeSum(keyFV.Base, keyFV.BitWidth, rows)) {
				return false, nil
			}
			targetSlot[ti] = 0
			targetType[ti] = columnbatch.TypeInt64
			targetNode[ti] = keyNode
			continue
		}
		slot := -1
		for ci := 2; ci < nCols; ci++ {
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
		ct, bw, _, ia, tok := j.tryBindFactTarget(vs, rows, slot, t, &s.in, &s.nullBufs)
		if !tok {
			return false, nil
		}
		colPhys[slot] = t.col
		targetSlot[ti] = slot
		targetType[ti] = ct
		targetBW[ti] = bw
		targetIsALP[ti] = ia
		if colNode[slot] >= 0 {
			targetNode[ti] = colNode[slot]
		} else if ia {
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefALP(uint8(slot), uint64(bw), 0))
			if !vok {
				return false, nil
			}
			targetNode[ti] = vn
			colNode[slot] = vn
		} else {
			vn, vok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefFOR(uint8(slot), uint64(bw), 0))
			if !vok {
				return false, nil
			}
			targetNode[ti] = vn
			colNode[slot] = vn
		}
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

	bp, bok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.BloomProbe(0, keyNode))
	hp, hok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotExists(0, keyNode))
	bh, bhok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, bp, hp))
	if !bok || !hok || !bhok {
		return false, nil
	}
	filterNode := bh
	if predNode >= 0 {
		fn, fok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, predNode, bh))
		if !fok {
			return false, nil
		}
		filterNode = fn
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
			nAggs++
			continue
		}
		ti := ap.outTarget[k]
		isF64 := targetType[ti] == columnbatch.TypeFloat64
		var op exprjit.AggOp
		switch out.Kind {
		case JoinOutputCountCol:
			op = exprjit.AggCount
		case JoinOutputSum, JoinOutputAvg:
			if isF64 {
				op = exprjit.AggSumF64
			} else {
				op = exprjit.AggSumI64
			}
		case JoinOutputMin:
			if isF64 {
				op = exprjit.AggMinF64
			} else {
				op = exprjit.AggMinI64
			}
		case JoinOutputMax:
			if isF64 {
				op = exprjit.AggMaxF64
			} else {
				op = exprjit.AggMaxI64
			}
		}
		s.aggsBuf[nAggs] = exprjit.AggSpec{Op: op, ValueNode: targetNode[ti]}
		nAggs++
	}

	sink := exprjit.SinkHashGroupMultiAgg
	tableCap := 256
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
		clear(s.hashCounts[:tableCap])
		s.hashTouched = resize(s.hashTouched, tableCap)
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

	prog := exprjit.Program{
		NumCols:    nCols,
		FilterNode: int(filterNode),
		ValueNode:  -1,
		GroupCol:   1,
		MaxGroups:  tableCap,
		Sink:       sink,
		Aggs:       s.aggsBuf[:nAggs],
		FloatMode:  exprjit.FloatStrict,
		Nodes:      s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}
	if !dense && s.res.HashOverflow {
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
					st := &w.groupAggs[w.groups[existing].aggStart+k]
					if _, ok := checkedAddFloat64(st.sumF64, sv); !ok {
						return false, errColumnarNeedFallback
					}
				}
			} else if existing >= 0 {
				st := &w.groupAggs[w.groups[existing].aggStart+k]
				if _, ok := checkedAddInt64(st.sumI64, s.hashAggVals[ai][slot]); !ok {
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
// natively via SinkFilterIndices (used on ARM64 vibeexpr v0.6.1 and nullable GROUP BY keys),
// then accumulates only the matching rows into w.groups.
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
	keyNode, kok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefFOR(0, uint64(keyFV.BitWidth), 0))
	if !kok {
		return false, nil
	}
	colPhys[0] = j.spec.FactCol
	colNode[0] = keyNode
	nCols := 1
	nParams := 0

	// Validate fact target encodings before running the native filter pass.
	var targetType [exprjit.MaxAggs]columnbatch.ColType
	var targetFOR [exprjit.MaxAggs]columnbatch.RawFORView
	var targetALP [exprjit.MaxAggs]columnbatch.RawALPView
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			if !j.checkDimTargetOverflow(t, rows) {
				return false, nil
			}
			targetType[ti] = columnbatch.TypeInt64
			continue
		}
		ct := vs.ColType(t.col)
		targetType[ti] = ct
		switch ct {
		case columnbatch.TypeInt64:
			fv, fok := vs.RawFORCol(t.col)
			if !fok || !isValidFORALPWidth(fv.BitWidth) || (rows*int(fv.BitWidth)+7)>>3 > len(fv.Packed) || (t.hasSumAvg && !forRangeSafeSum(fv.Base, fv.BitWidth, rows)) {
				return false, nil
			}
			targetFOR[ti] = fv
		case columnbatch.TypeFloat64:
			av, aok := vs.RawALPCol(t.col)
			if !aok || av.Exp != 0 || av.ExcCount != 0 || !isValidFORALPWidth(av.BitWidth) || (rows*int(av.BitWidth)+7)>>3 > len(av.Packed) {
				return false, nil
			}
			targetALP[ti] = av
		default:
			return false, nil
		}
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

	bp, bok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.BloomProbe(0, keyNode))
	hp, hok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotExists(0, keyNode))
	bh, bhok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, bp, hp))
	if !bok || !hok || !bhok {
		return false, nil
	}
	filterNode := bh
	if predNode >= 0 {
		fn, fok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, predNode, bh))
		if !fok {
			return false, nil
		}
		filterNode = fn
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
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}
	if s.res.Count == 0 {
		return true, nil
	}
	hits := s.hitBuf[:s.res.Count]

	keyBW := int(keyFV.BitWidth)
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
	for ti := range ap.nTargets {
		t := &ap.targetsBuf[ti]
		if t.side == 1 {
			continue
		}
		if targetType[ti] == columnbatch.TypeInt64 {
			if targetFOR[ti].HasNulls {
				s.valNulls[ti] = columnbatch.DecodeNullWordsInto(s.valNulls[ti], targetFOR[ti].NullData, rows)
			} else {
				s.valNulls[ti] = nil
			}
		} else {
			if targetALP[ti].HasNulls {
				s.valNulls[ti] = columnbatch.DecodeNullWordsInto(s.valNulls[ti], targetALP[ti].NullData, rows)
			} else {
				s.valNulls[ti] = nil
			}
		}
	}

	// Sparse FOR/ALP reads on matching hits only: avoids unpacking non-matching rows!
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
				if t.side == 0 && s.valNulls[ti] != nil && (s.valNulls[ti][r>>6]>>(uint(r)&63))&1 != 0 {
					continue
				}
				st := &aggs[k]
				st.count++
				st.colType = targetType[ti]
				if out.Kind == JoinOutputCountCol {
					continue
				}
				if targetType[ti] == columnbatch.TypeFloat64 {
					av := &targetALP[ti]
					v := float64(av.Base+int64(readFORAt(av.Packed, r, int(av.BitWidth)))) * av.Scale
					if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
						ns, ok := checkedAddFloat64(st.sumF64, v)
						if !ok {
							return false, errColumnarNeedFallback
						}
						st.sumF64 = ns
					} else {
						mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, v, v)
					}
				} else {
					var v int64
					if t.side == 1 {
						v = t.slotVals[dimSlot]
					} else {
						fv := &targetFOR[ti]
						v = fv.Base + int64(readFORAt(fv.Packed, r, int(fv.BitWidth)))
					}
					if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
						ns, ok := checkedAddInt64(st.sumI64, v)
						if !ok {
							return false, errColumnarNeedFallback
						}
						st.sumI64 = ns
					} else {
						mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, v, v)
					}
				}
			}
		}
	}
	w.pairs += s.res.Count
	return true, nil
}

func scanJoinI64BlocksParallel(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	tryJIT func(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error),
	fallback func(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	var totalStats CompressedExecStats
	for _, snap := range snaps {
		if snap == nil || snap.Len() == 0 {
			continue
		}
		st, err := scanJoinI64SnapBlocksParallel(snap, workers, preds, workerScratches, tryJIT, fallback)
		totalStats.add(st)
		if err != nil {
			return totalStats, err
		}
	}
	return totalStats, nil
}

func scanJoinI64SnapBlocksParallel(
	snap *durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	tryJIT func(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error),
	fallback func(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	var totalStats CompressedExecStats
	budget := parallelStageBudgetBytes
	if budget <= 0 {
		budget = defaultParallelStageBytes
	}
	maxWorkers := min(workers, len(workerScratches))
	for w := range maxWorkers {
		workerScratches[w].stripeValidations = 0
		workerScratches[w].stripeValidationBytes = 0
	}
	coord := workerScratches[0]
	parArena := coord.parArena[:0]
	parOffs := append(coord.parOffs[:0], 0)
	bRows := coord.parRows[:0]
	var matchedBuf [64]uint64
	runOne := func(wIdx, rows int, vs *columnbatch.VerifiedStripe, wSc *CompressedExecScratch) (uint64, error) {
		if ok, jerr := tryJIT(wIdx, rows, vs); jerr != nil || ok {
			return 0, jerr
		}
		sel, hasSel, residual, matched, merr := evalStripePreds(vs, rows, preds, wSc)
		if merr != nil || (hasSel && len(sel) == 0) {
			return 0, merr
		}
		return matched, fallback(wIdx, rows, vs, sel, hasSel, residual)
	}
	flush := func() error {
		nBlocks := len(bRows)
		if nBlocks == 0 {
			return nil
		}
		effWorkers := min(maxWorkers, nBlocks)
		perWorkerMatched := stackOrAlloc(matchedBuf[:], effWorkers)
		clear(perWorkerMatched)
		firstErr := runWideWorkers(effWorkers, nBlocks, func(wIdx, bi int) error {
			wSc := workerScratches[wIdx]
			stripe := parArena[parOffs[bi]:parOffs[bi+1]]
			if merr := openStripeOnce(wSc, stripe); merr != nil {
				return merr
			}
			m, err := runOne(wIdx, bRows[bi], &wSc.verified, wSc)
			perWorkerMatched[wIdx] += m
			return err
		})
		for w := 0; w < effWorkers; w++ {
			totalStats.RowsMatched += perWorkerMatched[w]
		}
		parArena = parArena[:0]
		parOffs = append(parOffs[:0], 0)
		bRows = bRows[:0]
		return firstErr
	}
	err := snap.ScanColumnarRawStripesInto(&coord.rawScan, func(v *durable.ColumnarRawBlockView) error {
		if recordBlockMeta(&totalStats, v, preds) {
			return nil
		}
		estBytes := int(v.StripeTotalBytes())
		if estBytes > budget {
			if ferr := flush(); ferr != nil {
				return ferr
			}
			stripe, merr := v.MaterializeStripeInto(coord.stripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				coord.stripeBuf = stripe
			}
			if perr := openStripeOnce(coord, stripe); perr != nil {
				return perr
			}
			m, perr := runOne(0, v.Rows(), &coord.verified, coord)
			totalStats.RowsMatched += m
			return perr
		}
		if len(bRows) > 0 && len(parArena)+estBytes > budget {
			if ferr := flush(); ferr != nil {
				return ferr
			}
		}
		var merr error
		parArena, merr = v.AppendStripeInto(parArena)
		if merr != nil {
			return merr
		}
		parOffs = append(parOffs, uint64(len(parArena)))
		bRows = append(bRows, v.Rows())
		return nil
	})
	if err == nil {
		err = flush()
	}
	for w := range maxWorkers {
		totalStats.StripeValidations += workerScratches[w].stripeValidations
		totalStats.StripeValidationBytes += workerScratches[w].stripeValidationBytes
	}
	coord.parArena, coord.parOffs, coord.parRows = parArena, parOffs, bRows
	return totalStats, err
}

func (j *compressedJoin) needsDimPayload() bool {
	if j.spec.Grouped && j.spec.GroupSide == 1 {
		return true
	}
	for _, out := range j.spec.Outputs {
		if out.Kind != JoinOutputCountStar && out.Side == 1 {
			return true
		}
	}
	return false
}

func (j *compressedJoin) runInt64HashJoin(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	ap, hasAggPlan := j.matchI64HashAggPlan()
	hasCountPredPlan := !hasAggPlan && j.countOnly && !j.needsDimPayload() &&
		j.spec.JoinMode != columnbatch.JoinAnti && len(j.spec.FactPreds) > 0 &&
		exprjit.NativeJITSupported() && canPushFactPredsToJIT(j.spec.FactPreds)
	if !j.buildInt64DimIndexOpt(&sc.cSc, !hasAggPlan && !hasCountPredPlan && !j.needsDimPayload()) {
		return Cursor{}, false, nil
	}
	if j.coord.i64DimNonNull == 0 && j.spec.JoinMode != columnbatch.JoinAnti {
		return e.finalizeEmptyJoinResult(sc, *j.spec, j.aggregate)
	}
	if hasAggPlan {
		hasAggPlan = j.initI64HashAggPlan(&ap)
		defer ap.release()
	}
	buildValidations := sc.cSc.stripeValidations
	buildValidationBytes := sc.cSc.stripeValidationBytes
	j.prepareWorkers(sc)
	var aggPtr *i64HashAggPlan
	if hasAggPlan {
		aggPtr = &ap
	}
	var stats CompressedExecStats
	var err error
	if len(j.spec.FactPreds) > 0 && ((aggPtr != nil && aggPtr.factPredsOK) || (hasCountPredPlan && !j.coord.i64UseBitset)) {
		stats, err = scanJoinI64BlocksParallel(j.spec.FactSnaps, len(j.workers), j.spec.FactPreds, j.workers,
			func(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error) {
				if err := j.cancel.err(); err != nil {
					return false, err
				}
				if aggPtr != nil {
					return j.tryProbeFORAgg(j.workers[worker], vs, rows, aggPtr)
				}
				cnt, ok := j.tryProbeFORCountWithPreds(j.workers[worker], vs, rows, j.spec.FactPreds)
				if !ok {
					return false, nil
				}
				w := &j.workers[worker].join
				w.pairs += cnt
				for k := range w.single {
					w.single[k].count += int64(cnt)
				}
				return true, nil
			},
			j.probeInt64Stripe,
		)
	} else {
		stats, err = scanWideBlocksParallel(j.spec.FactSnaps, len(j.workers), j.spec.FactPreds, j.workers,
			func(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				if aggPtr != nil && !hasSel && len(residual) == 0 {
					if err := j.cancel.err(); err != nil {
						return err
					}
					if ok, jerr := j.tryProbeFORAgg(j.workers[worker], vs, rows, aggPtr); jerr != nil || ok {
						return jerr
					}
				}
				return j.probeInt64Stripe(worker, rows, vs, sel, hasSel, residual)
			})
	}
	if err != nil {
		return joinFailure(err)
	}
	if err := j.merge(e); err != nil {
		return joinFailure(err)
	}
	if !j.directPublished {
		j.publish(&e.Result)
	}
	stats.StripeValidations += buildValidations
	stats.StripeValidationBytes += buildValidationBytes
	sc.compressedStats = stats
	e.Stats = ExecStats{
		Workers:            len(j.workers),
		RowsTotal:          stats.RowsTotal,
		RowsScanned:        stats.RowsScanned,
		DataSkippedStripes: uint64(stats.BlocksSkippedMinMax + stats.BlocksSkippedVTT1),
		DataSkippedRows:    stats.RowsSkipped,
		ColumnarScan:       true,
		JoinBuilds:         len(j.coord.dimBlocks),
		JoinProbes:         stats.RowsScanned,
	}
	for _, worker := range j.workers {
		e.Stats.JoinPairs += worker.join.pairs
	}
	cur, err := NewResultCursor(&e.Result)
	return cur, true, err
}

const maxI64BitsetSpan = 4_194_304 // 512 KiB max L2-resident exact bitset

func (j *compressedJoin) buildInt64DimIndex(sc *CompressedExecScratch) bool {
	return j.buildInt64DimIndexOpt(sc, true)
}

func (j *compressedJoin) buildInt64DimIndexOpt(sc *CompressedExecScratch, allowBitset bool) bool {
	coord := j.coord
	coord.i64UseBitset = false
	coord.i64DimUnique = true
	coord.i64DimNonNull = 0
	coord.i64DimMin = 0
	coord.i64DimMax = 0
	coord.i64Entries = coord.i64Entries[:0]
	if len(coord.dimBlocks) == 0 {
		coord.i64SlotKeys = coord.i64SlotKeys[:0]
		coord.i64SlotOcc = coord.i64SlotOcc[:0]
		coord.i64SlotFirst = coord.i64SlotFirst[:0]
		coord.i64Bloom = coord.i64Bloom[:0]
		coord.i64BloomMask = 0
		return true
	}

	totalRows := 0
	for i := range coord.dimBlocks {
		totalRows += coord.dimBlocks[i].rows
	}
	trackDup := j.spec.JoinMode == columnbatch.JoinInner
	keyBatch := sc.ensureI64FactKeys()
	if len(keyBatch.Cols) == 0 {
		keyBatch.Cols = make([]columnbatch.Column, 1)
	}

	// Fast build path: when no dim payload columns are needed and dim fits in
	// <= 65k rows, decode all surviving keys once; use a direct exact bitset
	// when span <= 4M (512 KiB) and (for INNER JOIN) keys are unique.
	if j.dimJoinSlot < 0 && totalRows <= 65_536 {
		coord.i64BuildKeys = coord.i64BuildKeys[:0]
		if trackDup {
			coord.i64BuildPos = coord.i64BuildPos[:0]
		}
		for bi := range coord.dimBlocks {
			db := &coord.dimBlocks[bi]
			dimVS := &coord.dimVerified[bi]
			if dimVS.ColType(j.spec.DimCol) != columnbatch.TypeInt64 {
				return false
			}
			for start := 0; start < db.rows; start += columnbatch.MaxBatchRows {
				n := min(columnbatch.MaxBatchRows, db.rows-start)
				vals, nulls, hasNulls, err := dimVS.DecodeInt64RangeInto(j.spec.DimCol, start, n, keyBatch.Cols[0].I64, keyBatch.Cols[0].Nulls, &sc.opScratch)
				if err != nil {
					return false
				}
				keyBatch.Cols[0].I64 = vals
				keyBatch.Cols[0].Nulls = nulls
				for local := range n {
					row := start + local
					if db.selOff >= 0 && !coord.dimSelMap[db.selOff+row] {
						continue
					}
					if hasNulls && (nulls[local>>6]>>(uint(local)&63))&1 != 0 {
						continue
					}
					k := vals[local]
					coord.i64DimNonNull++
					if coord.i64DimNonNull == 1 {
						coord.i64DimMin, coord.i64DimMax = k, k
					} else if k < coord.i64DimMin {
						coord.i64DimMin = k
					} else if k > coord.i64DimMax {
						coord.i64DimMax = k
					}
					coord.i64BuildKeys = append(coord.i64BuildKeys, k)
					if trackDup {
						coord.i64BuildPos = append(coord.i64BuildPos, (uint64(bi)<<32)|uint64(row))
					}
				}
			}
		}
		if coord.i64DimNonNull == 0 {
			return true
		}
		dimMinU := uint64(coord.i64DimMin)
		dimSpan := uint64(coord.i64DimMax) - dimMinU
		if allowBitset && !j.needsDimPayload() && dimSpan <= maxI64BitsetSpan {
			words := int((dimSpan >> 6) + 1)
			coord.i64Bitset = resize(coord.i64Bitset, words)
			clear(coord.i64Bitset)
			bs := coord.i64Bitset
			dupFound := false
			for _, k := range coord.i64BuildKeys {
				d := uint64(k) - dimMinU
				w, bit := d>>6, uint64(1)<<(d&63)
				if trackDup && (bs[w]&bit) != 0 {
					coord.i64DimUnique = false
					dupFound = true
					break
				}
				bs[w] |= bit
			}
			if !dupFound {
				coord.i64UseBitset = true
				return true
			}
		}
		// Fallback to Hash+Bloom from the already-decoded keys (single decode).
		capSz := 16
		for capSz < len(coord.i64BuildKeys)*2 {
			capSz <<= 1
		}
		coord.i64SlotKeys = resize(coord.i64SlotKeys, capSz)
		coord.i64SlotOcc = resize(coord.i64SlotOcc, (capSz+63)>>6)
		clear(coord.i64SlotOcc)
		if trackDup {
			coord.i64SlotFirst = resize(coord.i64SlotFirst, capSz)
			fillSlice(coord.i64SlotFirst, -1)
		}
		wantBits := max(len(coord.i64BuildKeys), 1) * 16
		wantBlocks := max((wantBits+255)/256, 1)
		numBlocks := 1
		for numBlocks < wantBlocks {
			numBlocks <<= 1
		}
		coord.i64Bloom = resize(coord.i64Bloom, numBlocks*8)
		clear(coord.i64Bloom)
		coord.i64BloomMask = uint32(numBlocks - 1)
		slotMask := uint64(capSz - 1)
		for i, k := range coord.i64BuildKeys {
			var dimIdx, row uint32
			if trackDup {
				p := coord.i64BuildPos[i]
				dimIdx, row = uint32(p>>32), uint32(p)
			}
			h := exprjit.HashMix64(uint64(k))
			s := h & slotMask
			dup := false
			for (coord.i64SlotOcc[s>>6]>>(s&63))&1 != 0 {
				if coord.i64SlotKeys[s] == k {
					if trackDup {
						coord.i64DimUnique = false
						ent := colJoinDimEntry{dimBlock: dimIdx, buildRow: row, next: coord.i64SlotFirst[s]}
						coord.i64SlotFirst[s] = int32(len(coord.i64Entries))
						coord.i64Entries = append(coord.i64Entries, ent)
					}
					dup = true
					break
				}
				s = (s + 1) & slotMask
			}
			if dup {
				continue
			}
			coord.i64SlotKeys[s] = k
			coord.i64SlotOcc[s>>6] |= uint64(1) << (s & 63)
			if trackDup {
				coord.i64SlotFirst[s] = int32(len(coord.i64Entries))
				coord.i64Entries = append(coord.i64Entries, colJoinDimEntry{dimBlock: dimIdx, buildRow: row, next: -1})
			}
			base := uint64(uint32(h)&coord.i64BloomMask) << 3
			h2 := uint32(h >> 32)
			for p := range uint(4) {
				w := uint64((h2 >> (p * 3)) & 7)
				bit := (h2 >> (12 + p*5)) & 31
				coord.i64Bloom[base+w] |= uint32(1) << bit
			}
		}
		return true
	}

	capSz := 16
	for capSz < totalRows*2 {
		capSz <<= 1
	}
	coord.i64SlotKeys = resize(coord.i64SlotKeys, capSz)
	coord.i64SlotOcc = resize(coord.i64SlotOcc, (capSz+63)>>6)
	clear(coord.i64SlotOcc)
	if trackDup {
		coord.i64SlotFirst = resize(coord.i64SlotFirst, capSz)
		fillSlice(coord.i64SlotFirst, -1)
	}
	wantBits := max(totalRows, 1) * 16
	wantBlocks := max((wantBits+255)/256, 1)
	numBlocks := 1
	for numBlocks < wantBlocks {
		numBlocks <<= 1
	}
	coord.i64Bloom = resize(coord.i64Bloom, numBlocks*8)
	clear(coord.i64Bloom)
	coord.i64BloomMask = uint32(numBlocks - 1)
	slotMask := uint64(capSz - 1)

	insertKey := func(k int64, dimIdx, row uint32) {
		coord.i64DimNonNull++
		if coord.i64DimNonNull == 1 {
			coord.i64DimMin = k
			coord.i64DimMax = k
		} else if k < coord.i64DimMin {
			coord.i64DimMin = k
		} else if k > coord.i64DimMax {
			coord.i64DimMax = k
		}
		h := exprjit.HashMix64(uint64(k))
		s := h & slotMask
		for (coord.i64SlotOcc[s>>6]>>(s&63))&1 != 0 {
			if coord.i64SlotKeys[s] == k {
				if trackDup {
					coord.i64DimUnique = false
					ent := colJoinDimEntry{dimBlock: dimIdx, buildRow: row, next: coord.i64SlotFirst[s]}
					coord.i64SlotFirst[s] = int32(len(coord.i64Entries))
					coord.i64Entries = append(coord.i64Entries, ent)
				}
				return
			}
			s = (s + 1) & slotMask
		}
		coord.i64SlotKeys[s] = k
		coord.i64SlotOcc[s>>6] |= uint64(1) << (s & 63)
		if trackDup {
			coord.i64SlotFirst[s] = int32(len(coord.i64Entries))
			coord.i64Entries = append(coord.i64Entries, colJoinDimEntry{dimBlock: dimIdx, buildRow: row, next: -1})
		}
		base := uint64(uint32(h)&coord.i64BloomMask) << 3
		h2 := uint32(h >> 32)
		for p := range uint(4) {
			w := uint64((h2 >> (p * 3)) & 7)
			bit := (h2 >> (12 + p*5)) & 31
			coord.i64Bloom[base+w] |= uint32(1) << bit
		}
	}

	for bi := range coord.dimBlocks {
		db := &coord.dimBlocks[bi]
		if j.dimJoinSlot >= 0 {
			for row := range db.rows {
				if db.selOff >= 0 && !coord.dimSelMap[db.selOff+row] {
					continue
				}
				col := &coord.dimDecoded[db.decodedOff+row/columnbatch.MaxBatchRows].Cols[j.dimJoinSlot]
				local := row % columnbatch.MaxBatchRows
				if col.IsNull(local) {
					continue
				}
				insertKey(col.I64[local], uint32(bi), uint32(row))
			}
			continue
		}
		dimVS := &coord.dimVerified[bi]
		if dimVS.ColType(j.spec.DimCol) != columnbatch.TypeInt64 {
			return false
		}
		for start := 0; start < db.rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, db.rows-start)
			vals, nulls, hasNulls, err := dimVS.DecodeInt64RangeInto(j.spec.DimCol, start, n, keyBatch.Cols[0].I64, keyBatch.Cols[0].Nulls, &sc.opScratch)
			if err != nil {
				return false
			}
			keyBatch.Cols[0].I64 = vals
			keyBatch.Cols[0].Nulls = nulls
			for local := range n {
				row := start + local
				if db.selOff >= 0 && !coord.dimSelMap[db.selOff+row] {
					continue
				}
				if hasNulls && (nulls[local>>6]>>(uint(local)&63))&1 != 0 {
					continue
				}
				insertKey(vals[local], uint32(bi), uint32(row))
			}
		}
	}
	return true
}

func (j *compressedJoin) lookupI64Slot(k int64) (int, bool) {
	coord := j.coord
	mask := uint64(len(coord.i64SlotKeys) - 1)
	s := exprjit.HashMix64(uint64(k)) & mask
	for (coord.i64SlotOcc[s>>6]>>(s&63))&1 != 0 {
		if coord.i64SlotKeys[s] == k {
			return int(s), true
		}
		s = (s + 1) & mask
	}
	return -1, false
}

func (j *compressedJoin) bindI64ProbeTables(in *exprjit.EvalInput) {
	coord := j.coord
	in.ProbeSlotKeys[0] = coord.i64SlotKeys
	in.ProbeSlotOccupied[0] = coord.i64SlotOcc
	in.BloomBlocks[0] = coord.i64Bloom
	in.BloomBlockMask[0] = coord.i64BloomMask
}

func (j *compressedJoin) tryProbeFORCount(sc *CompressedExecScratch, vs *columnbatch.VerifiedStripe, rows int) (uint64, bool) {
	return j.tryProbeFORCountWithPreds(sc, vs, rows, nil)
}

func (j *compressedJoin) tryProbeFORCountWithPreds(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	factPreds []CompressedPredicate,
) (uint64, bool) {
	if !exprjit.NativeJITSupported() {
		return 0, false
	}
	s := i64JoinAggScratchPool.Get()
	defer i64JoinAggScratchPool.Put(s)
	s.resetEval()
	s.in.RowCount = rows
	fv, ok := bindJoinFORCol(vs, j.spec.FactCol, 0, rows, &s.in, &s.nullBufs)
	if !ok {
		return 0, false
	}
	j.bindI64ProbeTables(&s.in)

	var colPhys [exprjit.MaxCols]int
	var colNode [exprjit.MaxCols]int32
	for i := range colNode {
		colNode[i] = -1
	}
	nNodes := 0
	keyNode, kok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.ColRefFOR(0, uint64(fv.BitWidth), 0))
	if !kok {
		return 0, false
	}
	colPhys[0] = j.spec.FactCol
	colNode[0] = keyNode
	nCols := 1
	nParams := 0

	predNode, alwaysFalse, pok := emitFactPredsJIT(
		factPreds, vs, rows, &colPhys, &colNode, &nCols,
		s.nodesBuf[:], &nNodes, &s.in, &s.nullBufs, &nParams,
	)
	if !pok {
		return 0, false
	}
	if alwaysFalse {
		return 0, true
	}
	bi, bok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.BloomProbe(0, keyNode))
	hi, hok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.HashProbeSlotExists(0, keyNode))
	bh, bhok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, bi, hi))
	if !bok || !hok || !bhok {
		return 0, false
	}
	filterNode := bh
	if predNode >= 0 {
		fn, fok := pushJITNode(s.nodesBuf[:], &nNodes, exprjit.Binary(exprjit.OpAnd, predNode, bh))
		if !fok {
			return 0, false
		}
		filterNode = fn
	}
	prog := exprjit.Program{
		NumCols:    nCols,
		FilterNode: int(filterNode),
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkCount,
		Nodes:      s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return 0, false
	}
	return s.res.Count, true
}

func (j *compressedJoin) tryProbeDoDBitset(
	vs *columnbatch.VerifiedStripe,
	mode columnbatch.JoinMode,
) (uint64, bool) {
	dv, ok := vs.RawDoDCol(j.spec.FactCol)
	if !ok {
		return 0, false
	}
	coord := j.coord
	dimMin := coord.i64DimMin
	dimMax := coord.i64DimMax
	dimMinU := uint64(dimMin)
	dimSpan := uint64(dimMax) - dimMinU
	bs := coord.i64Bitset
	isAnti := mode == columnbatch.JoinAnti
	var tmp [64]int64
	var totalCount uint64

	for b := range dv.NumBlocks {
		_, blockRows, minVal, maxVal, allNull, err := dv.BlockHeader(b)
		if err != nil {
			return 0, false
		}
		if allNull || maxVal < dimMin || minVal > dimMax {
			if isAnti {
				totalCount += uint64(blockRows)
			}
			continue
		}
		if err := dv.DecodeBlockInto(b, tmp[:blockRows]); err != nil {
			return 0, false
		}
		nw := dv.BlockNullWord(b)
		if nw == 0 {
			var m uint64
			for k := range blockRows {
				if d := uint64(tmp[k]) - dimMinU; d <= dimSpan {
					m += (bs[d>>6] >> (d & 63)) & 1
				}
			}
			if isAnti {
				totalCount += uint64(blockRows) - m
			} else {
				totalCount += m
			}
		} else {
			for k := range blockRows {
				if (nw>>uint(k))&1 != 0 {
					if isAnti {
						totalCount++
					}
					continue
				}
				var hit uint64
				if d := uint64(tmp[k]) - dimMinU; d <= dimSpan {
					hit = (bs[d>>6] >> (d & 63)) & 1
				}
				if isAnti {
					totalCount += 1 - hit
				} else {
					totalCount += hit
				}
			}
		}
	}
	return totalCount, true
}

func (j *compressedJoin) tryProbeDoDCount(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	mode columnbatch.JoinMode,
	countProg *exprjit.CompiledProgram,
) (uint64, bool) {
	if countProg == nil {
		return 0, false
	}
	dv, ok := vs.RawDoDCol(j.spec.FactCol)
	if !ok {
		return 0, false
	}
	keyBatch := sc.ensureI64FactKeys()
	if len(keyBatch.Cols) == 0 {
		keyBatch.Cols = make([]columnbatch.Column, 1)
	}
	if cap(keyBatch.Cols[0].I64) < columnbatch.MaxBatchRows {
		keyBatch.Cols[0].I64 = make([]int64, columnbatch.MaxBatchRows)
	}
	buf := keyBatch.Cols[0].I64[:columnbatch.MaxBatchRows]
	in := colI64JoinInputPool.Get()
	defer colI64JoinInputPool.Put(in)
	j.bindI64ProbeTables(in)
	in.ColNulls[0] = nil

	coord := j.coord
	dimMin := coord.i64DimMin
	dimMax := coord.i64DimMax
	dimMinU := uint64(dimMin)
	dimSpan := uint64(dimMax) - dimMinU
	isAnti := mode == columnbatch.JoinAnti
	var tmp [64]int64
	var totalCount uint64
	var nonNullEvaluated uint64
	var matchedCount uint64
	pos := 0
	flush := func() bool {
		if pos == 0 {
			return true
		}
		in.RowCount = pos
		in.Cols[0] = buf[:pos]
		var res exprjit.EvalResult
		if err := countProg.Eval(in, &res); err != nil {
			return false
		}
		matchedCount += res.Count
		pos = 0
		return true
	}

	for b := range dv.NumBlocks {
		_, blockRows, minVal, maxVal, allNull, err := dv.BlockHeader(b)
		if err != nil {
			return 0, false
		}
		if allNull || maxVal < dimMin || minVal > dimMax {
			if isAnti {
				totalCount += uint64(blockRows)
			}
			continue
		}
		if pos+blockRows > len(buf) {
			if !flush() {
				return 0, false
			}
		}
		nw := dv.BlockNullWord(b)
		// Fast path: whole mini-block is strictly inside [dimMin, dimMax] with no NULLs.
		if nw == 0 && minVal >= dimMin && maxVal <= dimMax {
			if err := dv.DecodeBlockInto(b, buf[pos:pos+blockRows]); err != nil {
				return 0, false
			}
			pos += blockRows
			if isAnti {
				nonNullEvaluated += uint64(blockRows)
			}
			continue
		}
		if err := dv.DecodeBlockInto(b, tmp[:blockRows]); err != nil {
			return 0, false
		}
		for k := range blockRows {
			if nw != 0 && (nw>>uint(k))&1 != 0 {
				if isAnti {
					totalCount++
				}
				continue
			}
			v := tmp[k]
			// Inline range prefilter: never hash/Bloom keys outside [dimMin, dimMax].
			if uint64(v)-dimMinU > dimSpan {
				if isAnti {
					totalCount++
				}
				continue
			}
			buf[pos] = v
			pos++
			if isAnti {
				nonNullEvaluated++
			}
		}
	}
	if !flush() {
		return 0, false
	}
	if isAnti {
		return totalCount + (nonNullEvaluated - matchedCount), true
	}
	return matchedCount, true
}

func (j *compressedJoin) probeInt64Stripe(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	sc := j.workers[worker]
	w := &sc.join
	w.matched = w.matched[:0]
	w.matchedDim = w.matchedDim[:0]
	if vs.ColType(j.spec.FactCol) != columnbatch.TypeInt64 {
		return errColumnarNeedFallback
	}
	countOnly := j.countOnly && len(residual) == 0
	mode := j.spec.JoinMode

	// Fast path 0: empty build on ANTI join admits every surviving fact row.
	if mode == columnbatch.JoinAnti && j.coord.i64DimNonNull == 0 {
		if countOnly {
			n := int64(rows)
			if hasSel {
				n = int64(len(sel))
			}
			w.pairs += uint64(n)
			for k := range w.single {
				w.single[k].count += n
			}
			return nil
		}
		if hasSel {
			for _, pr := range sel {
				w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr})
				w.matchedDim = append(w.matchedDim, 0)
			}
		} else {
			for pr := range rows {
				w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: uint32(pr)})
				w.matchedDim = append(w.matchedDim, 0)
			}
		}
		if len(residual) == 0 {
			w.pairs += uint64(len(w.matched))
		}
		if len(w.matched) == 0 {
			return nil
		}
		return j.consume(sc, vs, rows, residual)
	}

	// Fast path A0: direct exact bitset over EncDoD 64-row mini-blocks in L1 stack.
	if j.coord.i64UseBitset && countOnly && !hasSel {
		if cnt, ok := j.tryProbeDoDBitset(vs, mode); ok {
			w.pairs += cnt
			for k := range w.single {
				w.single[k].count += int64(cnt)
			}
			return nil
		}
	}

	// Fast path A: zero-decompression FOR + native Bloom/Hash COUNT(*).
	if !j.coord.i64UseBitset && countOnly && !hasSel && (mode == columnbatch.JoinSemi || (mode == columnbatch.JoinInner && j.coord.i64DimUnique)) {
		if cnt, ok := j.tryProbeFORCount(sc, vs, rows); ok {
			w.pairs += cnt
			for k := range w.single {
				w.single[k].count += int64(cnt)
			}
			return nil
		}
	}

	var countProg, filterProg *exprjit.CompiledProgram
	if !j.coord.i64UseBitset {
		countProg, filterProg = getColI64JoinProgs()
		if filterProg == nil || countProg == nil {
			return errColumnarNeedFallback
		}
		// Fast path B: EncDoD mini-block min/max pruning + inline range prefilter + native Bloom/Hash COUNT(*).
		if countOnly && !hasSel && (mode == columnbatch.JoinSemi || mode == columnbatch.JoinAnti || (mode == columnbatch.JoinInner && j.coord.i64DimUnique)) {
			if cnt, ok := j.tryProbeDoDCount(sc, vs, mode, countProg); ok {
				w.pairs += cnt
				for k := range w.single {
					w.single[k].count += int64(cnt)
				}
				return nil
			}
		}
	}

	in := colI64JoinInputPool.Get()
	defer colI64JoinInputPool.Put(in)
	if !j.coord.i64UseBitset {
		j.bindI64ProbeTables(in)
	}
	keyBatch := sc.ensureI64FactKeys()
	if len(keyBatch.Cols) == 0 {
		keyBatch.Cols = make([]columnbatch.Column, 1)
	}
	if cap(w.i64ProbeOut) < columnbatch.MaxBatchRows {
		w.i64ProbeOut = make([]uint32, columnbatch.MaxBatchRows)
	}
	outBuf := w.i64ProbeOut[:columnbatch.MaxBatchRows]
	var totalCount uint64

	for start := 0; start < rows; start += columnbatch.MaxBatchRows {
		n := min(columnbatch.MaxBatchRows, rows-start)
		vals, nulls, hasNulls, err := vs.DecodeInt64RangeInto(j.spec.FactCol, start, n, keyBatch.Cols[0].I64, keyBatch.Cols[0].Nulls, &sc.opScratch)
		if err != nil {
			return err
		}
		keyBatch.Cols[0].I64 = vals
		keyBatch.Cols[0].Nulls = nulls

		// Direct exact bitset probe for non-DoD encodings or filtered/materialized joins.
		if j.coord.i64UseBitset {
			dimMinU := uint64(j.coord.i64DimMin)
			dimSpan := uint64(j.coord.i64DimMax) - dimMinU
			bs := j.coord.i64Bitset
			isAnti := mode == columnbatch.JoinAnti
			if countOnly && !hasSel {
				if !hasNulls {
					var m uint64
					for li := range n {
						if d := uint64(vals[li]) - dimMinU; d <= dimSpan {
							m += (bs[d>>6] >> (d & 63)) & 1
						}
					}
					if isAnti {
						totalCount += uint64(n) - m
					} else {
						totalCount += m
					}
				} else {
					for li := range n {
						if (nulls[li>>6]>>(uint(li)&63))&1 != 0 {
							if isAnti {
								totalCount++
							}
							continue
						}
						var hit uint64
						if d := uint64(vals[li]) - dimMinU; d <= dimSpan {
							hit = (bs[d>>6] >> (d & 63)) & 1
						}
						if isAnti {
							totalCount += 1 - hit
						} else {
							totalCount += hit
						}
					}
				}
				continue
			}
			for li := range n {
				pr := uint32(start + li)
				if hasSel {
					if _, found := slices.BinarySearch(sel, pr); !found {
						continue
					}
				}
				matched := false
				if !(hasNulls && (nulls[li>>6]>>(uint(li)&63))&1 != 0) {
					if d := uint64(vals[li]) - dimMinU; d <= dimSpan {
						matched = (bs[d>>6]>>(d&63))&1 != 0
					}
				}
				if matched != isAnti {
					if countOnly {
						totalCount++
					} else {
						w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr})
						w.matchedDim = append(w.matchedDim, 0)
					}
				}
			}
			continue
		}

		in.RowCount = n
		in.Cols[0] = vals[:n]
		if hasNulls {
			in.ColNulls[0] = nulls[:columnbatch.NullWords(n)]
		} else {
			in.ColNulls[0] = nil
		}

		// Direct chunk COUNT(*) without sel/residual when keys are unique or SEMI.
		if countOnly && !hasSel && (mode == columnbatch.JoinSemi || (mode == columnbatch.JoinInner && j.coord.i64DimUnique)) {
			var res exprjit.EvalResult
			if err := countProg.Eval(in, &res); err != nil {
				return errColumnarNeedFallback
			}
			totalCount += res.Count
			continue
		}

		in.OutIndices = outBuf[:n]
		var res exprjit.EvalResult
		if err := filterProg.Eval(in, &res); err != nil {
			return errColumnarNeedFallback
		}
		hits := outBuf[:res.Count]

		if mode == columnbatch.JoinAnti {
			var bm [64]uint64
			for _, li := range hits {
				bm[li>>6] |= uint64(1) << (li & 63)
			}
			for li := range n {
				if bm[li>>6]&(uint64(1)<<(li&63)) != 0 {
					continue
				}
				pr := uint32(start + li)
				if hasSel {
					if _, found := slices.BinarySearch(sel, pr); !found {
						continue
					}
				}
				if countOnly {
					totalCount++
				} else {
					w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr})
					w.matchedDim = append(w.matchedDim, 0)
				}
			}
			continue
		}

		for _, li := range hits {
			pr := uint32(start + int(li))
			if hasSel {
				if _, found := slices.BinarySearch(sel, pr); !found {
					continue
				}
			}
			if mode == columnbatch.JoinSemi {
				if countOnly {
					totalCount++
				} else {
					w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr})
					w.matchedDim = append(w.matchedDim, 0)
				}
				continue
			}
			slot, found := j.lookupI64Slot(vals[li])
			if !found {
				continue
			}
			for eIdx := j.coord.i64SlotFirst[slot]; eIdx != -1; {
				ent := j.coord.i64Entries[eIdx]
				if countOnly {
					totalCount++
				} else {
					w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr, BuildRow: ent.buildRow})
					w.matchedDim = append(w.matchedDim, ent.dimBlock)
				}
				eIdx = ent.next
			}
		}
	}

	if countOnly {
		w.pairs += totalCount
		for k := range w.single {
			w.single[k].count += int64(totalCount)
		}
		return nil
	}
	if len(residual) == 0 {
		w.pairs += uint64(len(w.matched))
	}
	if len(w.matched) == 0 {
		return nil
	}
	return j.consume(sc, vs, rows, residual)
}
