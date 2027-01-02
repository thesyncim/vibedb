package query

import (
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

const maxI64BitsetSpan = 4_194_304 // 512 KiB max L2-resident exact bitset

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
	nodesBuf    [exprjit.MaxOps]exprjit.Node
	aggsBuf     [exprjit.MaxAggs]exprjit.AggSpec
	nullBufs    [exprjit.MaxCols][]uint64
	in          exprjit.EvalInput
	res         exprjit.EvalResult
	grpBuf      []int64
	grpNullBuf  []uint64
	hitBuf      []uint32
	tmpSingle   [exprjit.MaxAggs]columnarAggState
	hashKeys    []int64
	hashCounts  []uint64
	hashTouched []uint32
	hashAggVals [exprjit.MaxAggs][]int64
	hashAggCnts [exprjit.MaxAggs][]uint64
	valNulls    [exprjit.MaxAggs][]uint64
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
		cc := getVCSDInstantJIT().Cache()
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
	cc := getVCSDInstantJIT().Cache()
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
		colI64JoinCC = SharedExprJIT().Cache()
		if colI64JoinCC == nil {
			colI64JoinCC = exprjit.NewCodeCache(0)
		}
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

func (j *compressedJoin) matchI64HashAggPlan() (i64HashAggPlan, bool) {
	if !exprjit.NativeJITSupported() || j.spec.JoinMode != columnbatch.JoinInner || !j.aggregate || j.countOnly {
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
		factPredsOK: true,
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
			ti := findOrAddI64JoinTarget(j, &ap, &nTargets, out)
			if ti < 0 {
				return i64HashAggPlan{}, false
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

func findOrAddI64JoinTarget(j *compressedJoin, ap *i64HashAggPlan, nTargets *int, out CompressedJoinOutput) int {
	for i := range *nTargets {
		if ap.targetsBuf[i].side == out.Side && ap.targetsBuf[i].col == out.Col {
			return i
		}
	}
	if *nTargets >= len(ap.targetsBuf) {
		return -1
	}
	ti := *nTargets
	t := i64JoinTarget{side: out.Side, col: out.Col, dimSlot: -1, probeSlot: -1}
	if out.Side == 1 {
		if ap.nDimTargets >= exprjit.MaxProbeTables {
			return -1
		}
		t.dimSlot = joinColPos(j.coord.dimCols, out.Col)
		if t.dimSlot < 0 {
			return -1
		}
		for bi := range j.coord.dimBlocks {
			if j.coord.dimVerified[bi].ColType(out.Col) != columnbatch.TypeInt64 {
				return -1
			}
		}
		t.colType = columnbatch.TypeInt64
		t.probeSlot = ap.nDimTargets
		ap.nDimTargets++
		ap.hasDimTarget = true
	}
	ap.targetsBuf[ti] = t
	*nTargets++
	return ti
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
		if eIdx < 0 || int(eIdx) >= len(coord.i64Entries) || coord.i64Entries[eIdx].next != -1 {
			i64JoinDimValsPool.Put(dimBuf)
			return false
		}
		ent := coord.i64Entries[eIdx]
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

func (j *compressedJoin) runInt64HashJoin(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	coord := j.coord
	var hasAggPlan bool
	coord.i64AggPlan, hasAggPlan = j.matchI64HashAggPlan()
	hasCountPredPlan := !hasAggPlan && j.countOnly && !j.needsDimPayload() &&
		j.spec.JoinMode != columnbatch.JoinAnti && len(j.spec.FactPreds) > 0 &&
		exprjit.NativeJITSupported() && canPushFactPredsToJIT(j.spec.FactPreds)
	if !j.buildInt64DimIndex(&sc.cSc, !hasAggPlan && !hasCountPredPlan && !j.needsDimPayload()) {
		coord.i64AggPlan = i64HashAggPlan{}
		return Cursor{}, false, nil
	}
	if cur, handled, err := j.tryRunInt64HashJoinVCSD(e, sc); handled || err != nil {
		coord.i64AggPlan = i64HashAggPlan{}
		return cur, handled, err
	}
	if coord.i64DimNonNull == 0 && j.spec.JoinMode != columnbatch.JoinAnti {
		coord.i64AggPlan = i64HashAggPlan{}
		return e.finalizeEmptyJoinResult(sc, *j.spec, j.aggregate)
	}
	if hasAggPlan {
		hasAggPlan = j.initI64HashAggPlan(&coord.i64AggPlan)
	}
	defer func() {
		if hasAggPlan {
			coord.i64AggPlan.release()
		}
		coord.i64AggPlan = i64HashAggPlan{}
		coord.i64AggPtr = nil
	}()
	buildValidations := sc.cSc.stripeValidations
	buildValidationBytes := sc.cSc.stripeValidationBytes
	j.prepareWorkers(sc)
	coord.i64AggPtr = nil
	if hasAggPlan {
		coord.i64AggPtr = &coord.i64AggPlan
	}
	var stats CompressedExecStats
	var err error
	if len(j.spec.FactPreds) > 0 && ((coord.i64AggPtr != nil && coord.i64AggPtr.factPredsOK) || (hasCountPredPlan && !coord.i64UseBitset)) {
		stats, err = scanJoinI64BlocksParallel(j.spec.FactSnaps, len(j.workers), j.spec.FactPreds, j.workers,
			coord.probeI64FastFn,
			coord.probeI64StripeFn,
		)
	} else {
		stats, err = scanWideBlocksParallel(j.spec.FactSnaps, len(j.workers), j.spec.FactPreds, j.workers, coord.probeI64Fn)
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

func (j *compressedJoin) buildInt64DimIndex(sc *CompressedExecScratch, allowBitset bool) bool {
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
	// <= 65k rows, decode all surviving keys once and try an exact L2 bitset.
	if j.dimJoinSlot < 0 && totalRows <= 65_536 {
		if !j.collectSmallI64BuildKeys(sc, keyBatch, trackDup) {
			return false
		}
		if coord.i64DimNonNull == 0 {
			return true
		}
		if allowBitset && !j.needsDimPayload() && j.tryBuildI64Bitset(trackDup) {
			return true
		}
		slotMask := coord.initI64HashBloom(len(coord.i64BuildKeys), trackDup)
		for i, k := range coord.i64BuildKeys {
			var dimIdx, row uint32
			if trackDup {
				p := coord.i64BuildPos[i]
				dimIdx, row = uint32(p>>32), uint32(p)
			}
			coord.insertI64HashKey(k, dimIdx, row, slotMask, trackDup)
		}
		return true
	}

	slotMask := coord.initI64HashBloom(totalRows, trackDup)
	return j.populateI64HashFromBlocks(sc, keyBatch, slotMask, trackDup)
}

func (sc *joinExecScratch) updateI64DimRange(k int64) {
	sc.i64DimNonNull++
	if sc.i64DimNonNull == 1 {
		sc.i64DimMin, sc.i64DimMax = k, k
	} else if k < sc.i64DimMin {
		sc.i64DimMin = k
	} else if k > sc.i64DimMax {
		sc.i64DimMax = k
	}
}

func (sc *joinExecScratch) initI64HashBloom(estRows int, trackDup bool) uint64 {
	capSz := 16
	for capSz < estRows*2 {
		capSz <<= 1
	}
	sc.i64SlotKeys = resize(sc.i64SlotKeys, capSz)
	sc.i64SlotOcc = resize(sc.i64SlotOcc, (capSz+63)>>6)
	clear(sc.i64SlotOcc)
	if trackDup {
		sc.i64SlotFirst = resize(sc.i64SlotFirst, capSz)
		fillSlice(sc.i64SlotFirst, -1)
	}
	wantBits := max(estRows, 1) * 16
	wantBlocks := max((wantBits+255)/256, 1)
	numBlocks := 1
	for numBlocks < wantBlocks {
		numBlocks <<= 1
	}
	sc.i64Bloom = resize(sc.i64Bloom, numBlocks*8)
	clear(sc.i64Bloom)
	sc.i64BloomMask = uint32(numBlocks - 1)
	return uint64(capSz - 1)
}

func (sc *joinExecScratch) insertI64HashKey(k int64, dimIdx, row uint32, slotMask uint64, trackDup bool) {
	h := exprjit.HashMix64(uint64(k))
	s := h & slotMask
	for (sc.i64SlotOcc[s>>6]>>(s&63))&1 != 0 {
		if sc.i64SlotKeys[s] == k {
			if trackDup {
				sc.i64DimUnique = false
				ent := colJoinDimEntry{dimBlock: dimIdx, buildRow: row, next: sc.i64SlotFirst[s]}
				sc.i64SlotFirst[s] = int32(len(sc.i64Entries))
				sc.i64Entries = append(sc.i64Entries, ent)
			}
			return
		}
		s = (s + 1) & slotMask
	}
	sc.i64SlotKeys[s] = k
	sc.i64SlotOcc[s>>6] |= uint64(1) << (s & 63)
	if trackDup {
		sc.i64SlotFirst[s] = int32(len(sc.i64Entries))
		sc.i64Entries = append(sc.i64Entries, colJoinDimEntry{dimBlock: dimIdx, buildRow: row, next: -1})
	}
	base := uint64(uint32(h)&sc.i64BloomMask) << 3
	h2 := uint32(h >> 32)
	for p := range uint(4) {
		w := uint64((h2 >> (p * 3)) & 7)
		bit := (h2 >> (12 + p*5)) & 31
		sc.i64Bloom[base+w] |= uint32(1) << bit
	}
}

func (j *compressedJoin) collectSmallI64BuildKeys(sc *CompressedExecScratch, keyBatch *columnbatch.Batch, trackDup bool) bool {
	coord := j.coord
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
				coord.updateI64DimRange(k)
				coord.i64BuildKeys = append(coord.i64BuildKeys, k)
				if trackDup {
					coord.i64BuildPos = append(coord.i64BuildPos, (uint64(bi)<<32)|uint64(row))
				}
			}
		}
	}
	return true
}

func (j *compressedJoin) tryBuildI64Bitset(trackDup bool) bool {
	coord := j.coord
	dimMinU := uint64(coord.i64DimMin)
	dimSpan := uint64(coord.i64DimMax) - dimMinU
	if dimSpan > maxI64BitsetSpan {
		return false
	}
	words := int((dimSpan >> 6) + 1)
	coord.i64Bitset = resize(coord.i64Bitset, words)
	clear(coord.i64Bitset)
	bs := coord.i64Bitset
	for _, k := range coord.i64BuildKeys {
		d := uint64(k) - dimMinU
		w, bit := d>>6, uint64(1)<<(d&63)
		if trackDup && (bs[w]&bit) != 0 {
			coord.i64DimUnique = false
			return false
		}
		bs[w] |= bit
	}
	coord.i64UseBitset = true
	return true
}

func (j *compressedJoin) populateI64HashFromBlocks(sc *CompressedExecScratch, keyBatch *columnbatch.Batch, slotMask uint64, trackDup bool) bool {
	coord := j.coord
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
				k := col.I64[local]
				coord.updateI64DimRange(k)
				coord.insertI64HashKey(k, uint32(bi), uint32(row), slotMask, trackDup)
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
				k := vals[local]
				coord.updateI64DimRange(k)
				coord.insertI64HashKey(k, uint32(bi), uint32(row), slotMask, trackDup)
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
