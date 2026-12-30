package query

import (
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

var (
	colI64JoinOnce       sync.Once
	colI64JoinCC         *exprjit.CodeCache
	colI64SemiCountProg  *exprjit.CompiledProgram
	colI64SemiFilterProg *exprjit.CompiledProgram
	colI64JoinInputPool  = memlife.NewPool(
		func() *exprjit.EvalInput { return &exprjit.EvalInput{} },
		func(in *exprjit.EvalInput) bool {
			*in = exprjit.EvalInput{}
			return true
		},
	)
)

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

type i64HashAggPlan struct {
	targetSide   uint8 // 0 = fact, 1 = dim
	targetCol    int
	targetSlot   int // slot in dimDecoded for targetSide == 1
	hasCountStar bool
	hasSumOrAvg  bool
	hasMinMax    bool
	slotVals     []int64
	dimValMin    int64
	dimValMax    int64
	ready        bool
}

func (j *compressedJoin) matchI64HashAggPlan() (i64HashAggPlan, bool) {
	if !exprjit.NativeJITSupported() {
		return i64HashAggPlan{}, false
	}
	if j.spec.JoinMode != columnbatch.JoinInner || j.spec.Grouped || !j.aggregate || j.countOnly {
		return i64HashAggPlan{}, false
	}
	if len(j.spec.FactPreds) != 0 || len(j.spec.Outputs) == 0 {
		return i64HashAggPlan{}, false
	}
	var ap i64HashAggPlan
	haveTarget := false
	for _, out := range j.spec.Outputs {
		switch out.Kind {
		case JoinOutputCountStar:
			ap.hasCountStar = true
		case JoinOutputCountCol, JoinOutputSum, JoinOutputAvg, JoinOutputMin, JoinOutputMax:
			if !haveTarget {
				haveTarget = true
				ap.targetSide = out.Side
				ap.targetCol = out.Col
			} else if ap.targetSide != out.Side || ap.targetCol != out.Col {
				return i64HashAggPlan{}, false
			}
			if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
				ap.hasSumOrAvg = true
			}
			if out.Kind == JoinOutputMin || out.Kind == JoinOutputMax {
				ap.hasMinMax = true
			}
		default:
			return i64HashAggPlan{}, false
		}
	}
	if !haveTarget {
		return i64HashAggPlan{}, false
	}
	if ap.targetSide == 1 {
		ap.targetSlot = joinColPos(j.coord.dimCols, ap.targetCol)
		if ap.targetSlot < 0 {
			return i64HashAggPlan{}, false
		}
		for bi := range j.coord.dimBlocks {
			if j.coord.dimVerified[bi].ColType(ap.targetCol) != columnbatch.TypeInt64 {
				return i64HashAggPlan{}, false
			}
		}
	}
	return ap, true
}

func (j *compressedJoin) initI64HashAggPlan(ap *i64HashAggPlan) bool {
	coord := j.coord
	if coord.i64UseBitset || !coord.i64DimUnique || coord.i64DimNonNull == 0 || len(coord.i64SlotKeys) == 0 {
		return false
	}
	if ap.targetSide == 0 {
		ap.ready = true
		return true
	}
	capSz := len(coord.i64SlotKeys)
	if len(coord.i64SlotFirst) != capSz {
		return false
	}
	slotVals := make([]int64, capSz)
	first := true
	for s := range capSz {
		if (coord.i64SlotOcc[s>>6]>>(uint(s)&63))&1 == 0 {
			continue
		}
		eIdx := coord.i64SlotFirst[s]
		if eIdx < 0 || int(eIdx) >= len(coord.i64Entries) {
			return false
		}
		ent := coord.i64Entries[eIdx]
		if ent.next != -1 {
			return false
		}
		db := &coord.dimBlocks[ent.dimBlock]
		col := &coord.dimDecoded[db.decodedOff+int(ent.buildRow)/columnbatch.MaxBatchRows].Cols[ap.targetSlot]
		local := int(ent.buildRow) % columnbatch.MaxBatchRows
		if col.Type != columnbatch.TypeInt64 || col.IsNull(local) {
			// OpHashProbeSlotI64 has no per-slot NULL bitmap; fall back cleanly.
			return false
		}
		v := col.I64[local]
		slotVals[s] = v
		if first {
			ap.dimValMin, ap.dimValMax = v, v
			first = false
		} else if v < ap.dimValMin {
			ap.dimValMin = v
		} else if v > ap.dimValMax {
			ap.dimValMax = v
		}
	}
	if first {
		return false
	}
	ap.slotVals = slotVals
	ap.ready = true
	return true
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
	keyFV, ok := vs.RawFORCol(j.spec.FactCol)
	if !ok || !isValidFORALPWidth(keyFV.BitWidth) {
		return false, nil
	}
	in := colI64JoinInputPool.Get()
	defer colI64JoinInputPool.Put(in)
	in.RowCount = rows
	in.CompressedCols[0] = keyFV.Packed
	in.CompressedBase[0] = keyFV.Base
	if keyFV.HasNulls {
		sc.jitNullBuf[0] = columnbatch.DecodeNullWordsInto(sc.jitNullBuf[0], keyFV.NullData, rows)
		if len(sc.jitNullBuf[0]) < columnbatch.NullWords(rows) {
			return false, nil
		}
		in.ColNulls[0] = sc.jitNullBuf[0]
	}
	j.bindI64ProbeTables(in)
	sink := exprjit.SinkSumI64
	if ap.hasMinMax {
		sink = exprjit.SinkMinMaxSumCount
	}

	var nodesBuf [6]exprjit.Node
	var prog exprjit.Program
	if ap.targetSide == 1 {
		if ap.hasSumOrAvg && rows > 0 {
			maxAbs := max(absUint64I64(ap.dimValMin), absUint64I64(ap.dimValMax))
			if maxAbs > uint64(math.MaxInt64)/uint64(rows) {
				return false, nil
			}
		}
		in.ProbeSlotVals[0] = ap.slotVals
		nodesBuf[0] = exprjit.ColRefFOR(0, uint64(keyFV.BitWidth), 0)
		nodesBuf[1] = exprjit.BloomProbe(0, 0)
		nodesBuf[2] = exprjit.HashProbeSlotI64(0, 0)
		prog = exprjit.Program{
			NumCols:    1,
			FilterNode: 1,
			ValueNode:  2,
			GroupCol:   -1,
			Sink:       sink,
			Nodes:      nodesBuf[:3],
		}
	} else {
		if vs.ColType(ap.targetCol) != columnbatch.TypeInt64 {
			return false, nil
		}
		valFV := keyFV
		valColSlot := uint8(0)
		numCols := 1
		if ap.targetCol != j.spec.FactCol {
			var vok bool
			valFV, vok = vs.RawFORCol(ap.targetCol)
			if !vok || !isValidFORALPWidth(valFV.BitWidth) {
				return false, nil
			}
			valColSlot = 1
			numCols = 2
			in.CompressedCols[1] = valFV.Packed
			in.CompressedBase[1] = valFV.Base
			if valFV.HasNulls {
				sc.jitNullBuf[1] = columnbatch.DecodeNullWordsInto(sc.jitNullBuf[1], valFV.NullData, rows)
				if len(sc.jitNullBuf[1]) < columnbatch.NullWords(rows) {
					return false, nil
				}
				in.ColNulls[1] = sc.jitNullBuf[1]
			}
		}
		if ap.hasCountStar && valFV.HasNulls {
			return false, nil
		}
		if ap.hasSumOrAvg && !forRangeSafeSum(valFV.Base, valFV.BitWidth, rows) {
			return false, nil
		}
		nodesBuf[0] = exprjit.ColRefFOR(0, uint64(keyFV.BitWidth), 0)
		nodesBuf[1] = exprjit.BloomProbe(0, 0)
		nodesBuf[2] = exprjit.HashProbeSlotExists(0, 0)
		nodesBuf[3] = exprjit.Binary(exprjit.OpAnd, 1, 2)
		valIdx := 0
		nNodes := 4
		if valColSlot != 0 {
			nodesBuf[4] = exprjit.ColRefFOR(valColSlot, uint64(valFV.BitWidth), 0)
			valIdx = 4
			nNodes = 5
		}
		prog = exprjit.Program{
			NumCols:    numCols,
			FilterNode: 3,
			ValueNode:  valIdx,
			GroupCol:   -1,
			Sink:       sink,
			Nodes:      nodesBuf[:nNodes],
		}
	}

	var res exprjit.EvalResult
	if err := getVCSBInstantJIT().Eval(&prog, in, &res); err != nil {
		return false, nil
	}
	w := &sc.join
	if ap.hasSumOrAvg && res.Count > 0 {
		for k, out := range j.spec.Outputs {
			if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
				if _, ok := checkedAddInt64(w.single[k].sumI64, res.Sum); !ok {
					return false, errColumnarNeedFallback
				}
			}
		}
	}
	cnt := int64(res.Count)
	w.pairs += res.Count
	for k, out := range j.spec.Outputs {
		st := &w.single[k]
		st.count += cnt
		if out.Kind == JoinOutputCountStar || out.Kind == JoinOutputCountCol {
			continue
		}
		st.colType = columnbatch.TypeInt64
		if out.Kind == JoinOutputSum || out.Kind == JoinOutputAvg {
			st.sumI64 += res.Sum
		} else if res.HasMin {
			mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, res.Min, res.Max)
		}
	}
	return true, nil
}

// needsDimRow reports whether execution requires the exact matched
// (dimBlock, buildRow) identity (true for INNER JOINs that group by or
// read any non-COUNT(*) output column from side 1).
func (j *compressedJoin) needsDimRow() bool {
	if j.spec.JoinMode != columnbatch.JoinInner {
		return false
	}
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
	allowBitset := !hasAggPlan && !j.needsDimRow()
	if !j.buildInt64DimIndexOpt(&sc.cSc, allowBitset) {
		return Cursor{}, false, nil
	}
	if j.coord.i64DimNonNull == 0 && j.spec.JoinMode != columnbatch.JoinAnti {
		return e.finalizeEmptyJoinResult(sc, *j.spec, j.aggregate)
	}
	if hasAggPlan {
		hasAggPlan = j.initI64HashAggPlan(&ap)
	}
	buildValidations := sc.cSc.stripeValidations
	buildValidationBytes := sc.cSc.stripeValidationBytes
	j.prepareWorkers(sc)
	var aggPtr *i64HashAggPlan
	if hasAggPlan {
		aggPtr = &ap
	}
	stats, err := scanWideBlocksParallel(j.spec.FactSnaps, len(j.workers), j.spec.FactPreds, j.workers,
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
		if allowBitset && !j.needsDimRow() && dimSpan <= maxI64BitsetSpan {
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
	if !exprjit.NativeJITSupported() {
		return 0, false
	}
	fv, ok := vs.RawFORCol(j.spec.FactCol)
	if !ok || !isValidFORALPWidth(fv.BitWidth) {
		return 0, false
	}
	in := colI64JoinInputPool.Get()
	defer colI64JoinInputPool.Put(in)
	in.RowCount = rows
	in.CompressedCols[0] = fv.Packed
	if fv.HasNulls {
		sc.jitNullBuf[0] = columnbatch.DecodeNullWordsInto(sc.jitNullBuf[0], fv.NullData, rows)
		if len(sc.jitNullBuf[0]) < columnbatch.NullWords(rows) {
			return 0, false
		}
		in.ColNulls[0] = sc.jitNullBuf[0]
	}
	j.bindI64ProbeTables(in)
	var nodes [6]exprjit.Node
	n := 0
	keyIdx := int32(0)
	nodes[n] = exprjit.ColRefFOR(0, uint64(fv.BitWidth), 0)
	n++
	if fv.Base != 0 {
		nodes[n] = exprjit.ParamI64(0)
		in.ParamsI64[0] = fv.Base
		nodes[n+1] = exprjit.Binary(exprjit.OpAdd, 0, int32(n))
		keyIdx = int32(n + 1)
		n += 2
	}
	bi, hi := int32(n), int32(n+1)
	nodes[bi] = exprjit.BloomProbe(0, keyIdx)
	nodes[hi] = exprjit.HashProbeSlotExists(0, keyIdx)
	nodes[n+2] = exprjit.Binary(exprjit.OpAnd, bi, hi)
	prog := exprjit.Program{NumCols: 1, FilterNode: n + 2, ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkCount, Nodes: nodes[:n+3]}
	var res exprjit.EvalResult
	if err := getVCSBInstantJIT().Eval(&prog, in, &res); err != nil {
		return 0, false
	}
	return res.Count, true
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
