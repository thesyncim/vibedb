package query

import (
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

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

func scanJoinI64SnapSingle(
	snap *durable.Snapshot,
	sc *CompressedExecScratch,
	preds []CompressedPredicate,
	runOne func(wIdx, rows int, vs *columnbatch.VerifiedStripe, wSc *CompressedExecScratch) (uint64, error),
) (CompressedExecStats, error) {
	var totalStats CompressedExecStats
	err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, skip, merr := recordAndMaterializeBlock(&totalStats, sc, v, preds)
		if merr != nil || skip {
			return merr
		}
		if perr := openStripeOnce(sc, stripe); perr != nil {
			return perr
		}
		defer sc.releaseStripe()
		m, perr := runOne(0, v.Rows(), &sc.verified, sc)
		totalStats.RowsMatched += m
		return perr
	})
	totalStats.StripeValidations += sc.stripeValidations
	totalStats.StripeValidationBytes += sc.stripeValidationBytes
	return totalStats, err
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
	if maxWorkers <= 1 {
		return scanJoinI64SnapSingle(snap, coord, preds, runOne)
	}
	parArena := coord.parArena[:0]
	parOffs := append(coord.parOffs[:0], 0)
	bRows := coord.parRows[:0]
	var matchedBuf [64]uint64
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
			defer wSc.releaseStripe()
			m, err := runOne(wIdx, bRows[bi], &wSc.verified, wSc)
			perWorkerMatched[wIdx] += m
			return err
		})
		for w := 0; w < effWorkers; w++ {
			totalStats.RowsMatched += perWorkerMatched[w]
		}
		parArena, parOffs, bRows = parArena[:0], append(parOffs[:0], 0), bRows[:0]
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
			defer coord.releaseStripe()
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

func (j *compressedJoin) probeInt64FastDispatch(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error) {
	if err := j.cancel.err(); err != nil {
		return false, err
	}
	if j.coord.i64AggPtr != nil {
		return j.tryProbeFORAgg(j.workers[worker], vs, rows, j.coord.i64AggPtr)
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
}

func (j *compressedJoin) probeInt64Dispatch(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if j.coord.i64AggPtr != nil && !hasSel && len(residual) == 0 {
		if err := j.cancel.err(); err != nil {
			return err
		}
		if ok, jerr := j.tryProbeFORAgg(j.workers[worker], vs, rows, j.coord.i64AggPtr); jerr != nil || ok {
			return jerr
		}
	}
	return j.probeInt64Stripe(worker, rows, vs, sel, hasSel, residual)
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
	keyNode, kok := pushJITNode(s.nodesBuf[:], &nNodes, forOrBitPacked(0, uint64(fv.BitWidth), fv.Base))
	if !kok {
		return 0, false
	}
	colPhys[0], colNode[0] = j.spec.FactCol, keyNode
	nCols, nParams := 1, 0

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
	filterNode, fok := emitJoinProbeFilter(s.nodesBuf[:], &nNodes, predNode, keyNode, true)
	if !fok {
		return 0, false
	}
	prog := exprjit.Program{
		NumCols: nCols, FilterNode: int(filterNode), ValueNode: -1, GroupCol: -1,
		Sink: exprjit.SinkCount, Nodes: s.nodesBuf[:nNodes],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return 0, false
	}
	return s.res.Count, true
}

func countEqualInt64(vals []int64, target int64) uint64 {
	var c0, c1, c2, c3 uint64
	i := 0
	for ; i+3 < len(vals); i += 4 {
		if vals[i] == target {
			c0++
		}
		if vals[i+1] == target {
			c1++
		}
		if vals[i+2] == target {
			c2++
		}
		if vals[i+3] == target {
			c3++
		}
	}
	total := (c0 + c1) + (c2 + c3)
	for ; i < len(vals); i++ {
		if vals[i] == target {
			total++
		}
	}
	return total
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
	dimMin, dimMax := coord.i64DimMin, coord.i64DimMax
	dimMinU := uint64(dimMin)
	dimSpan := uint64(dimMax) - dimMinU
	singleKey := dimMin == dimMax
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
		nw := dv.BlockNullWord(b)
		if singleKey && nw == 0 && minVal == dimMin && maxVal == dimMin {
			if !isAnti {
				totalCount += uint64(blockRows)
			}
			continue
		}
		if err := dv.DecodeBlockInto(b, tmp[:blockRows]); err != nil {
			return 0, false
		}
		var m uint64
		if nw == 0 {
			if singleKey {
				m = countEqualInt64(tmp[:blockRows], dimMin)
			} else {
				for k := range blockRows {
					if d := uint64(tmp[k]) - dimMinU; d <= dimSpan {
						m += (bs[d>>6] >> (d & 63)) & 1
					}
				}
			}
			if isAnti {
				totalCount += uint64(blockRows) - m
			} else {
				totalCount += m
			}
			continue
		}
		for k := range blockRows {
			if (nw>>uint(k))&1 != 0 {
				if isAnti {
					totalCount++
				}
				continue
			}
			var hit uint64
			if singleKey {
				if tmp[k] == dimMin {
					hit = 1
				}
			} else if d := uint64(tmp[k]) - dimMinU; d <= dimSpan {
				hit = (bs[d>>6] >> (d & 63)) & 1
			}
			if isAnti {
				totalCount += 1 - hit
			} else {
				totalCount += hit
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
	dimMin, dimMax := coord.i64DimMin, coord.i64DimMax
	dimMinU := uint64(dimMin)
	dimSpan := uint64(dimMax) - dimMinU
	isAnti := mode == columnbatch.JoinAnti
	var tmp [64]int64
	var totalCount, nonNullEvaluated, matchedCount uint64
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
		if pos+blockRows > len(buf) && !flush() {
			return 0, false
		}
		nw := dv.BlockNullWord(b)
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

func (j *compressedJoin) probeInt64EmptyAnti(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	sel []uint32,
	hasSel bool,
	residual []CompressedPredicate,
	countOnly bool,
) error {
	w := &sc.join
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

func (j *compressedJoin) probeInt64FastCount(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	mode columnbatch.JoinMode,
	rows int,
	countProg *exprjit.CompiledProgram,
) (bool, error) {
	var cnt uint64
	var ok bool
	switch {
	case j.coord.i64UseBitset:
		cnt, ok = j.tryProbeDoDBitset(vs, mode)
	case mode == columnbatch.JoinSemi || (mode == columnbatch.JoinInner && j.coord.i64DimUnique):
		if cnt, ok = j.tryProbeFORCount(sc, vs, rows); !ok {
			cnt, ok = j.tryProbeDoDCount(sc, vs, mode, countProg)
		}
	case mode == columnbatch.JoinAnti:
		cnt, ok = j.tryProbeDoDCount(sc, vs, mode, countProg)
	}
	if !ok {
		return false, nil
	}
	w := &sc.join
	w.pairs += cnt
	for k := range w.single {
		w.single[k].count += int64(cnt)
	}
	return true, nil
}

func (j *compressedJoin) probeInt64BitsetChunk(
	vals []int64,
	nulls []uint64,
	hasNulls bool,
	start, n int,
	sel []uint32,
	hasSel bool,
	mode columnbatch.JoinMode,
	countOnly bool,
	w *joinExecScratch,
) uint64 {
	dimMinU := uint64(j.coord.i64DimMin)
	dimSpan := uint64(j.coord.i64DimMax) - dimMinU
	bs := j.coord.i64Bitset
	isAnti := mode == columnbatch.JoinAnti
	var cnt uint64
	if countOnly && !hasSel {
		if !hasNulls {
			var m uint64
			for li := range n {
				if d := uint64(vals[li]) - dimMinU; d <= dimSpan {
					m += (bs[d>>6] >> (d & 63)) & 1
				}
			}
			if isAnti {
				return uint64(n) - m
			}
			return m
		}
		for li := range n {
			if (nulls[li>>6]>>(uint(li)&63))&1 != 0 {
				if isAnti {
					cnt++
				}
				continue
			}
			var hit uint64
			if d := uint64(vals[li]) - dimMinU; d <= dimSpan {
				hit = (bs[d>>6] >> (d & 63)) & 1
			}
			if isAnti {
				cnt += 1 - hit
			} else {
				cnt += hit
			}
		}
		return cnt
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
				cnt++
			} else {
				w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr})
				w.matchedDim = append(w.matchedDim, 0)
			}
		}
	}
	return cnt
}

func probeInt64AntiChunk(
	hits []uint32,
	start, n int,
	sel []uint32,
	hasSel, countOnly bool,
	w *joinExecScratch,
) uint64 {
	var bm [64]uint64
	for _, li := range hits {
		bm[li>>6] |= uint64(1) << (li & 63)
	}
	var cnt uint64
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
			cnt++
		} else {
			w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr})
			w.matchedDim = append(w.matchedDim, 0)
		}
	}
	return cnt
}

func (j *compressedJoin) probeInt64HashHits(
	vals []int64,
	hits []uint32,
	start int,
	sel []uint32,
	hasSel bool,
	mode columnbatch.JoinMode,
	countOnly bool,
	w *joinExecScratch,
) uint64 {
	var cnt uint64
	for _, li := range hits {
		pr := uint32(start + int(li))
		if hasSel {
			if _, found := slices.BinarySearch(sel, pr); !found {
				continue
			}
		}
		if mode == columnbatch.JoinSemi {
			if countOnly {
				cnt++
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
				cnt++
			} else {
				w.matched = append(w.matched, columnbatch.JoinPair{ProbeRow: pr, BuildRow: ent.buildRow})
				w.matchedDim = append(w.matchedDim, ent.dimBlock)
			}
			eIdx = ent.next
		}
	}
	return cnt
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

	if mode == columnbatch.JoinAnti && j.coord.i64DimNonNull == 0 {
		return j.probeInt64EmptyAnti(sc, vs, rows, sel, hasSel, residual, countOnly)
	}
	var countProg, filterProg *exprjit.CompiledProgram
	if !j.coord.i64UseBitset {
		countProg, filterProg = getColI64JoinProgs()
		if filterProg == nil || countProg == nil {
			return errColumnarNeedFallback
		}
	}
	if countOnly && !hasSel {
		if done, err := j.probeInt64FastCount(sc, vs, mode, rows, countProg); err != nil || done {
			return err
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
		keyBatch.Cols[0].I64, keyBatch.Cols[0].Nulls = vals, nulls
		if j.coord.i64UseBitset {
			totalCount += j.probeInt64BitsetChunk(vals, nulls, hasNulls, start, n, sel, hasSel, mode, countOnly, w)
			continue
		}
		in.RowCount = n
		in.Cols[0] = vals[:n]
		if hasNulls {
			in.ColNulls[0] = nulls[:columnbatch.NullWords(n)]
		} else {
			in.ColNulls[0] = nil
		}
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
		if mode == columnbatch.JoinAnti {
			totalCount += probeInt64AntiChunk(outBuf[:res.Count], start, n, sel, hasSel, countOnly, w)
		} else {
			totalCount += j.probeInt64HashHits(vals, outBuf[:res.Count], start, sel, hasSel, mode, countOnly, w)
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
