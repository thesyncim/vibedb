package query

import (
	"cmp"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func (j *compressedJoin) prepareWorkers(sc *fileColumnarScratch) {
	n := j.spec.Workers
	if n < 1 || len(j.spec.FactSnaps) == 0 {
		n = 1
	} else if len(j.spec.FactSnaps) > 1 {
		n = min(n, len(j.spec.FactSnaps))
	}
	j.setFactVerifyCols(&sc.cSc)
	j.workers = sc.ensureCompressedWorkers(n)
	for _, worker := range j.workers {
		w := &worker.join
		w.pairs = 0
		w.freqFastPath = 0
		w.dictEntriesEval = 0
		w.numericUnpacked = 0
		w.fullColsDecoded = 0
		w.arena = w.arena[:0]
		w.projVals = w.projVals[:0]
		w.groups = w.groups[:0]
		w.groupAggs = w.groupAggs[:0]
		clear(w.groupTab)
		if j.aggregate && !j.spec.Grouped {
			w.single = resize(w.single, len(j.spec.Outputs))
			for i := range j.spec.Outputs {
				w.single[i].reset(joinAggKindToQuery(j.spec.Outputs[i].Kind))
			}
		}
	}
}

func (j *compressedJoin) probe(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	sc := j.workers[worker]
	w := &sc.join
	w.matched = w.matched[:0]
	w.matchedDim = w.matchedDim[:0]
	countOnly := j.countOnly && len(residual) == 0
	for i := range j.coord.dimBlocks {
		db := &j.coord.dimBlocks[i]
		dimVS := &j.coord.dimVerified[i]
		encoded, err := dimVS.BuildEncodedDictCodeMap(j.spec.DimCol, vs, j.spec.FactCol, &sc.codeMap, &sc.opScratch)
		if err != nil {
			return err
		}
		var pairs []columnbatch.JoinPair
		var ok bool
		switch {
		case !encoded:
			pairs, ok, err = j.probeSmall(sc, db, vs, sel, hasSel)
		case hasSel:
			// Intersect encoded runs directly with the selection.
			pairs, ok, err = dimVS.ProbeEncodedDictSelected(j.spec.DimCol, vs, j.spec.FactCol, sel, &sc.codeMap, sc.joinPairs, &sc.opScratch)
		default:
			pairs, ok, err = dimVS.JoinEncodedDict(j.spec.DimCol, vs, j.spec.FactCol, columnbatch.JoinInner, &sc.codeMap, sc.joinPairs, &sc.opScratch)
		}
		if err != nil {
			return err
		}
		if !ok {
			return errColumnarNeedFallback
		}
		sc.joinPairs = pairs
		// The small-dimension probe already filtered the build rows.
		if encoded && db.selOff >= 0 {
			n := 0
			for _, pair := range pairs {
				if pair.BuildRow < uint32(db.rows) && j.coord.dimSelMap[db.selOff+int(pair.BuildRow)] {
					pairs[n] = pair
					n++
				}
			}
			pairs = pairs[:n]
		}
		if len(residual) == 0 {
			w.pairs += uint64(len(pairs))
		}
		if countOnly {
			for k := range w.single {
				w.single[k].count += int64(len(pairs))
			}
			continue
		}
		w.matched = append(w.matched, pairs...)
		start := len(w.matchedDim)
		w.matchedDim = resize(w.matchedDim, start+len(pairs))
		tail := w.matchedDim[start:]
		dimIdx := uint32(i)
		for k := range tail {
			tail[k] = dimIdx
		}
	}
	if len(w.matched) == 0 {
		return nil
	}
	return j.consume(sc, vs, rows, residual)
}

// probeSmall builds the allowed plain keys once and probes the encoded fact
// block in one pass. Borrowed keys must be cleared before returning the batches.
func (j *compressedJoin) probeSmall(sc *CompressedExecScratch, db *joinDimBlock, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool) ([]columnbatch.JoinPair, bool, error) {
	if db.rows > smallJoinDimensionRows || j.dimJoinSlot < 0 && db.joinOff < 0 {
		return nil, false, nil
	}
	batches, off, slot := j.coord.dimDecoded, db.decodedOff, j.dimJoinSlot
	if slot < 0 {
		batches, off, slot = j.coord.dimJoinCols, db.joinOff, 0
	}
	w := &sc.join
	w.dimBuildRows = w.dimBuildRows[:0]
	w.dimKeysI64 = w.dimKeysI64[:0]
	defer func() {
		clear(w.dimKeysBytes)
		w.dimKeysBytes = w.dimKeysBytes[:0]
	}()
	for row := 0; row < db.rows; row++ {
		if db.selOff >= 0 && !j.coord.dimSelMap[db.selOff+row] {
			continue
		}
		col := &batches[off+row/columnbatch.MaxBatchRows].Cols[slot]
		local := row % columnbatch.MaxBatchRows
		if col.IsNull(local) {
			continue
		}
		switch col.Type {
		case columnbatch.TypeBytes:
			w.dimKeysBytes = append(w.dimKeysBytes, col.Bytes(local))
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			w.dimKeysI64 = append(w.dimKeysI64, col.I64[local])
		default:
			return nil, false, nil
		}
		w.dimBuildRows = append(w.dimBuildRows, uint32(row))
	}
	if len(w.dimBuildRows) == 0 {
		return sc.joinPairs[:0], true, nil
	}
	if len(w.dimKeysBytes) != 0 {
		return columnbatch.JoinSmallDimBytesToEncodedFact(vs.SourceBytes(), j.spec.FactCol, w.dimKeysBytes, w.dimBuildRows, sel, hasSel, sc.joinPairs, &sc.opScratch)
	}
	return columnbatch.JoinSmallDimInt64ToEncodedFact(vs.SourceBytes(), j.spec.FactCol, w.dimKeysI64, w.dimBuildRows, sel, hasSel, sc.joinPairs, &sc.opScratch)
}

// Sort only when matches from separate dimension blocks revisit earlier rows.
func (w *joinExecScratch) sortMatches() {
	matched := w.matched
	if slices.IsSortedFunc(matched, func(a, b columnbatch.JoinPair) int { return cmp.Compare(a.ProbeRow, b.ProbeRow) }) {
		return
	}
	w.sortIdx = resize(w.sortIdx, len(matched))
	for i := range w.sortIdx {
		w.sortIdx[i] = i
	}
	slices.SortFunc(w.sortIdx, func(a, b int) int {
		return cmp.Compare(matched[a].ProbeRow, matched[b].ProbeRow)
	})
	w.sortMatched = resize(w.sortMatched, len(matched))
	w.sortDim = resize(w.sortDim, len(matched))
	for i, orig := range w.sortIdx {
		w.sortMatched[i] = matched[orig]
		w.sortDim[i] = w.matchedDim[orig]
	}
	copy(matched, w.sortMatched)
	copy(w.matchedDim, w.sortDim)
}

// factDecoder follows ordered matches, decoding either a sparse selection or
// one chunk at a time. Consecutive pairs may refer to the same probe row.
type factDecoder struct {
	sc           *CompressedExecScratch
	vs           *columnbatch.VerifiedStripe
	cols         []int
	rows         int
	batch        *columnbatch.Batch
	chunkStart   int
	decodedChunk bool
	sparse       []uint32
	index        int
}

func (f *factDecoder) decodeSparse() error {
	w := &f.sc.join
	sel := w.probeSel[:0]
	for _, pair := range w.matched {
		if len(sel) == 0 || sel[len(sel)-1] != pair.ProbeRow {
			sel = append(sel, pair.ProbeRow)
		}
	}
	w.probeSel, f.sparse = sel, sel
	f.batch = f.sc.ensureDecodeBatch()
	return f.vs.DecodeSelectedRowsInto(f.batch, sel, f.cols, &f.sc.opScratch)
}

func (f *factDecoder) row(probe uint32) (int, error) {
	if f.sparse != nil {
		for f.sparse[f.index] < probe {
			f.index++
		}
		return f.index, nil
	}
	start := int(probe) / columnbatch.MaxBatchRows * columnbatch.MaxBatchRows
	if start != f.chunkStart {
		n := min(columnbatch.MaxBatchRows, f.rows-start)
		f.batch = f.sc.ensureDecodeBatch()
		if err := f.vs.DecodeWideChunkWithScratchInto(f.batch, start, n, f.cols, &f.sc.opScratch); err != nil {
			return 0, err
		}
		if !f.decodedChunk {
			f.decodedChunk = true
			f.sc.join.fullColsDecoded += uint64(len(f.cols))
		}
		f.chunkStart = start
	}
	return int(probe) - start, nil
}

func (j *compressedJoin) consume(sc *CompressedExecScratch, vs *columnbatch.VerifiedStripe, rows int, residual []CompressedPredicate) error {
	w := &sc.join
	f := factDecoder{sc: sc, vs: vs, cols: j.factOutCols, rows: rows, chunkStart: -1}
	if len(residual) > 0 {
		f.cols = j.coord.factCols
	}
	if len(f.cols) > 0 {
		w.sortMatches()
		if len(residual) == 0 && len(w.matched) <= rows/4 {
			if err := f.decodeSparse(); err != nil {
				return err
			}
		}
	}
	for i, pair := range w.matched {
		var local int
		if len(f.cols) > 0 {
			var err error
			local, err = f.row(pair.ProbeRow)
			if err != nil {
				return err
			}
		}
		if len(residual) > 0 {
			if !evalResidualRow(f.batch, local, f.cols, residual) {
				continue
			}
			w.pairs++
		}
		db := &j.coord.dimBlocks[w.matchedDim[i]]
		row := joinInputRow{join: j, fact: &f, factRow: local, buildRow: int(pair.BuildRow), block: db}
		if !row.emit(w) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

type joinInputRow struct {
	join              *compressedJoin
	fact              *factDecoder
	block             *joinDimBlock
	factRow, buildRow int
}

func (r *joinInputRow) columnSlot(side uint8, slot int) (*columnbatch.Column, int) {
	if side == 1 {
		dim := r.join.coord
		b := dim.dimDecoded[r.block.decodedOff+r.buildRow/columnbatch.MaxBatchRows]
		return &b.Cols[slot], r.buildRow % columnbatch.MaxBatchRows
	}
	return &r.fact.batch.Cols[slot], r.factRow
}

func (r *joinInputRow) emit(w *joinExecScratch) bool {
	spec := r.join.spec
	outSlots := r.join.outSlots
	if !r.join.aggregate {
		for i, out := range spec.Outputs {
			col, local := r.columnSlot(out.Side, outSlots[i])
			kv, ok := cloneJoinKeyVal(col, local, &w.arena)
			if !ok {
				return false
			}
			w.projVals = append(w.projVals, kv)
		}
		return true
	}

	aggs := w.single
	if spec.Grouped {
		col, local := r.columnSlot(spec.GroupSide, r.join.groupSlot)
		kv, ok := cloneJoinKeyVal(col, local, &w.arena)
		if !ok {
			return false
		}
		h := hashJoinKeyVal(kv, w.arena)
		idx, _ := joinFindOrInsertGroup(&w.groups, &w.groupAggs, &w.groupTab, w.arena, nil, w.arena, kv, h, spec.Outputs)
		aggs = w.groupAggs[w.groups[idx].aggStart:]
	}
	for i, out := range spec.Outputs {
		switch out.Kind {
		case JoinOutputGroupKey:
		case JoinOutputCountStar:
			aggs[i].count++
		default:
			col, local := r.columnSlot(out.Side, outSlots[i])
			if !aggs[i].accumulateJoinRow(out.Kind, col, local) {
				return false
			}
		}
	}
	return true
}
