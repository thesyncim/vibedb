package query

import (
	"bytes"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

type colBytesJoinEntry struct {
	hash     uint64
	off      uint32
	length   uint32
	dimBlock uint32
	buildRow uint32
	next     int32
}

type colBytesJoinScratch struct {
	buckets []int32 // 1-based entry index, 0 = empty
	entries []colBytesJoinEntry
	arena   []byte
	cols    []int
}

func (s *colBytesJoinScratch) reset() {
	clear(s.buckets)
	s.entries = s.entries[:0]
	s.arena = s.arena[:0]
	s.cols = s.cols[:0]
}

func (s *colBytesJoinScratch) release() {
	*s = colBytesJoinScratch{}
}

func (s *colBytesJoinScratch) grow(newBuckets int) {
	if cap(s.buckets) < newBuckets {
		s.buckets = make([]int32, newBuckets)
	} else {
		s.buckets = s.buckets[:newBuckets]
		clear(s.buckets)
	}
	mask := uint64(newBuckets - 1)
	for i := range s.entries {
		slot := s.entries[i].hash & mask
		for s.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		s.buckets[slot] = int32(i + 1)
	}
}

func (s *colBytesJoinScratch) insert(key []byte, dimBlock, buildRow uint32) bool {
	if len(s.buckets) == 0 {
		s.grow(64)
	} else if (len(s.entries)+1)*2 > len(s.buckets) {
		s.grow(len(s.buckets) * 2)
	}
	off := len(s.arena)
	if uint64(off)+uint64(len(key)) > math.MaxUint32 {
		return false
	}
	h := columnbatch.CanonicalHash64(key)
	mask := uint64(len(s.buckets) - 1)
	slot := h & mask
	prev := int32(-1)
	for {
		idx := s.buckets[slot]
		if idx == 0 {
			break
		}
		ei := idx - 1
		e := &s.entries[ei]
		if e.hash == h && int(e.length) == len(key) && bytes.Equal(s.arena[uint64(e.off):uint64(e.off)+uint64(e.length)], key) {
			prev = ei
			break
		}
		slot = (slot + 1) & mask
	}
	s.arena = append(s.arena, key...)
	newIdx := int32(len(s.entries))
	s.entries = append(s.entries, colBytesJoinEntry{
		hash:     h,
		off:      uint32(off),
		length:   uint32(len(key)),
		dimBlock: dimBlock,
		buildRow: buildRow,
		next:     -1,
	})
	if prev >= 0 {
		s.entries[newIdx].next = s.entries[prev].next
		s.entries[prev].next = newIdx
	} else {
		s.buckets[slot] = newIdx + 1
	}
	return true
}

func (s *colBytesJoinScratch) lookup(key []byte) int32 {
	if len(s.buckets) == 0 {
		return -1
	}
	h := columnbatch.CanonicalHash64(key)
	mask := uint64(len(s.buckets) - 1)
	slot := h & mask
	for {
		idx := s.buckets[slot]
		if idx == 0 {
			return -1
		}
		ei := idx - 1
		e := &s.entries[ei]
		if e.hash == h && int(e.length) == len(key) && bytes.Equal(s.arena[uint64(e.off):uint64(e.off)+uint64(e.length)], key) {
			return ei
		}
		slot = (slot + 1) & mask
	}
}

func (j *compressedJoin) canRunBytesHashJoin() bool {
	if len(j.coord.dimBlocks) == 0 {
		return j.spec.JoinMode == columnbatch.JoinAnti
	}
	for i := range j.coord.dimVerified {
		if j.coord.dimVerified[i].ColType(j.spec.DimCol) != columnbatch.TypeBytes {
			return false
		}
	}
	return true
}

func (j *compressedJoin) buildBytesJoinTable(ht *colBytesJoinScratch, sc *fileColumnarScratch) bool {
	ht.reset()
	coord := j.coord
	keyBatch := sc.cSc.ensureDecodeBatch()
	singleCol := [1]int{j.spec.DimCol}
	for bi := range coord.dimBlocks {
		db := &coord.dimBlocks[bi]
		dimVS := &coord.dimVerified[bi]
		for start := 0; start < db.rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, db.rows-start)
			var b *columnbatch.Batch
			var colIdx int
			if j.dimJoinSlot >= 0 {
				b = coord.dimDecoded[db.decodedOff+start/columnbatch.MaxBatchRows]
				colIdx = j.dimJoinSlot
			} else {
				if err := dimVS.DecodeWideChunkWithScratchInto(keyBatch, start, n, singleCol[:], &sc.cSc.opScratch); err != nil {
					return false
				}
				b = keyBatch
				colIdx = 0
			}
			col := &b.Cols[colIdx]
			if col.Type != columnbatch.TypeBytes {
				return false
			}
			for local := range n {
				row := start + local
				if db.selOff >= 0 && !coord.dimSelMap[db.selOff+row] {
					continue
				}
				if col.IsNull(local) {
					continue
				}
				if !ht.insert(col.Bytes(local), uint32(bi), uint32(row)) {
					return false
				}
			}
		}
	}
	return true
}

func (j *compressedJoin) probeBytesJoinBatch(
	ht *colBytesJoinScratch,
	wSc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	needCols []int,
	factKeySlot int,
	residual []CompressedPredicate,
	b *columnbatch.Batch,
	sel16 []uint16,
) error {
	kCol := &b.Cols[factKeySlot]
	if kCol.Type != columnbatch.TypeBytes {
		return errColumnarNeedFallback
	}
	nRows := b.Rows
	if sel16 != nil {
		nRows = len(sel16)
	}
	w := &wSc.join
	f := factDecoder{sc: wSc, vs: vs, cols: needCols, rows: rows, batch: b}
	mode := j.spec.JoinMode
	for k := range nRows {
		local := k
		if sel16 != nil {
			local = int(sel16[k])
		}
		if len(residual) > 0 && !evalResidualRow(b, local, needCols, residual) {
			continue
		}
		var head int32 = -1
		if !kCol.IsNull(local) {
			head = ht.lookup(kCol.Bytes(local))
		}
		if !j.emitBytesJoinMatches(ht, w, &f, local, head, mode) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

func (j *compressedJoin) emitBytesJoinMatches(
	ht *colBytesJoinScratch,
	w *joinExecScratch,
	f *factDecoder,
	local int,
	head int32,
	mode columnbatch.JoinMode,
) bool {
	coord := j.coord
	switch mode {
	case columnbatch.JoinSemi:
		if head < 0 {
			return true
		}
		w.pairs++
		if j.countOnly {
			for oi := range w.single {
				w.single[oi].count++
			}
			return true
		}
		ent := &ht.entries[head]
		row := joinInputRow{join: j, fact: f, factRow: local, buildRow: int(ent.buildRow), block: &coord.dimBlocks[ent.dimBlock]}
		return row.emit(w)
	case columnbatch.JoinAnti:
		if head >= 0 {
			return true
		}
		w.pairs++
		if j.countOnly {
			for oi := range w.single {
				w.single[oi].count++
			}
			return true
		}
		row := joinInputRow{join: j, fact: f, factRow: local}
		return row.emit(w)
	default:
		for ei := head; ei >= 0; ei = ht.entries[ei].next {
			w.pairs++
			if j.countOnly {
				for oi := range w.single {
					w.single[oi].count++
				}
				continue
			}
			ent := &ht.entries[ei]
			row := joinInputRow{join: j, fact: f, factRow: local, buildRow: int(ent.buildRow), block: &coord.dimBlocks[ent.dimBlock]}
			if !row.emit(w) {
				return false
			}
		}
		return true
	}
}

func (j *compressedJoin) runBytesHashJoin(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	ht := &sc.colPlan.bytesJoin
	if !j.buildBytesJoinTable(ht, sc) {
		return Cursor{}, false, nil
	}
	coord := j.coord
	buildValidations := sc.cSc.stripeValidations
	buildValidationBytes := sc.cSc.stripeValidationBytes
	wantWorkers := j.spec.Workers
	if wantWorkers < 1 {
		if opts, oerr := normalizeFileOptions(e.Options); oerr == nil {
			wantWorkers = opts.workers
		}
	}
	totalFactRows, _ := countNonEmptySnaps(j.spec.FactSnaps)
	workers := columnarBlockWorkerCount(wantWorkers, len(j.spec.FactSnaps), totalFactRows)
	if workers > 16 {
		workers = 16
	}
	origWorkers := j.spec.Workers
	j.spec.Workers = workers
	defer func() { j.spec.Workers = origWorkers }()
	j.prepareWorkers(sc)
	if len(j.workers) < workers {
		workers = len(j.workers)
	}
	j.workers = j.workers[:workers]

	needCols := ht.cols[:0]
	for _, c := range coord.factCols {
		addJoinCol(&needCols, c)
	}
	factKeySlot := addJoinCol(&needCols, j.spec.FactCol)
	ht.cols = needCols
	for wIdx := range workers {
		j.workers[wIdx].setVerifyCols(j.spec.FactPreds, needCols)
	}
	defer func() {
		for wIdx := range workers {
			j.workers[wIdx].clearVerifyCols()
		}
	}()

	cs, err := scanWideSnapshotsParallel(j.spec.FactSnaps, workers, j.spec.FactPreds, j.workers,
		func(wIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if err := j.cancel.err(); err != nil {
				return err
			}
			if vs.ColType(j.spec.FactCol) != columnbatch.TypeBytes {
				return errColumnarNeedFallback
			}
			wSc := j.workers[wIdx]
			dst := wSc.ensureDecodeBatch()
			_, derr := decodeWideOrSparse(e, dst, vs, v.Rows(), needCols, sel, hasSel, nil, nil, &wSc.opScratch, nil, nil, nil, &wSc.join.fullColsDecoded,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					return j.probeBytesJoinBatch(ht, wSc, vs, v.Rows(), needCols, factKeySlot, residual, b, sel16)
				})
			return derr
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
	var totalPairs, totalFullCols uint64
	for _, worker := range j.workers {
		totalPairs += worker.join.pairs
		totalFullCols += worker.join.fullColsDecoded
	}
	stats := cs
	stats.JoinPairsEmitted = totalPairs
	stats.FullColumnsDecoded += totalFullCols + coord.buildFullColsDecoded
	stats.StripeValidations += buildValidations
	stats.StripeValidationBytes += buildValidationBytes
	sc.compressedStats = stats
	e.Stats = ExecStats{
		Workers:            workers,
		RowsTotal:          stats.RowsTotal,
		RowsScanned:        stats.RowsScanned,
		DataSkippedStripes: uint64(stats.BlocksSkippedMinMax + stats.BlocksSkippedVTT1),
		DataSkippedRows:    stats.RowsSkipped,
		ColumnarScan:       true,
		JoinBuilds:         len(coord.dimBlocks),
		JoinProbes:         stats.RowsScanned,
		JoinPairs:          totalPairs,
	}
	cur, err := NewResultCursor(&e.Result)
	return cur, true, err
}
