package query

import (
	"cmp"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (p *plan) materializeGroupParts(
	e *Exec,
	sc *fileColumnarScratch,
	parts []columnarGroupTable,
) error {
	if len(p.groupPostOrder) > 0 {
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, parts); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	totalGroups := 0
	for pi := range parts {
		totalGroups += len(parts[pi].entries)
	}
	outRows := totalGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return err
	}
	if outRows == 0 {
		r.RowCount = 0
		return nil
	}

	if len(p.order) == 0 {
		rowOut := 0
		for pi := range parts {
			pt := &parts[pi]
			for ei := range pt.entries {
				if rowOut >= outRows {
					break
				}
				entry := &pt.entries[ei]
				for ci, pc := range p.columns {
					if pc.agg == aggNone && pc.slot >= 0 {
						r.Columns[ci].Cells[rowOut] = pt.keyCell(entry.keyStart+pc.slot, r)
					} else {
						cell, err := pt.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
						if err != nil {
							return err
						}
						r.Columns[ci].Cells[rowOut] = cell
					}
				}
				rowOut++
			}
		}
		r.RowCount = rowOut
		return nil
	}

	order := sc.partOrder[:0]
	if cap(order) < totalGroups {
		order = make([]uint64, 0, totalGroups)
	}
	for pi := range parts {
		pHigh := uint64(pi) << 32
		for ei := range parts[pi].entries {
			order = append(order, pHigh|uint64(ei))
		}
	}
	sc.partOrder = order

	if len(order) > 1 {
		slices.SortFunc(order, func(a, b uint64) int {
			pa, eaIdx := &parts[int(a>>32)], int(uint32(a))
			pb, ebIdx := &parts[int(b>>32)], int(uint32(b))
			ea := &pa.entries[eaIdx]
			eb := &pb.entries[ebIdx]
			for _, o := range p.order {
				idxA := ea.keyStart + o.slot
				idxB := eb.keyStart + o.slot
				ka := &pa.keys[idxA]
				kb := &pb.keys[idxB]
				var c int
				if !ka.isNull && !kb.isNull && ka.typ == columnbatch.TypeBytes {
					c = applyOrderDir(pa.keyStrs[idxA].Compare(pb.keyStrs[idxB], pa.arena, pb.arena), o.dir)
				} else {
					c = ka.compare(kb, pa.arena, pb.arena, o.dir)
				}
				if c != 0 {
					return c
				}
			}
			return 0
		})
	}

	for rowOut := 0; rowOut < outRows; rowOut++ {
		ref := order[rowOut]
		pt := &parts[int(ref>>32)]
		entry := &pt.entries[int(uint32(ref))]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				r.Columns[ci].Cells[rowOut] = pt.keyCell(entry.keyStart+pc.slot, r)
			} else {
				cell, err := pt.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
				if err != nil {
					return err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	return nil
}

func (p *plan) processColumnarGroupBatch(
	sc *fileColumnarScratch, b *columnbatch.Batch, groups *columnarGroupTable,
	where *compiledPredicate, pred *columnarPredScratch, sel []uint16,
	hashes *[]uint64, aggOps *[]columnarAggOp,
) error {
	sel, active, err := where.filterColumnar(b, sc.valToBatch, sel, pred)
	if err != nil || active == 0 {
		return err
	}
	ops, opsOK := buildColumnarAggOps(*aggOps, p.columns, sc.valToBatch, sc.numToBatch, b)
	*aggOps = ops
	if !opsOK {
		return errColumnarNeedFallback
	}
	if len(p.groupCols) == 1 {
		gSlot := sc.valToBatch[p.groupCols[0]]
		if gSlot >= 0 {
			gCol := &b.Cols[gSlot]
			if (gCol.Type == columnbatch.TypeInt64 || gCol.Type == columnbatch.TypeDecimal) && !gCol.HasNulls() {
				i64 := gCol.I64
				colType := gCol.Type
				scale := gCol.Scale
				for idx := 0; idx < active; idx++ {
					row := idx
					if sel != nil {
						row = int(sel[idx])
					}
					gIdx := groups.findOrInsertInt64(i64[row], colType, scale, p.columns)
					aggs := groups.aggs[groups.entries[gIdx].aggStart:]
					if !applyColumnarAggOps(aggs, ops, b, row) {
						return errColumnarNeedFallback
					}
				}
				return nil
			}
		}
	}
	h := *hashes
	if cap(h) < active {
		h = make([]uint64, active)
	} else {
		h = h[:active]
	}
	clear(h)
	for _, vc := range p.groupCols {
		slot := sc.valToBatch[vc]
		if slot < 0 {
			continue
		}
		col := &b.Cols[slot]
		if col.Type == columnbatch.TypeDynamic {
			return errColumnarNeedFallback
		}
		h = columnbatch.HashColumn64(col, sel, h)
	}
	*hashes = h
	for idx := 0; idx < active; idx++ {
		row := idx
		if sel != nil {
			row = int(sel[idx])
		}
		gIdx, ok := groups.findOrInsert(h[idx], b, p.groupCols, sc.valToBatch, p.columns, row)
		if !ok {
			return errColumnarNeedFallback
		}
		aggs := groups.aggs[groups.entries[gIdx].aggStart:]
		if !applyColumnarAggOps(aggs, ops, b, row) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

func (p *plan) materializeColumnarGroups(e *Exec, sc *fileColumnarScratch) (bool, error) {
	if len(p.groupPostOrder) > 0 {
		singlePart := [1]columnarGroupTable{sc.groups}
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, singlePart[:]); err != nil {
			return true, err
		} else if handled {
			return true, nil
		}
	}

	numGroups := len(sc.groups.entries)
	if cap(sc.groupOrder) < numGroups {
		sc.groupOrder = make([]int, numGroups)
	} else {
		sc.groupOrder = sc.groupOrder[:numGroups]
	}
	for i := 0; i < numGroups; i++ {
		sc.groupOrder[i] = i
	}
	if len(p.order) > 0 && numGroups > 1 {
		cmpGroup := func(a, b int) int {
			ea := &sc.groups.entries[a]
			eb := &sc.groups.entries[b]
			for _, o := range p.order {
				idxA := ea.keyStart + o.slot
				idxB := eb.keyStart + o.slot
				ka := &sc.groups.keys[idxA]
				kb := &sc.groups.keys[idxB]
				var c int
				if !ka.isNull && !kb.isNull && ka.typ == columnbatch.TypeBytes {
					c = applyOrderDir(sc.groups.keyStrs[idxA].CompareSameArena(sc.groups.keyStrs[idxB], sc.groups.arena), o.dir)
				} else {
					c = ka.compare(kb, sc.groups.arena, sc.groups.arena, o.dir)
				}
				if c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.hasLimit && p.limit < numGroups {
			sc.groupOrder = topNFunc(sc.groupOrder, p.limit, cmpGroup)
		} else {
			slices.SortFunc(sc.groupOrder, cmpGroup)
		}
	}

	outRows := numGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	for rowOut := 0; rowOut < outRows; rowOut++ {
		entry := &sc.groups.entries[sc.groupOrder[rowOut]]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				r.Columns[ci].Cells[rowOut] = sc.groups.keyCell(entry.keyStart+pc.slot, r)
			} else {
				cell, err := sc.groups.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
				if err != nil {
					return true, err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	return true, nil
}

func (p *plan) mergeAndMaterializeColumnarGroups(
	e *Exec,
	sc *fileColumnarScratch,
	ws []fileColumnarWorker,
	workers int,
) (bool, error) {
	numGroupCols := len(p.groupCols)
	if workers == 1 {
		sc.groups, ws[0].groups = ws[0].groups, sc.groups
	} else {
		totalEntries := 0
		for w := 0; w < workers; w++ {
			totalEntries += len(ws[w].groups.entries)
		}
		if totalEntries >= columnarPartMergeMinRows {
			numParts := nextPow2AtMost(workers, 16)
			partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
			parts := sc.ensureMergeParts(numParts)
			for pi := 0; pi < numParts; pi++ {
				parts[pi].reset()
			}
			wg := &sc.mergeWG
			oks := &sc.mergeOKs
			mergePart := func(pi int) bool {
				dst := &parts[pi]
				for w := 0; w < workers; w++ {
					if len(ws[w].groups.entries) == 0 {
						continue
					}
					if !dst.mergeFromPartition(&ws[w].groups, numGroupCols, p.columns, pi, partShift) {
						return false
					}
				}
				return true
			}
			for pi := 1; pi < numParts; pi++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					oks[idx] = mergePart(idx)
				}(pi)
			}
			oks[0] = mergePart(0)
			wg.Wait()
			for pi := 0; pi < numParts; pi++ {
				if !oks[pi] {
					return false, nil
				}
			}
			if err := p.materializeGroupParts(e, sc, parts); err != nil {
				return true, err
			}
			return true, nil
		}
		for w := 0; w < workers; w++ {
			if len(ws[w].groups.entries) == 0 {
				continue
			}
			if !sc.groups.mergeFrom(&ws[w].groups, numGroupCols, p.columns) {
				return false, nil
			}
		}
	}

	return p.materializeColumnarGroups(e, sc)
}

func (p *plan) runFileColumnarGroupedAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	sc.groups.reset()

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := stats.Workers
	if workers < 1 || snapshot.Len() < columnarParallelMinRows {
		workers = 1
	}

	finishStats := func() {
		stats.Workers = workers
		stats.RowsScanned = rowsScanned
		stats.Batches = batches
		stats.PeakBatchRows = peakRows
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = len(projCols)
		e.Stats = stats
	}

	var scanErr error
	var ws []fileColumnarWorker
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.processColumnarGroupBatch(sc, b, &sc.groups, p.where, &sc.pred, nil, &sc.hashes, &sc.aggOps)
		})
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return false, nil
		}
		if scanErr != nil {
			return true, scanErr
		}
	} else {
		ws = sc.ensureWorkers(workers)
		for w := 0; w < workers; w++ {
			ws[w].groups.reset()
			ws[w].rowsScanned = 0
			ws[w].batches = 0
			ws[w].peakRows = 0
		}
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return p.processColumnarGroupBatch(sc, b, &ww.groups, p.where, &ww.pred, nil, &ww.hashes, &ww.aggOps)
		})
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return false, nil
		}
		if scanErr != nil {
			return true, scanErr
		}
		for w := 0; w < workers; w++ {
			ww := &ws[w]
			rowsScanned += ww.rowsScanned
			batches += ww.batches
			if ww.peakRows > peakRows {
				peakRows = ww.peakRows
			}
		}
		handled, err := p.mergeAndMaterializeColumnarGroups(e, sc, ws, workers)
		if !handled || err != nil {
			return handled, err
		}
		finishStats()
		return true, nil
	}
	handled, err := p.materializeColumnarGroups(e, sc)
	if !handled || err != nil {
		return handled, err
	}
	finishStats()
	return true, nil
}

func (g *columnarGroupTable) keyCell(idx int, r *Result) Cell {
	kv := &g.keys[idx]
	if !kv.isNull && kv.typ == columnbatch.TypeBytes {
		gs := g.keyStrs[idx]
		if gs.IsInline() {
			buf := gs.inlineBytes()
			copied := r.fileData.appendBytes(buf[:gs.length])
			return Cell{kind: TypeString, text: byteview.String(copied)}
		}
		copied := r.fileData.appendBytes(gs.ArenaBytes(g.arena))
		return Cell{kind: TypeString, text: byteview.String(copied)}
	}
	return kv.cell(g.arena, r)
}

func (kv *columnarGroupKeyVal) cell(arena []byte, r *Result) Cell {
	if kv.isNull {
		return nullCell()
	}
	switch kv.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(kv.i64)}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(kv.f64)}
	case columnbatch.TypeBool:
		if kv.bval {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(kv.i64, kv.scale, r)
	case columnbatch.TypeBytes:
		copied := r.fileData.appendBytes(arena[kv.strOff : kv.strOff+kv.strLen])
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}
