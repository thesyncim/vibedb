package query

import (
	"slices"
)

func (sc *joinExecScratch) prepareRows(n, width int) {
	sc.rowCells = resizeFileProjection(sc.rowCells, n*width)
	sc.rowSlices = resizeFileProjection(sc.rowSlices, n)
	for i := range sc.rowSlices {
		end := (i + 1) * width
		sc.rowSlices[i] = sc.rowCells[i*width : end : end]
	}
}

func (j *compressedJoin) merge(e *Exec) error {
	switch {
	case !j.aggregate:
		j.mergeProjection(&e.Result)
		return nil
	case j.spec.Grouped:
		if !j.mergeGroups() {
			return errColumnarNeedFallback
		}
	default:
		if !j.mergeTotals() {
			return errColumnarNeedFallback
		}
	}
	return j.finalizeAggregates(e)
}

func (j *compressedJoin) mergeProjection(result *Result) {
	spec := j.spec
	n := len(spec.Outputs)
	if len(spec.Order) == 0 {
		totalRows := 0
		for _, worker := range j.workers {
			totalRows += len(worker.join.projVals) / n
		}
		startRow := max(spec.Offset, 0)
		if startRow > totalRows {
			startRow = totalRows
		}
		endRow := totalRows
		if spec.HasLimit && spec.Limit >= 0 && startRow+spec.Limit < endRow {
			endRow = startRow + spec.Limit
		}
		outRows := endRow - startRow
		result.Columns = resize(result.Columns, n)
		for ci := range spec.Outputs {
			col := &result.Columns[ci]
			col.Header = spec.Outputs[ci].Header
			col.Cells = resizeFileProjection(col.Cells, outRows)
		}
		rowIdx := 0
		outIdx := 0
		for _, worker := range j.workers {
			if outIdx >= outRows {
				break
			}
			w := &worker.join
			wRows := len(w.projVals) / n
			if rowIdx+wRows <= startRow {
				rowIdx += wRows
				continue
			}
			localStart := 0
			if rowIdx < startRow {
				localStart = startRow - rowIdx
			}
			take := min(wRows-localStart, outRows-outIdx)
			for k := 0; k < take; k++ {
				base := (localStart + k) * n
				for ci := 0; ci < n; ci++ {
					result.Columns[ci].Cells[outIdx+k] = w.projVals[base+ci].cell(w.arena, result)
				}
			}
			outIdx += take
			rowIdx += wRows
		}
		result.RowCount = outRows
		j.directPublished = true
		return
	}
	rows := 0
	for _, worker := range j.workers {
		rows += len(worker.join.projVals) / n
	}
	j.coord.prepareRows(rows, n)
	cells := j.coord.rowCells
	for _, worker := range j.workers {
		w := &worker.join
		for i := range w.projVals {
			cells[i] = w.projVals[i].cell(w.arena, result)
		}
		cells = cells[len(w.projVals):]
	}
}

func (j *compressedJoin) mergeTotals() bool {
	outputs := j.spec.Outputs
	sc := j.coord
	sc.mergedAggs = resize(sc.mergedAggs, len(outputs))
	for i := range outputs {
		sc.mergedAggs[i].reset(joinAggKindToQuery(outputs[i].Kind))
	}
	for _, worker := range j.workers {
		for i := range outputs {
			if !sc.mergedAggs[i].merge(&worker.join.single[i]) {
				return false
			}
		}
	}
	sc.prepareRows(1, len(outputs))
	return true
}

func (j *compressedJoin) mergeGroups() bool {
	outputs := j.spec.Outputs
	sc := j.coord
	sc.mergedGroups = sc.mergedGroups[:0]
	sc.mergedAggs = sc.mergedAggs[:0]
	sc.mergedArena = sc.mergedArena[:0]
	clear(sc.mergedTab)
	for _, worker := range j.workers {
		w := &worker.join
		for i := range w.groups {
			group := &w.groups[i]
			idx, inserted := joinFindOrInsertGroup(&sc.mergedGroups, &sc.mergedAggs, &sc.mergedTab, sc.mergedArena, &sc.mergedArena, w.arena, group.key, group.hash, outputs)
			dst := sc.mergedAggs[sc.mergedGroups[idx].aggStart:]
			src := w.groupAggs[group.aggStart : group.aggStart+len(outputs)]
			if inserted {
				copy(dst, src)
				continue
			}
			for k := range outputs {
				if outputs[k].Kind != JoinOutputGroupKey && !dst[k].merge(&src[k]) {
					return false
				}
			}
		}
	}
	sc.prepareRows(len(sc.mergedGroups), len(outputs))
	return true
}

func (j *compressedJoin) finalizeAggregates(e *Exec) error {
	sc := j.coord
	for i, row := range sc.rowSlices {
		aggs := sc.mergedAggs
		if j.spec.Grouped {
			aggs = aggs[sc.mergedGroups[i].aggStart:]
		}
		for k, out := range j.spec.Outputs {
			if j.spec.Grouped && out.Kind == JoinOutputGroupKey {
				row[k] = sc.mergedGroups[i].key.cell(sc.mergedArena, &e.Result)
				continue
			}
			cell, err := aggs[k].finalizeCell(&e.Workspace, &e.Result)
			if err != nil {
				return err
			}
			row[k] = cell
		}
	}
	return nil
}

func (j *compressedJoin) publish(r *Result) {
	spec := j.spec
	nOut := len(spec.Outputs)
	rows := j.coord.rowSlices
	// Apply ORDER BY, OFFSET, LIMIT.
	if len(spec.Order) > 0 && len(rows) > 1 {
		slices.SortFunc(rows, func(a, b []Cell) int {
			for _, ord := range spec.Order {
				if ord.OutCol < 0 || ord.OutCol >= nOut {
					continue
				}
				if c := compareResultCells(a[ord.OutCol], b[ord.OutCol], ord.Desc); c != 0 {
					return c
				}
			}
			return 0
		})
	}
	if spec.Offset > 0 {
		if spec.Offset >= len(rows) {
			rows = nil
		} else {
			rows = rows[spec.Offset:]
		}
	}
	if spec.HasLimit && spec.Limit >= 0 && spec.Limit < len(rows) {
		rows = rows[:spec.Limit]
	}

	r.Columns = resize(r.Columns, nOut)
	for i := range spec.Outputs {
		col := &r.Columns[i]
		col.Header = spec.Outputs[i].Header
		col.Cells = resizeFileProjection(col.Cells, len(rows))
		for k := range rows {
			col.Cells[k] = rows[k][i]
		}
	}
	r.RowCount = len(rows)
}

func (e *Exec) finalizeEmptyJoinResult(sc *fileColumnarScratch, spec CompressedJoinSpec, isAgg bool) (Cursor, bool, error) {
	r := &e.Result
	nOut := len(spec.Outputs)
	r.Columns = resize(r.Columns, nOut)
	outRows := 0
	if isAgg && !spec.Grouped && spec.Offset == 0 && (!spec.HasLimit || spec.Limit > 0) {
		outRows = 1
	}
	for ci := 0; ci < nOut; ci++ {
		r.Columns[ci].Header = spec.Outputs[ci].Header
		r.Columns[ci].Cells = resizeFileProjection(r.Columns[ci].Cells, outRows)
		if outRows == 1 {
			if spec.Outputs[ci].Kind == JoinOutputCountStar || spec.Outputs[ci].Kind == JoinOutputCountCol {
				r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: 0}
			} else {
				r.Columns[ci].Cells[0] = nullCell()
			}
		}
	}
	r.RowCount = outRows
	sc.compressedStats = CompressedExecStats{}
	e.Stats = ExecStats{Workers: 1, ColumnarScan: true}
	cur, err := NewResultCursor(r)
	return cur, true, err
}
