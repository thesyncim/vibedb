package query

import (
	"cmp"
	"fmt"
	"slices"
)

func (p *plan) appendFileRawBudgetedRow(result *Result, rowCells []Cell, payload *int64) (stopped bool, err error) {
	rowPayload := int64(0)
	for _, cell := range rowCells {
		add := resultCellPayloadBytes(cell)
		if add < 0 || rowPayload > int64(^uint64(0)>>1)-add {
			return false, result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
		}
		rowPayload += add
	}
	nextPayload := saturatedBytes(*payload, rowPayload)
	required, err := result.checkResultBudget(len(p.columns), result.RowCount+1, nextPayload)
	if err != nil {
		return false, err
	}
	result.resultBytesUsed = required
	for col, cell := range rowCells {
		result.Columns[col].Cells = append(result.Columns[col].Cells, result.ownFileCell(cell))
	}
	*payload = nextPayload
	result.RowCount++
	return result.RowCount == p.limit, nil
}

// appendFileRawOrderedResult materializes a validated primary-order batch
// straight from classified columns into the retained Result. All documents are
// parsed before the first cell is published, so a complex JSON shape can still
// decline to the structural executor without exposing partial output. This
// removes the intermediate fileRow header arena and its second scalar walk from
// the latency-sensitive 32/64/256-row path.
func (p *plan) appendFileRawOrderedResult(
	result *Result,
	batch fileBatch,
	w *Workspace,
	predicateCovered bool,
	payload *int64,
	cells *[]Cell,
) (retained int64, handled, stopped bool, err error) {
	if predicateCovered {
		return p.appendFileRawCoveredResult(result, batch, w, payload, cells)
	}
	ctx, selected, complete, err := p.prepareFileRawRows(batch, w, predicateCovered)
	if !complete {
		return 0, false, false, nil
	}
	if err != nil {
		return 0, true, false, err
	}
	for at, row := range selected {
		if err := w.cancel.checkpoint(at); err != nil {
			return retained, true, false, err
		}
		rowPayload := int64(0)
		rowRetained := int64(fileRowStructBytes)
		for col := range p.columns {
			value := scalar{}
			if p.columns[col].value >= 0 {
				value = ctx.values[p.columns[col].value][row]
			}
			add := resultCellPayloadBytes(cellFromScalar(value))
			if add < 0 || rowPayload > int64(^uint64(0)>>1)-add {
				return retained, true, false,
					result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
			}
			rowPayload += add
			rowRetained = saturatedBytes(rowRetained, scalarBytes(value))
		}
		nextPayload := saturatedBytes(*payload, rowPayload)
		required, err := result.checkResultBudget(
			len(p.columns), result.RowCount+1, nextPayload,
		)
		if err != nil {
			return retained, true, false, err
		}
		result.resultBytesUsed = required
		for col := range p.columns {
			value := scalar{}
			if p.columns[col].value >= 0 {
				value = ctx.values[p.columns[col].value][row]
			}
			cell := result.ownFileCell(cellFromScalar(value))
			result.Columns[col].Cells = append(result.Columns[col].Cells, cell)
		}
		*payload = nextPayload
		retained = saturatedBytes(retained, rowRetained)
		result.RowCount++
		if result.RowCount == p.limit {
			return retained, true, true, nil
		}
	}
	return retained, true, false, nil
}

// appendFileRawCoveredResult projects a batch whose native primary bounds
// already prove the complete predicate. It classifies only the values returned
// to the client and immediately copies each cell into Result ownership, instead
// of building full scalar columns for a predicate that will not run.
func (p *plan) appendFileRawCoveredResult(
	result *Result,
	batch fileBatch,
	w *Workspace,
	payload *int64,
	cells *[]Cell,
) (retained int64, handled, stopped bool, err error) {
	_, complete, err := p.extractFileRawColumns(batch, w)
	if !complete {
		return 0, false, false, nil
	}
	if err != nil {
		return 0, true, false, err
	}
	textNeed := 0
	for _, column := range p.columns {
		if column.value < 0 {
			continue
		}
		need, err := escapedTextBytesCancelable(w.raws[column.value], w.cancel)
		if err != nil {
			return 0, true, false, err
		}
		textNeed += need
	}
	if err := w.admitDecodedText(textNeed); err != nil {
		return 0, true, false, err
	}
	w.text = w.text[:0]
	if cap(w.text) < textNeed {
		w.text = make([]byte, 0, growCap(cap(w.text), textNeed))
	}
	rowCells := resize((*cells)[:0], len(p.columns))
	*cells = rowCells
	defer clear(rowCells)
	for row := range batch.docs.Len() {
		if err := w.cancel.checkpoint(row); err != nil {
			return retained, true, false, err
		}
		prevPayload := *payload
		for col, column := range p.columns {
			value := scalar{kind: kindNull}
			if column.value >= 0 {
				value = classifyRawInto(w.raws[column.value][row], &w.text)
			}
			rowCells[col] = cellFromScalar(value)
		}
		stopped, err = p.appendFileRawBudgetedRow(result, rowCells, payload)
		if err != nil {
			return retained, true, false, err
		}
		retained = saturatedBytes(
			retained,
			int64(fileRowStructBytes+len(p.columns)*scalarStructBytes)+(*payload-prevPayload),
		)
		if stopped {
			return retained, true, true, nil
		}
	}
	return retained, true, false, nil
}

// makeFileRawRowsPartial runs the synchronous small-page lane directly over
// validated JSON bytes when every referenced path is one top-level member. It
// preserves the complete compiled predicate; only the temporary Segment and
// its structural tape are omitted. Unsupported roots and escaped object keys
// decline before any result row is published, so the ordinary path remains
// authoritative for the full JSON Pointer surface.
func (p *plan) makeFileRawRowsPartial(
	batch fileBatch,
	w *Workspace,
	slot *fileSlot,
	arena *fileArena,
	mode filePartialMode,
) (filePartial, bool) {
	part := filePartial{seq: batch.seq}
	ctx, selected, complete, err := p.prepareFileRawRows(
		batch, w, mode == filePartialOrderedCovered,
	)
	if !complete {
		return part, false
	}
	if err != nil {
		part.err = err
		return part, true
	}
	return p.makeFileRowsPartial(part, selected, ctx, batch, slot, arena, mode, w), true
}

func (p *plan) classifyRawPhase(ctx *execCtx, cols []int, text *[]byte, w *Workspace) error {
	need := 0
	for _, col := range cols {
		escaped, err := escapedTextBytesCancelable(w.raws[col], w.cancel)
		if err != nil {
			return err
		}
		need += escaped
	}
	return ctx.classifyColumns(p, cols, text, need, 0, false, w)
}

func (p *plan) classifyRawPhases(ctx *execCtx, w *Workspace) error {
	w.text, w.lateText = w.text[:0], w.lateText[:0]
	if err := p.classifyRawPhase(ctx, p.filterCols, &w.text, w); err != nil {
		return err
	}
	return p.classifyRawPhase(ctx, p.lateCols, &w.lateText, w)
}

// prepareFileRawRows extracts and classifies a synchronous validated batch.
// It performs all fallible shape checks before a caller publishes any cells,
// which lets the ordered result lane materialize directly without losing the
// ordinary Segment fallback for uncommon JSON shapes.
func (p *plan) prepareFileRawRows(
	batch fileBatch,
	w *Workspace,
	predicateCovered bool,
) (*execCtx, []int, bool, error) {
	ctx, complete, err := p.extractFileRawColumns(batch, w)
	if !complete || err != nil {
		return nil, nil, complete, err
	}
	rows := batch.docs.Len()
	ctx.values = resize(ctx.values, len(p.valuePaths))
	if err := p.classifyRawPhases(ctx, w); err != nil {
		return nil, nil, true, err
	}
	var selected []int
	if predicateCovered {
		selected = w.selected[:0]
		for row := range rows {
			selected = append(selected, row)
		}
		w.selected = selected
	} else {
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return nil, nil, true, err
		}
	}
	if err := w.eval.firstError(); err != nil {
		return nil, nil, true, err
	}
	return ctx, selected, true, nil
}

func (p *plan) extractFileRawColumns(
	batch fileBatch,
	w *Workspace,
) (*execCtx, bool, error) {
	if len(p.valuePaths) == 0 || !validateRawTopLevelPaths(p.valuePaths) {
		return nil, false, nil
	}

	rows := batch.docs.Len()
	w.raws = resize(w.raws, len(p.valuePaths))
	for col := range p.valuePaths {
		raws := resize(w.raws[col], rows)
		clear(raws)
		w.raws[col] = raws
	}
	for row := range rows {
		if err := w.cancel.checkpoint(row); err != nil {
			return nil, true, err
		}
		if !rawTopLevelScalars(batch.docs.Doc(row), p.valuePaths, w.raws, row) {
			return nil, false, nil
		}
	}

	ctx := &w.ctx
	ctx.s, ctx.rows = nil, rows
	return ctx, true, nil
}

func (p *plan) makeFileRowsPartial(
	part filePartial,
	selected []int,
	ctx *execCtx,
	batch fileBatch,
	slot *fileSlot,
	arena *fileArena,
	mode filePartialMode,
	w *Workspace,
) filePartial {
	if len(p.order) != 0 && mode != filePartialOrdered && mode != filePartialOrderedCovered {
		if p.hasLimit && p.limit < len(selected) {
			var err error
			selected, err = topNFuncCancelable(selected, p.limit, w.cancel, func(a, b int) int {
				if c := p.compareRows(ctx, a, b); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
			if err != nil {
				part.err = err
				return part
			}
		} else {
			if err := w.cancel.err(); err != nil {
				part.err = err
				return part
			}
			slices.SortStableFunc(selected, func(a, b int) int { return p.compareRows(ctx, a, b) })
			if err := w.cancel.err(); err != nil {
				part.err = err
				return part
			}
		}
	}
	if p.hasLimit {
		keep := p.limit
		if len(p.order) == 0 || part.reader != nil && part.reader.job.orderedLimit {
			keep -= part.before + len(part.rows) // the first rows are the result
		}
		selected = selected[:min(len(selected), max(keep, 0))]
	}
	// Reserve the whole batch's scalar-header slab before handing out the
	// first row. Growing it a row at a time leaves every superseded array live
	// through the rows already pointing into it.
	order := p.order
	if mode != filePartialDetached {
		order = nil
	}
	headsPerRow := len(p.columns) + len(order)
	if headsPerRow != 0 && len(selected) > int(^uint(0)>>1)/headsPerRow {
		part.err = fmt.Errorf("query: durable result scalar arena overflows int")
		return part
	}
	if err := arena.reserveHeads(len(selected) * headsPerRow); err != nil {
		part.err = err
		return part
	}
	prev := slot.rows
	rows := prev[:len(part.rows)]
	for at, row := range selected {
		if err := w.cancel.checkpoint(at); err != nil {
			part.err = err
			return part
		}
		r := fileRow{ordinal: batch.base + uint64(row)}
		var used int64
		var arenaErr error
		if mode != filePartialDetached {
			r.values, arenaErr = arena.takeHeads(len(p.columns))
			if arenaErr != nil {
				part.err = arenaErr
				return part
			}
			for col := range p.columns {
				r.values[col] = scalar{}
				if p.columns[col].value >= 0 {
					r.values[col] = ctx.values[p.columns[col].value][row]
				}
				used += scalarBytes(r.values[col])
			}
		} else {
			r.values, used, arenaErr = arena.ownScalars(ctx, row, p.columns, order, nil)
		}
		if arenaErr != nil {
			part.err = arenaErr
			return part
		}
		r.order = r.values[len(p.columns):len(r.values):len(r.values)]
		r.values = r.values[:len(p.columns):len(p.columns)]
		part.bytes += fileRowStructBytes + used
		rows = append(rows, r)
		if part.reader != nil && part.bytes >= part.reader.job.opts.batchBytes && at+1 < len(selected) {
			slot.rows, part.rows = rows, rows
			if err := part.reader.handOver(&part); err != nil {
				part.err = err
				return part
			}
			prev, rows, arena = slot.rows, slot.rows[:0], part.reader.arena
		}
	}
	clearTail(prev, len(rows))
	slot.rows, part.rows = rows, rows
	return part
}
