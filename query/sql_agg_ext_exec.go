package query

import (
	"cmp"
	"math"
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func (ext *statementExtAgg) resetWorkingSlabs() {
	ext.groupTable.reset()
	ext.distinctTable.reset()
	ext.keyScratch = resetOrDropSlice(ext.keyScratch, 1)
	ext.groupKeys = clearOrDropSlice(ext.groupKeys, resultCellBytes)
	ext.states = clearOrDropSlice(ext.states, extAggStateBytes)
	ext.strArena = resetOrDropSlice(ext.strArena, 1)
	ext.strNodes = resetOrDropSlice(ext.strNodes, extAggStrNodeBytes)
	ext.elemNodes = clearOrDropSlice(ext.elemNodes, extAggElemNodeBytes)
	ext.orderKeys = clearOrDropSlice(ext.orderKeys, resultCellBytes)
	ext.sortScratch = resetOrDropSlice(ext.sortScratch, 4)
	ext.finalCells = clearOrDropSlice(ext.finalCells, resultCellBytes)
	ext.surviving = resetOrDropSlice(ext.surviving, int32Bytes)
}

func (ext *statementExtAgg) resetExecution() {
	ext.resetWorkingSlabs()
	for i := range ext.result.Columns {
		ext.result.Columns[i].Cells = clearOrDropSlice(ext.result.Columns[i].Cells, resultCellBytes)
	}
	ext.result.RowCount = 0
	ext.result.resultBytesUsed = 0
	ext.valArena = resetOrDropSlice(ext.valArena, 1)
}

func ownCellPayloadBytes(cell Cell) int64 {
	var n int64
	textAliasesRaw := cellTextAliasesRaw(cell)
	if len(cell.raw) != 0 &&
		!staticResultBytes(cell.raw, nullBytes) &&
		!staticResultBytes(cell.raw, trueBytes) &&
		!staticResultBytes(cell.raw, falseBytes) {
		n += int64(len(cell.raw))
	}
	if !textAliasesRaw && len(cell.text) != 0 {
		n += int64(len(cell.text))
	}
	return n
}

func (ext *statementExtAgg) appendZeroStates(
	n int,
	budget *intermediateBudget,
	charged *int64,
) error {
	if err := budget.reserveExt(charged, "extended aggregate state",
		saturatedProduct(int64(n), extAggStateBytes),
	); err != nil {
		return err
	}
	need := len(ext.states) + n
	if cap(ext.states) >= need {
		prev := len(ext.states)
		ext.states = ext.states[:need]
		clear(ext.states[prev:need])
		return nil
	}
	// Grow geometrically so repeated group insertions stay amortized O(1).
	newCap := cap(ext.states) * 2
	if newCap < need {
		newCap = need
	}
	grown := make([]extAggState, need, newCap)
	copy(grown, ext.states)
	ext.states = grown
	return nil
}

func (s *Statement) runExtAggInto(e *Exec, src Source, args []any) (Cursor, error) {
	ext := s.extAgg
	ext.input.discardRelations()
	if err := ext.frame.begin(e.Options); err != nil {
		ext.resetExecution()
		return Cursor{}, err
	}
	ext.frame.args = args
	defer func() { ext.frame.args = nil }()
	cur, _, err := s.runExtAggIntoFrame(e, src, args, &ext.frame, false, nil, true)
	return cur, err
}

func (ext *statementExtAgg) releaseFrame(
	frame *statementFrame,
	budget *intermediateBudget,
	inputCharged *int64,
	charged *int64,
) {
	ext.inExec.clearBorrowedViews()
	ext.input.releaseRelations(frame)
	if *inputCharged > 0 {
		budget.release(*inputCharged)
		*inputCharged = 0
	}
	if *charged > 0 {
		budget.release(*charged)
		*charged = 0
	}
	ext.resetExecution()
}

func (ext *statementExtAgg) resolveGroup(
	cursor Cursor,
	budget *intermediateBudget,
	charged *int64,
	numGroups int,
	numSpecs int,
	numGroupCols int,
	singleGroupCol bool,
) (gIdx int, nextNumGroups int, err error) {
	if !ext.grouped {
		if numGroups == 0 {
			if err := ext.appendZeroStates(numSpecs, budget, charged); err != nil {
				return 0, numGroups, err
			}
			numGroups = 1
		}
		return 0, numGroups, nil
	}
	var (
		idx      int32
		inserted bool
	)
	if singleGroupCol {
		idx, inserted, err = ext.groupTable.findOrInsertSingleCell(
			cursor.Cell(ext.groupCols[0]), &ext.keyScratch,
			budget, charged, "extended aggregate group table",
		)
	} else {
		kb := ext.keyScratch[:0]
		for _, colIdx := range ext.groupCols {
			kb = appendExtKeyCell(kb, cursor.Cell(colIdx))
		}
		ext.keyScratch = kb
		idx, inserted, err = ext.groupTable.findOrInsert(
			kb, budget, charged, "extended aggregate group table",
		)
	}
	if err != nil {
		return 0, numGroups, err
	}
	if inserted {
		keyBytes := saturatedProduct(int64(numGroupCols), resultCellBytes)
		for _, colIdx := range ext.groupCols {
			keyBytes = saturatedBytes(keyBytes, ownCellPayloadBytes(cursor.Cell(colIdx)))
		}
		if err := budget.reserveExt(charged, "extended aggregate group keys", keyBytes); err != nil {
			return 0, numGroups, err
		}
		if err := ext.appendZeroStates(numSpecs, budget, charged); err != nil {
			return 0, numGroups, err
		}
		for _, colIdx := range ext.groupCols {
			var detached Cell
			detached, ext.valArena = ownResultCellInto(ext.valArena, cursor.Cell(colIdx))
			ext.groupKeys = append(ext.groupKeys, detached)
		}
		numGroups++
	}
	return int(idx), numGroups, nil
}

func (ext *statementExtAgg) appendWholeRowJSON(cursor Cursor, sp *extAggColumnSpec) Cell {
	objStart := len(ext.valArena)
	ext.valArena = append(ext.valArena, '{')
	for k, cIdx := range sp.wholeRowCols {
		if k > 0 {
			ext.valArena = append(ext.valArena, ',')
		}
		ext.valArena = append(ext.valArena, '"')
		ext.valArena, _ = appendJSONStringContent(ext.valArena, sp.wholeRowNames.Get(k))
		ext.valArena = append(ext.valArena, '"', ':')
		ext.valArena = cursor.Cell(cIdx).AppendJSON(ext.valArena)
	}
	ext.valArena = append(ext.valArena, '}')
	return Cell{kind: TypeJSON, raw: ext.valArena[objStart:len(ext.valArena):len(ext.valArena)]}
}

func (ext *statementExtAgg) appendOrderKeys(cursor Cursor, sp *extAggColumnSpec) uint32 {
	order := uint32(len(ext.orderKeys))
	for o := range sp.orderCols {
		var key Cell
		key, ext.valArena = ownResultCellInto(ext.valArena, cursor.Cell(sp.orderCols[o].colIdx))
		ext.orderKeys = append(ext.orderKeys, key)
	}
	return order
}

func (ext *statementExtAgg) updateExtreme(
	sp *extAggColumnSpec,
	st *extAggState,
	cell Cell,
	budget *intermediateBudget,
	charged *int64,
) error {
	dst, has := &st.maxCell, &st.hasMax
	if sp.agg == sqlast.AggMin {
		dst, has = &st.minCell, &st.hasMin
	}
	if *has && !extExtremeReplaces(sp.agg, ExtremeOrderOf(sp.argType), cell, *dst) {
		return nil
	}
	if err := budget.reserveExt(charged, "extended aggregate extrema", ownCellPayloadBytes(cell)); err != nil {
		return err
	}
	*dst, ext.valArena = ownResultCellInto(ext.valArena, cell)
	*has = true
	return nil
}

func (ext *statementExtAgg) accumulateSpec(
	cursor Cursor,
	sp *extAggColumnSpec,
	st *extAggState,
	gIdx int,
	specIdx int,
	budget *intermediateBudget,
	charged *int64,
) error {
	if sp.filterCol >= 0 {
		b, ok := cursor.Cell(sp.filterCol).Bool()
		if !ok || !b {
			return nil
		}
	}
	if sp.agg == sqlast.AggCount && sp.inputCol < 0 {
		st.count++
		return nil
	}
	var cell Cell
	if len(sp.wholeRowCols) > 0 {
		cell = ext.appendWholeRowJSON(cursor, sp)
	} else {
		cell = cursor.Cell(sp.inputCol)
		// Only the aggregates that collect values see NULL.
		if cell.IsNull() && sp.agg != sqlast.AggArrayAgg && sp.agg != sqlast.AggJsonAgg {
			return nil
		}
	}
	if sp.distinct {
		_, inserted, err := ext.distinctTable.findOrInsertDistinctCell(
			uint32(gIdx), uint16(specIdx), cell, &ext.keyScratch,
			budget, charged, "extended aggregate distinct set",
		)
		if err != nil || !inserted {
			return err
		}
	}
	switch sp.agg {
	case sqlast.AggCount:
		st.count++
	case sqlast.AggSum, sqlast.AggAvg:
		if sp.argType.IsFloat() {
			if f, ok := cell.Float64(); ok {
				return st.num.addFloat(f, 1)
			}
			return nil
		}
		return ext.accumulateNumber(st, cell)
	case sqlast.AggMin, sqlast.AggMax:
		return ext.updateExtreme(sp, st, cell, budget, charged)
	case sqlast.AggStringAgg:
		var segBytes int64
		tb, isText := cell.TextBytes()
		if isText {
			segBytes = int64(len(tb))
		} else {
			segBytes = resultCellPayloadBytes(cell)
		}
		if err := budget.reserveExt(charged, "extended aggregate string_agg",
			saturatedBytes(extAggStrNodeBytes, segBytes),
		); err != nil {
			return err
		}
		off := uint32(len(ext.strArena))
		if isText {
			ext.strArena = append(ext.strArena, tb...)
		} else {
			ext.strArena = cell.AppendJSON(ext.strArena)
		}
		ln := uint32(len(ext.strArena)) - off
		nodeID := uint32(len(ext.strNodes)) + 1
		order := ext.appendOrderKeys(cursor, sp)
		ext.strNodes = append(ext.strNodes, extAggStrNode{off: off, length: ln, order: order})
		if st.strHead == 0 {
			st.strHead = nodeID
		} else {
			ext.strNodes[st.strTail-1].next = nodeID
		}
		st.strTail = nodeID
	case sqlast.AggArrayAgg, sqlast.AggJsonAgg:
		if err := budget.reserveExt(charged, "extended aggregate table",
			saturatedBytes(extAggElemNodeBytes, ownCellPayloadBytes(cell)),
		); err != nil {
			return err
		}
		detached := cell
		if len(sp.wholeRowCols) == 0 {
			detached, ext.valArena = ownResultCellInto(ext.valArena, cell)
		}
		nodeID := uint32(len(ext.elemNodes)) + 1
		order := ext.appendOrderKeys(cursor, sp)
		ext.elemNodes = append(ext.elemNodes, extAggElemNode{cell: detached, order: order})
		if st.elemHead == 0 {
			st.elemHead = nodeID
		} else {
			ext.elemNodes[st.elemTail-1].next = nodeID
		}
		st.elemTail = nodeID
	case sqlast.AggBoolAnd, sqlast.AggBoolOr:
		if b, ok := cell.Bool(); ok {
			if !st.hasBool {
				st.boolVal = b
				st.hasBool = true
			} else if sp.agg == sqlast.AggBoolAnd {
				st.boolVal = st.boolVal && b
			} else {
				st.boolVal = st.boolVal || b
			}
		}
	}
	return nil
}

func (ext *statementExtAgg) finalizeGroups(
	numGroups int,
	numSpecs int,
	numGroupCols int,
	args []any,
	budget *intermediateBudget,
	charged *int64,
	cancel *CancelFlag,
) error {
	totalFinal := numGroups * numSpecs
	finalBytes := saturatedBytes(
		saturatedProduct(int64(totalFinal), resultCellBytes),
		saturatedProduct(int64(numGroups), int32Bytes),
	)
	if err := budget.reserveExt(charged, "extended aggregate output staging", finalBytes); err != nil {
		return err
	}
	if cap(ext.finalCells) < totalFinal {
		ext.finalCells = make([]Cell, totalFinal)
	} else {
		ext.finalCells = ext.finalCells[:totalFinal]
	}

	for g := range numGroups {
		if err := cancel.checkpoint(g); err != nil {
			return err
		}
		base := g * numSpecs
		row := ext.finalCells[base : base+numSpecs]
		keyBase := g * numGroupCols
		for i := range numSpecs {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				if sp.groupKeyIdx >= 0 && sp.groupKeyIdx < numGroupCols {
					row[i] = ext.groupKeys[keyBase+sp.groupKeyIdx]
				} else {
					row[i] = NullCell()
				}
				continue
			}
			beforeArena := len(ext.valArena)
			cell, err := ext.finalizeCell(sp, &ext.states[base+i])
			if err != nil {
				return err
			}
			row[i] = cell
			if added := int64(len(ext.valArena) - beforeArena); added > 0 {
				if err := budget.reserveExt(charged, "extended aggregate finalized values", added); err != nil {
					return err
				}
			}
		}
		if ext.having != nil && !ext.evalHaving(ext.having, row, args) {
			continue
		}
		ext.surviving = append(ext.surviving, int32(g))
	}
	return nil
}

func (s *Statement) runExtAggIntoFrame(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	correlations []scalar,
	bindPlan bool,
) (Cursor, int64, error) {
	ext := s.extAgg
	ext.resetExecution()
	resRows, resBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}
	cancel := e.Options.Cancel
	if err := cancel.err(); err != nil {
		return Cursor{}, 0, err
	}
	if cur, handled, retained, herr := s.tryRunMultiColumnarTimeBucketInto(e, src, args, frame, rootIntermediate, resRows, resBytes); handled {
		return cur, retained, herr
	}

	budget := &frame.intermediate
	var charged, inputCharged int64

	aggregateBytes, err := normalizeAggregateBytes(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}
	ext.numBudget.begin(aggregateBytes)
	ext.numLease = aggregateLease{}
	ext.inExec.Options = e.Options
	ext.inExec.Options.ResultRows = -1
	inByteLimit := budget.remaining()
	if inByteLimit == 0 {
		return Cursor{}, 0, &IntermediateBudgetError{
			Resource: "extended aggregate input",
			Bytes:    saturatedBytes(budget.used, 1),
			Limit:    budget.limit,
		}
	}
	if inByteLimit > 0 {
		ext.inExec.Options.ResultBytes = inByteLimit
	} else {
		ext.inExec.Options.ResultBytes = -1
	}

	cursor, err := ext.input.runIntoFrameMode(
		&ext.inExec, src, args, frame, "extended aggregate input",
		correlations, bindPlan,
	)
	e.Stats = ext.inExec.Stats
	if err != nil {
		var resErr *ResultBudgetError
		if inByteLimit > 0 && errorsAsResultBudget(err, &resErr, inByteLimit) {
			err = &IntermediateBudgetError{
				Resource: "extended aggregate input",
				Bytes:    saturatedBytes(budget.used, resErr.Bytes),
				Limit:    budget.limit,
			}
		}
		ext.releaseFrame(frame, budget, &inputCharged, &charged)
		return Cursor{}, 0, err
	}
	if ext.inExec.Result.resultBytesUsed > 0 {
		if err := budget.reserve("extended aggregate input", ext.inExec.Result.resultBytesUsed); err != nil {
			ext.releaseFrame(frame, budget, &inputCharged, &charged)
			return Cursor{}, 0, err
		}
		inputCharged = ext.inExec.Result.resultBytesUsed
	}

	numSpecs := len(ext.specs)
	numGroupCols := len(ext.groupCols)
	singleGroupCol := numGroupCols == 1
	numGroups := 0

	for {
		ok, err := cursor.NextWithCancel(cancel)
		if err != nil {
			ext.releaseFrame(frame, budget, &inputCharged, &charged)
			return Cursor{}, 0, err
		}
		if !ok {
			break
		}
		var gIdx int
		gIdx, numGroups, err = ext.resolveGroup(cursor, budget, &charged, numGroups, numSpecs, numGroupCols, singleGroupCol)
		if err != nil {
			ext.releaseFrame(frame, budget, &inputCharged, &charged)
			return Cursor{}, 0, err
		}
		stateBase := gIdx * numSpecs
		for i := range numSpecs {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				continue
			}
			if err := ext.accumulateSpec(cursor, sp, &ext.states[stateBase+i], gIdx, i, budget, &charged); err != nil {
				ext.releaseFrame(frame, budget, &inputCharged, &charged)
				return Cursor{}, 0, err
			}
		}
	}

	// Input cursor is fully consumed; release input buffers and intermediate charge
	// before materializing finalized group rows.
	ext.inExec.clearBorrowedViews()
	ext.input.releaseRelations(frame)
	if inputCharged > 0 {
		budget.release(inputCharged)
		inputCharged = 0
	}

	if !ext.grouped && numGroups == 0 {
		if err := ext.appendZeroStates(numSpecs, budget, &charged); err != nil {
			ext.releaseFrame(frame, budget, &inputCharged, &charged)
			return Cursor{}, 0, err
		}
		numGroups = 1
	}

	// Finalize all groups into a flat matrix so HAVING and ORDER BY operate
	// without per-row slice allocations.
	if err := ext.finalizeGroups(numGroups, numSpecs, numGroupCols, args, budget, &charged, cancel); err != nil {
		ext.releaseFrame(frame, budget, &inputCharged, &charged)
		return Cursor{}, 0, err
	}

	out, retained, err := ext.finalizeSurvivingGroups(e, budget, args, cancel, rootIntermediate, resRows, resBytes, numSpecs)
	if err != nil {
		ext.releaseFrame(frame, budget, &inputCharged, &charged)
		return Cursor{}, 0, err
	}

	// All returned Cells reference only ext.valArena; drop any oversized working
	// hash/staging slabs immediately and release their intermediate charge.
	ext.resetWorkingSlabs()
	if charged > 0 {
		budget.release(charged)
		charged = 0
	}

	cur, err := NewResultCursor(out)
	if err != nil {
		ext.resetExecution()
		return Cursor{}, 0, err
	}
	cur.st = s
	return cur, retained, nil
}

func (ext *statementExtAgg) finalizeSurvivingGroups(
	e *Exec,
	budget *intermediateBudget,
	args []any,
	cancel *CancelFlag,
	rootIntermediate bool,
	resRows int,
	resBytes int64,
	numSpecs int,
) (*Result, int64, error) {
	off := 0
	var err error
	if ext.offset != nil {
		off, err = rowCount(ext.offset, args, "OFFSET")
		if err != nil {
			return nil, 0, err
		}
	}
	hasLim := ext.limit != nil
	lim := -1
	if hasLim {
		lim, err = rowCount(ext.limit, args, "LIMIT")
		if err != nil {
			return nil, 0, err
		}
	}

	surviving := ext.surviving
	if len(ext.orderBy) > 0 && len(surviving) > 1 {
		topK := -1
		if hasLim && lim >= 0 {
			offClamped := max(off, 0)
			if lim == 0 {
				topK = 0
			} else if offClamped <= math.MaxInt-lim {
				topK = offClamped + lim
			}
		}
		cmpGroup := func(a, b int32) int {
			rowA := ext.finalCells[int(a)*numSpecs:]
			rowB := ext.finalCells[int(b)*numSpecs:]
			for _, ord := range ext.orderBy {
				if c := compareExtAggOrderCells(rowA[ord.colIdx], rowB[ord.colIdx], ord.desc, ord.nullsFirst); c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if topK == 0 {
			surviving = surviving[:0]
		} else if topK > 0 && topK < len(surviving) {
			surviving, err = topNFuncCancelable(surviving, topK, cancel, cmpGroup)
			if err != nil {
				return nil, 0, err
			}
		} else {
			if err := cancel.err(); err != nil {
				return nil, 0, err
			}
			slices.SortStableFunc(surviving, cmpGroup)
			if err := cancel.err(); err != nil {
				return nil, 0, err
			}
		}
	}

	if off > 0 {
		if off >= len(surviving) {
			surviving = nil
		} else {
			surviving = surviving[off:]
		}
	}
	if hasLim && lim >= 0 && lim < len(surviving) {
		surviving = surviving[:lim]
	}

	vis := ext.visibleCount
	if vis == 0 {
		vis = numSpecs
	}
	out := &ext.result
	out.node.bind(e.Options.Memory)
	out.beginResultBudget(resRows, resBytes)
	if rootIntermediate {
		out.beginRootIntermediate(budget, 0)
		defer out.endRootIntermediate()
	}

	var resultPayload int64
	for _, g := range surviving {
		base := int(g) * numSpecs
		for i := range vis {
			resultPayload = saturatedBytes(resultPayload, resultCellPayloadBytes(ext.finalCells[base+i]))
		}
	}
	required, err := out.checkResultBudget(vis, len(surviving), resultPayload)
	if err != nil {
		return nil, 0, err
	}
	out.resultBytesUsed = required

	out.RowCount = len(surviving)
	if len(out.Columns) != vis {
		out.Columns = make([]ResultColumn, vis)
	}
	for i := range vis {
		out.Columns[i].Header = ext.specs[i].header
		cells := out.Columns[i].Cells
		if cap(cells) < len(surviving) {
			cells = make([]Cell, len(surviving))
		} else {
			cells = cells[:len(surviving)]
		}
		for r, g := range surviving {
			cells[r] = ext.finalCells[int(g)*numSpecs+i]
		}
		out.Columns[i].Cells = cells
	}

	retained := int64(0)
	if rootIntermediate {
		retained = saturatedBytes(budget.used, out.resultBytesUsed)
	}
	return out, retained, nil
}
