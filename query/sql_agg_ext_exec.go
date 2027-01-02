package query

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func (ext *statementExtAgg) resetWorkingSlabs() {
	ext.groupTable.reset()
	ext.distinctTable.reset()
	ext.keyScratch = resetOrDropSlice(ext.keyScratch, 1)
	ext.numbers = clearOrDropSlice(ext.numbers, int64(noscanAggSlotBytes))
	ext.overflow = clearOrDropSlice(ext.overflow, wordBytes)
	ext.strArena = resetOrDropSlice(ext.strArena, 1)
	ext.strNodes = resetOrDropSlice(ext.strNodes, extAggStrNodeBytes)
	ext.elemNodes = clearOrDropSlice(ext.elemNodes, extAggElemNodeBytes)
	ext.orderKeys = clearOrDropSlice(ext.orderKeys, resultCellBytes)
	ext.sortScratch = resetOrDropSlice(ext.sortScratch, 4)
	ext.finalCells = clearOrDropSlice(ext.finalCells, resultCellBytes)
	ext.surviving = resetOrDropSlice(ext.surviving, int32Bytes)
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

func (s *Statement) runExtAggInto(e *Exec, src Source, args []any) (Cursor, error) {
	ext := s.extAgg
	ext.input.discardRelations()
	if err := ext.frame.begin(e.Options); err != nil {
		return Cursor{}, err
	}
	ext.frame.args = args
	defer func() { ext.frame.args = nil }()
	cur, _, err := s.runExtAggIntoFrame(e, src, args, &ext.frame, false, nil, true)
	return cur, err
}

func (ext *statementExtAgg) releaseInput(frame *statementFrame, budget *intermediateBudget, inputCharged *int64) {
	ext.inExec.clearBorrowedViews()
	ext.input.releaseRelations(frame)
	if *inputCharged > 0 {
		budget.release(*inputCharged)
		*inputCharged = 0
	}
}

func (ext *statementExtAgg) resolveGroup(
	cursor Cursor,
	budget *intermediateBudget,
	charged *int64,
	numGroups int,
	singleGroupCol bool,
) (gIdx int, nextNumGroups int, err error) {
	if !ext.grouped {
		if numGroups == 0 {
			if err := ext.appendGroup(cursor, budget, charged); err != nil {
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
		if sem := ext.groupSem[0]; sem != semanticDefault {
			kb := appendExtKeyCellSemantic(ext.keyScratch[:0], sem, cursor.Cell(ext.groupCols[0]), &ext.valArena)
			ext.keyScratch = kb
			idx, inserted, err = ext.groupTable.findOrInsert(kb, budget, charged, "extended aggregate group table")
		} else {
			idx, inserted, err = ext.groupTable.findOrInsertSingleCell(
				cursor.Cell(ext.groupCols[0]), &ext.keyScratch,
				budget, charged, "extended aggregate group table",
			)
		}
	} else {
		kb := ext.keyScratch[:0]
		for i, colIdx := range ext.groupCols {
			if sem := ext.groupSem[i]; sem != semanticDefault {
				kb = appendExtKeyCellSemantic(kb, sem, cursor.Cell(colIdx), &ext.valArena)
			} else {
				kb = appendExtKeyCell(kb, cursor.Cell(colIdx))
			}
		}
		ext.keyScratch = kb
		idx, inserted, err = ext.groupTable.findOrInsert(kb, budget, charged, "extended aggregate group table")
	}
	if err != nil {
		return 0, numGroups, err
	}
	if inserted {
		if err := ext.appendGroup(cursor, budget, charged); err != nil {
			return 0, numGroups, err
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

func (ext *statementExtAgg) appendOrderKeys(cursor Cursor, sp *extAggColumnSpec, budget *intermediateBudget, charged *int64) (uint32, error) {
	if len(sp.orderCols) == 0 {
		return 0, nil
	}
	if uint64(len(ext.orderKeys))+uint64(len(sp.orderCols)) > math.MaxUint32 {
		return 0, fmt.Errorf("query: aggregate order keys exceed uint32 address limit")
	}
	order := uint32(len(ext.orderKeys))
	// Each ordered value also needs a uint32 position during the list sort.
	need := uint32Bytes
	for _, col := range sp.orderCols {
		need = saturatedBytes(need, saturatedBytes(resultCellBytes, ownCellPayloadBytes(cursor.Cell(col.colIdx))))
	}
	if err := budget.reserveExt(charged, "extended aggregate order keys", need); err != nil {
		return 0, err
	}
	for _, col := range sp.orderCols {
		var key Cell
		key, ext.valArena = ownResultCellInto(ext.valArena, cursor.Cell(col.colIdx))
		ext.orderKeys = append(ext.orderKeys, key)
	}
	return order, nil
}

// Validate the input in projection order before any group is mutated.
// A copied cursor preserves WHERE, source visibility and cancellation.
func (ext *statementExtAgg) validateFilters(cursor Cursor, cancel *CancelFlag) error {
	for {
		ok, err := cursor.NextWithCancel(cancel)
		if err != nil || !ok {
			return err
		}
		for _, f := range ext.filters {
			typ := cursor.Cell(f.col).Type()
			if typ != TypeBool && typ != TypeNull {
				return &ScalarTypeError{Pos: f.pos, Operation: "CASE comparison", Left: typ, Right: TypeBool}
			}
		}
	}
}

func (ext *statementExtAgg) accumulateSpec(
	cursor Cursor,
	sp *extAggColumnSpec,
	st *Cell,
	gIdx int,
	specIdx int,
	budget *intermediateBudget,
	charged *int64,
) error {
	if sp.filterCol >= 0 {
		b, ok := cursor.Cell(sp.filterCol).Bool()
		if !ok || b != sp.filterValue {
			return nil
		}
	}
	if sp.agg == sqlast.AggCount && sp.inputCol < 0 {
		st.word++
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
		_, inserted, err := ext.distinctTable.findOrInsertDistinctCellSemantic(
			uint32(gIdx), uint16(specIdx), sp.sem, cell, &ext.keyScratch,
			budget, charged, "extended aggregate distinct set",
		)
		if err != nil || !inserted {
			return err
		}
	}
	switch sp.agg {
	case sqlast.AggCount:
		st.word++
	case sqlast.AggSum, sqlast.AggAvg:
		sl := &ext.numbers[gIdx*ext.numStride+sp.slot]
		isFloat := sp.argType.IsFloat()
		if !isFloat {
			if handled, err := sl.addInteger(&cell, &ext.numBudget); handled {
				return err
			}
		}
		num := sl.load(ext.overflow)
		if isFloat {
			f, ok := cell.Float64()
			if !ok {
				return nil
			}
			if err := num.addFloat(f, 1); err != nil {
				return err
			}
		} else if err := ext.accumulateNumber(&num, cell); err != nil {
			return err
		}
		if num.num != nil && sl.overflowIdx() == 0 {
			if err := budget.reserveExt(charged, "extended aggregate overflow", wordBytes); err != nil {
				return err
			}
		}
		return sl.store(&num, &ext.overflow)
	case sqlast.AggMin, sqlast.AggMax:
		// The zero Cell has TypeAny. NULL inputs were skipped above.
		if st.kind == TypeAny || extExtremeReplaces(sp.agg, ExtremeOrderOf(sp.argType), cell, *st) {
			*st = cell
		}
	case sqlast.AggStringAgg:
		var segBytes int64
		tb, isText := cell.TextBytes()
		if isText {
			segBytes = int64(len(tb))
		} else {
			segBytes = resultCellPayloadBytes(cell)
		}
		if uint64(len(ext.strNodes)) >= math.MaxUint32 || int64(len(ext.strArena))+segBytes > math.MaxUint32 {
			return fmt.Errorf("query: string_agg exceeds uint32 address limit")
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
		order, err := ext.appendOrderKeys(cursor, sp, budget, charged)
		if err != nil {
			return err
		}
		ext.strNodes = append(ext.strNodes, extAggStrNode{off: off, length: ln, order: order})
		if prev := linkAggNode(st, nodeID); prev != 0 {
			ext.strNodes[prev-1].next = nodeID
		}
	case sqlast.AggArrayAgg, sqlast.AggJsonAgg:
		if uint64(len(ext.elemNodes)) >= math.MaxUint32 {
			return fmt.Errorf("query: aggregate collection exceeds uint32 node limit")
		}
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
		order, err := ext.appendOrderKeys(cursor, sp, budget, charged)
		if err != nil {
			return err
		}
		ext.elemNodes = append(ext.elemNodes, extAggElemNode{cell: detached, order: order})
		if prev := linkAggNode(st, nodeID); prev != 0 {
			ext.elemNodes[prev-1].next = nodeID
		}
	case sqlast.AggBoolAnd, sqlast.AggBoolOr:
		// Every first value establishes the result. After that only false
		// changes BOOL_AND and only true changes BOOL_OR.
		if b, ok := cell.Bool(); ok && (st.kind != TypeBool || b == (sp.agg == sqlast.AggBoolOr)) {
			*st = extAggBoolCell(b)
		}
	}
	return nil
}

func (ext *statementExtAgg) finalizeGroups(
	numGroups int,
	numSpecs int,
	args []any,
	budget *intermediateBudget,
	charged *int64,
	cancel *CancelFlag,
) error {
	finalBytes := saturatedProduct(int64(numGroups), int32Bytes)
	if err := budget.reserveExt(charged, "extended aggregate output staging", finalBytes); err != nil {
		return err
	}

	for g := range numGroups {
		if err := cancel.checkpoint(g); err != nil {
			return err
		}
		base := g * numSpecs
		row := ext.finalCells[base : base+numSpecs]
		for i := range row {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				continue
			}
			beforeArena := len(ext.valArena)
			cell, err := ext.finalizeCell(sp, &row[i], g)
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
		if ext.having != nil && ext.evalHaving(ext.having, row, args) != triTrue {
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
	resRows, resBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}
	cancel := e.Options.Cancel
	if err := cancel.err(); err != nil {
		return Cursor{}, 0, err
	}
	// The input has its own Exec. Borrow the destination's output arena
	// through publication, then return its backing storage even on failure.
	// Reusing this statement with another Exec cannot overwrite a live result.
	ext.valArena, e.Workspace.lateText = resetOrDropSlice(e.Workspace.lateText, 1), nil
	defer func() {
		e.Workspace.lateText, ext.valArena = ext.valArena, nil
		ext.resetWorkingSlabs()
	}()
	handled, err := s.tryRunMultiColumnarTimeBucketInto(e, src, args, frame, rootIntermediate, resRows, resBytes)
	if !handled && err == nil {
		err = ext.runGroups(e, src, args, frame, rootIntermediate, correlations, bindPlan, resRows, resBytes)
	}
	if err != nil {
		e.Result.abortResult()
		return Cursor{}, 0, err
	}
	cur, err := NewResultCursor(&e.Result)
	if err != nil {
		e.Result.abortResult()
		return Cursor{}, 0, err
	}
	cur.st = s
	var retained int64
	if rootIntermediate {
		retained = saturatedBytes(frame.intermediate.used, e.Result.resultBytesUsed)
	}
	return cur, retained, nil
}

func (ext *statementExtAgg) runGroups(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	correlations []scalar,
	bindPlan bool,
	resRows int,
	resBytes int64,
) error {
	cancel := e.Options.Cancel
	budget := &frame.intermediate
	var charged, inputCharged int64
	inputLive := false
	defer func() {
		if inputLive {
			// Discard borrowed extrema before releasing a failed input.
			clear(ext.finalCells)
			ext.finalCells = ext.finalCells[:0]
			ext.releaseInput(frame, budget, &inputCharged)
		}
		if charged > 0 {
			budget.release(charged)
		}
	}()

	aggregateBytes, err := normalizeAggregateBytes(e.Options)
	if err != nil {
		return err
	}
	ext.numBudget.node.bind(e.Options.Memory)
	ext.numBudget.begin(aggregateBytes)
	ext.numLease = aggregateLease{}
	ext.inExec.Options = e.Options
	ext.inExec.Options.ResultRows = -1
	inByteLimit := budget.remaining()
	if inByteLimit == 0 {
		return &IntermediateBudgetError{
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

	inputLive = true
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
		return err
	}
	if len(ext.filters) > 0 {
		if err := ext.validateFilters(cursor, cancel); err != nil {
			return err
		}
	}
	if ext.inExec.Result.resultBytesUsed > 0 {
		if err := budget.reserve("extended aggregate input", ext.inExec.Result.resultBytesUsed); err != nil {
			return err
		}
		inputCharged = ext.inExec.Result.resultBytesUsed
	}

	numSpecs := len(ext.specs)
	singleGroupCol := len(ext.groupCols) == 1
	numGroups := 0

	for {
		ok, err := cursor.NextWithCancel(cancel)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		var gIdx int
		gIdx, numGroups, err = ext.resolveGroup(cursor, budget, &charged, numGroups, singleGroupCol)
		if err != nil {
			return err
		}
		stateBase := gIdx * numSpecs
		for i := range numSpecs {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				continue
			}
			if err := ext.accumulateSpec(cursor, sp, &ext.finalCells[stateBase+i], gIdx, i, budget, &charged); err != nil {
				return err
			}
		}
	}

	if err := ext.detachExtrema(budget, &charged, cancel); err != nil {
		return err
	}
	// Input cursor is fully consumed; release input buffers and intermediate charge
	// before materializing finalized group rows.
	ext.releaseInput(frame, budget, &inputCharged)
	inputLive = false

	if !ext.grouped && numGroups == 0 {
		if err := ext.appendGroup(cursor, budget, &charged); err != nil {
			return err
		}
		numGroups = 1
	}

	// Finalize all groups into a flat matrix so HAVING and ORDER BY operate
	// without per-row slice allocations.
	if err := ext.finalizeGroups(numGroups, numSpecs, args, budget, &charged, cancel); err != nil {
		return err
	}

	return ext.finalizeSurvivingGroups(e, budget, args, cancel, rootIntermediate, resRows, resBytes, numSpecs)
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
) error {
	off := 0
	var err error
	if ext.offset != nil {
		off, err = rowCount(ext.offset, args, "OFFSET")
		if err != nil {
			return err
		}
	}
	hasLim := ext.limit != nil
	lim := -1
	if hasLim {
		lim, err = rowCount(ext.limit, args, "LIMIT")
		if err != nil {
			return err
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
				if c := compareExtAggOrderCellsSemantic(ord.sem, rowA[ord.colIdx], rowB[ord.colIdx], ord.desc, ord.nullsFirst); c != 0 {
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
				return err
			}
		} else {
			if err := cancel.err(); err != nil {
				return err
			}
			slices.SortStableFunc(surviving, cmpGroup)
			if err := cancel.err(); err != nil {
				return err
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
	out := &e.Result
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
		return err
	}
	out.resultBytesUsed = required

	out.RowCount = len(surviving)
	out.prepareNamedColumns(ext.names[:vis], len(surviving))
	for i := range vis {
		cells := out.Columns[i].Cells
		for r, g := range surviving {
			cells[r] = ext.finalCells[int(g)*numSpecs+i]
		}
	}
	return nil
}
