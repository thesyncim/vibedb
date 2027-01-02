package query

import "fmt"

func (r *statementScalar) execute(
	s *Statement,
	exec *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	options ExecOptions,
	intermediateResource string,
) (cursor Cursor, err error) {
	result := &exec.Result
	if !options.Replay {
		options.Clock = options.Clock.resolved()
	}
	r.bindExecutionContext(s, exec, src, args, frame, options)
	defer r.unbindExecutionContext(frame)
	defer func() {
		if err != nil {
			result.abortResult()
		}
	}()
	if !r.hasAggregate {
		limit, limitErr := normalizeAggregateBytes(options)
		if limitErr != nil {
			result.abortResult()
			return Cursor{}, limitErr
		}
		exec.Workspace.aggregateBudget.begin(limit)
	}
	inputRows := result.RowCount
	if shapeErr := r.validateResult(result); shapeErr != nil {
		return Cursor{}, shapeErr
	}
	// Fast path: columnar grouped execution already projected, ordered, and
	// applied OFFSET/LIMIT directly during group emission (e.g. bounded Top-K
	// heap over dense/sparse/general groups).
	if r.ordered != nil &&
		exec.Workspace.consumeColumnarGroupOrdered(r.ordered.columnarGroupOrderPlan) {
		return r.finishColumnarGroupOrdered(s, result, options)
	}
	// Borrow this execution's ==> query and statistics for SCORE(). The core
	// scan bound its match slots before the scalar stage runs; statements
	// without SCORE() skip the refresh entirely. Durable TIN fast paths that
	// already computed exact per-row scores into result.tinScores skip
	// RefreshScoreStats altogether.
	if !result.tinScoresActive {
		if err := r.bindScore(&exec.Workspace); err != nil {
			result.abortResult()
			return Cursor{}, err
		}
	}
	inputBytes := result.resultBytesUsed
	scratchBytes := scalarExecutionScratchBytes(len(r.state.Nodes), len(r.outputs))
	if err := frame.intermediate.reserve("scalar dependency result", inputBytes); err != nil {
		result.abortResult()
		return Cursor{}, err
	}
	defer frame.intermediate.release(inputBytes)
	if err := frame.intermediate.reserve("scalar expression workspace", scratchBytes); err != nil {
		result.abortResult()
		return Cursor{}, err
	}
	defer frame.intermediate.release(scratchBytes)
	if r.ordered != nil && !exec.deferDistinctOrder {
		return r.executeOrdered(s, exec, frame, options, intermediateResource, inputRows)
	}

	hasPredicate := r.predicateNodes > 0 || len(r.state.PredRoots) > 0
	rows, startRow, sel, err := r.selectPredicateRows(s, exec, frame, options, inputRows, hasPredicate)
	if err != nil {
		result.abortResult()
		return Cursor{}, err
	}
	if err := r.prepareResultBudget(result, options, intermediateResource, frame, rows); err != nil {
		result.abortResult()
		return Cursor{}, err
	}
	if err := r.materializeOutputs(s, exec, frame, options, rows, startRow, hasPredicate, sel); err != nil {
		result.abortResult()
		return Cursor{}, err
	}
	return Cursor{st: s, res: result, cur: -1, left: -1}, nil
}

func (r *statementScalar) bindRuntimeOptions(options ExecOptions) {
	r.state.Clock, r.state.Replay = toSClock(options.Clock), options.Replay
	r.state.Sequences, r.state.CatalogFuncs, r.state.Settings = options.Sequences, options.CatalogFuncs, options.Settings
	r.state.Host = r
	if r.hasExtOrCustom && (options.Extensions != nil || options.CustomFuncs != nil || options.TrgmSimilarityThresholdSet || options.Settings != nil) {
		st := r.ensureExtState()
		st.extensions, st.customFuncs, st.settings = options.Extensions, options.CustomFuncs, options.Settings
		if provider, ok := options.CustomFuncs.(interface{ SnapshotFunctions() CustomFuncProvider }); ok {
			st.customFuncs = provider.SnapshotFunctions()
		}
		st.trgmThreshold, st.trgmThresholdSet = options.TrgmSimilarityThreshold, options.TrgmSimilarityThresholdSet
	}
	if r.extState != nil {
		r.extState.graph = options.Graph
	}

}

func (r *statementScalar) unbindRuntimeOptions() {
	r.state.Sequences, r.state.CatalogFuncs, r.state.Settings = nil, nil, nil
	r.state.Clock, r.state.Replay = toSClock(Clock{}), false
	if r.extState != nil {
		r.extState.graph, r.extState.extensions, r.extState.customFuncs, r.extState.settings = nil, nil, nil, nil
		r.extState.trgmThreshold, r.extState.trgmThresholdSet = 0, false
	}
}

func (r *statementScalar) bindExecutionContext(s *Statement, exec *Exec, src Source, args []any, frame *statementFrame, options ExecOptions) {
	r.bindRuntimeOptions(options)
	if r.subqueries != nil {
		r.subqueries.ctx = scalarSubqueryExecContext{owner: s, parent: exec, src: src, args: args, frame: frame, options: options}
		r.resetSubqueryCache()
	}
}

func (r *statementScalar) unbindExecutionContext(frame *statementFrame) {
	r.unbindRuntimeOptions()
	if r.subqueries != nil {
		r.subqueries.ctx = scalarSubqueryExecContext{}
		r.releaseSubqueryRelations(frame)
	}
	r.clearValues()
	r.resetEvalArena()
}

func (r *statementScalar) finishColumnarGroupOrdered(s *Statement, result *Result, options ExecOptions) (Cursor, error) {
	if err := options.Cancel.err(); err != nil {
		result.abortResult()
		return Cursor{}, err
	}
	rowLimit, byteLimit, budgetErr := normalizeResultBudget(options)
	if budgetErr != nil {
		result.abortResult()
		return Cursor{}, budgetErr
	}
	if rowLimit >= 0 && result.RowCount > rowLimit {
		result.abortResult()
		return Cursor{}, &ResultBudgetError{Rows: result.RowCount, RowLimit: rowLimit}
	}
	if byteLimit >= 0 && result.resultBytesUsed > byteLimit {
		result.abortResult()
		return Cursor{}, &ResultBudgetError{Bytes: result.resultBytesUsed, ByteLimit: byteLimit}
	}
	return Cursor{st: s, res: result, cur: -1, left: -1}, nil
}

// selectPredicateRows evaluates predicates once into exec.Workspace.selected
// so exact output cardinality is known before any output slice grows.
func (r *statementScalar) selectPredicateRows(s *Statement, exec *Exec, frame *statementFrame, options ExecOptions, inputRows int, hasPredicate bool) (rows, startRow int, sel []int, err error) {
	if !hasPredicate {
		if err = options.Cancel.err(); err != nil {
			return 0, 0, nil, err
		}
		startRow = min(s.offset, inputRows)
		rows = inputRows - startRow
		if s.hasLimit && rows > s.limit {
			rows = s.limit
		}
		return rows, startRow, nil, nil
	}
	result := &exec.Result
	sel = exec.Workspace.selected[:0]
	skipped := 0
	for row := 0; row < inputRows; row++ {
		if s.hasLimit && len(sel) >= s.limit {
			break
		}
		if err = options.Cancel.checkpoint(row); err != nil {
			exec.Workspace.selected = sel
			return 0, 0, nil, err
		}
		r.resetEvalArena()
		dynamicCharge := int64(0)
		if err = r.evalNodes(result, row, 0, r.predicateNodes, &r.state.EvalArena, &exec.Workspace.aggregateBudget, &frame.intermediate, &dynamicCharge, options.Cancel); err != nil {
			exec.Workspace.selected = sel
			frame.intermediate.release(dynamicCharge)
			return 0, 0, nil, err
		}
		keep := r.keep()
		frame.intermediate.release(dynamicCharge)
		if !keep {
			continue
		}
		if skipped < s.offset {
			skipped++
			continue
		}
		sel = append(sel, row)
	}
	exec.Workspace.selected = sel
	return len(sel), 0, sel, nil
}

func (r *statementScalar) materializeOutputs(s *Statement, exec *Exec, frame *statementFrame, options ExecOptions, rows, startRow int, hasPredicate bool, sel []int) error {
	result := &exec.Result
	result.Columns = resize(result.Columns, max(len(r.outputs), len(result.Columns)))
	for column := r.resultDependencyColumns(); column < len(r.outputs); column++ {
		result.Columns[column].Cells = resize(result.Columns[column].Cells, rows)
	}
	if rows > 0 && (r.customFuncProvider() != nil || r.extManager() != nil) {
		if handled, batchErr := r.tryExecuteBatchCustomFuncs(s, result, rows, startRow, hasPredicate, sel, options, &frame.intermediate); handled {
			return batchErr
		}
	}
	for outRow := 0; outRow < rows; outRow++ {
		row := startRow + outRow
		if hasPredicate {
			row = sel[outRow]
		}
		if err := options.Cancel.checkpoint(outRow); err != nil {
			return err
		}
		if err := r.evalOutputRow(result, row, len(r.state.Nodes), &exec.Workspace.aggregateBudget, &frame.intermediate, options.Cancel); err != nil {
			return err
		}
		for column := range r.outputs {
			result.Columns[column].Cells[outRow] = fromQCell(r.state.OutputValues[column].Cell)
		}
	}
	r.finishScalarOutputs(s, result, rows)
	return nil
}

// Both execution paths must release discarded input cells after compaction.
func (r *statementScalar) finishScalarOutputs(s *Statement, result *Result, rows int) {
	for column := range r.outputs {
		cells := result.Columns[column].Cells
		if rows < len(cells) {
			clear(cells[rows:])
		}
		result.Columns[column].Cells = cells[:rows]
		result.Columns[column].Header = s.names[column]
	}
	for column := len(r.outputs); column < len(result.Columns); column++ {
		cells := result.Columns[column].Cells
		clear(cells)
		result.Columns[column] = ResultColumn{Cells: cells[:0]}
	}
	result.Columns = result.Columns[:len(r.outputs)]
	result.RowCount = rows
}

func (r *statementScalar) evalOutputRow(
	result *Result, row, endNode int, budget *aggregateBudget,
	intermediate *intermediateBudget, cancel *CancelFlag,
) error {
	r.resetEvalArena()
	outputCharge := int64(0)
	if err := r.evalNodes(result, row, r.predicateNodes, endNode, &r.state.EvalArena,
		budget, intermediate, &outputCharge, cancel); err != nil {
		intermediate.release(outputCharge)
		return err
	}
	r.state.OutputValues = resize(r.state.OutputValues, len(r.outputs))
	for i, root := range r.outputs {
		// Published values live until this Result is reused. The same prepared
		// statement may already be executing into a different Result by then.
		cell := r.resultCell(r.state.Values[root], &result.fileData)
		if err := result.admitResultCell(cell); err != nil {
			intermediate.release(outputCharge)
			return err
		}
		r.state.OutputValues[i].Cell = toQCell(cell)
	}
	intermediate.release(outputCharge)
	return nil
}

func (r *statementScalar) executeOrdered(
	s *Statement,
	exec *Exec,
	frame *statementFrame,
	options ExecOptions,
	intermediateResource string,
	inputRows int,
) (Cursor, error) {
	result := &exec.Result
	ordered := r.ordered
	if ordered == nil {
		return Cursor{}, fmt.Errorf("query: missing scalar ORDER BY runtime")
	}
	if s.hasLimit && s.limit == 0 {
		return r.publishEmptyOrdered(s, result, options, intermediateResource, frame)
	}
	// Ranked input arrives in exactly the sort's order (score direction
	// with scan-order ties, the full sort's prefix contract), so key
	// evaluation and the sort itself are skipped: rows keep input order
	// into the unchanged OFFSET/LIMIT slice. The plan-pointer match
	// proves this execution's scan was restricted for this statement's
	// own plan; any foreign or unrestricted scan sorts normally.
	ranked := !s.tree.FetchWithTies() && r.tinTopKPlan != nil && exec.Workspace.tinTopKPlan == r.tinTopKPlan

	scan := scalarOrderScan{plan: r, exec: exec, budget: &frame.intermediate, cancel: options.Cancel}
	defer func() { frame.intermediate.release(scan.charge) }()
	if err := scan.collect(s, inputRows, ranked); err != nil {
		return Cursor{}, err
	}

	offset := s.offset
	if ranked && result.tinSkipOffset > 0 {
		offset -= result.tinSkipOffset
		if offset < 0 {
			offset = 0
		}
	}
	first := min(offset, len(ordered.rows))
	last := len(ordered.rows)
	if s.hasLimit {
		last = first + min(s.limit, len(ordered.rows)-first)
		if s.tree.FetchWithTies() && last > first && last < len(ordered.rows) {
			nth := ordered.rows[last-1]
			for last < len(ordered.rows) && ordered.compare(nth, ordered.rows[last]) == 0 {
				last++
			}
		}
	}
	selected := ordered.rows[first:last]
	rows := len(selected)
	if len(r.outputs) != 0 && rows > int(^uint(0)>>1)/len(r.outputs) {
		return Cursor{}, &IntermediateBudgetError{
			Resource: "scalar ordered output staging",
			Bytes:    int64(^uint64(0) >> 1),
			Limit:    frame.intermediate.limit,
		}
	}
	cellCount := rows * len(r.outputs)
	cellBytes := saturatedProduct(int64(cellCount), scalarCellBytes)
	if err := frame.intermediate.reserve("scalar ordered output staging", cellBytes); err != nil {
		return Cursor{}, err
	}
	scan.charge = saturatedBytes(scan.charge, cellBytes)
	ordered.cells = resize(ordered.cells, cellCount)

	if err := r.prepareResultBudget(result, options, intermediateResource, frame, rows); err != nil {
		return Cursor{}, err
	}

	numOutputs := len(r.outputs)
	for outRow := range selected {
		if err := options.Cancel.checkpoint(outRow); err != nil {
			return Cursor{}, err
		}
		if err := r.evalOutputRow(result, selected[outRow].input, ordered.projectionEnd, &exec.Workspace.aggregateBudget, &frame.intermediate, options.Cancel); err != nil {
			return Cursor{}, err
		}
		base := outRow * numOutputs
		for column := range numOutputs {
			ordered.cells[base+column] = fromQCell(r.state.OutputValues[column].Cell)
		}
	}

	result.Columns = resize(result.Columns, max(numOutputs, len(result.Columns)))
	operations := 0
	for column := range numOutputs {
		cells := result.Columns[column].Cells
		if rows < len(cells) {
			clear(cells[rows:])
		}
		cells = resize(cells, rows)
		for row, idx := 0, column; row < rows; row, idx = row+1, idx+numOutputs {
			if err := options.Cancel.checkpoint(operations); err != nil {
				return Cursor{}, err
			}
			operations++
			cells[row] = ordered.cells[idx]
		}
		result.Columns[column].Cells = cells
		result.Columns[column].Header = s.names[column]
	}
	if err := options.Cancel.err(); err != nil {
		return Cursor{}, err
	}
	if err := r.clearHiddenColumns(result, options.Cancel, operations); err != nil {
		return Cursor{}, err
	}
	result.Columns = result.Columns[:numOutputs]
	result.RowCount = rows
	return Cursor{st: s, res: result, cur: -1, left: -1}, nil
}

func (r *statementScalar) prepareResultBudget(
	result *Result,
	options ExecOptions,
	intermediateResource string,
	frame *statementFrame,
	rows int,
) error {
	rowLimit, byteLimit, err := normalizeResultBudget(options)
	if err != nil {
		return err
	}
	if intermediateResource != "" {
		rowLimit = -1
		byteLimit = frame.intermediate.remaining()
	}
	result.resultRowsLimit = rowLimit
	result.resultBytesLimit = byteLimit
	result.resultBytesUsed = 0
	required, err := result.checkResultBudget(len(r.outputs), rows, 0)
	if err != nil {
		return err
	}
	result.resultBytesUsed = required
	return nil
}

func clearColumnCells(cells []Cell, cancel *CancelFlag, operations int) (int, error) {
	for row := range cells {
		if err := cancel.checkpoint(operations); err != nil {
			return operations, err
		}
		operations++
		cells[row] = Cell{}
	}
	return operations, nil
}

func (r *statementScalar) clearHiddenColumns(result *Result, cancel *CancelFlag, operations int) error {
	for column := len(r.outputs); column < len(result.Columns); column++ {
		cells := result.Columns[column].Cells
		var err error
		operations, err = clearColumnCells(cells, cancel, operations)
		if err != nil {
			return err
		}
		result.Columns[column] = ResultColumn{Cells: cells[:0]}
	}
	return cancel.err()
}

func (r *statementScalar) publishEmptyOrdered(
	s *Statement,
	result *Result,
	options ExecOptions,
	intermediateResource string,
	frame *statementFrame,
) (Cursor, error) {
	if err := options.Cancel.err(); err != nil {
		return Cursor{}, err
	}
	if err := r.prepareResultBudget(result, options, intermediateResource, frame, 0); err != nil {
		return Cursor{}, err
	}
	columns := max(len(r.outputs), len(result.Columns))
	result.Columns = resize(result.Columns, columns)
	operations := 0
	for column := range result.Columns {
		cells := result.Columns[column].Cells
		var err error
		operations, err = clearColumnCells(cells, options.Cancel, operations)
		if err != nil {
			return Cursor{}, err
		}
		result.Columns[column] = ResultColumn{Cells: cells[:0]}
		if column < len(r.outputs) {
			result.Columns[column].Header = s.names[column]
		}
	}
	if err := options.Cancel.err(); err != nil {
		return Cursor{}, err
	}
	result.Columns = result.Columns[:len(r.outputs)]
	result.RowCount = 0
	return Cursor{st: s, res: result, cur: -1, left: -1}, nil
}

// sortOrderRows is a stable bottom-up merge sort with cancellation checks in
// both the comparison and copy portions of every pass. The standard-library
// stable sorter has no error/cancellation channel, which could otherwise make
// an armed request wait through O(n log n) scalar comparisons.
func (o *statementScalarOrdered) sort(cancel *CancelFlag) error {
	rows := len(o.rows)
	if rows < 2 {
		return cancel.checkpoint(0)
	}
	o.scratch = resize(o.scratch, rows)
	source, target := o.rows, o.scratch
	operations := 0
	copyRange := func(dst, src []statementScalarOrderRow, from, to, write int) error {
		for from < to {
			if err := cancel.checkpoint(operations); err != nil {
				return err
			}
			operations++
			dst[write] = src[from]
			from, write = from+1, write+1
		}
		return nil
	}
	for width := 1; width < rows; {
		for low := 0; low < rows; low += 2 * width {
			middle := min(low+width, rows)
			high := min(low+2*width, rows)
			left, right, write := low, middle, low
			for left < middle && right < high {
				if err := cancel.checkpoint(operations); err != nil {
					return err
				}
				operations++
				if o.compare(source[left], source[right]) <= 0 {
					target[write] = source[left]
					left++
				} else {
					target[write] = source[right]
					right++
				}
				write++
			}
			if err := copyRange(target, source, left, middle, write); err != nil {
				return err
			}
			if err := copyRange(target, source, right, high, write+(middle-left)); err != nil {
				return err
			}
		}
		source, target = target, source
		if width > rows/2 {
			width = rows
		} else {
			width *= 2
		}
	}
	if len(source) != 0 && &source[0] != &o.rows[0] {
		for i := range source {
			if err := cancel.checkpoint(operations + i); err != nil {
				return err
			}
			o.rows[i] = source[i]
		}
	}
	return nil
}

func ownScalar(value scalar, arena *byteSlabArena) scalar {
	switch value.kind {
	case kindNumber:
		if len(value.num) == 0 && value.isInt {
			return value
		}
		value.num = arena.appendBytes(value.num)
		value.raw = value.num
	case kindString:
		value.sval = arena.appendString(value.sval)
		value.raw = nil
	case kindContainer:
		value.raw = arena.appendBytes(value.raw)
	}
	return value
}

func scalarExecutionScratchBytes(nodes, outputs int) int64 {
	return saturatedBytes(
		saturatedProduct(int64(nodes), scalarStmtValueBytes),
		saturatedProduct(int64(outputs), scalarStmtValueBytes),
	)
}
