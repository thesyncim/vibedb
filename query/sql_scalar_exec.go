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
	r.clock, r.replay = options.Clock, options.Replay
	r.sequences = options.Sequences
	r.catalogFuncs = options.CatalogFuncs
	if r.subqueries != nil {
		r.subqueries.ctx = scalarSubqueryExecContext{
			owner:   s,
			parent:  exec,
			src:     src,
			args:    args,
			frame:   frame,
			options: options,
		}
		r.resetSubqueryCache()
	}
	if r.extState != nil {
		r.extState.graph = options.Graph
	}
	if r.hasExtOrCustom && (options.Extensions != nil || options.CustomFuncs != nil || options.TrgmSimilarityThresholdSet) {
		st := r.ensureExtState()
		st.extensions = options.Extensions
		st.customFuncs = options.CustomFuncs
		st.trgmThreshold = options.TrgmSimilarityThreshold
		st.trgmThresholdSet = options.TrgmSimilarityThresholdSet
	}
	defer func() {
		r.sequences = nil
		r.catalogFuncs = nil
		r.clock, r.replay = Clock{}, false
		if r.subqueries != nil {
			r.subqueries.ctx = scalarSubqueryExecContext{}
			r.releaseSubqueryRelations(frame)
		}
		if r.extState != nil {
			r.extState.graph = nil
			r.extState.extensions = nil
			r.extState.customFuncs = nil
			r.extState.trgmThreshold = 0
			r.extState.trgmThresholdSet = false
		}
		r.clearValues()
	}()
	defer func() {
		if err != nil {
			result.abortResult()
			r.resultArena.reset()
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
		if err := cancellationError(options.Cancel); err != nil {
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
			return Cursor{}, &ResultBudgetError{
				Rows:     result.RowCount,
				RowLimit: rowLimit,
			}
		}
		if byteLimit >= 0 && result.resultBytesUsed > byteLimit {
			result.abortResult()
			return Cursor{}, &ResultBudgetError{
				Bytes:     result.resultBytesUsed,
				ByteLimit: byteLimit,
			}
		}
		return Cursor{st: s, res: result, cur: -1, left: -1}, nil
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
	scratchBytes := scalarExecutionScratchBytes(len(r.nodes), len(r.outputs))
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

	// Evaluate predicates once into a reusable selection vector so exact
	// output cardinality is known before any output slice grows and predicates
	// are never evaluated twice. Reusing exec.Workspace.selected avoids growing
	// statementScalar and shares the warmed scan buffer.
	hasPredicate := r.predicateNodes > 0 || len(r.predRoots) > 0
	var rows, startRow int
	var sel []int
	if hasPredicate {
		sel = exec.Workspace.selected[:0]
		skipped := 0
		for row := 0; row < inputRows; row++ {
			// LIMIT is a semantic execution bound, not merely an output trim. Once
			// enough admitted rows exist, neither later predicates nor projections
			// may be evaluated (and their errors must remain unobserved).
			if s.hasLimit && len(sel) >= s.limit {
				break
			}
			if err := cancellationCheckpoint(options.Cancel, row); err != nil {
				exec.Workspace.selected = sel
				result.abortResult()
				return Cursor{}, err
			}
			r.resetEvalArena()
			dynamicCharge := int64(0)
			if err := r.evalNodes(
				result, row, 0, r.predicateNodes, &r.evalArena,
				&exec.Workspace.aggregateBudget, &frame.intermediate, &dynamicCharge,
				options.Cancel,
			); err != nil {
				exec.Workspace.selected = sel
				frame.intermediate.release(dynamicCharge)
				result.abortResult()
				return Cursor{}, err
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
		rows = len(sel)
	} else {
		if err := cancellationError(options.Cancel); err != nil {
			result.abortResult()
			return Cursor{}, err
		}
		startRow = min(s.offset, inputRows)
		rows = inputRows - startRow
		if s.hasLimit && rows > s.limit {
			rows = s.limit
		}
	}

	rowLimit, byteLimit, err := normalizeResultBudget(options)
	if err != nil {
		result.abortResult()
		return Cursor{}, err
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
		result.abortResult()
		return Cursor{}, err
	}
	result.resultBytesUsed = required

	columns := max(len(r.outputs), len(result.Columns))
	if cap(result.Columns) < columns {
		result.Columns = append(result.Columns, make([]ResultColumn, columns-len(result.Columns))...)
	} else {
		result.Columns = result.Columns[:columns]
	}
	// Dependency columns remain at input cardinality until every input row has
	// been evaluated. Shrinking an overlapping output column here would make a
	// filtered/tail result overwrite the very dependency rows it still needs.
	for column := r.resultDependencyColumns(); column < len(r.outputs); column++ {
		cells := result.Columns[column].Cells
		if cap(cells) < rows {
			cells = append(cells, make([]Cell, rows-len(cells))...)
		} else {
			cells = cells[:rows]
		}
		result.Columns[column].Cells = cells
	}

	if r.customFuncProvider() != nil && rows > 0 {
		if handled, batchErr := r.tryExecuteBatchCustomFuncs(s, result, rows, startRow, hasPredicate, sel, options); handled {
			if batchErr != nil {
				result.abortResult()
				return Cursor{}, batchErr
			}
			return Cursor{st: s, res: result, cur: -1, left: -1}, nil
		}
	}
	r.resultArena.reset()
	for outRow := 0; outRow < rows; outRow++ {
		row := startRow + outRow
		if hasPredicate {
			row = sel[outRow]
		}
		if err := cancellationCheckpoint(options.Cancel, outRow); err != nil {
			result.abortResult()
			return Cursor{}, err
		}
		// Every output expression owns a postorder node interval compiled after
		// predicateNodes. Resetting the arena before output evaluation drops
		// previous-row temporaries without invalidating any output dependency,
		// and guarantees filtered/skipped rows never evaluate projection errors.
		r.resetEvalArena()
		outputCharge := int64(0)
		if err := r.evalNodes(
			result, row, r.predicateNodes, len(r.nodes), &r.evalArena,
			&exec.Workspace.aggregateBudget, &frame.intermediate, &outputCharge,
			options.Cancel,
		); err != nil {
			frame.intermediate.release(outputCharge)
			result.abortResult()
			return Cursor{}, err
		}
		r.outputValues = resize(r.outputValues, len(r.outputs))
		for i, root := range r.outputs {
			r.outputValues[i] = r.values[root]
		}
		for column := range r.outputs {
			cell := r.resultCell(r.outputValues[column], &r.resultArena)
			if err := result.admitResultCell(cell); err != nil {
				frame.intermediate.release(outputCharge)
				return Cursor{}, err
			}
			result.Columns[column].Cells[outRow] = cell
		}
		frame.intermediate.release(outputCharge)
	}
	for column := range r.outputs {
		cells := result.Columns[column].Cells
		if rows < len(cells) {
			clear(cells[rows:])
		}
		result.Columns[column].Cells = cells[:rows]
		result.Columns[column].Header = s.names[column]
	}
	for column := len(r.outputs); column < len(result.Columns); column++ {
		// Keep hidden dependency-column capacity behind the truncated public
		// result. The next execution's base projection expands Columns and reuses
		// these exact slices; clearing cells and metadata drops every borrowed
		// document reference without turning a CASE that reads more dependencies
		// than it returns into one allocation per hidden column per execution.
		cells := result.Columns[column].Cells
		clear(cells)
		result.Columns[column] = ResultColumn{Cells: cells[:0]}
	}
	result.Columns = result.Columns[:len(r.outputs)]
	result.RowCount = rows
	return Cursor{st: s, res: result, cur: -1, left: -1}, nil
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
	ordered.rows = ordered.rows[:0]
	ordered.values = ordered.values[:0]
	ordered.arena.reset()
	orderCharge := int64(0)
	defer func() { frame.intermediate.release(orderCharge) }()
	// Ranked input arrives in exactly the sort's order (score direction
	// with scan-order ties, the full sort's prefix contract), so key
	// evaluation and the sort itself are skipped: rows keep input order
	// into the unchanged OFFSET/LIMIT slice. The plan-pointer match
	// proves this execution's scan was restricted for this statement's
	// own plan; any foreign or unrestricted scan sorts normally.
	ranked := r.tinTopKPlan != nil && exec.Workspace.tinTopKPlan == r.tinTopKPlan

	perRow := saturatedBytes(
		scalarOrderRowBytes,
		saturatedProduct(int64(len(ordered.order)), scalarValueEntryBytes),
	)
	for row := 0; row < inputRows; row++ {
		if err := cancellationCheckpoint(options.Cancel, row); err != nil {
			return Cursor{}, err
		}
		r.resetEvalArena()
		predicateCharge := int64(0)
		if err := r.evalNodes(
			result, row, 0, r.predicateNodes, &r.evalArena,
			&exec.Workspace.aggregateBudget, &frame.intermediate, &predicateCharge,
			options.Cancel,
		); err != nil {
			frame.intermediate.release(predicateCharge)
			return Cursor{}, err
		}
		keep := r.keep()
		frame.intermediate.release(predicateCharge)
		if !keep {
			continue
		}
		if ordered.havingEnd > ordered.projectionEnd {
			r.resetEvalArena()
			havingCharge := int64(0)
			if err := r.evalNodes(
				result, row, ordered.projectionEnd, ordered.havingEnd,
				&r.evalArena, &exec.Workspace.aggregateBudget, &frame.intermediate,
				&havingCharge, options.Cancel,
			); err != nil {
				frame.intermediate.release(havingCharge)
				return Cursor{}, err
			}
			keep = r.keepHaving()
			frame.intermediate.release(havingCharge)
			if !keep {
				continue
			}
		}
		// HAVING reads the already-reduced dependency result. It must reject
		// groups before any deferred sort key is evaluated and before
		// OFFSET/LIMIT select a tail; applying it from Cursor afterwards can
		// otherwise discard the chosen row instead of admitting the next group.
		if ordered.having != nil && !ordered.having.keep(result, row) {
			continue
		}
		if err := frame.intermediate.reserve("scalar ORDER BY rows", perRow); err != nil {
			return Cursor{}, err
		}
		orderCharge = saturatedBytes(orderCharge, perRow)
		keyBase := len(ordered.values)
		if !ranked {
			for key := range ordered.order {
				term := &ordered.order[key]
				r.resetEvalArena()
				temporaryCharge := int64(0)
				if err := r.evalNodes(
					result, row, int(term.start), int(term.end), &r.evalArena,
					&exec.Workspace.aggregateBudget, &frame.intermediate, &temporaryCharge,
					options.Cancel,
				); err != nil {
					frame.intermediate.release(temporaryCharge)
					return Cursor{}, err
				}
				value := r.values[term.root].value
				ownedBytes := scalarOwnedBytes(value)
				if err := frame.intermediate.reserve("scalar ORDER BY values", ownedBytes); err != nil {
					frame.intermediate.release(temporaryCharge)
					return Cursor{}, err
				}
				orderCharge = saturatedBytes(orderCharge, ownedBytes)
				ordered.values = append(ordered.values, ownScalar(value, &ordered.arena))
				frame.intermediate.release(temporaryCharge)
			}
		}
		ordered.rows = append(ordered.rows, statementScalarOrderRow{
			input: row, keyBase: keyBase,
		})
	}

	if err := cancellationCheckpoint(options.Cancel, len(ordered.rows)); err != nil {
		return Cursor{}, err
	}
	if len(ordered.order) != 0 && !ranked {
		// OFFSET+LIMIT bounds the survivors the output reads, so a
		// bounded selection replaces the full sort whenever it covers
		// fewer rows. Stability carries over exactly (sequence
		// tiebreak), and downstream slices rows[first:last] unchanged.
		k := 0
		if s.hasLimit {
			if k = s.offset + s.limit; k < 0 || k >= len(ordered.rows) {
				k = 0
			}
		}
		if k > 0 {
			heapBytes := saturatedProduct(int64(k), scalarOrderEntryBytes)
			if err := frame.intermediate.reserve("scalar ORDER BY top-K heap", heapBytes); err != nil {
				return Cursor{}, err
			}
			orderCharge = saturatedBytes(orderCharge, heapBytes)
			if err := ordered.topK(options.Cancel, k); err != nil {
				return Cursor{}, err
			}
		} else {
			sortScratchBytes := saturatedProduct(
				int64(len(ordered.rows)), scalarOrderRowBytes,
			)
			if err := frame.intermediate.reserve("scalar ORDER BY sort workspace", sortScratchBytes); err != nil {
				return Cursor{}, err
			}
			if err := ordered.sort(options.Cancel); err != nil {
				frame.intermediate.release(sortScratchBytes)
				return Cursor{}, err
			}
			frame.intermediate.release(sortScratchBytes)
		}
	}
	if err := cancellationCheckpoint(options.Cancel, len(ordered.rows)+1); err != nil {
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
	orderCharge = saturatedBytes(orderCharge, cellBytes)
	ordered.cells = resize(ordered.cells, cellCount)

	rowLimit, byteLimit, err := normalizeResultBudget(options)
	if err != nil {
		return Cursor{}, err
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
		return Cursor{}, err
	}
	result.resultBytesUsed = required

	r.resultArena.reset()
	for outRow := range selected {
		if err := cancellationCheckpoint(options.Cancel, outRow); err != nil {
			return Cursor{}, err
		}
		r.resetEvalArena()
		outputCharge := int64(0)
		if err := r.evalNodes(
			result, selected[outRow].input, r.predicateNodes, ordered.projectionEnd,
			&r.evalArena, &exec.Workspace.aggregateBudget, &frame.intermediate,
			&outputCharge, options.Cancel,
		); err != nil {
			frame.intermediate.release(outputCharge)
			return Cursor{}, err
		}
		r.outputValues = resize(r.outputValues, len(r.outputs))
		for output, root := range r.outputs {
			r.outputValues[output] = r.values[root]
		}
		base := outRow * len(r.outputs)
		for column := range r.outputs {
			cell := r.resultCell(r.outputValues[column], &r.resultArena)
			if err := result.admitResultCell(cell); err != nil {
				frame.intermediate.release(outputCharge)
				return Cursor{}, err
			}
			ordered.cells[base+column] = cell
		}
		frame.intermediate.release(outputCharge)
	}

	columns := max(len(r.outputs), len(result.Columns))
	if cap(result.Columns) < columns {
		result.Columns = append(result.Columns, make([]ResultColumn, columns-len(result.Columns))...)
	} else {
		result.Columns = result.Columns[:columns]
	}
	operations := 0
	for column := range r.outputs {
		cells := resize(result.Columns[column].Cells, rows)
		for row := 0; row < rows; row++ {
			if err := cancellationCheckpoint(options.Cancel, operations); err != nil {
				return Cursor{}, err
			}
			operations++
			cells[row] = ordered.cells[row*len(r.outputs)+column]
		}
		result.Columns[column].Cells = cells
		result.Columns[column].Header = s.names[column]
	}
	if err := cancellationError(options.Cancel); err != nil {
		return Cursor{}, err
	}
	for column := len(r.outputs); column < len(result.Columns); column++ {
		cells := result.Columns[column].Cells
		for row := range cells {
			if err := cancellationCheckpoint(options.Cancel, operations); err != nil {
				return Cursor{}, err
			}
			operations++
			cells[row] = Cell{}
		}
		result.Columns[column] = ResultColumn{Cells: cells[:0]}
	}
	if err := cancellationError(options.Cancel); err != nil {
		return Cursor{}, err
	}
	result.Columns = result.Columns[:len(r.outputs)]
	result.RowCount = rows
	return Cursor{st: s, res: result, cur: -1, left: -1}, nil
}

func (r *statementScalar) publishEmptyOrdered(
	s *Statement,
	result *Result,
	options ExecOptions,
	intermediateResource string,
	frame *statementFrame,
) (Cursor, error) {
	if err := cancellationError(options.Cancel); err != nil {
		return Cursor{}, err
	}
	rowLimit, byteLimit, err := normalizeResultBudget(options)
	if err != nil {
		return Cursor{}, err
	}
	if intermediateResource != "" {
		rowLimit = -1
		byteLimit = frame.intermediate.remaining()
	}
	result.resultRowsLimit = rowLimit
	result.resultBytesLimit = byteLimit
	result.resultBytesUsed = 0
	required, err := result.checkResultBudget(len(r.outputs), 0, 0)
	if err != nil {
		return Cursor{}, err
	}
	result.resultBytesUsed = required
	columns := max(len(r.outputs), len(result.Columns))
	if cap(result.Columns) < columns {
		result.Columns = append(result.Columns, make([]ResultColumn, columns-len(result.Columns))...)
	} else {
		result.Columns = result.Columns[:columns]
	}
	operations := 0
	for column := range result.Columns {
		cells := result.Columns[column].Cells
		for row := range cells {
			if err := cancellationCheckpoint(options.Cancel, operations); err != nil {
				return Cursor{}, err
			}
			operations++
			cells[row] = Cell{}
		}
		result.Columns[column] = ResultColumn{Cells: cells[:0]}
		if column < len(r.outputs) {
			result.Columns[column].Header = s.names[column]
		}
	}
	if err := cancellationError(options.Cancel); err != nil {
		return Cursor{}, err
	}
	result.Columns = result.Columns[:len(r.outputs)]
	result.RowCount = 0
	return Cursor{st: s, res: result, cur: -1, left: -1}, nil
}

func (o *statementScalarOrdered) compare(left, right statementScalarOrderRow) int {
	for key := range o.order {
		cmp := compareOrderedScalar(
			o.values[left.keyBase+key],
			o.values[right.keyBase+key],
			sqlOrderDirection(o.order[key].desc, o.order[key].nulls),
		)
		if cmp != 0 {
			return cmp
		}
	}
	return 0
}

// sortOrderRows is a stable bottom-up merge sort with cancellation checks in
// both the comparison and copy portions of every pass. The standard-library
// stable sorter has no error/cancellation channel, which could otherwise make
// an armed request wait through O(n log n) scalar comparisons.
func (o *statementScalarOrdered) sort(cancel *CancelFlag) error {
	rows := len(o.rows)
	if rows < 2 {
		return cancellationCheckpoint(cancel, 0)
	}
	o.scratch = resize(o.scratch, rows)
	source, target := o.rows, o.scratch
	operations := 0
	for width := 1; width < rows; {
		for low := 0; low < rows; low += 2 * width {
			middle := min(low+width, rows)
			high := min(low+2*width, rows)
			left, right, write := low, middle, low
			for left < middle && right < high {
				if err := cancellationCheckpoint(cancel, operations); err != nil {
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
			for left < middle {
				if err := cancellationCheckpoint(cancel, operations); err != nil {
					return err
				}
				operations++
				target[write] = source[left]
				left, write = left+1, write+1
			}
			for right < high {
				if err := cancellationCheckpoint(cancel, operations); err != nil {
					return err
				}
				operations++
				target[write] = source[right]
				right, write = right+1, write+1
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
			if err := cancellationCheckpoint(cancel, operations+i); err != nil {
				return err
			}
			o.rows[i] = source[i]
		}
	}
	return nil
}

// orderLess is the stable sort's total order: keys first, original
// position on ties (positions are unique, so the order is total).
func (o *statementScalarOrdered) orderLess(a, b scalarOrderEntry) bool {
	if c := o.compare(a.row, b.row); c != 0 {
		return c < 0
	}
	return a.seq < b.seq
}

// topK leaves the k best rows ordered in o.rows[:k]: a worst-first heap
// over (keys, sequence) selects them at O(n log k) comparisons, then
// heapsort orders the winners. The result equals the stable sort's
// length-k prefix exactly. Requires 0 < k < len(o.rows); the heap
// staging persists for reuse like the sort scratch.
func (o *statementScalarOrdered) topK(cancel *CancelFlag, k int) error {
	h := o.heap[:0]
	for i, row := range o.rows {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return err
		}
		e := scalarOrderEntry{row: row, seq: i}
		if len(h) < k {
			h = append(h, e)
			up := len(h) - 1
			for up > 0 {
				parent := (up - 1) / 2
				if !o.orderLess(h[parent], h[up]) {
					break
				}
				h[up], h[parent] = h[parent], h[up]
				up = parent
			}
			continue
		}
		if o.orderLess(e, h[0]) {
			h[0] = e
			o.siftDown(h, 0)
		}
	}
	o.heap = h
	for end := len(h) - 1; end > 0; end-- {
		if err := cancellationCheckpoint(cancel, end); err != nil {
			return err
		}
		h[0], h[end] = h[end], h[0]
		o.siftDown(h[:end], 0)
	}
	for i, e := range h {
		o.rows[i] = e.row
	}
	return nil
}

// siftDown restores the worst-first heap below down.
func (o *statementScalarOrdered) siftDown(h []scalarOrderEntry, down int) {
	for {
		left := 2*down + 1
		if left >= len(h) {
			break
		}
		worst := left
		if right := left + 1; right < len(h) && o.orderLess(h[left], h[right]) {
			worst = right
		}
		if !o.orderLess(h[down], h[worst]) {
			break
		}
		h[down], h[worst] = h[worst], h[down]
		down = worst
	}
}

func scalarOwnedBytes(value scalar) int64 {
	switch value.kind {
	case kindNumber:
		if len(value.num) == 0 && value.isInt {
			return 0
		}
		return int64(len(value.num))
	case kindString:
		return int64(len(value.sval))
	case kindContainer:
		return int64(len(value.raw))
	default:
		return 0
	}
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
