package query

import (
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

type statementDistinctOn struct {
	pageOrder    *plan
	input        *Statement
	ordered      bool
	visibleCount int
	onColIndices []int
	onColSem     []semanticOrder

	// Reusable per-statement execution workspaces, cleared between runs and
	// released by Statement.Release.
	frame      statementFrame
	inExec     Exec
	seen       extKeyTable
	keyScratch []byte
	valArena   []byte
}

func (d *statementDistinctOn) release() {
	if d == nil {
		return
	}
	if d.input != nil {
		d.input.Release()
		d.input = nil
	}
	d.inExec.Release()
	d.seen.release()
	d.keyScratch = nil
	d.valArena = nil
}

func prepareDistinctOnStatement(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	ctes *statementCTEs,
	argBase int,
	correlation *lateralPrepareFrame,
	parameterTypes []ParameterType,
	tableColumns *tableBatchColumnIndex,
) (*Statement, error) {
	distinctOn := tree.DistinctOnExprs()
	inputTree := *tree
	inputTree.Extensions = nil
	inputTree.Distinct = false
	inputTree.Limit = nil
	inputTree.Offset = nil
	inputTree.Columns = append([]sqlast.ResultColumn(nil), tree.Columns...)
	if tree.Extensions != nil && (len(tree.Extensions.GroupByScalars) != 0 ||
		tree.Extensions.AsOf != nil || len(tree.Extensions.LockTables) != 0) {
		ext := *tree.Extensions
		ext.DistinctOn = nil
		inputTree.Extensions = &ext
	}

	visibleCount := len(tree.Columns)
	var onIndices []int
	if tree.Distinct {
		onIndices = make([]int, visibleCount)
		for i := range onIndices {
			onIndices[i] = i
		}
	} else {
		onIndices = make([]int, len(distinctOn))
	}
	for i, key := range distinctOn {
		found := -1
		for ci := range tree.Columns {
			c := &tree.Columns[ci]
			if c.Agg != sqlast.AggNone || c.Window != nil {
				continue
			}
			if key.Kind == sqlast.ScalarPath && key.Path != nil {
				if c.Scalar == nil && c.Path != nil && c.Path.Spec() == key.Path.Spec() &&
					c.Path.Source == key.Path.Source {
					found = ci
					break
				}
				continue
			}
			if c.Scalar != nil && sqlast.SameScalarExpr(c.Scalar, key) {
				found = ci
				break
			}
		}
		if found >= 0 {
			onIndices[i] = found
			continue
		}
		onIndices[i] = len(inputTree.Columns)
		hidden := sqlast.ResultColumn{Pos: key.Pos}
		if key.Kind == sqlast.ScalarPath && key.Path != nil {
			hidden.Path = key.Path
		} else {
			hidden.Scalar = key
		}
		inputTree.Columns = append(inputTree.Columns, hidden)
	}

	inputStmt, err := prepareTreeInCorrelationContext(
		src, &inputTree, subqueryLimit, ctes, argBase, correlation, parameterTypes,
		unknownOutputPrepareMode{tableColumns: tableColumns},
	)
	if err != nil {
		return nil, err
	}

	colSem := func(c *sqlast.ResultColumn) semanticOrder {
		if c.Scalar != nil {
			return semanticOrderOf(sqlast.ScalarType(c.Scalar))
		}
		if c.Path != nil {
			return semanticOrderOf(c.Path.Type)
		}
		return semanticDefault
	}
	onColSem := make([]semanticOrder, len(onIndices))
	for i, ci := range onIndices {
		if ci < len(inputTree.Columns) {
			onColSem[i] = colSem(&inputTree.Columns[ci])
		}
	}
	ordered := len(distinctOn) != 0 && len(tree.OrderBy) != 0
	for _, sem := range onColSem {
		ordered = ordered && sem == semanticDefault
	}
	visNames := append([]string(nil), inputStmt.Columns()[:visibleCount]...)
	d := &statementDistinctOn{
		input:        inputStmt,
		ordered:      ordered,
		visibleCount: visibleCount,
		onColIndices: onIndices,
		onColSem:     onColSem,
	}
	if tree.Distinct && len(tree.OrderBy) != 0 {
		d.pageOrder = new(plan)
		for _, o := range tree.OrderBy {
			if o.Output < 1 || o.Output > visibleCount {
				d.pageOrder = nil
				break
			}
			d.pageOrder.order = append(d.pageOrder.order, planOrder{
				slot: o.Output - 1,
				dir:  sqlOrderDirection(o.Desc, o.Nulls),
				sem:  colSem(&tree.Columns[o.Output-1]),
			})
		}
	}
	return &Statement{
		text:            src,
		tree:            tree,
		params:          tree.Params,
		paramBase:       argBase,
		names:           visNames,
		outputs:         visibleCount,
		requiresCatalog: inputStmt.RequiresCatalog(),
		correlation:     inputStmt.correlation,
		distinctOn:      d,
	}, nil
}

func (d *statementDistinctOn) resetWorkingSlabs() {
	d.seen.reset()
	d.keyScratch = resetOrDropSlice(d.keyScratch, 1)
	d.valArena = resetOrDropSlice(d.valArena, 1)
}

func (s *Statement) runDistinctOnInto(e *Exec, src Source, args []any) (Cursor, error) {
	d := s.distinctOn
	d.input.discardRelations()
	if err := d.frame.begin(e.Options); err != nil {
		return Cursor{}, err
	}
	d.frame.args = args
	defer func() { d.frame.args = nil }()
	cur, _, err := s.runDistinctOnIntoFrame(e, src, args, &d.frame, false, nil, true)
	return cur, err
}

func (s *Statement) runDistinctOnIntoFrame(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	correlations []scalar,
	bindPlan bool,
) (result Cursor, retained int64, err error) {
	d := s.distinctOn
	resRows, resBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}
	cancel := e.Options.Cancel
	if err := cancel.err(); err != nil {
		return Cursor{}, 0, err
	}

	window, err := s.BindPageWindow(args)
	if err != nil {
		return Cursor{}, 0, err
	}

	budget := &frame.intermediate
	inByteLimit := budget.remaining()
	if inByteLimit == 0 {
		return Cursor{}, 0, &IntermediateBudgetError{
			Resource: "DISTINCT ON input",
			Bytes:    saturatedBytes(budget.used, 1),
			Limit:    budget.limit,
		}
	}

	// A direct projection already owns its materialized columns for the
	// lifetime of e. A nested input can borrow statement-owned relations
	// which we must release before returning the outer cursor.
	in := e
	if d.input.nested != nil || d.input.extAgg != nil || d.input.distinctOn != nil || len(correlations) != 0 {
		in = &d.inExec
		in.Options = e.Options
	}
	out := &e.Result
	var charged int64
	defer func() {
		if in != e {
			in.ClearBorrowedViews()
			in.Options = ExecOptions{}
		}
		d.input.releaseRelations(frame)
		budget.release(charged)
		d.resetWorkingSlabs()
		if err != nil {
			e.clearBorrowedViews()
		} else if rootIntermediate {
			retained = saturatedBytes(budget.used, out.resultBytesUsed)
		}
	}()

	opts := e.Options
	cursor, err := d.input.runIntoFrameMode(
		in, src, args, frame, "DISTINCT ON input", correlations, bindPlan,
	)
	e.Options = opts
	e.Stats = in.Stats
	if err != nil {
		var resErr *ResultBudgetError
		if inByteLimit > 0 && errorsAsResultBudget(err, &resErr, inByteLimit) {
			err = &IntermediateBudgetError{
				Resource: "DISTINCT ON input",
				Bytes:    saturatedBytes(budget.used, resErr.Bytes),
				Limit:    budget.limit,
			}
		}
		return Cursor{}, 0, err
	}
	if err := budget.reserveExt(&charged, "DISTINCT ON input", cursor.res.RetainedBytes()); err != nil {
		return Cursor{}, 0, err
	}

	if in == e {
		// Input and output occupy the same storage. Keep file data and
		// column pins alive, and charge the full input only once.
		out.resultRowsLimit, out.resultBytesLimit = resRows, resBytes
		out.tinScores, out.tinScoresActive, out.tinSkipOffset = out.tinScores[:0], false, 0
	} else {
		out.beginResultBudget(resRows, resBytes)
		// The input runs in its own Exec. Detached winners can use the
		// caller's projection arena until its next execution.
		e.Workspace.lateText = resetOrDropSlice(e.Workspace.lateText, 1)
		if rootIntermediate {
			out.beginRootIntermediate(budget, 0)
			defer out.endRootIntermediate()
		}
		out.prepareNamedColumns(s.names, 0)
	}

	rows, err := d.reduce(e, cursor, window, budget, &charged, cancel)
	if err != nil {
		return Cursor{}, 0, err
	}
	if in == e {
		out.truncateRows(rows)
		for i := d.visibleCount; i < len(out.Columns); i++ {
			// Keep the capacity for the next projection, never the hidden values.
			cells := out.Columns[i].Cells
			clear(cells)
			out.Columns[i] = ResultColumn{Cells: cells[:0]}
		}
		out.Columns = out.Columns[:d.visibleCount]
		for i := range out.Columns {
			out.Columns[i].Header = s.names[i]
		}
	}
	out.RowCount = rows
	result, err = NewResultCursor(out)
	if err != nil {
		return Cursor{}, 0, err
	}
	result.st = s
	return result, 0, nil
}

// reduce writes only at or behind the current input position. When the input
// belongs to a child executor, detach each winner before releasing the child.
func (d *statementDistinctOn) reduce(
	e *Exec, cursor Cursor, window PageWindow,
	budget *intermediateBudget, charged *int64, cancel *CancelFlag,
) (int, error) {
	out := &e.Result
	ordered := false
	if d.ordered && cursor.res != nil && cursor.skip == 0 && cursor.left < 0 && !d.input.having.active {
		var err error
		ordered, err = d.compactRuns(cursor.res, cancel, window.PageSize(cursor.res.RowCount))
		if err != nil {
			return 0, err
		}
	}
	rows := 0
	var payload int64
	for !window.bounded || rows < window.left {
		ok, err := cursor.NextWithCancel(cancel)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		if !ordered {
			inserted, err := d.insertKey(&cursor, budget, charged)
			if err != nil {
				return 0, err
			}
			if !inserted {
				continue
			}
		}
		if window.skip > 0 {
			window.skip--
			continue
		}
		for i := range d.visibleCount {
			payload = saturatedBytes(payload, resultCellPayloadBytes(cursor.Cell(i)))
		}
		out.resultBytesUsed, err = out.checkResultBudget(d.visibleCount, rows+1, payload)
		if err != nil {
			return 0, err
		}
		if cursor.res != out {
			for i := range d.visibleCount {
				col := &out.Columns[i]
				cell, arena := ownResultCellInto(e.Workspace.lateText, cursor.Cell(i))
				e.Workspace.lateText = arena
				col.Cells = append(col.Cells, cell)
			}
		} else if rows != cursor.Row() {
			for i := range d.visibleCount {
				out.Columns[i].Cells[rows] = cursor.Cell(i)
			}
		}
		rows++
	}
	if rows == 0 {
		if err := out.admitResultShape(d.visibleCount, 0); err != nil {
			return 0, err
		}
	}
	return rows, nil
}

func (d *statementDistinctOn) insertKey(cursor *Cursor, budget *intermediateBudget, charged *int64) (bool, error) {
	const resource = "DISTINCT ON key table"
	if len(d.onColIndices) == 1 && d.onColSem[0] == semanticDefault {
		_, inserted, err := d.seen.findOrInsertSingleCell(cursor.Cell(d.onColIndices[0]), &d.keyScratch, budget, charged, resource)
		return inserted, err
	}
	kb := d.keyScratch[:0]
	for i, idx := range d.onColIndices {
		kb = appendExtKeyCellSemantic(kb, d.onColSem[i], cursor.Cell(idx), &d.valArena)
	}
	d.keyScratch = kb
	_, inserted, err := d.seen.findOrInsert(kb, budget, charged, resource)
	return inserted, err
}

// selectNeedsOutputDistinct reports a SELECT DISTINCT that the parser did not
// lower to GROUP BY: DISTINCT over computed outputs, or over the output rows
// of a query that groups by its own GROUP BY. Both deduplicate the evaluated
// output rows, after grouping, aggregation and HAVING.
func selectNeedsOutputDistinct(tree *sqlast.SelectStmt) bool {
	if !tree.Distinct || tree.DistinctGrouped || tree.Set != nil || selectHasWindows(tree) {
		return false
	}
	return selectHasScalar(tree) || len(tree.GroupBy) != 0 || len(tree.GroupByScalarExprs()) != 0
}
