package query

import (
	"fmt"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
)

type statementDistinctOn struct {
	pageOrder     *plan
	input         *Statement
	visibleCount  int
	onColIndices  []int
	limitOperand  *sqlast.Operand
	offsetOperand *sqlast.Operand

	// Reusable per-statement execution workspaces, cleared between runs and
	// released by Statement.Release.
	frame      statementFrame
	inExec     Exec
	seen       extKeyTable
	keyScratch []byte
	valArena   []byte
	result     Result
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
	d.result.Release()
}

func prepareDistinctOnStatement(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	ctes *statementCTEs,
	argBase int,
	correlation *lateralPrepareFrame,
	parameterTypes []ParameterType,
	tableColumns ...map[string][]string,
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

	var mode unknownOutputPrepareMode
	if len(tableColumns) != 0 && tableColumns[0] != nil {
		mode = unknownOutputPrepareMode{relationJoin: true, tableColumns: tableColumns[0]}
	}
	inputStmt, err := prepareTreeInCorrelationContext(
		src, &inputTree, subqueryLimit, ctes, argBase, correlation, parameterTypes, mode,
	)
	if err != nil {
		return nil, err
	}

	visNames := append([]string(nil), inputStmt.Columns()[:visibleCount]...)
	d := &statementDistinctOn{
		input:         inputStmt,
		visibleCount:  visibleCount,
		onColIndices:  onIndices,
		limitOperand:  tree.Limit,
		offsetOperand: tree.Offset,
	}
	if tree.Distinct && len(tree.OrderBy) != 0 {
		d.pageOrder = new(plan)
		for _, o := range tree.OrderBy {
			if o.Output < 1 || o.Output > visibleCount {
				d.pageOrder = nil
				break
			}
			d.pageOrder.order = append(d.pageOrder.order, planOrder{slot: o.Output - 1, dir: sqlOrderDirection(o.Desc, o.Nulls)})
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
}

func (d *statementDistinctOn) resetExecution(names []string) {
	d.resetWorkingSlabs()
	out := &d.result
	if len(out.Columns) != d.visibleCount {
		out.Columns = make([]ResultColumn, d.visibleCount)
		for i := range d.visibleCount {
			out.Columns[i].Header = names[i]
		}
	} else {
		for i := range out.Columns {
			out.Columns[i].Cells = clearOrDropSlice(out.Columns[i].Cells, resultCellBytes)
			out.Columns[i].Header = names[i]
		}
	}
	out.RowCount = 0
	out.resultBytesUsed = 0
	d.valArena = resetOrDropSlice(d.valArena, 1)
}

func (s *Statement) runDistinctOnInto(e *Exec, src Source, args []any) (Cursor, error) {
	d := s.distinctOn
	d.input.discardRelations()
	if err := d.frame.begin(e.Options); err != nil {
		d.resetExecution(s.names)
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
) (Cursor, int64, error) {
	d := s.distinctOn
	d.resetExecution(s.names)
	resRows, resBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}
	cancel := e.Options.Cancel
	if err := cancellationError(cancel); err != nil {
		return Cursor{}, 0, err
	}

	budget := &frame.intermediate
	var charged int64
	var inputCharged int64
	releaseAll := func() {
		clearExecBorrowedViews(&d.inExec)
		d.input.releaseRelations(frame)
		if inputCharged > 0 {
			budget.release(inputCharged)
			inputCharged = 0
		}
		if charged > 0 {
			budget.release(charged)
			charged = 0
		}
		d.resetExecution(s.names)
	}

	offset, err := evalRowBoundOperand(d.offsetOperand, args)
	if err != nil {
		return Cursor{}, 0, err
	}
	hasLimit := d.limitOperand != nil
	limit, err := evalRowBoundOperand(d.limitOperand, args)
	if err != nil {
		return Cursor{}, 0, err
	}

	d.inExec.Options = e.Options
	d.inExec.Options.ResultRows = -1
	inByteLimit := budget.remaining()
	if inByteLimit == 0 {
		return Cursor{}, 0, &IntermediateBudgetError{
			Resource: "DISTINCT ON input",
			Bytes:    saturatedBytes(budget.used, 1),
			Limit:    budget.limit,
		}
	}
	if inByteLimit > 0 {
		d.inExec.Options.ResultBytes = inByteLimit
	} else {
		d.inExec.Options.ResultBytes = -1
	}

	cursor, err := d.input.runIntoFrameMode(
		&d.inExec, src, args, frame, "DISTINCT ON input",
		correlations, bindPlan,
	)
	e.Stats = d.inExec.Stats
	if err != nil {
		var resErr *ResultBudgetError
		if inByteLimit > 0 && errorsAsResultBudget(err, &resErr, inByteLimit) {
			err = &IntermediateBudgetError{
				Resource: "DISTINCT ON input",
				Bytes:    saturatedBytes(budget.used, resErr.Bytes),
				Limit:    budget.limit,
			}
		}
		releaseAll()
		return Cursor{}, 0, err
	}
	if d.inExec.Result.resultBytesUsed > 0 {
		if err := budget.reserve("DISTINCT ON input", d.inExec.Result.resultBytesUsed); err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		inputCharged = d.inExec.Result.resultBytesUsed
	}

	out := &d.result
	out.node.bind(e.Options.Memory)
	out.beginResultBudget(resRows, resBytes)
	if rootIntermediate {
		out.beginRootIntermediate(budget, 0)
		defer out.endRootIntermediate()
	}

	singleKey := len(d.onColIndices) == 1
	skipped := 0
	rowCount := 0
	var resultPayload int64
	for {
		ok, err := cursor.NextWithCancel(cancel)
		if err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		if !ok {
			break
		}
		var inserted bool
		if singleKey {
			_, inserted, err = d.seen.findOrInsertSingleCell(
				cursor.Cell(d.onColIndices[0]), &d.keyScratch,
				budget, &charged, "DISTINCT ON key table",
			)
		} else {
			kb := d.keyScratch[:0]
			for _, idx := range d.onColIndices {
				kb = appendExtKeyCell(kb, cursor.Cell(idx))
			}
			d.keyScratch = kb
			_, inserted, err = d.seen.findOrInsert(
				kb, budget, &charged, "DISTINCT ON key table",
			)
		}
		if err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		if !inserted {
			continue
		}
		if skipped < offset {
			skipped++
			continue
		}
		if hasLimit && rowCount >= limit {
			break
		}
		nextPayload := resultPayload
		for i := range d.visibleCount {
			nextPayload = saturatedBytes(nextPayload, resultCellPayloadBytes(cursor.Cell(i)))
		}
		required, err := out.checkResultBudget(d.visibleCount, rowCount+1, nextPayload)
		if err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		out.resultBytesUsed = required
		resultPayload = nextPayload
		for i := range d.visibleCount {
			var detached Cell
			detached, d.valArena = ownResultCellInto(d.valArena, cursor.Cell(i))
			out.Columns[i].Cells = append(out.Columns[i].Cells, detached)
		}
		rowCount++
	}

	clearExecBorrowedViews(&d.inExec)
	d.input.releaseRelations(frame)
	if inputCharged > 0 {
		budget.release(inputCharged)
		inputCharged = 0
	}
	d.resetWorkingSlabs()
	if charged > 0 {
		budget.release(charged)
		charged = 0
	}

	out.RowCount = rowCount
	cur, err := NewResultCursor(out)
	if err != nil {
		d.resetExecution(s.names)
		return Cursor{}, 0, err
	}
	retained := int64(0)
	if rootIntermediate {
		retained = saturatedBytes(budget.used, out.resultBytesUsed)
	}
	return cur, retained, nil
}

func evalRowBoundOperand(op *sqlast.Operand, args []any) (int, error) {
	if op == nil {
		return 0, nil
	}
	switch op.Kind {
	case sqlast.OperandNumber:
		n, err := strconv.Atoi(op.Text)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("query: invalid row count %q", op.Text)
		}
		return n, nil
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, fmt.Errorf("query: missing parameter %d", op.Ordinal)
		}
		switch v := args[op.Ordinal].(type) {
		case int:
			if v < 0 {
				return 0, fmt.Errorf("query: invalid row count %d", v)
			}
			return v, nil
		case int64:
			if v < 0 {
				return 0, fmt.Errorf("query: invalid row count %d", v)
			}
			return int(v), nil
		case *int64:
			if v != nil {
				if *v < 0 {
					return 0, fmt.Errorf("query: invalid row count %d", *v)
				}
				return int(*v), nil
			}
			return 0, fmt.Errorf("query: invalid row count parameter type %T", v)
		case Number:
			n, err := strconv.Atoi(string(v))
			if err != nil || n < 0 {
				return 0, fmt.Errorf("query: invalid row count parameter %q", v)
			}
			return n, nil
		default:
			return 0, fmt.Errorf("query: invalid row count parameter type %T", v)
		}
	default:
		return 0, fmt.Errorf("query: unsupported row count operand")
	}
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
