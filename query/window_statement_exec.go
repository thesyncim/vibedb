package query

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/filterterm"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func (w *statementWindow) bind(owner *Statement, args []any) error {
	for i := range w.stages {
		stage := &w.stages[i]
		for j, expr := range stage.exprs {
			function := &stage.plan.functions[j]
			function.offset = 0
			function.buckets = 0
			function.nth = 0
			function.frame = windowRowsFrame{}
			function.defaultVal = scalar{}
			function.hasDefault = false
			switch expr.Kind {
			case sqlast.WindowNTile:
				buckets, err := owner.positiveWindowCount(
					expr.Buckets, args, "NTILE bucket count",
				)
				if err != nil {
					return err
				}
				function.buckets = buckets
			case sqlast.WindowNthValue:
				nth, err := owner.positiveWindowCount(
					expr.Nth, args, "NTH_VALUE position",
				)
				if err != nil {
					return err
				}
				function.nth = nth
			case sqlast.WindowLag, sqlast.WindowLead:
				offset := 1
				if expr.HasOffset {
					var err error
					offset, err = owner.windowCount(expr.Offset, args, expr.Kind.String()+" offset")
					if err != nil {
						return err
					}
				}
				function.offset = offset
				if expr.HasDefault {
					function.hasDefault = true
					if expr.DefaultNull {
						function.defaultVal = scalar{kind: kindNull}
					} else {
						value, known, err := owner.operand(expr.Default, args)
						if err != nil {
							return err
						}
						if !known {
							function.defaultVal = scalar{kind: kindNull}
						} else {
							literal, err := owner.c.makeLiteral(value)
							if err != nil {
								return err
							}
							function.defaultVal = classifyLiteral(literal)
						}
					}
				}
			}
			if !sqlWindowFunctionUsesFrame(expr.Kind) {
				continue
			}
			if !expr.Spec.Frame.Explicit {
				function.frame.unit = windowFrameRows
				function.frame.start = windowFrameBound{kind: windowUnboundedPreceding}
				if len(expr.Spec.OrderBy) == 0 {
					function.frame.end = windowFrameBound{kind: windowUnboundedFollowing}
				} else {
					// SQL's ordered default is RANGE UNBOUNDED PRECEDING TO
					// CURRENT ROW. With no numeric RANGE offset, peer GROUPS
					// is exactly equivalent and includes every tie.
					function.frame.unit = windowFrameGroups
					function.frame.end = windowFrameBound{kind: windowCurrentRow}
				}
				continue
			}
			frame, err := owner.lowerWindowFrame(
				expr.Spec.Frame, args, len(expr.Spec.OrderBy),
			)
			if err != nil {
				return err
			}
			function.frame = frame
		}
	}
	return nil
}

func (s *Statement) positiveWindowCount(
	operand sqlast.Operand,
	args []any,
	clause string,
) (int, error) {
	count, err := rowCount(&operand, args, clause)
	if err != nil {
		return 0, &WindowArgumentError{Clause: clause, Cause: err}
	}
	if count != 0 {
		return count, nil
	}
	if s.prepareMode {
		// Prepare binds neutral zero stand-ins to placeholders. Preserve early
		// shape validation without turning the stand-in into a false value error;
		// every real execution is checked again before the kernel runs.
		return 1, nil
	}
	return 0, &WindowArgumentError{Clause: clause}
}

func (s *Statement) lowerWindowFrame(
	frame sqlast.WindowFrame,
	args []any,
	orderKeys int,
) (windowRowsFrame, error) {
	start, err := s.lowerWindowBound(frame.Unit, frame.Start, args)
	if err != nil {
		return windowRowsFrame{}, err
	}
	end, err := s.lowerWindowBound(frame.Unit, frame.End, args)
	if err != nil {
		return windowRowsFrame{}, err
	}
	physical := windowRowsFrame{start: start, end: end}
	switch frame.Unit {
	case sqlast.WindowFrameRows:
		physical.unit = windowFrameRows
	case sqlast.WindowFrameGroups:
		physical.unit = windowFrameGroups
	case sqlast.WindowFrameRange:
		physical.unit = windowFrameRange
	default:
		return windowRowsFrame{}, fmt.Errorf(
			"query: unsupported SQL window frame unit %d at byte %d",
			frame.Unit, frame.Pos,
		)
	}
	switch frame.Exclusion {
	case sqlast.WindowExcludeNoOthers:
		physical.exclusion = windowExcludeNoOthers
	case sqlast.WindowExcludeCurrentRow:
		physical.exclusion = windowExcludeCurrentRow
	case sqlast.WindowExcludeGroup:
		physical.exclusion = windowExcludeGroup
	case sqlast.WindowExcludeTies:
		physical.exclusion = windowExcludeTies
	default:
		return windowRowsFrame{}, fmt.Errorf(
			"query: unsupported SQL window frame exclusion %d at byte %d",
			frame.Exclusion, frame.ExclusionPos,
		)
	}
	if err := validateWindowFrame(physical, orderKeys); err != nil {
		unit := "ROWS"
		switch frame.Unit {
		case sqlast.WindowFrameGroups:
			unit = "GROUPS"
		case sqlast.WindowFrameRange:
			unit = "RANGE"
		}
		return windowRowsFrame{}, &WindowArgumentError{
			Clause: fmt.Sprintf("%s frame at byte %d", unit, frame.Pos),
			Cause:  err,
		}
	}
	return physical, nil
}

func (s *Statement) lowerWindowBound(
	unit sqlast.WindowFrameUnit,
	bound sqlast.WindowFrameBound,
	args []any,
) (windowFrameBound, error) {
	physical := windowFrameBound{}
	switch bound.Kind {
	case sqlast.WindowUnboundedPreceding:
		physical.kind = windowUnboundedPreceding
	case sqlast.WindowPreceding:
		physical.kind = windowPreceding
	case sqlast.WindowCurrentRow:
		physical.kind = windowCurrentRow
	case sqlast.WindowFollowing:
		physical.kind = windowFollowing
	case sqlast.WindowUnboundedFollowing:
		physical.kind = windowUnboundedFollowing
	default:
		return windowFrameBound{}, fmt.Errorf(
			"query: unsupported SQL window frame bound %d at byte %d",
			bound.Kind, bound.Pos,
		)
	}
	if bound.Kind != sqlast.WindowPreceding && bound.Kind != sqlast.WindowFollowing {
		return physical, nil
	}
	if unit == sqlast.WindowFrameRange {
		offset, err := s.windowRangeOffset(bound.Offset, args)
		if err != nil {
			return windowFrameBound{}, err
		}
		physical.rangeOffset = offset
		return physical, nil
	}
	offset, err := s.windowCount(bound.Offset, args, "window frame offset")
	if err != nil {
		return windowFrameBound{}, err
	}
	physical.offset = offset
	return physical, nil
}

func (s *Statement) windowRangeOffset(
	operand sqlast.Operand,
	args []any,
) (scalar, error) {
	value, known, err := s.operand(operand, args)
	if err != nil {
		return scalar{}, &WindowArgumentError{
			Clause: "RANGE frame offset", Cause: err,
		}
	}
	if !known {
		return scalar{}, &WindowArgumentError{
			Clause: "RANGE frame offset",
			Cause:  fmt.Errorf("query: RANGE frame offset must be an exact non-negative number"),
		}
	}
	literal, err := s.c.makeLiteral(value)
	if err != nil {
		return scalar{}, &WindowArgumentError{
			Clause: "RANGE frame offset", Cause: err,
		}
	}
	offset := classifyLiteral(literal)
	if offset.kind != kindNumber {
		return scalar{}, &WindowArgumentError{
			Clause: "RANGE frame offset",
			Cause:  fmt.Errorf("query: RANGE frame offset must be an exact non-negative number"),
		}
	}
	decimal := filterterm.ParseDecimal(offset.num)
	if decimal.Neg && !decimal.Zero {
		return scalar{}, &WindowArgumentError{
			Clause: "RANGE frame offset",
			Cause:  fmt.Errorf("query: RANGE frame offset must not be negative"),
		}
	}
	return offset, nil
}

func (s *Statement) windowCount(
	operand sqlast.Operand,
	args []any,
	clause string,
) (int, error) {
	count, err := rowCount(&operand, args, clause)
	if err != nil {
		return 0, &WindowArgumentError{Clause: clause, Cause: err}
	}
	return count, nil
}

func (w *statementWindow) run(
	owner *Statement,
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
	correlations []scalar,
	bindPlan bool,
) (Cursor, error) {
	w.releaseExecution(frame)
	if err := parent.Options.Cancel.err(); err != nil {
		return Cursor{}, err
	}
	// Bind before any stage runs. Window plans retain their prepared metadata,
	// so executing first would make a parameterized statement observe the
	// previous execution's offsets, frame bounds, bucket count, NTH position,
	// and default values.
	if bindPlan {
		if err := owner.bind(args); err != nil {
			return Cursor{}, err
		}
	}
	w.inputExec.Options = parent.Options
	var cursor Cursor
	var err error
	if len(correlations) != 0 {
		cursor, err = w.input.runIntoCorrelationFrame(
			&w.inputExec, src, args, frame, "window input result",
			correlations, bindPlan,
		)
	} else {
		cursor, err = w.input.runIntoFrame(
			&w.inputExec, src, args, frame, "window input result",
		)
	}
	if err != nil {
		w.releaseExecution(frame)
		return Cursor{}, err
	}
	resultBytes := w.inputExec.Result.resultBytesUsed
	if err := frame.intermediate.reserve("window input result", resultBytes); err != nil {
		w.releaseExecution(frame)
		return Cursor{}, err
	}
	charge, materializeErr := w.inputSpool.materialize(
		cursor, len(w.input.Columns()), frame, parent.Options.Cancel,
		"window input spool",
	)
	frame.intermediate.release(resultBytes)
	w.inputExec.clearBorrowedViews()
	w.input.releaseRelations(frame)
	if materializeErr != nil {
		w.releaseExecution(frame)
		return Cursor{}, materializeErr
	}
	w.activeBytes = charge

	for i := range w.stages {
		stage := &w.stages[i]
		if err = stage.validateRangeOrder(
			&w.inputSpool, parent.Options.Cancel,
		); err != nil {
			w.releaseExecution(frame)
			return Cursor{}, err
		}
		stage.active, err = stage.executor.execute(
			&w.inputSpool, &stage.plan, frame, parent.Options.Cancel,
		)
		if err != nil {
			w.releaseExecution(frame)
			return Cursor{}, err
		}
	}
	w.bindView()
	if intermediateResource != "" {
		remaining := frame.intermediate.remaining()
		if remaining == 0 {
			w.releaseExecution(frame)
			return Cursor{}, &IntermediateBudgetError{
				Resource: intermediateResource,
				Bytes:    saturatedBytes(frame.intermediate.used, 1),
				Limit:    frame.intermediate.limit,
			}
		}
		parent.Options.ResultBytes = remaining
	}
	inputStats := w.inputExec.Stats
	if err := owner.q.runInto(parent, w.view.source(), nil, nil); err != nil {
		parent.clearBorrowedViews()
		w.releaseExecution(frame)
		var resultErr *ResultBudgetError
		if intermediateResource != "" && errors.As(err, &resultErr) &&
			resultErr.ByteLimit == parent.Options.ResultBytes {
			return Cursor{}, &IntermediateBudgetError{
				Resource: intermediateResource,
				Bytes: saturatedBytes(
					frame.intermediate.used, resultErr.Bytes,
				),
				Limit: frame.intermediate.limit,
			}
		}
		return Cursor{}, err
	}
	parent.Stats = inputStats
	w.lastRows = uint64(w.inputSpool.rows)
	return owner.cursor(&parent.Result), nil
}

func windowFrameHasSQLRangeOffset(frame sqlast.WindowFrame) bool {
	return frame.Start.Kind == sqlast.WindowPreceding ||
		frame.Start.Kind == sqlast.WindowFollowing ||
		frame.End.Kind == sqlast.WindowPreceding ||
		frame.End.Kind == sqlast.WindowFollowing
}

func (s *statementWindowStage) validateRangeOrder(
	input *relationSpool,
	cancel *CancelFlag,
) error {
	if s == nil || !s.requiresNumericRange {
		return nil
	}
	if len(s.plan.order) != 1 {
		return &WindowArgumentError{
			Clause: "RANGE frame",
			Cause:  fmt.Errorf("query: a RANGE offset requires exactly one ORDER BY key"),
		}
	}
	column := s.plan.order[0].column
	if input == nil || column < 0 || column >= len(input.columns) {
		return &WindowArgumentError{
			Clause: "RANGE ORDER BY",
			Cause:  fmt.Errorf("query: RANGE ORDER BY has no input column"),
		}
	}
	for row := range input.columns[column].cells {
		if err := cancel.checkpoint(row); err != nil {
			return err
		}
		kind := input.kindAt(column, row)
		if kind != kindNull && kind != kindNumber {
			return &WindowArgumentError{
				Clause: "RANGE ORDER BY",
				Cause: fmt.Errorf(
					"query: RANGE ORDER BY row %d is not numeric", row,
				),
			}
		}
	}
	return cancel.err()
}

func (w *statementWindow) bindView() {
	w.viewColumns = w.viewColumns[:0]
	for i, c := range w.inputSpool.columns {
		w.viewColumns = append(w.viewColumns, spoolColumn{cells: c.cells, owner: w.inputSpool.colOwner(i)})
	}
	for s := range w.stages {
		res := &w.stages[s].executor.result
		for i, c := range res.columns {
			w.viewColumns = append(w.viewColumns, spoolColumn{cells: c.cells, owner: res.colOwner(i)})
		}
	}
	w.view.columns = w.viewColumns
	w.view.rows = w.inputSpool.rows
	w.view.clearData()
}

func (w *statementWindow) releaseExecution(frame *statementFrame) {
	if w == nil {
		return
	}
	w.inputExec.clearBorrowedViews()
	if w.input != nil {
		w.input.releaseRelations(frame)
	}
	w.inputSpool.reset()
	frame.intermediate.release(w.activeBytes)
	w.activeBytes = 0
	for i := range w.stages {
		stage := &w.stages[i]
		stage.executor.result.reset()
		frame.intermediate.release(stage.active)
		stage.active = 0
	}
	w.view.columns = nil
	w.view.rows = 0
	w.viewColumns = w.viewColumns[:0]
}

func (w *statementWindow) discardExecution() {
	if w == nil {
		return
	}
	w.inputExec.clearBorrowedViews()
	if w.input != nil {
		w.input.discardRelations()
	}
	w.inputSpool.reset()
	w.activeBytes = 0
	for i := range w.stages {
		w.stages[i].executor.result.reset()
		w.stages[i].active = 0
	}
	w.view.columns = nil
	w.view.rows = 0
	w.viewColumns = w.viewColumns[:0]
	w.lastRows = 0
}

func (w *statementWindow) release() {
	if w == nil {
		return
	}
	if w.idlePages != nil {
		w.idlePages.discard()
	}
	if w.input != nil {
		w.input.Release()
	}
	w.inputExec.Release()
	w.inputSpool.release()
	for i := range w.stages {
		w.stages[i].executor.release()
	}
	*w = statementWindow{}
}
