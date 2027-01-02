package query

import (
	"errors"
	"fmt"
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ErrWindowArgument identifies a runtime window-function argument that is
// outside the SQL domain admitted by its function or frame.
var ErrWindowArgument = errors.New("query: invalid window argument")

// WindowArgumentError preserves the clause-specific diagnostic while giving
// protocol adapters a stable class for SQLSTATE 22023.
type WindowArgumentError struct {
	Clause string
	Cause  error
}

func (e *WindowArgumentError) Error() string {
	if e == nil {
		return ErrWindowArgument.Error()
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return fmt.Sprintf("query: %s must be greater than zero", e.Clause)
}

func (e *WindowArgumentError) Unwrap() []error {
	if e == nil || e.Cause == nil {
		return []error{ErrWindowArgument}
	}
	return []error{ErrWindowArgument, e.Cause}
}

// statementWindow is the prepared SQL window pipeline. It exists only for a
// statement whose SELECT list contains OVER; ordinary statements retain a nil
// nested pointer and never enter this code.
//
// input executes FROM/WHERE/GROUP/HAVING without final ordering or limits and
// materializes the smallest ordinal relation needed by projections and window
// specifications. Stages sharing PARTITION BY and window ORDER BY execute in
// one windowPlan, which is the physical sort-reuse boundary. The final Query
// projects ordinary and analytic columns, applies DISTINCT/final ORDER BY, and
// enforces OFFSET/LIMIT over the completed window result.
type statementWindow struct {
	idlePages    *WindowPages
	inputTree    sqlast.SelectStmt
	inputColumns []sqlast.ResultColumn
	input        *Statement
	inputExec    Exec
	inputSpool   relationSpool
	activeBytes  int64

	stages  []statementWindowStage
	outputs []statementWindowOutput
	inputs  []statementWindowInput

	originalInput []int
	outputStart   []int
	orderInput    []int
	ordinalSpec   []string
	specData      []byte
	viewColumns   []spoolColumn
	view          relationSpool

	lastRows uint64
}

type statementWindowInput struct {
	path    *sqlast.PathExpr
	scalar  *sqlast.ScalarExpr
	column  int
	ordinal int
}

type statementWindowOutput struct {
	ordinal        int
	name           string
	reduction      Reduction
	valueType      ValueType
	representation OutputRepresentation
}

type statementWindowStage struct {
	spec                 *sqlast.WindowSpec
	exprs                []*sqlast.WindowExpr
	plan                 windowPlan
	executor             windowExecutor
	active               int64
	base                 int
	requiresNumericRange bool
}

func selectHasWindows(tree *sqlast.SelectStmt) bool {
	if tree == nil {
		return false
	}
	for i := range tree.Columns {
		if tree.Columns[i].Window != nil {
			return true
		}
	}
	return false
}

func (s *Statement) window() *statementWindow {
	if s == nil || s.nested == nil {
		return nil
	}
	return s.nested.window
}

func (s *Statement) prepareWindow(
	ctes *statementCTEs,
	argBase int,
	correlation *lateralPrepareFrame,
) error {
	w := new(statementWindow)
	s.ensureNested().window = w
	w.collectWindowInputs(s)

	w.inputTree = *s.tree
	w.inputTree.Columns = w.inputColumns
	w.inputTree.Distinct = false
	w.inputTree.OrderBy = nil
	w.inputTree.Limit = nil
	w.inputTree.Offset = nil
	if s.tree.Having != nil {
		var err error
		w.inputTree.Having, err = cloneWindowHaving(s.tree.Having, w.originalInput)
		if err != nil {
			return err
		}
	}
	input, err := prepareTreeInCorrelationContext(
		s.text, &w.inputTree, s.subqueryLimit, ctes, argBase, correlation,
		s.parameterTypeHints,
		s.childPrepareMode(s.preserveDocumentUnknown, false),
	)
	if err != nil {
		return err
	}
	w.input = input

	starts, err := input.windowInputStarts(&w.inputTree)
	if err != nil {
		return err
	}
	for i := range w.inputs {
		w.inputs[i].ordinal = starts[w.inputs[i].column]
	}
	for i, column := range w.orderInput {
		if column >= 0 {
			w.orderInput[i] = starts[column]
		}
	}
	next, err := w.prepareWindowStages(s, len(input.Columns()))
	if err != nil {
		return err
	}
	w.buildOrdinalSpecs(next)
	return w.buildWindowOutputs(s, input, starts)
}

func (w *statementWindow) collectWindowInputs(s *Statement) {
	w.originalInput = make([]int, len(s.tree.Columns))
	w.outputStart = make([]int, len(s.tree.Columns))
	w.inputColumns = make([]sqlast.ResultColumn, 0, len(s.tree.Columns))
	for i := range w.originalInput {
		w.originalInput[i] = -1
		w.outputStart[i] = -1
	}
	for i := range s.tree.Columns {
		column := &s.tree.Columns[i]
		if column.Window != nil {
			continue
		}
		w.originalInput[i] = len(w.inputColumns)
		w.inputColumns = append(w.inputColumns, *column)
	}
	for i := range s.tree.Columns {
		window := s.tree.Columns[i].Window
		if window == nil {
			continue
		}
		w.ensureExprInput(window.Argument, window.ArgumentScalar)
		for j, path := range window.Spec.PartitionBy {
			var sc *sqlast.ScalarExpr
			if j < len(window.Spec.PartitionScalars) {
				sc = window.Spec.PartitionScalars[j]
			}
			w.ensureExprInput(path, sc)
		}
		for j := range window.Spec.OrderBy {
			w.ensureExprInput(window.Spec.OrderBy[j].Path, window.Spec.OrderBy[j].Scalar)
		}
	}
	w.orderInput = make([]int, len(s.tree.OrderBy))
	for i := range s.tree.OrderBy {
		term := &s.tree.OrderBy[i]
		w.orderInput[i] = -1
		if term.Scalar != nil {
			w.orderInput[i] = len(w.inputColumns)
			w.inputColumns = append(w.inputColumns, sqlast.ResultColumn{
				Scalar: term.Scalar, Pos: term.Pos,
			})
		} else if term.Output == 0 {
			w.ensureInput(term.Path)
		}
	}
	if len(w.inputColumns) == 0 {
		// The scan still needs one output through which its row cardinality can
		// be materialized. A whole-document projection is valid for every
		// physical, derived, CTE, and joined source shape.
		w.inputColumns = append(w.inputColumns, sqlast.ResultColumn{
			Path: &sqlast.PathExpr{Source: 0, Pos: s.tree.Columns[0].Pos},
			Pos:  s.tree.Columns[0].Pos,
		})
	}
}

func (w *statementWindow) prepareWindowStages(s *Statement, next int) (int, error) {
	for i := range s.tree.Columns {
		window := s.tree.Columns[i].Window
		if window == nil {
			continue
		}
		stage := w.stageFor(window)
		stage.exprs = append(stage.exprs, window)
	}
	for i := range w.stages {
		stage := &w.stages[i]
		stage.base = next
		stage.plan.partition = make([]int, len(stage.spec.PartitionBy))
		for j, path := range stage.spec.PartitionBy {
			var sc *sqlast.ScalarExpr
			if j < len(stage.spec.PartitionScalars) {
				sc = stage.spec.PartitionScalars[j]
			}
			stage.plan.partition[j] = w.exprOrdinal(path, sc)
		}
		stage.plan.order = make([]windowOrderKey, len(stage.spec.OrderBy))
		for j := range stage.spec.OrderBy {
			term := &stage.spec.OrderBy[j]
			nulls := windowNullsLast
			if term.Nulls == sqlast.WindowNullsFirst ||
				term.Nulls == sqlast.WindowNullsDefault && term.Desc {
				nulls = windowNullsFirst
			}
			stage.plan.order[j] = windowOrderKey{
				column: w.exprOrdinal(term.Path, term.Scalar), descending: term.Desc, nulls: nulls,
			}
		}
		stage.plan.functions = make([]windowFunctionSpec, len(stage.exprs))
		for j, expr := range stage.exprs {
			kind, err := lowerWindowFunctionKind(expr.Kind)
			if err != nil {
				return 0, err
			}
			spec := windowFunctionSpec{
				kind:     kind,
				column:   w.exprOrdinal(expr.Argument, expr.ArgumentScalar),
				fromLast: expr.FromLast,
				distinct: expr.Distinct,
				float:    expr.Argument != nil && expr.Argument.Type.IsFloat(),
			}
			if expr.Argument != nil {
				spec.order = ExtremeOrderOf(expr.Argument.Type)
			}
			if expr.IgnoreNulls {
				spec.nullTreatment = windowIgnoreNulls
			}
			stage.plan.functions[j] = spec
			stage.requiresNumericRange = stage.requiresNumericRange ||
				sqlWindowFunctionUsesFrame(expr.Kind) &&
					expr.Spec.Frame.Explicit &&
					expr.Spec.Frame.Unit == sqlast.WindowFrameRange &&
					windowFrameHasSQLRangeOffset(expr.Spec.Frame)
		}
		next += len(stage.exprs)
	}
	return next, nil
}

func (w *statementWindow) buildWindowOutputs(
	s *Statement,
	input *Statement,
	starts []int,
) error {
	visible := 0
	inputNames := input.Columns()
	inputSchema := input.AppendSchema(nil)
	if len(inputSchema) != len(inputNames) {
		return fmt.Errorf(
			"query: window input schema has %d columns for %d names",
			len(inputSchema), len(inputNames),
		)
	}
	w.outputs = make([]statementWindowOutput, 0, len(s.tree.Columns))
	for i := range s.tree.Columns {
		w.outputStart[i] = visible
		column := &s.tree.Columns[i]
		if column.Window != nil {
			stage, function := w.windowLocation(column.Window)
			name := column.Alias
			if name == "" {
				name = windowOutputName(column.Window.Kind)
			}
			reduction, valueType := windowOutputSchema(column.Window.Kind)
			out := statementWindowOutput{
				ordinal:   w.stages[stage].base + function,
				name:      name,
				reduction: reduction,
				valueType: valueType,
			}
			switch kind := column.Window.Kind; kind {
			case sqlast.WindowSum, sqlast.WindowAvg:
				// Window SUM and AVG publish PostgreSQL's result type for the
				// argument: numeric, int8 for an integer SUM, float8 over a
				// float.
				argType := sqlast.SQLTypeUnknown
				if column.Window.Argument != nil {
					argType = column.Window.Argument.Type
				}
				out.representation = aggregateRepresentation(kind == sqlast.WindowAvg, argType)
			case sqlast.WindowMin, sqlast.WindowMax:
				if column.Window.Argument != nil {
					out.representation = extremeRepresentation(column.Window.Argument.Type)
				}
			}
			if windowFunctionPreservesInputSchema(column.Window.Kind) {
				ordinal := w.exprOrdinal(column.Window.Argument, column.Window.ArgumentScalar)
				if ordinal < 0 || ordinal >= len(inputSchema) {
					return fmt.Errorf(
						"query: window argument ordinal %d exceeds input schema width %d",
						ordinal, len(inputSchema),
					)
				}
				out.reduction = inputSchema[ordinal].Reduction
				out.valueType = inputSchema[ordinal].Type
				out.representation = inputSchema[ordinal].Representation
			}
			w.outputs = append(w.outputs, out)
			visible++
			continue
		}
		inputColumn := w.originalInput[i]
		start, end := starts[inputColumn], starts[inputColumn+1]
		for ordinal := start; ordinal < end; ordinal++ {
			if ordinal < 0 || ordinal >= len(inputSchema) {
				return fmt.Errorf(
					"query: window output ordinal %d exceeds input schema width %d",
					ordinal, len(inputSchema),
				)
			}
			w.outputs = append(w.outputs, statementWindowOutput{
				ordinal:        ordinal,
				name:           inputNames[ordinal],
				reduction:      inputSchema[ordinal].Reduction,
				valueType:      inputSchema[ordinal].Type,
				representation: inputSchema[ordinal].Representation,
			})
			visible++
		}
	}
	if len(w.outputs) > maxSelectOutputColumns {
		return fmt.Errorf("query: target list can have at most %d entries", maxSelectOutputColumns)
	}
	s.names = reserve(s.names[:0], len(w.outputs))
	for i := range w.outputs {
		s.names = append(s.names, w.outputs[i].name)
	}
	s.outputs = len(w.outputs)
	return nil
}

func windowFunctionPreservesInputSchema(kind sqlast.WindowFunctionKind) bool {
	switch kind {
	case sqlast.WindowLag, sqlast.WindowLead, sqlast.WindowFirstValue,
		sqlast.WindowLastValue, sqlast.WindowNthValue:
		return true
	default:
		return false
	}
}

func windowOutputSchema(kind sqlast.WindowFunctionKind) (Reduction, ValueType) {
	switch kind {
	case sqlast.WindowRowNumber, sqlast.WindowRank, sqlast.WindowDenseRank,
		sqlast.WindowNTile, sqlast.WindowCount:
		return ReductionWindowInteger, TypeNumber
	case sqlast.WindowPercentRank, sqlast.WindowCumeDist,
		sqlast.WindowSum, sqlast.WindowAvg, sqlast.WindowMin, sqlast.WindowMax:
		return ReductionWindowNumber, TypeNumber
	default:
		return ReductionNone, TypeAny
	}
}

func lowerWindowFunctionKind(
	kind sqlast.WindowFunctionKind,
) (windowFunctionKind, error) {
	switch kind {
	case sqlast.WindowRowNumber:
		return windowRowNumber, nil
	case sqlast.WindowRank:
		return windowRank, nil
	case sqlast.WindowDenseRank:
		return windowDenseRank, nil
	case sqlast.WindowLag:
		return windowLag, nil
	case sqlast.WindowLead:
		return windowLead, nil
	case sqlast.WindowCount:
		return windowCount, nil
	case sqlast.WindowSum:
		return windowSum, nil
	case sqlast.WindowAvg:
		return windowAvg, nil
	case sqlast.WindowMin:
		return windowMin, nil
	case sqlast.WindowMax:
		return windowMax, nil
	case sqlast.WindowNTile:
		return windowNTile, nil
	case sqlast.WindowPercentRank:
		return windowPercentRank, nil
	case sqlast.WindowCumeDist:
		return windowCumeDist, nil
	case sqlast.WindowFirstValue:
		return windowFirstValue, nil
	case sqlast.WindowLastValue:
		return windowLastValue, nil
	case sqlast.WindowNthValue:
		return windowNthValue, nil
	default:
		return 0, fmt.Errorf("query: unsupported SQL window function kind %d", kind)
	}
}

func sqlWindowFunctionUsesFrame(kind sqlast.WindowFunctionKind) bool {
	switch kind {
	case sqlast.WindowCount, sqlast.WindowSum, sqlast.WindowAvg,
		sqlast.WindowMin, sqlast.WindowMax, sqlast.WindowFirstValue,
		sqlast.WindowLastValue, sqlast.WindowNthValue:
		return true
	default:
		return false
	}
}

func (w *statementWindow) ensureExprInput(path *sqlast.PathExpr, sc *sqlast.ScalarExpr) int {
	if sc != nil {
		return w.ensureScalarInput(sc)
	}
	return w.ensureInput(path)
}

func (w *statementWindow) exprOrdinal(path *sqlast.PathExpr, sc *sqlast.ScalarExpr) int {
	if sc != nil {
		return w.inputScalarOrdinal(sc)
	}
	if path == nil {
		return -1
	}
	return w.inputOrdinal(path)
}

func (w *statementWindow) ensureScalarInput(sc *sqlast.ScalarExpr) int {
	if sc == nil {
		return -1
	}
	for i := range w.inputs {
		if w.inputs[i].scalar != nil && sameWindowScalar(w.inputs[i].scalar, sc) {
			return w.inputs[i].column
		}
	}
	column := len(w.inputColumns)
	w.inputColumns = append(w.inputColumns, sqlast.ResultColumn{
		Scalar: sc, Pos: sc.Pos,
	})
	w.inputs = append(w.inputs, statementWindowInput{scalar: sc, column: column})
	return column
}

func (w *statementWindow) inputScalarOrdinal(sc *sqlast.ScalarExpr) int {
	if sc == nil {
		return -1
	}
	for i := range w.inputs {
		if w.inputs[i].scalar != nil && sameWindowScalar(w.inputs[i].scalar, sc) {
			return w.inputs[i].ordinal
		}
	}
	return -1
}

func (w *statementWindow) ensureInput(path *sqlast.PathExpr) int {
	if path == nil {
		return -1
	}
	for i := range w.inputs {
		if w.inputs[i].scalar == nil && sameWindowPath(w.inputs[i].path, path) {
			return w.inputs[i].column
		}
	}
	column := -1
	for i := range w.inputColumns {
		candidate := &w.inputColumns[i]
		if candidate.Window == nil && candidate.Agg == sqlast.AggNone &&
			candidate.Scalar == nil && sameWindowPath(candidate.Path, path) {
			column = i
			break
		}
	}
	if column < 0 {
		column = len(w.inputColumns)
		w.inputColumns = append(w.inputColumns, sqlast.ResultColumn{
			Path: path, Pos: path.Pos,
		})
	}
	w.inputs = append(w.inputs, statementWindowInput{path: path, column: column})
	return column
}

func (w *statementWindow) inputOrdinal(path *sqlast.PathExpr) int {
	if path == nil {
		return -1
	}
	for i := range w.inputs {
		if w.inputs[i].scalar == nil && sameWindowPath(w.inputs[i].path, path) {
			return w.inputs[i].ordinal
		}
	}
	return -1
}

func sameWindowPath(left, right *sqlast.PathExpr) bool {
	if left == nil || right == nil {
		return left == right
	}
	if left.Source != right.Source || left.MergedUsing != right.MergedUsing ||
		len(left.Segments) != len(right.Segments) {
		return false
	}
	for i := range left.Segments {
		if left.Segments[i] != right.Segments[i] {
			return false
		}
	}
	return true
}

func sameWindowOperand(left, right sqlast.Operand) bool {
	return left.Kind == right.Kind && left.Text == right.Text && left.Ordinal == right.Ordinal
}

func sameWindowExpr(left, right *sqlast.Expr) bool {
	if left == nil || right == nil {
		return left == right
	}
	if left == right {
		return true
	}
	if left.Kind != right.Kind || left.Op != right.Op || left.Agg != right.Agg ||
		left.Negated != right.Negated || left.Insensitive != right.Insensitive ||
		left.Subquery != nil || right.Subquery != nil ||
		!sameWindowPath(left.Path, right.Path) ||
		!sameWindowPath(left.RightPath, right.RightPath) ||
		!sameWindowOperand(left.Value, right.Value) ||
		!sameWindowScalar(left.ScalarLeft, right.ScalarLeft) ||
		!sameWindowScalar(left.ScalarRight, right.ScalarRight) ||
		len(left.List) != len(right.List) || len(left.Kids) != len(right.Kids) {
		return false
	}
	return slices.EqualFunc(left.List, right.List, sameWindowOperand) &&
		slices.EqualFunc(left.Kids, right.Kids, sameWindowExpr)
}

func sameWindowScalar(left, right *sqlast.ScalarExpr) bool {
	if left == nil || right == nil {
		return left == right
	}
	if left == right {
		return true
	}
	if left.Kind != right.Kind || left.Op != right.Op || left.Agg != right.Agg ||
		left.Cast != right.Cast || left.TypedConstant != right.TypedConstant ||
		!sameWindowPath(left.Path, right.Path) ||
		!sameWindowOperand(left.Value, right.Value) ||
		!sameWindowScalar(left.Left, right.Left) ||
		!sameWindowScalar(left.Right, right.Right) ||
		!sameWindowScalar(left.Else, right.Else) ||
		len(left.Whens) != len(right.Whens) {
		return false
	}
	// Do not deduplicate distinct function calls in case of volatile/sequence functions.
	if left.Kind == sqlast.ScalarFunc {
		return false
	}
	for i := range left.Whens {
		a, b := &left.Whens[i], &right.Whens[i]
		if !sameWindowExpr(a.Predicate, b.Predicate) ||
			!sameWindowScalar(a.Match, b.Match) ||
			!sameWindowScalar(a.Result, b.Result) {
			return false
		}
	}
	return true
}

func sameWindowSortSpec(left, right *sqlast.WindowSpec) bool {
	if left == nil || right == nil || len(left.PartitionBy) != len(right.PartitionBy) ||
		len(left.OrderBy) != len(right.OrderBy) {
		return false
	}
	for i := range left.PartitionBy {
		var ls, rs *sqlast.ScalarExpr
		if i < len(left.PartitionScalars) {
			ls = left.PartitionScalars[i]
		}
		if i < len(right.PartitionScalars) {
			rs = right.PartitionScalars[i]
		}
		if ls != nil || rs != nil {
			if !sameWindowScalar(ls, rs) {
				return false
			}
			continue
		}
		if !sameWindowPath(left.PartitionBy[i], right.PartitionBy[i]) {
			return false
		}
	}
	for i := range left.OrderBy {
		a, b := &left.OrderBy[i], &right.OrderBy[i]
		if a.Desc != b.Desc || a.Nulls != b.Nulls {
			return false
		}
		if a.Scalar != nil || b.Scalar != nil {
			if !sameWindowScalar(a.Scalar, b.Scalar) {
				return false
			}
			continue
		}
		if !sameWindowPath(a.Path, b.Path) {
			return false
		}
	}
	return true
}

func (w *statementWindow) stageFor(expr *sqlast.WindowExpr) *statementWindowStage {
	for i := range w.stages {
		if sameWindowSortSpec(w.stages[i].spec, &expr.Spec) {
			return &w.stages[i]
		}
	}
	w.stages = append(w.stages, statementWindowStage{spec: &expr.Spec})
	return &w.stages[len(w.stages)-1]
}

func (w *statementWindow) windowLocation(expr *sqlast.WindowExpr) (int, int) {
	for i := range w.stages {
		for j := range w.stages[i].exprs {
			if w.stages[i].exprs[j] == expr {
				return i, j
			}
		}
	}
	return -1, -1
}

func (input *Statement) windowInputStarts(
	tree *sqlast.SelectStmt,
) ([]int, error) {
	starts := make([]int, len(tree.Columns)+1)
	outputs := 0
	for i := range tree.Columns {
		starts[i] = outputs
		column := &tree.Columns[i]
		width := 1
		if input.hasRelationBinding() && column.Agg == sqlast.AggNone &&
			column.Path != nil && len(column.Path.Segments) == 0 {
			width = len(input.relationBindingForSource(column.Path.Source).names)
		}
		outputs += width
	}
	starts[len(tree.Columns)] = outputs
	if outputs != len(input.Columns()) {
		return nil, fmt.Errorf(
			"query: window input schema has %d columns, mapped %d",
			len(input.Columns()), outputs,
		)
	}
	return starts, nil
}

func cloneWindowHaving(
	expr *sqlast.Expr,
	columns []int,
) (*sqlast.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	clone := *expr
	if clone.Column >= 0 {
		if clone.Column >= len(columns) || columns[clone.Column] < 0 {
			return nil, fmt.Errorf("query: HAVING cannot read a window output")
		}
		clone.Column = columns[clone.Column]
	}
	if len(expr.Kids) != 0 {
		clone.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i := range expr.Kids {
			kid, err := cloneWindowHaving(expr.Kids[i], columns)
			if err != nil {
				return nil, err
			}
			clone.Kids[i] = kid
		}
	}
	return &clone, nil
}

func ordinalSpecBytes(columns int) int {
	if columns <= 0 {
		return 0
	}
	total, count, limit, width := 0, 10, columns, 2
	for limit > 0 {
		take := min(limit, count)
		total += take * width
		limit -= take
		width++
		if count == 10 {
			count = 90
		} else {
			count *= 10
		}
	}
	return total
}

func (w *statementWindow) buildOrdinalSpecs(columns int) {
	w.ordinalSpec = make([]string, columns)
	if columns > 0 {
		w.specData = make([]byte, 0, ordinalSpecBytes(columns))
	}
	for i := range w.ordinalSpec {
		start := len(w.specData)
		w.specData = append(w.specData, '/')
		w.specData = strconv.AppendInt(w.specData, int64(i), 10)
		w.ordinalSpec[i] = byteview.String(w.specData[start:len(w.specData):len(w.specData)])
	}
}

func windowOutputName(kind sqlast.WindowFunctionKind) string {
	switch kind {
	case sqlast.WindowRowNumber:
		return "row_number"
	case sqlast.WindowRank:
		return "rank"
	case sqlast.WindowDenseRank:
		return "dense_rank"
	case sqlast.WindowLag:
		return "lag"
	case sqlast.WindowLead:
		return "lead"
	case sqlast.WindowCount:
		return "count"
	case sqlast.WindowSum:
		return "sum"
	case sqlast.WindowAvg:
		return "avg"
	case sqlast.WindowMin:
		return "min"
	case sqlast.WindowMax:
		return "max"
	case sqlast.WindowNTile:
		return "ntile"
	case sqlast.WindowPercentRank:
		return "percent_rank"
	case sqlast.WindowCumeDist:
		return "cume_dist"
	case sqlast.WindowFirstValue:
		return "first_value"
	case sqlast.WindowLastValue:
		return "last_value"
	case sqlast.WindowNthValue:
		return "nth_value"
	}
	return ""
}
