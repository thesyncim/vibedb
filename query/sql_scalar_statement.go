package query

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/thesyncim/vibedb-ext/qcell"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibetin/tin"
)

var (
	scalarOrderRowBytes   = int64(reflect.TypeFor[statementScalarOrderRow]().Size())
	scalarValueEntryBytes = int64(scalarStructBytes)
	scalarOrderEntryBytes = int64(reflect.TypeFor[scalarOrderEntry]().Size())
	scalarCellBytes       = int64(reflect.TypeFor[Cell]().Size())
	scalarStmtValueBytes  = int64(reflect.TypeFor[statementScalarValue]().Size())
)

var ErrScalarResultShape = errors.New("query: malformed scalar dependency result")

// ScalarResultShapeError protects the scalar boundary from a buggy internal
// runner publishing RowCount independently of its dense dependency columns.
// It is an internal-contract error, not a license to truncate rows.
type ScalarResultShapeError struct {
	Dependency int
	Rows       int
	Cells      int
}

func (e *ScalarResultShapeError) Error() string {
	return fmt.Sprintf(
		"query: scalar dependency %d has %d cells for RowCount %d: %v",
		e.Dependency, e.Cells, e.Rows, ErrScalarResultShape,
	)
}
func (e *ScalarResultShapeError) Unwrap() error { return ErrScalarResultShape }

type statementScalarDependencySpec struct {
	path *sqlast.PathExpr
	agg  sqlast.AggKind
	spec string
}

type statementScalarOrder struct {
	start int32
	end   int32
	root  int32
	desc  bool
	nulls sqlast.WindowNullOrder
	sem   semanticOrder
}

type statementScalarOrderRow struct {
	input   int
	keyBase int
}

type statementScalarOrdered struct {
	projectionEnd int
	havingEnd     int
	order         []statementScalarOrder
	having        *havingProgram
	rows          []statementScalarOrderRow
	scratch       []statementScalarOrderRow
	heap          []scalarOrderEntry
	values        []scalar
	arena         byteSlabArena
	cells         []Cell
	// columnarGroupOrderPlan is the plan whose columnar grouped execution
	// may apply post-aggregation ORDER BY + LIMIT/OFFSET directly during
	// emission, allowing execute to return the already-ordered Result without
	// materializing or sorting all groups in executeOrdered.
	columnarGroupOrderPlan *plan
	// columnarGroupPostOrder is the reusable post-order slice attached to
	// plan.groupPostOrder during lowering so warmed re-lowers allocate nothing.
	columnarGroupPostOrder []planGroupPostOrder
}

// scalarOrderEntry pairs a sort row with its pre-sort sequence so a
// bounded heap reproduces the stable sort's order exactly: keys first,
// original position on ties.
type scalarOrderEntry struct {
	row statementScalarOrderRow
	seq int
}

// statementScalar is the cold prepared sidecar. It owns both the postorder
// program and its single-consumer warmed storage; ordinary Statements retain
// only the pre-existing nil nested pointer and never execute this code.
type statementScalar struct {
	state          *sqlscalar.State
	deps           []statementScalarDependencySpec
	semanticDeps   []statementScalarDependencySpec
	conditionals   []statementScalarConditional
	predicateNodes int
	outputs        []int32
	types          []ValueType
	ordered        *statementScalarOrdered

	resultArena        byteSlabArena
	cardinality        bool
	groupedCardinality bool
	hasAggregate       bool
	hasExtOrCustom     bool
	hasTSMatch         bool
	hasConditional     bool
	hasPredNode        bool
	// scoreSlot is the ==> slot every SCORE() node evaluates against, or -1
	// when the statement uses no SCORE().
	scoreSlot    int
	scoreQuery   *tin.Query
	scoreStats   *tin.ScoreStats
	scoreScratch tin.TextScratch
	tinTopKPlan  *plan
	subqueries   *statementScalarSubqueries
	extState     *extEvalState

	// Transient execution-scoped bridges for sqlscalar.Host callbacks.
	depSrc       resultDepSource
	qAgg         qcell.AggregateBudget
	qInt         qcell.IntermediateBudget
	qCancel      qcell.CancelFlag
	qCharge      int64
	qEvalCtx     sqlscalar.EvalCtx
	curResult    *Result
	curRow       int
	curAggBudget *aggregateBudget
	curIntBudget *intermediateBudget
	curCancel    *CancelFlag
}

// bindColumnarGroupPostOrder attaches a post-aggregation ORDER BY + LIMIT/OFFSET
// spec to p when the statement's scalar stage is a pure pass-through over p's
// grouped columns (no WHERE/HAVING scalar predicates, no computed SELECT outputs,
// no SCORE(), and every ORDER BY term directly references a dependency column).
func (s *Statement) bindColumnarGroupPostOrder(p *plan) {
	if p != nil {
		p.groupPostOrder = nil
		p.groupPostHeaders = nil
		p.groupPostHasLimit = false
		p.groupPostLimit = 0
		p.groupPostOffset = 0
	}
	r := s.scalarStatement()
	if r != nil && r.ordered != nil {
		r.ordered.columnarGroupOrderPlan = nil
	}
	if s == nil || p == nil || !p.grouped || len(p.groupCols) == 0 || p.hasLimit ||
		s.tree == nil || s.tree.Distinct || s.tree.FetchWithTies() ||
		r == nil || r.ordered == nil ||
		r.cardinality || r.groupedCardinality ||
		r.predicateNodes != 0 || len(r.state.PredRoots) != 0 || r.scoreSlot >= 0 ||
		r.ordered.having != nil || r.ordered.havingEnd != r.ordered.projectionEnd ||
		len(r.ordered.order) == 0 {
		return
	}
	if len(r.outputs) != len(p.columns) || len(r.outputs) != len(s.names) {
		return
	}
	for i, root := range r.outputs {
		if root < 0 || int(root) >= len(r.state.Nodes) {
			return
		}
		n := &r.state.Nodes[root]
		if n.Kind != statementScalarDependency || int(n.Dependency) != i {
			return
		}
	}
	for _, ord := range r.ordered.order {
		if ord.root < 0 || int(ord.root) >= len(r.state.Nodes) {
			return
		}
		n := &r.state.Nodes[ord.root]
		if n.Kind != statementScalarDependency {
			return
		}
		colIdx := int(n.Dependency)
		if colIdx < 0 || colIdx >= len(p.columns) {
			return
		}
	}
	postOrder := r.ordered.columnarGroupPostOrder[:0]
	if cap(postOrder) < len(r.ordered.order) {
		postOrder = make([]planGroupPostOrder, 0, len(r.ordered.order))
	}
	for _, ord := range r.ordered.order {
		colIdx := int(r.state.Nodes[ord.root].Dependency)
		postOrder = append(postOrder, planGroupPostOrder{
			colIdx: colIdx,
			dir:    sqlOrderDirection(ord.desc, ord.nulls),
		})
	}
	r.ordered.columnarGroupPostOrder = postOrder
	p.groupPostOrder = postOrder
	p.groupPostHeaders = s.names[:len(r.outputs)]
	p.groupPostHasLimit = s.hasLimit
	p.groupPostLimit = s.limit
	p.groupPostOffset = s.offset
	r.ordered.columnarGroupOrderPlan = p
}

func (s *Statement) scalarStatement() *statementScalar {
	if s == nil || s.nested == nil {
		return nil
	}
	return s.nested.scalar
}

func selectHasScalar(tree *sqlast.SelectStmt) bool {
	if tree == nil {
		return false
	}
	for i := range tree.Columns {
		if tree.Columns[i].Scalar != nil {
			return true
		}
	}
	return exprHasScalar(tree.Where) || exprHasScalar(tree.Having)
}

func selectNeedsPostScalarOrder(tree *sqlast.SelectStmt) bool {
	if tree == nil || selectHasWindows(tree) {
		return false
	}
	if tree.FetchWithTies() {
		return true
	}
	if exprHasScalar(tree.Having) {
		return true
	}
	if tree.Having != nil && selectHasScalar(tree) {
		// The post-output stage also handles HAVING before scalar projection
		// and LIMIT/OFFSET when there are no authored sort keys.
		return true
	}
	for i := range tree.OrderBy {
		if tree.OrderBy[i].Scalar != nil {
			return true
		}
		output := tree.OrderBy[i].Output - 1
		if output < 0 || output >= len(tree.Columns) {
			continue
		}
		column := &tree.Columns[output]
		if column.Scalar != nil || column.Agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

func isScalarPredicateLeaf(expr *sqlast.Expr) bool {
	return expr.Kind == sqlast.ExprScalarCompare || expr.Kind == sqlast.ExprScalarIsNull ||
		expr.Kind == sqlast.ExprScalarTruth ||
		(expr.Kind == sqlast.ExprArrayQuant && expr.ScalarLeft != nil) ||
		(expr.Kind == sqlast.ExprLike && (expr.ScalarLeft != nil || expr.ScalarRight != nil))
}

func exprHasScalar(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if isScalarPredicateLeaf(expr) {
		return true
	}
	for _, kid := range expr.Kids {
		if exprHasScalar(kid) {
			return true
		}
	}
	return false
}

func (s *Statement) prepareScalar(preserveUnknownOutput bool) error {
	if s.window() != nil {
		// The window input already evaluates the authored scalar projections,
		// predicates and hidden sort keys. The final window stage addresses
		// those materialized columns by ordinal.
		return nil
	}
	if !selectHasScalar(s.tree) && !selectNeedsPostScalarOrder(s.tree) {
		return nil
	}
	if !preserveUnknownOutput {
		if err := s.finalizeScalarOutputParameterTypes(); err != nil {
			return err
		}
	}
	postOrder := selectNeedsPostScalarOrder(s.tree)
	hasScalar := selectHasScalar(s.tree)
	if s.tree.Distinct && hasScalar {
		return sqlast.NewFeatureNotSupportedError(s.text, firstScalarStatementPos(s.tree),
			"SELECT DISTINCT over computed scalar expressions requires distinctness after scalar evaluation")
	}
	if s.tree.Having != nil && !postOrder {
		pos := firstScalarStatementPos(s.tree)
		if !hasScalar {
			for i := range s.tree.OrderBy {
				if s.tree.OrderBy[i].Output != 0 {
					pos = s.tree.OrderBy[i].Pos
					break
				}
			}
		}
		return sqlast.NewFeatureNotSupportedError(s.text, pos,
			"HAVING must filter every group before a post-output stable ORDER BY stage can apply LIMIT/OFFSET")
	}
	if exprHasScalar(s.tree.Where) && (len(s.tree.GroupBy) != 0 || selectHasAggregate(s.tree)) {
		// stageGroupedScalarPredicate rewrites non-correlated grouped queries
		// with computed scalar WHERE before prepareScalar; keep this guard so
		// no bypassed path can run a row predicate after aggregation.
		return sqlast.NewFeatureNotSupportedError(s.text, firstScalarExprPos(s.tree.Where),
			"computed scalar WHERE expressions must be staged before grouping")
	}
	runtime := new(statementScalar)
	runtime.state = &sqlscalar.State{Host: runtime}
	// Slot zero is a bound ==> node, so SCORE()'s slot starts unbound; the
	// post-compile score pass resolves it or fails the prepare.
	runtime.scoreSlot = -1
	if err := runtime.compileWhere(s, s.tree.Where); err != nil {
		return err
	}
	runtime.predicateNodes = len(runtime.state.Nodes)
	var outputStarts []int32
	var authoredOutputs []int
	if postOrder {
		runtime.ordered = new(statementScalarOrdered)
		if s.tree.Having != nil && !exprHasScalar(s.tree.Having) {
			runtime.ordered.having = new(havingProgram)
		}
		outputStarts = make([]int32, 0, len(s.tree.Columns))
		authoredOutputs = make([]int, 0, len(s.tree.Columns))
	}
	for i := range s.tree.Columns {
		column := &s.tree.Columns[i]
		if postOrder {
			outputStarts = append(outputStarts, int32(len(runtime.state.Nodes)))
			authoredOutputs = append(authoredOutputs, len(runtime.outputs))
		}
		if column.Scalar == nil && column.Agg == sqlast.AggNone && column.Path != nil &&
			len(column.Path.Segments) == 0 && s.hasRelationBinding() {
			binding := s.relationBindingForSource(column.Path.Source)
			// Relation identities are ordinals, not output names: a wildcard
			// must preserve duplicate names and headers containing punctuation.
			for _, spec := range binding.ordinalSpec {
				root := runtime.compileDependencySpec(column.Path, sqlast.AggNone, spec, column.Pos)
				runtime.outputs = append(runtime.outputs, root)
				runtime.types = append(runtime.types, runtime.nodeType(root))
			}
			continue
		}
		var root int32
		var err error
		if column.Scalar != nil {
			root, err = runtime.compileExpr(s, column.Scalar)
		} else {
			root, err = runtime.compileDependency(s, column.Path, column.Agg, column.Pos)
		}
		if err != nil {
			return err
		}
		if !preserveUnknownOutput {
			runtime.finalizeUnknownScalarOutput(root, column.Scalar, s)
		}
		runtime.outputs = append(runtime.outputs, root)
		runtime.types = append(runtime.types, runtime.nodeType(root))
	}
	if postOrder {
		runtime.ordered.projectionEnd = len(runtime.state.Nodes)
		runtime.ordered.havingEnd = runtime.ordered.projectionEnd
		if exprHasScalar(s.tree.Having) {
			runtime.state.PredRoots = append(runtime.state.PredRoots, -1)
			root, err := runtime.compileFilterPredicate(s, s.tree.Having)
			if err != nil {
				return err
			}
			runtime.state.PredRoots = append(runtime.state.PredRoots, root)
			runtime.ordered.havingEnd = len(runtime.state.Nodes)
		} else if err := runtime.compileHavingDependencies(s, s.tree.Having); err != nil {
			return err
		}
		for i := range s.tree.OrderBy {
			term := &s.tree.OrderBy[i]
			var start, end, root int32
			if term.Scalar != nil {
				start = int32(len(runtime.state.Nodes))
				var err error
				root, err = runtime.compileExpr(s, term.Scalar)
				if err != nil {
					return err
				}
				end = int32(len(runtime.state.Nodes))
			} else if term.Output != 0 {
				output := term.Output - 1
				if output < 0 || output >= len(authoredOutputs) || authoredOutputs[output] >= len(runtime.outputs) {
					return fmt.Errorf("query: malformed ORDER BY output %d", term.Output)
				}
				start, root = outputStarts[output], runtime.outputs[authoredOutputs[output]]
				end = int32(runtime.ordered.projectionEnd)
				if output+1 < len(outputStarts) {
					end = outputStarts[output+1]
				}
			} else {
				if term.Path == nil {
					return fmt.Errorf("query: malformed scalar ORDER BY path")
				}
				start = int32(len(runtime.state.Nodes))
				var err error
				root, err = runtime.compileDependency(s, term.Path, sqlast.AggNone, term.Pos)
				if err != nil {
					return err
				}
				end = root + 1
			}
			runtime.ordered.order = append(runtime.ordered.order, statementScalarOrder{
				start: start, end: end, root: root, desc: term.Desc, nulls: term.Nulls,
				sem: runtime.nodeSemanticOrder(root),
			})
		}
	}
	if len(runtime.deps) == 0 && !runtime.hasSemanticAggregate() {
		// One hidden payload-free projection requests source cardinality. The
		// query planner materializes it for an ungrouped scan and treats it as a
		// metadata-only marker under GROUP BY, whose RowCount already is exact.
		runtime.deps = append(runtime.deps, statementScalarDependencySpec{})
		runtime.cardinality = true
	}
	runtime.groupedCardinality = runtime.cardinality && len(s.tree.GroupBy) != 0
	for i := range runtime.state.Nodes {
		switch runtime.state.Nodes[i].Kind {
		case sqlscalar.NodePredicate, sqlscalar.NodeCase, sqlscalar.NodeScore, sqlscalar.NodeSubquery:
			runtime.hasPredNode = true
		}
		if runtime.hasPredNode {
			break
		}
	}
	s.ensureNested().scalar = runtime
	return nil
}

// finalizeScalarOutputParameterTypes applies PostgreSQL's query-boundary rule
// for a bare unknown output. Set operands opt out until their enclosing common-
// type pass runs; an ordinary SELECT resolves the parameter to text here so a
// later occurrence cannot silently acquire an incompatible domain.
func (s *Statement) finalizeScalarOutputParameterTypes() error {
	if s == nil || s.tree == nil {
		return nil
	}
	for i := range s.tree.Columns {
		expr := s.tree.Columns[i].Scalar
		if expr == nil || expr.Kind != sqlast.ScalarLiteral ||
			expr.Value.Kind != sqlast.OperandParam ||
			s.ParameterType(expr.Value.Ordinal) != ParameterTypeUnspecified {
			continue
		}
		if err := s.mergeParameterType(
			s.paramBase+expr.Value.Ordinal, ParameterTypeText, expr.Value.Pos,
		); err != nil {
			return err
		}
		s.markParameterTypeTargetDefault(s.paramBase + expr.Value.Ordinal)
	}
	return nil
}

func (r *statementScalar) finalizeUnknownScalarOutput(
	root int32,
	expr *sqlast.ScalarExpr,
	s *Statement,
) {
	if r == nil || expr == nil || root < 0 || int(root) >= len(r.state.Nodes) {
		return
	}
	node := &r.state.Nodes[root]
	switch expr.Kind {
	case sqlast.ScalarNull:
		node.Representation = toScalarRep(OutputSQLText)
	case sqlast.ScalarLiteral:
		switch expr.Value.Kind {
		case sqlast.OperandString:
			node.Representation = toScalarRep(OutputSQLText)
		case sqlast.OperandNumber:
			// PostgreSQL types a numeric constant by its spelling: int4 when
			// it fits, then int8, else numeric.
			node.Representation = toScalarRep(numericRepresentation(sqlast.ScalarType(expr)))
		case sqlast.OperandBool:
			node.Representation = toScalarRep(OutputSQLBool)
		case sqlast.OperandParam:
			if s != nil {
				node.Representation = toScalarRep(parameterTypeOutputRepresentation(
					s.ParameterType(expr.Value.Ordinal),
				))
			}
		}
	}
}

func parameterTypeOutputRepresentation(paramType ParameterType) OutputRepresentation {
	switch paramType {
	case ParameterTypeBool:
		return OutputSQLBool
	case ParameterTypeText:
		return OutputSQLText
	case ParameterTypeVarchar:
		return OutputSQLVarchar
	case ParameterTypeName:
		return OutputSQLName
	case ParameterTypeBPChar:
		return OutputSQLBPChar
	case ParameterTypeInt2, ParameterTypeInt4, ParameterTypeInt8:
		return numericRepresentation(paramType.SQLType())
	default:
		return OutputJSON
	}
}

func outputRepresentationValueType(
	representation OutputRepresentation,
) (ValueType, bool) {
	switch representation {
	case OutputSQLBool:
		return TypeBool, true
	case OutputSQLText, OutputSQLVarchar, OutputSQLName, OutputSQLBPChar:
		return TypeString, true
	case OutputSQLNumber, OutputSQLInt2, OutputSQLInt4, OutputSQLInt8, OutputSQLNumeric, OutputSQLFloat8:
		return TypeNumber, true
	default:
		return TypeAny, false
	}
}

func selectHasAggregate(tree *sqlast.SelectStmt) bool {
	for i := range tree.Columns {
		if tree.Columns[i].Agg != sqlast.AggNone || scalarHasAggregate(tree.Columns[i].Scalar) {
			return true
		}
	}
	for i := range tree.OrderBy {
		if scalarHasAggregate(tree.OrderBy[i].Scalar) {
			return true
		}
	}
	return exprPredicateHasAggregate(tree.Having)
}

// compileHavingDependencies materializes ordinary HAVING operands in the
// scalar dependency namespace before lowering. The HAVING program consumes
// their reduced cells directly; these nodes are not projection expressions.
func (r *statementScalar) compileHavingDependencies(s *Statement, expr *sqlast.Expr) error {
	if expr == nil {
		return nil
	}
	if expr.Path != nil || expr.Agg != sqlast.AggNone {
		if _, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos); err != nil {
			return err
		}
	}
	for _, kid := range expr.Kids {
		if err := r.compileHavingDependencies(s, kid); err != nil {
			return err
		}
	}
	return nil
}

func scalarHasAggregate(expr *sqlast.ScalarExpr) bool {
	if expr == nil || expr.Kind == sqlast.ScalarSubquery {
		return false
	}
	if expr.Kind == sqlast.ScalarAggregate || scalarHasAggregate(expr.Left) ||
		scalarHasAggregate(expr.Right) || scalarHasAggregate(expr.Else) {
		return true
	}
	for i := range expr.Whens {
		if scalarHasAggregate(expr.Whens[i].Match) ||
			scalarHasAggregate(expr.Whens[i].Result) ||
			exprPredicateHasAggregate(expr.Whens[i].Predicate) {
			return true
		}
	}
	return false
}

// scalarAggregateExtended reports whether an aggregate call carries more than
// one plain-path reduction: an argument expression, FILTER, DISTINCT, ordered
// input, a separator, or an extended aggregate kind.
func scalarAggregateExtended(expr *sqlast.ScalarExpr) bool {
	return expr.Left != nil || expr.Right != nil || expr.TypedConstant ||
		len(expr.Whens) != 0 || expr.Value.Text != "" ||
		expr.Agg > sqlast.AggMax
}

func exprPredicateHasAggregate(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Agg != sqlast.AggNone || scalarHasAggregate(expr.ScalarLeft) ||
		scalarHasAggregate(expr.ScalarRight) {
		return true
	}
	for _, kid := range expr.Kids {
		if exprPredicateHasAggregate(kid) {
			return true
		}
	}
	return false
}

func firstScalarStatementPos(tree *sqlast.SelectStmt) int {
	for i := range tree.Columns {
		if tree.Columns[i].Scalar != nil {
			return tree.Columns[i].Scalar.Pos
		}
	}
	if exprHasScalar(tree.Where) {
		return firstScalarExprPos(tree.Where)
	}
	for _, term := range tree.OrderBy {
		if term.Scalar != nil {
			return term.Pos
		}
	}
	return firstScalarExprPos(tree.Having)
}

func firstScalarExprPos(expr *sqlast.Expr) int {
	if expr == nil {
		return 0
	}
	if isScalarPredicateLeaf(expr) {
		return expr.Pos
	}
	for _, kid := range expr.Kids {
		if exprHasScalar(kid) {
			return firstScalarExprPos(kid)
		}
	}
	return expr.Pos
}
