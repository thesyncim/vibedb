package query

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/tin"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

var ErrScalarType = errors.New("query: scalar expression type mismatch")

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

// ScalarTypeError is a positioned runtime type failure. JSON containers never
// participate in SQL arithmetic implicitly, and concatenation accepts decoded
// strings only; callers can therefore distinguish bad data from bad syntax.
type ScalarTypeError struct {
	Pos       int
	Operation string
	Left      ValueType
	Right     ValueType
}

func (e *ScalarTypeError) Error() string {
	if e.Right == TypeAny {
		return fmt.Sprintf("query: scalar %s at byte %d does not accept %s: %v",
			e.Operation, e.Pos, scalarValueTypeName(e.Left), ErrScalarType)
	}
	return fmt.Sprintf("query: scalar %s at byte %d does not accept %s and %s: %v",
		e.Operation, e.Pos, scalarValueTypeName(e.Left), scalarValueTypeName(e.Right), ErrScalarType)
}
func (e *ScalarTypeError) Unwrap() error { return ErrScalarType }
func (e *ScalarTypeError) Position() int { return e.Pos }

type statementScalarNodeKind uint8

const (
	statementScalarDependency statementScalarNodeKind = iota
	statementScalarLiteral
	statementScalarNull
	statementScalarUnary
	statementScalarBinary
	statementScalarCast
	statementScalarCaseNode
	statementScalarConditionalNode
	statementScalarBooleanNode
	// statementScalarScore is SQL's SCORE(): the BM25 relevance of the row
	// against the statement's single ==> query. dependency names the hidden
	// result column carrying the match path's text; the slot lives once on
	// the program (scoreSlot), since SCORE() binds exactly one ==> node.
	// Appended last so existing node numbering never shifts.
	statementScalarScore
	statementScalarFunc
	statementScalarPredicateNode
	statementScalarSubqueryNode
)

type statementScalarNode struct {
	kind              statementScalarNodeKind
	op                sqlast.ScalarOp
	cast              sqlast.ScalarCastTarget
	left              int32
	right             int32
	dependency        int32
	caseIndex         int32
	conditionalIndex  int32
	skip              int32
	operand           sqlast.Operand
	pos               int
	bound             scalar
	known             bool
	representation    OutputRepresentation
	funcName          string
	funcArgs          []int32
	compiledRegex     *compiledPGRegexp
	boundRegex        *compiledPGRegexp
	arrayParam        bool
	boundArray        []scalar
	boundArrayHasNull bool
	boundArrayIsNull  bool
	isJSON            bool
	isInterval        bool
	isTimestamp       bool
	timestampKind     sqlast.TimestampTypeKind
	subqueryIndex     int32
	// sqlType is the node's static SQL type, resolved at compile time from
	// literal spellings, cast targets, catalog-bound path types, and
	// PostgreSQL's operator result rules. Arithmetic semantics follow it,
	// never the runtime value: an integer-typed / truncates and an
	// integer-typed result is range checked against its width.
	sqlType sqlast.SQLType
}

type statementScalarDependencySpec struct {
	path *sqlast.PathExpr
	agg  sqlast.AggKind
	spec string
}

type statementScalarPredicate struct {
	kind        sqlast.ExprKind
	op          sqlast.CmpOp
	left        int32
	right       int32
	kids        []int32
	negated     bool
	pathCompare bool
	insensitive bool
	pos         int
	start       int32
	end         int32
	leftDom     scalarCaseDomain
	rightDom    scalarCaseDomain
}

type statementScalarValue struct {
	value  scalar
	cell   Cell
	direct bool
	// exact retains a newly parsed JSON cast's authored representation. Unlike
	// direct, its cell borrows evalArena and must be copied at publication.
	exact bool
}

type statementScalarOrder struct {
	start int32
	end   int32
	root  int32
	desc  bool
	nulls sqlast.WindowNullOrder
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
	deps           []statementScalarDependencySpec
	semanticDeps   []statementScalarDependencySpec
	nodes          []statementScalarNode
	predicates     []statementScalarPredicate
	predRoots      []int32
	cases          []statementScalarCase
	caseArms       []statementScalarCaseArm
	conditionals   []statementScalarConditional
	predicateNodes int
	outputs        []int32
	types          []ValueType
	ordered        *statementScalarOrdered

	values             []statementScalarValue
	outputValues       []statementScalarValue
	evalArena          []byte
	resultArena        byteSlabArena
	decimal            sqlScalarDecimal
	cardinality        bool
	groupedCardinality bool
	hasAggregate       bool
	hasExtOrCustom     bool
	replay             bool // [ExecOptions.Replay] of the current execution
	// scoreSlot is the ==> slot every SCORE() node evaluates against, or -1
	// when the statement uses no SCORE(). The query package's post-compile
	// score pass sets it once SCORE()'s exactly-one-==> rule is proven;
	// like the plan, it names where per-execution values live but never
	// holds them, so the prepared program stays shareable.
	scoreSlot int
	// scoreQuery and scoreStats are the execution's bound ==> query and its
	// BM25 statistics, borrowed read-only from the executing Workspace for
	// the synchronous execution (the same aliasing discipline as
	// evalScratch.matchQueries: no appends happen between bindScore and the
	// last row, so the backing array cannot move). scoreScratch is this
	// execution's serial transient scratch, reused across rows so warm
	// scoring allocates nothing.
	scoreQuery   *tin.Query
	scoreStats   *tin.ScoreStats
	scoreScratch tin.TextScratch
	// tinTopKPlan is the plan an index-driven top-K restriction was
	// decided for, or nil. executeOrdered skips key evaluation and the
	// sort only when the executing Workspace names this same plan,
	// so a restriction can never skip work for a foreign plan.
	tinTopKPlan *plan
	// sequences and catalogFuncs are borrowed from ExecOptions for the duration
	// of execute and cleared on return.
	sequences    SequenceProvider
	catalogFuncs CatalogFuncProvider
	// clock is the execution's resolved [Clock], set for the synchronous
	// execution like sequences and catalogFuncs.
	clock Clock
	// subqueries is allocated lazily at prepare time only for statements that
	// contain scalar subqueries, keeping ordinary statementScalar footprints
	// compact and avoiding per-execution context zeroing when unused.
	subqueries *statementScalarSubqueries
	// extState is allocated lazily only for statements invoking ext/ built-ins,
	// runtime WASM UDFs, graph reads or vector distance operators.
	extState *extEvalState
}

// bindColumnarGroupPostOrder attaches a post-aggregation ORDER BY + LIMIT/OFFSET
// spec to p when the statement's scalar stage is a pure pass-through over p's
// grouped columns (no WHERE/HAVING scalar predicates, no computed SELECT outputs,
// no SCORE(), and every ORDER BY term directly references a dependency column).
func bindColumnarGroupPostOrder(s *Statement, p *plan) {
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
		s.tree == nil || s.tree.Distinct ||
		r == nil || r.ordered == nil ||
		r.cardinality || r.groupedCardinality ||
		r.predicateNodes != 0 || len(r.predRoots) != 0 || r.scoreSlot >= 0 ||
		r.ordered.having != nil || r.ordered.havingEnd != r.ordered.projectionEnd ||
		len(r.ordered.order) == 0 {
		return
	}
	if len(r.outputs) != len(p.columns) || len(r.outputs) != len(s.names) {
		return
	}
	for i, root := range r.outputs {
		if root < 0 || int(root) >= len(r.nodes) {
			return
		}
		n := &r.nodes[root]
		if n.kind != statementScalarDependency || int(n.dependency) != i {
			return
		}
	}
	for _, ord := range r.ordered.order {
		if ord.root < 0 || int(ord.root) >= len(r.nodes) {
			return
		}
		n := &r.nodes[ord.root]
		if n.kind != statementScalarDependency {
			return
		}
		colIdx := int(n.dependency)
		if colIdx < 0 || colIdx >= len(p.columns) {
			return
		}
	}
	postOrder := r.ordered.columnarGroupPostOrder[:0]
	if cap(postOrder) < len(r.ordered.order) {
		postOrder = make([]planGroupPostOrder, 0, len(r.ordered.order))
	}
	for _, ord := range r.ordered.order {
		colIdx := int(r.nodes[ord.root].dependency)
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

func exprHasScalar(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprScalarCompare || expr.Kind == sqlast.ExprScalarIsNull ||
		expr.Kind == sqlast.ExprScalarTruth ||
		(expr.Kind == sqlast.ExprArrayQuant && expr.ScalarLeft != nil) ||
		(expr.Kind == sqlast.ExprLike && (expr.ScalarLeft != nil || expr.ScalarRight != nil)) {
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
		return sqlast.NewFeatureNotSupportedError(s.text, firstScalarExprPos(s.tree.Where),
			"computed scalar WHERE expressions must run before grouping and cannot yet share a grouped statement")
	}
	runtime := new(statementScalar)
	// Slot zero is a bound ==> node, so SCORE()'s slot starts unbound; the
	// post-compile score pass resolves it or fails the prepare.
	runtime.scoreSlot = -1
	if err := runtime.compileWhere(s, s.tree.Where); err != nil {
		return err
	}
	runtime.predicateNodes = len(runtime.nodes)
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
			outputStarts = append(outputStarts, int32(len(runtime.nodes)))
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
		runtime.ordered.projectionEnd = len(runtime.nodes)
		runtime.ordered.havingEnd = runtime.ordered.projectionEnd
		if exprHasScalar(s.tree.Having) {
			runtime.predRoots = append(runtime.predRoots, -1)
			root, err := runtime.compileFilterPredicate(s, s.tree.Having)
			if err != nil {
				return err
			}
			runtime.predRoots = append(runtime.predRoots, root)
			runtime.ordered.havingEnd = len(runtime.nodes)
		} else if err := runtime.compileHavingDependencies(s, s.tree.Having); err != nil {
			return err
		}
		for i := range s.tree.OrderBy {
			term := &s.tree.OrderBy[i]
			var start, end, root int32
			if term.Scalar != nil {
				start = int32(len(runtime.nodes))
				var err error
				root, err = runtime.compileExpr(s, term.Scalar)
				if err != nil {
					return err
				}
				end = int32(len(runtime.nodes))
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
				start = int32(len(runtime.nodes))
				var err error
				root, err = runtime.compileDependency(s, term.Path, sqlast.AggNone, term.Pos)
				if err != nil {
					return err
				}
				end = root + 1
			}
			runtime.ordered.order = append(runtime.ordered.order, statementScalarOrder{
				start: start, end: end, root: root, desc: term.Desc, nulls: term.Nulls,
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
	if r == nil || expr == nil || root < 0 || int(root) >= len(r.nodes) {
		return
	}
	node := &r.nodes[root]
	switch expr.Kind {
	case sqlast.ScalarNull:
		node.representation = OutputSQLText
	case sqlast.ScalarLiteral:
		switch expr.Value.Kind {
		case sqlast.OperandString:
			node.representation = OutputSQLText
		case sqlast.OperandNumber:
			// PostgreSQL types a numeric constant by its spelling: int4 when
			// it fits, then int8, else numeric.
			node.representation = numericRepresentation(sqlast.ScalarType(expr))
		case sqlast.OperandBool:
			node.representation = OutputSQLBool
		case sqlast.OperandParam:
			if s != nil {
				node.representation = parameterTypeOutputRepresentation(
					s.ParameterType(expr.Value.Ordinal),
				)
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
	if expr.Kind == sqlast.ExprScalarCompare || expr.Kind == sqlast.ExprScalarIsNull ||
		expr.Kind == sqlast.ExprScalarTruth ||
		(expr.Kind == sqlast.ExprArrayQuant && expr.ScalarLeft != nil) ||
		(expr.Kind == sqlast.ExprLike && (expr.ScalarLeft != nil || expr.ScalarRight != nil)) {
		return expr.Pos
	}
	for _, kid := range expr.Kids {
		if exprHasScalar(kid) {
			return firstScalarExprPos(kid)
		}
	}
	return expr.Pos
}

func (r *statementScalar) compileExpr(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	if expr == nil {
		return 0, fmt.Errorf("query: nil scalar expression")
	}
	switch expr.Kind {
	case sqlast.ScalarPath:
		return r.compileDependency(s, expr.Path, sqlast.AggNone, expr.Pos)
	case sqlast.ScalarAggregate:
		if scalarAggregateExtended(expr) {
			// The grouped scan reduces one plain path per dependency; an
			// argument expression, FILTER, DISTINCT or ordered input it
			// cannot carry must not be silently dropped.
			return 0, sqlast.NewFeatureNotSupportedError(s.text, expr.Pos,
				"an expression over a DISTINCT, FILTER or ordered aggregate is not supported yet; select the aggregate as its own column")
		}
		return r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
	case sqlast.ScalarLiteral:
		representation := OutputJSON
		if expr.Value.Kind == sqlast.OperandParam && s != nil {
			representation = parameterTypeOutputRepresentation(
				s.ParameterType(expr.Value.Ordinal),
			)
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarLiteral, operand: expr.Value, pos: expr.Pos,
			representation: representation,
			sqlType:        r.literalType(s, expr.Value),
		})
	case sqlast.ScalarNull:
		r.nodes = append(r.nodes, statementScalarNode{kind: statementScalarNull, pos: expr.Pos})
	case sqlast.ScalarUnary:
		if expr.Op != sqlast.ScalarPositive && expr.Op != sqlast.ScalarNegative {
			return 0, fmt.Errorf("query: invalid scalar unary operation %d", expr.Op)
		}
		left, err := r.compileExpr(s, expr.Left)
		if err != nil {
			return 0, err
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarUnary, op: expr.Op, left: left, right: -1, pos: expr.Pos,
			sqlType: sqlast.NegateType(r.nodes[left].sqlType),
		})
	case sqlast.ScalarBinary:
		if expr.Op.Conditional() {
			root, err := r.compileConditional(s, expr)
			if err == nil {
				r.nodes[root].sqlType = sqlast.ScalarType(expr)
			}
			return root, err
		}
		if expr.Op > sqlast.ScalarConcat && !expr.Op.VectorDistance() &&
			expr.Op != sqlast.ScalarSubscript && expr.Op != sqlast.ScalarTSMatch &&
			expr.Op != sqlast.ScalarOverlaps {
			return 0, fmt.Errorf("query: invalid scalar binary operation %d", expr.Op)
		}
		left, err := r.compileExpr(s, expr.Left)
		if err != nil {
			return 0, err
		}
		right, err := r.compileExpr(s, expr.Right)
		if err != nil {
			return 0, err
		}
		if expr.Op.VectorDistance() || expr.Op == sqlast.ScalarTSMatch || expr.Op == sqlast.ScalarOverlaps {
			r.hasExtOrCustom = true
		} else if expr.Op == sqlast.ScalarModulo {
			ld, rd := r.nodeDomain(left), r.nodeDomain(right)
			if ld != caseDomainNumeric && rd != caseDomainNumeric {
				r.hasExtOrCustom = true
			}
		}
		isJSON := false
		isInterval := false
		var tsKind sqlast.TimestampTypeKind
		switch expr.Op {
		case sqlast.ScalarConcat:
			isJSON = r.nodes[left].isJSON || r.nodes[right].isJSON
		case sqlast.ScalarSubtract:
			isJSON = r.nodes[left].isJSON
			if r.nodes[left].isTimestamp && r.nodes[right].isInterval {
				tsKind = r.nodes[left].timestampKind
				if tsKind == sqlast.TimestampTypeNone {
					tsKind = sqlast.TimestampTypeWithTZ
				}
			}
		case sqlast.ScalarAdd:
			if r.nodes[left].isTimestamp && r.nodes[right].isInterval {
				tsKind = r.nodes[left].timestampKind
				if tsKind == sqlast.TimestampTypeNone {
					tsKind = sqlast.TimestampTypeWithTZ
				}
			} else if r.nodes[left].isInterval && r.nodes[right].isTimestamp {
				tsKind = r.nodes[right].timestampKind
				if tsKind == sqlast.TimestampTypeNone {
					tsKind = sqlast.TimestampTypeWithTZ
				}
			}
		case sqlast.ScalarMultiply:
			isInterval = r.nodes[left].isInterval || r.nodes[right].isInterval
		case sqlast.ScalarDivide:
			isInterval = r.nodes[left].isInterval
		}
		var sqlType sqlast.SQLType
		if _, arithmetic := decimalOperation(expr.Op); arithmetic && !isInterval && tsKind == sqlast.TimestampTypeNone {
			r.inferParameterOperand(left, right)
			r.inferParameterOperand(right, left)
			sqlType = sqlast.ArithmeticType(r.nodes[left].sqlType, r.nodes[right].sqlType)
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarBinary, op: expr.Op, left: left, right: right, pos: expr.Pos,
			isJSON: isJSON, isInterval: isInterval, isTimestamp: tsKind != sqlast.TimestampTypeNone, timestampKind: tsKind,
			sqlType: sqlType,
		})
	case sqlast.ScalarCast:
		if expr.Cast > sqlast.ScalarCastVector {
			return 0, fmt.Errorf("query: invalid scalar CAST target %d", expr.Cast)
		}
		if expr.TypedConstant && expr.Cast == sqlast.ScalarCastNumeric && expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral && expr.Left.Value.Kind == sqlast.OperandNumber {
			// The parser already validated width and normalized the integer.
			r.nodes = append(r.nodes, statementScalarNode{kind: statementScalarLiteral, cast: expr.Cast, operand: expr.Left.Value, pos: expr.Pos, representation: OutputSQLNumber, sqlType: sqlast.CastType(expr.Cast, expr.CastHint)})
			break
		}
		castTSKind := expr.CastHint.TimestampTypeKind()
		if operand, typed, ok, err := foldTextBooleanConstant(expr); err != nil {
			return 0, err
		} else if typed && ok {
			representation := OutputSQLText
			if expr.Cast == sqlast.ScalarCastBoolean {
				representation = OutputSQLBool
			}
			r.nodes = append(r.nodes, statementScalarNode{
				kind: statementScalarLiteral, cast: expr.Cast,
				operand: operand, pos: expr.Pos, representation: representation,
				sqlType:       sqlast.CastType(expr.Cast, expr.CastHint),
				isJSON:        expr.Cast == sqlast.ScalarCastJSON,
				isInterval:    expr.CastHint == sqlast.ScalarCastHintInterval,
				isTimestamp:   castTSKind != sqlast.TimestampTypeNone,
				timestampKind: castTSKind,
			})
			break
		}
		left, err := r.compileExpr(s, expr.Left)
		if err != nil {
			return 0, err
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarCast, cast: expr.Cast, left: left, right: -1, pos: expr.Pos,
			sqlType:       sqlast.CastType(expr.Cast, expr.CastHint),
			isJSON:        expr.Cast == sqlast.ScalarCastJSON,
			isInterval:    expr.CastHint == sqlast.ScalarCastHintInterval,
			isTimestamp:   castTSKind != sqlast.TimestampTypeNone,
			timestampKind: castTSKind,
		})
	case sqlast.ScalarCase:
		root, err := r.compileCase(s, expr)
		if err == nil {
			r.nodes[root].sqlType = sqlast.ScalarType(expr)
		}
		return root, err
	case sqlast.ScalarScore:
		// The ==> slot and the hidden text column resolve after ==> slots
		// are numbered; until the score pass runs, dependency stays -1 so
		// any evaluation before binding fails closed in evalNodes.
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarScore, dependency: -1, left: -1, right: -1, pos: expr.Pos,
		})
	case sqlast.ScalarFunc:
		argNodes := make([]int32, len(expr.Whens))
		for i := range expr.Whens {
			compiledArg, err := r.compileExpr(s, expr.Whens[i].Result)
			if err != nil {
				return 0, err
			}
			argNodes[i] = compiledArg
		}
		compiledRegex := r.precompileLiteralRegexFunc(expr.Value.Text, argNodes)
		switch expr.Value.Text {
		case "graph_edges", "graph_path", "graph_cost", "graph_distance", "graph_reachable", "graph_node_count":
			want := 2
			if expr.Value.Text == "graph_node_count" {
				want = 0
			}
			if expr.Value.Text == "graph_edges" || expr.Value.Text == "graph_path" || expr.Value.Text == "graph_cost" {
				if len(argNodes) < 3 || len(argNodes) > 6 {
					return 0, fmt.Errorf("%w: %s expects a graph, two IDs, optional weight and optional filter pair", ErrScalarType, expr.Value.Text)
				}
				want = len(argNodes) - 1
				for i := 3; i < len(argNodes); i++ {
					if len(argNodes) >= 5 && i == len(argNodes)-1 {
						break
					}
					col := &r.nodes[argNodes[i]]
					if col.kind != statementScalarLiteral || col.operand.Kind != sqlast.OperandString || col.operand.Text == "" {
						return 0, fmt.Errorf("%w: graph columns must be nonempty string literals", ErrScalarType)
					}
				}
			}
			if len(argNodes) == want+1 {
				node := &r.nodes[argNodes[0]]
				if node.kind != statementScalarLiteral || node.operand.Kind != sqlast.OperandString || node.operand.Text == "" {
					return 0, fmt.Errorf("%w: a named graph requires a nonempty string literal", ErrScalarType)
				}
			}
			// Keep graph state off the common scalar program on both
			// 32- and 64-bit targets. Only the binding changes at execution.
			if r.extState == nil {
				r.extState = new(extEvalState)
			}
			if expr.Value.Text == "graph_edges" {
				r.extState.graphEdges = true
			}
		default:
			if maybeExtOrCustomFuncName(expr.Value.Text) {
				r.hasExtOrCustom = true
			}
		}
		fnTSKind := timestampReturningFuncKind(expr.Value.Text)
		if expr.Value.Text == "date_trunc" && len(argNodes) >= 2 && r.nodes[argNodes[1]].isTimestamp {
			fnTSKind = r.nodes[argNodes[1]].timestampKind
			if fnTSKind == sqlast.TimestampTypeNone {
				fnTSKind = sqlast.TimestampTypeWithTZ
			}
		}
		var funcType sqlast.SQLType
		if expr.Value.Text == "abs" {
			// abs keeps its numeric argument's type (int2abs ... float8abs).
			funcType = sqlast.ScalarType(expr)
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarFunc, dependency: -1, left: -1, right: -1,
			pos: expr.Pos, funcName: expr.Value.Text, funcArgs: argNodes,
			compiledRegex: compiledRegex, sqlType: funcType,
			isJSON:        isJSONReturningFunc(expr.Value.Text),
			isTimestamp:   fnTSKind != sqlast.TimestampTypeNone,
			timestampKind: fnTSKind,
		})
	case sqlast.ScalarPredicate:
		return r.compileScalarPredicate(s, expr)
	case sqlast.ScalarSubquery:
		return r.compileScalarSubquery(s, expr)
	default:
		return 0, fmt.Errorf("query: invalid scalar expression kind %d", expr.Kind)
	}
	return int32(len(r.nodes) - 1), nil
}

func regexFuncArgPositions(funcName string, argc int) (patIdx, flagsIdx int, ok bool) {
	switch funcName {
	case "regexp_like", "regexp_count", "regexp_substr":
		if argc == 2 {
			return 1, -1, true
		}
		if argc == 3 {
			return 1, 2, true
		}
	case "regexp_replace":
		if argc == 3 {
			return 1, -1, true
		}
		if argc == 4 {
			return 1, 3, true
		}
	}
	return -1, -1, false
}

func (r *statementScalar) precompileLiteralRegexFunc(funcName string, argNodes []int32) *compiledPGRegexp {
	patPos, flagsPos, ok := regexFuncArgPositions(funcName, len(argNodes))
	if !ok {
		return nil
	}
	patNode := &r.nodes[argNodes[patPos]]
	if patNode.kind != statementScalarLiteral || patNode.operand.Kind != sqlast.OperandString {
		return nil
	}
	flags := ""
	if flagsPos >= 0 {
		flagsNode := &r.nodes[argNodes[flagsPos]]
		if flagsNode.kind != statementScalarLiteral || flagsNode.operand.Kind != sqlast.OperandString {
			return nil
		}
		flags = flagsNode.operand.Text
	}
	cr, err := cachedCompiledPGRegexp(patNode.operand.Text, flags)
	if err != nil {
		// Defer invalid-pattern errors until runtime so dead CASE arms,
		// filtered rows, and strict NULL propagation retain exact SQL semantics.
		return nil
	}
	return cr
}

func (r *statementScalar) precompileBoundRegexFunc(funcName string, argNodes []int32) *compiledPGRegexp {
	patPos, flagsPos, ok := regexFuncArgPositions(funcName, len(argNodes))
	if !ok {
		return nil
	}
	patNode := &r.nodes[argNodes[patPos]]
	if patNode.kind != statementScalarLiteral || !patNode.known || patNode.bound.kind != kindString {
		return nil
	}
	flags := ""
	if flagsPos >= 0 {
		flagsNode := &r.nodes[argNodes[flagsPos]]
		if flagsNode.kind != statementScalarLiteral || !flagsNode.known || flagsNode.bound.kind != kindString {
			return nil
		}
		flags = flagsNode.bound.sval
	}
	cr, err := cachedCompiledPGRegexp(patNode.bound.sval, flags)
	if err != nil {
		return nil
	}
	return cr
}

// foldTextBooleanConstant performs PostgreSQL's analysis-time typinput for a
// source-independent BOOL/TEXT cast chain. The resulting program contains one
// literal node and no row-time cast. Parameters and data dependencies remain
// ordinary cast programs because their values are not known at prepare.
func foldTextBooleanConstant(expr *sqlast.ScalarExpr) (sqlast.Operand, bool, bool, error) {
	if expr == nil {
		return sqlast.Operand{}, false, false, nil
	}
	if expr.Kind == sqlast.ScalarLiteral {
		if expr.Value.Kind == sqlast.OperandParam {
			return sqlast.Operand{}, false, false, nil
		}
		return expr.Value, false, true, nil
	}
	if expr.Kind != sqlast.ScalarCast ||
		(expr.Cast != sqlast.ScalarCastText && expr.Cast != sqlast.ScalarCastBoolean) {
		return sqlast.Operand{}, false, false, nil
	}
	operand, typed, ok, err := foldTextBooleanConstant(expr.Left)
	if err != nil || !ok {
		return sqlast.Operand{}, typed, ok, err
	}
	typed = typed || expr.TypedConstant
	// Ordinary CAST remains lazy: a dead CASE arm or a projection eliminated
	// by WHERE/OFFSET must not start failing at prepare. PostgreSQL typed-string
	// constants are the explicit analysis-time exception represented here.
	if !typed {
		return operand, false, true, nil
	}
	if expr.Cast == sqlast.ScalarCastText {
		switch operand.Kind {
		case sqlast.OperandString:
			if tsKind := expr.CastHint.TimestampTypeKind(); tsKind != sqlast.TimestampTypeNone {
				if canonical, ok := sqlast.CanonicalizeTimestampForKind(operand.Text, tsKind); ok {
					operand.Text = canonical
				}
			}
			return operand, true, true, nil
		case sqlast.OperandBool:
			text := "false"
			if operand.Bool {
				text = "true"
			}
			return sqlast.Operand{Kind: sqlast.OperandString, Text: text, Pos: expr.Pos}, true, true, nil
		case sqlast.OperandNumber:
			return sqlast.Operand{Kind: sqlast.OperandString, Text: operand.Text, Pos: expr.Pos}, true, true, nil
		default:
			return sqlast.Operand{}, true, false, nil
		}
	}
	switch operand.Kind {
	case sqlast.OperandBool:
		return operand, true, true, nil
	case sqlast.OperandString:
		value, valid := pginput.Boolean(operand.Text)
		if !valid {
			// This is an ordinary outer cast over a valid typed TEXT constant,
			// not BOOL 'value' typinput. Keep it in the lazy runtime program so
			// an unreachable CASE arm or eliminated projection cannot fail at
			// prepare. A direct invalid BOOL typed constant was already rejected
			// by the parser before compilation.
			return sqlast.Operand{}, true, false, nil
		}
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: value, Pos: expr.Pos}, true, true, nil
	default:
		return sqlast.Operand{}, true, false, nil
	}
}

func (r *statementScalar) compileDependency(
	s *Statement,
	path *sqlast.PathExpr,
	agg sqlast.AggKind,
	pos int,
) (int32, error) {
	return r.compileDependencySpec(path, agg, s.spec(path), pos), nil
}

func (r *statementScalar) compileDependencySpec(path *sqlast.PathExpr, agg sqlast.AggKind, spec string, pos int) int32 {
	var pathType sqlast.SQLType
	if path != nil {
		pathType = path.Type
	}
	sqlType := pathType
	if agg != sqlast.AggNone {
		sqlType = sqlast.AggregateType(agg, pathType)
	}
	for i := range r.deps {
		dep := &r.deps[i]
		if dep.agg == agg && dep.spec == spec {
			r.nodes = append(r.nodes, statementScalarNode{
				kind: statementScalarDependency, dependency: int32(i), right: -1, pos: pos,
				sqlType: sqlType,
			})
			return int32(len(r.nodes) - 1)
		}
	}
	r.deps = append(r.deps, statementScalarDependencySpec{path: path, agg: agg, spec: spec})
	if agg != sqlast.AggNone {
		r.hasAggregate = true
	}
	r.nodes = append(r.nodes, statementScalarNode{
		kind: statementScalarDependency, dependency: int32(len(r.deps) - 1), right: -1, pos: pos,
		sqlType: sqlType,
	})
	return int32(len(r.nodes) - 1)
}

func (r *statementScalar) compileWhere(s *Statement, expr *sqlast.Expr) error {
	if expr == nil || !exprHasScalar(expr) {
		return nil
	}
	terms := []*sqlast.Expr{expr}
	if expr.Kind == sqlast.ExprAnd {
		terms = expr.Kids
	}
	for _, term := range terms {
		if !exprHasScalar(term) {
			continue
		}
		root, err := r.compileFilterPredicate(s, term)
		if err != nil {
			return err
		}
		r.predRoots = append(r.predRoots, root)
	}
	return nil
}

// WHERE and HAVING both retain exactly TRUE. Use the shared searched-CASE
// evaluator for mixed path/scalar trees to preserve NULL, short-circuiting,
// and runtime operand checks at the appropriate row or grouped stage.
func (r *statementScalar) compileFilterPredicate(s *Statement, expr *sqlast.Expr) (int32, error) {
	if exprEntirelyScalar(expr) {
		return r.compilePredicate(s, expr)
	}
	value := &sqlast.ScalarExpr{Kind: sqlast.ScalarCase, Pos: expr.Pos,
		Whens: []sqlast.ScalarWhen{{Predicate: expr, Result: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}}}},
		Else:  &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool}},
	}
	return r.compilePredicate(s, &sqlast.Expr{Kind: sqlast.ExprScalarTruth, ScalarLeft: value, Pos: expr.Pos})
}

func exprEntirelyScalar(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.ExprScalarCompare, sqlast.ExprScalarIsNull, sqlast.ExprScalarTruth:
		return true
	case sqlast.ExprArrayQuant:
		return expr.ScalarLeft != nil
	case sqlast.ExprLike:
		return expr.ScalarLeft != nil || expr.ScalarRight != nil
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range expr.Kids {
			if !exprEntirelyScalar(kid) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (r *statementScalar) compilePredicate(s *Statement, expr *sqlast.Expr) (int32, error) {
	if expr.Kind == sqlast.ExprExists {
		return r.compilePredicate(s, existsTruth(expr))
	}
	node := statementScalarPredicate{kind: expr.Kind, op: expr.Op, left: -1, right: -1, negated: expr.Negated}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range expr.Kids {
			index, err := r.compilePredicate(s, kid)
			if err != nil {
				return 0, err
			}
			node.kids = append(node.kids, index)
		}
	case sqlast.ExprScalarCompare:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return 0, err
		}
		right, err := r.compileExpr(s, expr.ScalarRight)
		if err != nil {
			return 0, err
		}
		node.left, node.right = left, right
	case sqlast.ExprScalarIsNull:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return 0, err
		}
		node.left = left
	case sqlast.ExprScalarTruth:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return 0, err
		}
		domain := r.nodeDomain(left)
		if domain != caseDomainDynamic && domain != caseDomainNull && domain != caseDomainBoolean {
			return 0, &ScalarTypeError{Pos: expr.Pos, Operation: "Boolean predicate", Left: r.nodeType(left), Right: TypeBool}
		}
		r.nodes = append(r.nodes, statementScalarNode{kind: statementScalarBooleanNode, left: left, pos: expr.Pos})
		node.left = int32(len(r.nodes) - 1)
	case sqlast.ExprArrayQuant:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return 0, err
		}
		node.left = left
		node.insensitive = expr.Insensitive
		node.pos = expr.Pos
		if expr.ScalarRight != nil {
			rhsIdx, err := r.compileExpr(s, expr.ScalarRight)
			if err != nil {
				return 0, err
			}
			// A literal or placeholder is bound once as an element list; a
			// computed array (a function result) is read per row as JSON.
			r.nodes[rhsIdx].arrayParam = r.nodes[rhsIdx].kind == statementScalarLiteral
			node.right = rhsIdx
		} else if expr.Path != nil {
			rhsIdx, err := r.compileDependency(s, expr.Path, sqlast.AggNone, expr.Pos)
			if err != nil {
				return 0, err
			}
			node.right = rhsIdx
		} else {
			return 0, fmt.Errorf("query: malformed scalar ANY/ALL predicate")
		}
	case sqlast.ExprLike:
		var left int32
		var err error
		if expr.ScalarLeft != nil {
			left, err = r.compileExpr(s, expr.ScalarLeft)
		} else {
			left, err = r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		}
		if err != nil {
			return 0, err
		}
		var right int32
		if expr.ScalarRight != nil {
			right, err = r.compileExpr(s, expr.ScalarRight)
			if err != nil {
				return 0, err
			}
		} else {
			right = r.compileCaseOperand(expr.Value)
		}
		node.left = left
		node.right = right
		node.insensitive = expr.Insensitive
		node.pos = expr.Pos
		if expr.ScalarRight == nil && expr.Value.Kind == sqlast.OperandString {
			if err := validateLikePattern(expr.Value.Text); err != nil {
				return 0, fmt.Errorf("query: invalid LIKE pattern: %w", err)
			}
		}
	default:
		return 0, fmt.Errorf("query: invalid scalar predicate kind %d", expr.Kind)
	}
	r.predicates = append(r.predicates, node)
	return int32(len(r.predicates) - 1), nil
}

func (r *statementScalar) ownsWhere(expr *sqlast.Expr) bool {
	return exprHasScalar(expr)
}

func (r *statementScalar) buildColumns(s *Statement, args []any) error {
	for i := range r.nodes {
		node := &r.nodes[i]
		if node.kind == statementScalarFunc {
			if node.compiledRegex == nil {
				node.boundRegex = r.precompileBoundRegexFunc(node.funcName, node.funcArgs)
			}
			continue
		}
		if node.kind != statementScalarLiteral {
			continue
		}
		if node.arrayParam {
			if s.prepareMode && node.operand.Kind == sqlast.OperandParam {
				node.boundArray = node.boundArray[:0]
				node.boundArrayHasNull = false
				node.boundArrayIsNull = false
				node.known = true
				continue
			}
			var rawArg any
			switch node.operand.Kind {
			case sqlast.OperandParam:
				rawArg = args[node.operand.Ordinal]
			case sqlast.OperandString:
				rawArg = node.operand.Text
			case sqlast.OperandNull:
				node.boundArray = node.boundArray[:0]
				node.boundArrayHasNull = false
				node.boundArrayIsNull = true
				node.known = false
				continue
			default:
				return fmt.Errorf("%w: ANY/ALL array operand must be an array parameter or literal", ErrParameterType)
			}
			parsed, hasNull, isNull, err := parseArrayParamScalars(node.boundArray, &s.c, rawArg)
			if err != nil {
				return err
			}
			node.boundArray = parsed
			node.boundArrayHasNull = hasNull
			node.boundArrayIsNull = isNull
			node.known = !isNull
			continue
		}
		value, known, err := s.operand(node.operand, args)
		if err != nil {
			return err
		}
		node.known = known
		if !known {
			node.bound = scalar{kind: kindNull}
			continue
		}
		literal, err := s.c.makeLiteral(value)
		if err != nil {
			return err
		}
		node.bound = classifyLiteral(literal)
		if node.operand.Kind == sqlast.OperandParam && node.sqlType.IsInteger() {
			if err := coerceIntegerParameter(node); err != nil {
				return err
			}
		}
	}
	for i := range r.deps {
		dep := &r.deps[i]
		if r.cardinality && i == 0 {
			s.q.columns = append(s.q.columns, Column{
				header: "__scalar_cardinality", cardinalityOnly: true,
			})
			continue
		}
		header := dep.spec
		if dep.agg != sqlast.AggNone {
			header = s.header(aggName(dep.agg), dep.spec)
		}
		s.q.columns = append(s.q.columns, Column{
			agg: aggKind(dep.agg), spec: dep.spec, header: header,
			argType: pathSQLType(dep.path),
		})
	}
	semanticAggregate := false
	for i := range r.semanticDeps {
		dep := &r.semanticDeps[i]
		if dep.agg != sqlast.AggNone {
			semanticAggregate = true
			continue
		}
		if r.hasLiveDependency(dep) {
			continue
		}
		s.q.columns = append(s.q.columns, Column{
			spec: dep.spec, header: dep.spec, semanticOnly: true,
		})
	}
	if semanticAggregate && !r.hasAggregate {
		// COUNT(*) supplies aggregate/group cardinality without reading or
		// reducing a statically unreachable aggregate argument.
		s.q.columns = append(s.q.columns, Column{
			agg: aggCount, header: "__scalar_aggregate", semanticOnly: true,
		})
	}
	return nil
}

func (r *statementScalar) hasSemanticAggregate() bool {
	for i := range r.semanticDeps {
		if r.semanticDeps[i].agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

func (r *statementScalar) hasLiveDependency(candidate *statementScalarDependencySpec) bool {
	for i := range r.deps {
		dep := &r.deps[i]
		if dep.agg == candidate.agg && dep.spec == candidate.spec {
			return true
		}
	}
	return false
}

func (r *statementScalar) nodeType(root int32) ValueType {
	if root < 0 || int(root) >= len(r.nodes) {
		return TypeAny
	}
	node := &r.nodes[root]
	switch node.kind {
	case statementScalarDependency:
		if r.deps[node.dependency].agg != sqlast.AggNone {
			return TypeNumber
		}
		return TypeAny
	case statementScalarLiteral:
		if valueType, ok := outputRepresentationValueType(node.representation); ok {
			return valueType
		}
		switch node.operand.Kind {
		case sqlast.OperandString:
			return TypeString
		case sqlast.OperandNumber:
			return TypeNumber
		case sqlast.OperandBool:
			return TypeBool
		default:
			return TypeAny
		}
	case statementScalarNull:
		return TypeNull
	case statementScalarBooleanNode:
		return TypeBool
	case statementScalarUnary:
		return TypeNumber
	case statementScalarBinary:
		if node.op == sqlast.ScalarConcat {
			switch r.nodeDomain(root) {
			case caseDomainText:
				return TypeString
			default:
				return TypeAny
			}
		}
		if node.op == sqlast.ScalarSubscript {
			return TypeAny
		}
		if node.op == sqlast.ScalarTSMatch || node.op == sqlast.ScalarOverlaps {
			return TypeBool
		}
		if node.op == sqlast.ScalarModulo {
			ld, rd := r.nodeDomain(node.left), r.nodeDomain(node.right)
			if ld == caseDomainText || rd == caseDomainText {
				return TypeBool
			}
			if ld == caseDomainNumeric || rd == caseDomainNumeric {
				return TypeNumber
			}
			return TypeAny
		}
		if node.op == sqlast.ScalarSubtract {
			switch r.nodeDomain(root) {
			case caseDomainNumeric:
				return TypeNumber
			case caseDomainText:
				return TypeString
			default:
				return TypeAny
			}
		}
		if node.op == sqlast.ScalarAdd {
			if r.nodeDomain(root) == caseDomainText {
				return TypeString
			}
			return TypeNumber
		}
		if node.op == sqlast.ScalarMultiply || node.op == sqlast.ScalarDivide {
			if node.isInterval {
				return TypeString
			}
			return TypeNumber
		}
		return TypeNumber
	case statementScalarCast:
		switch node.cast {
		case sqlast.ScalarCastText, sqlast.ScalarCastVector:
			return TypeString
		case sqlast.ScalarCastBoolean:
			return TypeBool
		case sqlast.ScalarCastNumeric:
			return TypeNumber
		default:
			return TypeAny
		}
	case statementScalarCaseNode:
		return r.cases[node.caseIndex].domain.schemaType()
	case statementScalarConditionalNode:
		if node.op.NullSafeComparison() {
			return TypeBool
		}
		return r.conditionals[node.conditionalIndex].domain.schemaType()
	case statementScalarScore:
		return TypeNumber
	case statementScalarFunc:
		return builtinScalarFuncValueType(node.funcName)
	case statementScalarPredicateNode:
		return TypeBool
	case statementScalarSubqueryNode:
		return r.subqueries.entries[node.subqueryIndex].outType
	default:
		return TypeAny
	}
}

func (r *statementScalar) appendSchema(dst []OutputColumn, names []string) []OutputColumn {
	for i := range r.outputs {
		root := r.outputs[i]
		var tsKind sqlast.TimestampTypeKind
		if root >= 0 && int(root) < len(r.nodes) && r.nodes[root].isTimestamp {
			tsKind = r.nodes[root].timestampKind
			if tsKind == sqlast.TimestampTypeNone {
				tsKind = sqlast.TimestampTypeWithTZ
			}
		}
		representation := r.nodeRepresentation(root)
		if representation == OutputSQLNumber && root >= 0 && int(root) < len(r.nodes) {
			representation = numericRepresentation(r.nodes[root].sqlType)
		}
		dst = append(dst, OutputColumn{
			Header: names[i], Ordinal: uint32(i), Type: r.types[i],
			Representation: representation,
			IsTimestamp:    tsKind != sqlast.TimestampTypeNone,
			TimestampKind:  tsKind,
		})
	}
	return dst
}

// typedRepresentation is the representation that the values of an expression
// give it, or that of its static type if they give none.
func typedRepresentation(values OutputRepresentation, t sqlast.SQLType) OutputRepresentation {
	if values == OutputJSON && (t == sqlast.SQLTypeText || t == sqlast.SQLTypeBool || t.IsNumeric()) {
		return extremeRepresentation(t)
	}
	return values
}

func (r *statementScalar) nodeRepresentation(root int32) OutputRepresentation {
	if root < 0 || int(root) >= len(r.nodes) {
		return OutputJSON
	}
	node := &r.nodes[root]
	switch node.kind {
	case statementScalarLiteral:
		return node.representation
	case statementScalarDependency:
		if r.deps[node.dependency].agg == sqlast.AggNone {
			return OutputJSON
		}
		return extremeRepresentation(node.sqlType)
	case statementScalarUnary:
		return OutputSQLNumber
	case statementScalarBinary:
		if node.op == sqlast.ScalarConcat {
			switch r.nodeDomain(root) {
			case caseDomainText:
				return OutputSQLText
			default:
				return OutputJSON
			}
		}
		if node.op == sqlast.ScalarSubscript {
			return OutputJSON
		}
		if node.op == sqlast.ScalarTSMatch || node.op == sqlast.ScalarOverlaps {
			return OutputSQLBool
		}
		if node.op == sqlast.ScalarModulo {
			if node.sqlType.IsNumeric() {
				return OutputSQLNumber
			}
			ld, rd := r.nodeDomain(node.left), r.nodeDomain(node.right)
			if ld == caseDomainText || rd == caseDomainText {
				return OutputSQLBool
			}
			if ld == caseDomainNumeric || rd == caseDomainNumeric {
				return OutputSQLNumber
			}
			return OutputJSON
		}
		if node.op == sqlast.ScalarSubtract {
			switch r.nodeDomain(root) {
			case caseDomainNumeric:
				return OutputSQLNumber
			case caseDomainText:
				return OutputSQLText
			default:
				return OutputJSON
			}
		}
		if node.op == sqlast.ScalarAdd {
			if r.nodeDomain(root) == caseDomainText {
				return OutputSQLText
			}
			return OutputSQLNumber
		}
		if node.op == sqlast.ScalarMultiply || node.op == sqlast.ScalarDivide {
			if node.isInterval {
				return OutputSQLText
			}
			return OutputSQLNumber
		}
		return OutputSQLNumber
	case statementScalarCast:
		switch node.cast {
		case sqlast.ScalarCastText, sqlast.ScalarCastVector:
			return OutputSQLText
		case sqlast.ScalarCastBoolean:
			return OutputSQLBool
		case sqlast.ScalarCastNumeric:
			return OutputSQLNumber
		default:
			return OutputJSON
		}
	case statementScalarCaseNode:
		return typedRepresentation(r.cases[node.caseIndex].domain.representation(), node.sqlType)
	case statementScalarConditionalNode:
		if node.op.NullSafeComparison() {
			return OutputSQLBool
		}
		return typedRepresentation(r.conditionals[node.conditionalIndex].domain.representation(), node.sqlType)
	case statementScalarScore:
		return OutputSQLNumber
	case statementScalarFunc:
		return builtinScalarFuncRepresentation(node.funcName)
	case statementScalarPredicateNode:
		return OutputSQLBool
	case statementScalarSubqueryNode:
		return r.subqueries.entries[node.subqueryIndex].outRepr
	default:
		return OutputJSON
	}
}

func (r *statementScalar) evalNodes(
	result *Result,
	row, start, end int,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) error {
	r.values = resize(r.values, len(r.nodes))
	for i := start; i < end; i++ {
		// One source row may carry the parser's full bounded scalar program
		// (many output expressions, each with nested arithmetic). Row-level
		// checkpoints alone would make cancellation wait for that whole program.
		// The nil flag remains one predictable branch and the armed atomic load is
		// amortized across cancellationCheckMask+1 nodes.
		if err := cancellationCheckpoint(cancel, i-start); err != nil {
			return err
		}
		write := i
		node := &r.nodes[i]
		var value statementScalarValue
		switch node.kind {
		case statementScalarDependency:
			cell := result.Columns[node.dependency].Cells[row]
			value = statementScalarValue{cell: cell, direct: true}
			value.value = scalarFromResultCell(cell, arena)
		case statementScalarScore:
			var err error
			value, err = r.evalScore(result, row, node, arena)
			if err != nil {
				return err
			}
		case statementScalarFunc:
			var err error
			value, err = r.evalFunc(node, arena, intermediate, intermediateCharge, cancel)
			if err != nil {
				return err
			}
		case statementScalarLiteral:
			value.value = node.bound
		case statementScalarNull:
			value.value = scalar{kind: kindNull}
		case statementScalarUnary:
			left := r.values[node.left]
			if left.value.kind == kindNull {
				value.value = scalar{kind: kindNull}
				break
			}
			if left.value.kind != kindNumber {
				return &ScalarTypeError{Pos: node.pos, Operation: scalarOperationName(node.op), Left: valueTypeOfScalar(left.value), Right: TypeAny}
			}
			if node.sqlType.IsInteger() {
				v, err := evalIntegerNegate(node, left.value)
				if err != nil {
					return err
				}
				value.value = scalar{kind: kindNumber, isInt: true, ival: v}
				break
			}
			if node.op == sqlast.ScalarPositive {
				value = left
				break
			}
			if left.value.isInt && left.value.ival != math.MinInt64 {
				value.value = scalar{kind: kindNumber, isInt: true, ival: -left.value.ival}
				break
			}
			var leftBuf [24]byte
			leftNum := scalarIntNum(left.value, &leftBuf)
			start := len(*arena)
			var err error
			*arena, _, err = r.decimal.binary(sqlScalarSubtract, zeroNumberBytes, leftNum, node.pos, *arena, budget)
			if err != nil {
				return err
			}
			value.value = classifyComputedNumber((*arena)[start:])
		case statementScalarBinary:
			left, right := r.values[node.left], r.values[node.right]
			if left.value.kind == kindNull || right.value.kind == kindNull {
				value.value = scalar{kind: kindNull}
				break
			}
			if node.op == sqlast.ScalarSubscript {
				subVal, subErr := evalScalarSubscript(left, right, arena)
				if subErr != nil {
					return subErr
				}
				value = subVal
				break
			}
			if node.op == sqlast.ScalarTSMatch {
				tsVal, tsErr := r.evalTSMatch(left, right)
				if tsErr != nil {
					return tsErr
				}
				value = tsVal
				break
			}
			if node.op == sqlast.ScalarOverlaps {
				ovVal, ovErr := evalScalarOverlaps(left, right)
				if ovErr != nil {
					return ovErr
				}
				value = ovVal
				break
			}
			if node.op.VectorDistance() {
				vecVal, vecErr := r.evalVectorBinaryOp(node.op, left, right, arena)
				if vecErr != nil {
					return vecErr
				}
				value = vecVal
				break
			}
			if node.op == sqlast.ScalarConcat {
				if r.isTSVectorScalarNode(node.left) || r.isTSVectorScalarNode(node.right) {
					tsvVal, tsvErr := r.evalTSVectorConcat(left, right, arena)
					if tsvErr != nil {
						return tsvErr
					}
					value = tsvVal
					break
				}
				if left.value.kind == kindContainer || right.value.kind == kindContainer ||
					r.nodes[node.left].isJSON || r.nodes[node.right].isJSON {
					jbVal, jbErr := evalJSONBConcat(left, right, arena, intermediate, intermediateCharge)
					if jbErr != nil {
						return jbErr
					}
					value = jbVal
					break
				}
				if left.value.kind != kindString || right.value.kind != kindString {
					return &ScalarTypeError{Pos: node.pos, Operation: "concatenation", Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value)}
				}
				need := saturatedBytes(int64(len(left.value.sval)), int64(len(right.value.sval)))
				if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar concatenation workspace"); err != nil {
					return err
				}
				growScalarArena(arena, int(need))
				start := len(*arena)
				*arena = append(*arena, left.value.sval...)
				*arena = append(*arena, right.value.sval...)
				value.value = scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])}
				break
			}
			if node.op == sqlast.ScalarSubtract && left.value.kind == kindContainer {
				jbVal, jbErr := evalJSONBDelete(node.pos, left, right, arena, intermediate, intermediateCharge)
				if jbErr != nil {
					return jbErr
				}
				value = jbVal
				break
			}
			if (node.op == sqlast.ScalarAdd || node.op == sqlast.ScalarSubtract) &&
				left.value.kind == kindString && right.value.kind == kindString {
				if out, ok := evalTimestampIntervalArith(arena, left.value.sval, right.value.sval, node.op == sqlast.ScalarSubtract); ok {
					value.value = out
					break
				}
			}
			if node.op == sqlast.ScalarMultiply {
				if left.value.kind == kindNumber && right.value.kind == kindString && r.nodes[node.right].isInterval {
					if factor, ok := scalarNumberToFloat64(left.value); ok {
						if out, scaled := evalIntervalScale(arena, right.value.sval, factor, false); scaled {
							value.value = out
							break
						}
					}
				} else if left.value.kind == kindString && right.value.kind == kindNumber && r.nodes[node.left].isInterval {
					if factor, ok := scalarNumberToFloat64(right.value); ok {
						if out, scaled := evalIntervalScale(arena, left.value.sval, factor, false); scaled {
							value.value = out
							break
						}
					}
				}
			}
			if node.op == sqlast.ScalarDivide && left.value.kind == kindString && right.value.kind == kindNumber && r.nodes[node.left].isInterval {
				if factor, ok := scalarNumberToFloat64(right.value); ok {
					if _, _, _, _, isInterval := parsePGInterval(left.value.sval); isInterval {
						if factor == 0 {
							return &ScalarDivisionByZeroError{Pos: node.pos}
						}
						if out, scaled := evalIntervalScale(arena, left.value.sval, factor, true); scaled {
							value.value = out
							break
						}
					}
				}
			}
			if node.op == sqlast.ScalarModulo &&
				left.value.kind == kindString && right.value.kind == kindString {
				simVal, simErr := r.evalTrgmSimilarityOp(left, right)
				if simErr != nil {
					return simErr
				}
				value = simVal
				break
			}
			if left.value.kind != kindNumber || right.value.kind != kindNumber {
				return &ScalarTypeError{Pos: node.pos, Operation: scalarOperationName(node.op), Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value)}
			}
			if node.sqlType.IsInteger() {
				v, err := evalIntegerBinary(node, left.value, right.value)
				if err != nil {
					return err
				}
				value.value = scalar{kind: kindNumber, isInt: true, ival: v}
				break
			}
			if left.value.isInt && right.value.isInt {
				if fast, ok := evalInt64Binary(node.op, left.value.ival, right.value.ival); ok {
					value.value = scalar{kind: kindNumber, isInt: true, ival: fast}
					break
				}
			}
			op, ok := decimalOperation(node.op)
			if !ok {
				return fmt.Errorf("query: invalid scalar operation %d", node.op)
			}
			if op == sqlScalarDivide && node.sqlType.IsInteger() {
				op = sqlScalarIntegerDivide
			}
			var leftBuf, rightBuf [24]byte
			leftNum := scalarIntNum(left.value, &leftBuf)
			rightNum := scalarIntNum(right.value, &rightBuf)
			start := len(*arena)
			var err error
			*arena, _, err = r.decimal.binary(op, leftNum, rightNum, node.pos, *arena, budget)
			if err != nil {
				return err
			}
			value.value = classifyComputedNumber((*arena)[start:])
		case statementScalarCast:
			left := r.values[node.left]
			if node.cast != sqlast.ScalarCastNumeric || !node.sqlType.IsInteger() {
				materializeIntScalar(&left, arena)
			}
			var err error
			value, err = r.evalCast(
				node, left, arena, budget,
				intermediate, intermediateCharge,
			)
			if err != nil {
				return err
			}
		case statementScalarBooleanNode:
			value = r.values[node.left]
			if value.value.kind != kindNull && value.value.kind != kindBool {
				return &ScalarTypeError{Pos: node.pos, Operation: "Boolean predicate", Left: valueTypeOfScalar(value.value), Right: TypeBool}
			}
		case statementScalarConditionalNode:
			var err error
			value, err = r.evalConditional(result, row, node, arena, budget,
				intermediate, intermediateCharge, cancel)
			if err != nil {
				return err
			}
			if node.skip <= int32(i) || int(node.skip) > end {
				return fmt.Errorf("query: malformed scalar conditional program range")
			}
			i = int(node.skip) - 1
		case statementScalarCaseNode:
			var err error
			value, err = r.evalCase(
				result, row, node, arena, budget,
				intermediate, intermediateCharge, cancel,
			)
			if err != nil {
				return err
			}
			if node.skip <= int32(i) || int(node.skip) > end {
				return fmt.Errorf("query: malformed scalar CASE program range")
			}
			i = int(node.skip) - 1
		case statementScalarPredicateNode:
			truth, err := r.evalCasePredicate(
				result, row, node.left, arena, budget,
				intermediate, intermediateCharge, cancel,
			)
			if err != nil {
				return err
			}
			switch truth {
			case triTrue:
				value = statementScalarValue{value: scalar{kind: kindBool, bval: true}}
			case triFalse:
				value = statementScalarValue{value: scalar{kind: kindBool, bval: false}}
			default:
				value = statementScalarValue{value: scalar{kind: kindNull}}
			}
			if node.skip <= int32(i) || int(node.skip) > end {
				return fmt.Errorf("query: malformed scalar predicate program range")
			}
			i = int(node.skip) - 1
		case statementScalarSubqueryNode:
			var err error
			value, err = r.evalScalarSubqueryNode(node, result, row, arena)
			if err != nil {
				return err
			}
		}
		r.values[write] = value
	}
	return nil
}

func (r *statementScalar) validateResult(result *Result) error {
	if result == nil {
		return &ScalarResultShapeError{Dependency: 0, Rows: 0, Cells: -1}
	}
	for dependency := 0; dependency < r.resultDependencyColumns(); dependency++ {
		if dependency >= len(result.Columns) {
			return &ScalarResultShapeError{
				Dependency: dependency, Rows: result.RowCount, Cells: -1,
			}
		}
		if cells := len(result.Columns[dependency].Cells); cells != result.RowCount {
			return &ScalarResultShapeError{
				Dependency: dependency, Rows: result.RowCount, Cells: cells,
			}
		}
	}
	return nil
}

func (r *statementScalar) resultDependencyColumns() int {
	if r.groupedCardinality {
		return 0
	}
	return len(r.deps)
}

const maxRetainedScalarEvalArenaBytes = 64 << 10

func (r *statementScalar) resetEvalArena() {
	if cap(r.evalArena) > maxRetainedScalarEvalArenaBytes {
		r.evalArena = nil
		return
	}
	r.evalArena = r.evalArena[:0]
}

// clearValues severs every borrowed source/result view retained by the lazy
// scalar program while preserving the warmed slices themselves. CASE leaves
// unselected nodes untouched, so clearing only the nodes evaluated by the last
// row would let an earlier branch pin a Segment, snapshot page, or arena.
func (r *statementScalar) clearValues() {
	clear(r.values)
	clear(r.outputValues)
	r.resetEvalArena()
	if r.ordered != nil {
		clear(r.ordered.values)
		clear(r.ordered.cells)
	}
	if r.extState != nil {
		clear(r.extState.args[:])
		clear(r.extState.argsSlice)
		clear(r.extState.staged)
	}
}

var zeroNumberBytes = []byte("0")

func evalInt64Binary(op sqlast.ScalarOp, a, b int64) (int64, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return checkedAddInt64(a, b)
	case sqlast.ScalarSubtract:
		return checkedSubInt64(a, b)
	case sqlast.ScalarMultiply:
		return checkedMulInt64(a, b)
	default:
		return 0, false
	}
}

func scalarIntNum(v scalar, buf *[24]byte) []byte {
	if len(v.num) == 0 && v.isInt {
		return strconv.AppendInt(buf[:0], v.ival, 10)
	}
	return v.num
}

func materializeIntScalar(v *statementScalarValue, arena *[]byte) {
	if v.value.kind == kindNumber && v.value.isInt && len(v.value.num) == 0 {
		start := len(*arena)
		*arena = strconv.AppendInt(*arena, v.value.ival, 10)
		raw := (*arena)[start:len(*arena):len(*arena)]
		v.value.num = raw
		v.value.raw = raw
	}
}

func decimalOperation(op sqlast.ScalarOp) (sqlScalarArithmeticOp, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return sqlScalarAdd, true
	case sqlast.ScalarSubtract:
		return sqlScalarSubtract, true
	case sqlast.ScalarMultiply:
		return sqlScalarMultiply, true
	case sqlast.ScalarDivide:
		return sqlScalarDivide, true
	case sqlast.ScalarModulo:
		return sqlScalarModulo, true
	default:
		return 0, false
	}
}

func scalarOperationName(op sqlast.ScalarOp) string {
	switch op {
	case sqlast.ScalarAdd:
		return "addition"
	case sqlast.ScalarSubtract:
		return "subtraction"
	case sqlast.ScalarMultiply:
		return "multiplication"
	case sqlast.ScalarDivide:
		return "division"
	case sqlast.ScalarModulo:
		return "modulo"
	case sqlast.ScalarConcat:
		return "concatenation"
	case sqlast.ScalarSubscript:
		return "array subscript"
	case sqlast.ScalarTSMatch:
		return "text search match"
	case sqlast.ScalarOverlaps:
		return "overlaps"
	case sqlast.ScalarPositive:
		return "unary plus"
	default:
		return "unary minus"
	}
}

func scalarFromResultCell(cell Cell, scratch *[]byte) scalar {
	switch cell.kind {
	case TypeNull:
		return scalar{kind: kindNull}
	case TypeBool:
		return scalar{kind: kindBool, bval: cell.flag&cellTrue != 0, raw: cell.raw}
	case TypeNumber:
		value := scalar{kind: kindNumber, num: cell.raw, raw: cell.raw}
		if cell.flag&cellInteger != 0 {
			value.isInt, value.ival = true, int64(cell.word)
		}
		if value.num == nil && !value.isInt {
			start := len(*scratch)
			*scratch = cell.AppendJSON(*scratch)
			value.num = (*scratch)[start:len(*scratch):len(*scratch)]
			value.raw = value.num
		}
		return value
	case TypeString:
		return scalar{kind: kindString, sval: cell.text, raw: cell.raw}
	default:
		return scalar{kind: kindContainer, raw: cell.raw}
	}
}

func classifyComputedNumber(raw []byte) scalar {
	value := scalar{kind: kindNumber, num: raw, raw: raw}
	if len(raw) != 0 && raw[0] != '+' {
		if integer, ok := parseASCIIInt64(raw); ok {
			value.isInt, value.ival = true, integer
		}
	}
	return value
}

func valueTypeOfScalar(value scalar) ValueType {
	switch value.kind {
	case kindNull:
		return TypeNull
	case kindBool:
		return TypeBool
	case kindNumber:
		return TypeNumber
	case kindString:
		return TypeString
	default:
		return TypeJSON
	}
}

func scalarValueTypeName(value ValueType) string {
	switch value {
	case TypeNull:
		return "NULL"
	case TypeBool:
		return "boolean"
	case TypeNumber:
		return "number"
	case TypeString:
		return "string"
	case TypeJSON:
		return "JSON container"
	default:
		return "dynamic value"
	}
}

func (r *statementScalar) evalPredicate(index int32) tri {
	node := &r.predicates[index]
	var out tri
	switch node.kind {
	case sqlast.ExprAnd:
		out = triTrue
		for _, kid := range node.kids {
			out = andTri(out, r.evalPredicate(kid))
			if out == triFalse {
				break
			}
		}
	case sqlast.ExprOr:
		out = triFalse
		for _, kid := range node.kids {
			value := r.evalPredicate(kid)
			if value == triTrue {
				out = triTrue
				break
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
	case sqlast.ExprNot:
		out = notTri(r.evalPredicate(node.kids[0]))
	case sqlast.ExprScalarIsNull:
		out = boolTri(r.values[node.left].value.kind == kindNull)
	case sqlast.ExprScalarTruth:
		value := r.values[node.left].value
		if value.kind == kindNull {
			out = triUnknown
		} else {
			out = boolTri(value.kind == kindBool && value.bval)
		}
	case sqlast.ExprArrayQuant:
		left := r.values[node.left].value
		rhsNode := &r.nodes[node.right]
		if rhsNode.arrayParam {
			out = evalArrayQuantScalars(left, rhsNode.boundArray, rhsNode.boundArrayHasNull, rhsNode.boundArrayIsNull, Op(node.op), node.insensitive)
		} else {
			rightVal := r.values[node.right]
			if rightVal.value.kind == kindNull {
				out = triUnknown
			} else {
				raw := rightVal.value.raw
				if rightVal.value.kind == kindString {
					raw = byteview.Bytes(rightVal.value.sval)
				}
				if len(raw) == 0 && rightVal.direct {
					raw = rightVal.cell.raw
				}
				if len(raw) == 0 {
					out = triFalse
				} else {
					tapes := getScalarJSONTapes()
					idx, err := buildPooledJSONIndex(&tapes.haystack, raw)
					if err != nil {
						out = triFalse
					} else {
						out = evalArrayQuantTri(idx.Root(), left, Op(node.op), node.insensitive)
					}
					putScalarJSONTapes(tapes)
				}
			}
		}
	case sqlast.ExprLike:
		left := r.values[node.left].value
		right := r.values[node.right].value
		if left.kind == kindNull || right.kind == kindNull {
			out = triUnknown
		} else if right.kind != kindString || validateLikePattern(right.sval) != nil {
			out = triFalse
		} else {
			out = boolTri(left.kind == kindString && likeMatch(right.sval, left.sval, node.insensitive))
		}
	default:
		left, right := r.values[node.left].value, r.values[node.right].value
		if left.kind == kindNull || right.kind == kindNull {
			out = triUnknown
		} else if left.kind == kindNumber && right.kind == kindNumber && left.isInt && right.isInt {
			var sign int
			if left.ival < right.ival {
				sign = -1
			} else if left.ival > right.ival {
				sign = 1
			}
			out = boolTri(acceptSign(sign, Op(node.op)))
		} else {
			out = boolTri(acceptSign(compareScalar(left, right), Op(node.op)))
		}
	}
	if node.negated {
		return notTri(out)
	}
	return out
}

func (r *statementScalar) keep() bool {
	for _, root := range r.predRoots {
		if root < 0 {
			break
		}
		if r.evalPredicate(root) != triTrue {
			return false
		}
	}
	return true
}

func (r *statementScalar) keepHaving() bool {
	having := false
	for _, root := range r.predRoots {
		if root < 0 {
			having = true
			continue
		}
		if having && r.evalPredicate(root) != triTrue {
			return false
		}
	}
	return true
}

func (r *statementScalar) resultCell(value statementScalarValue, arena *byteSlabArena) Cell {
	if value.direct {
		return value.cell
	}
	if value.exact {
		cell := value.cell
		if len(cell.text) != 0 {
			cell.text = arena.appendString(cell.text)
		}
		if len(cell.raw) != 0 && cell.kind != TypeNull && cell.kind != TypeBool {
			cell.raw = arena.appendBytes(cell.raw)
		}
		return cell
	}
	switch value.value.kind {
	case kindNull:
		return nullCell()
	case kindBool:
		if value.value.bval {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case kindNumber:
		var raw []byte
		if value.value.isInt {
			var buf [24]byte
			raw = arena.appendBytes(strconv.AppendInt(buf[:0], value.value.ival, 10))
		} else if len(value.value.num) != 0 {
			raw = arena.appendBytes(value.value.num)
		}
		cell := Cell{kind: TypeNumber, flag: cellNumberRaw, raw: raw}
		if value.value.isInt {
			// An exact int64 result is an integer cell, like an aggregate
			// SUM: clients receive 12 and can scan it as int64.
			cell.flag |= cellInteger
			cell.word = uint64(value.value.ival)
		}
		return cell
	case kindString:
		text := arena.appendString(value.value.sval)
		raw := arena.appendJSONString(value.value.sval)
		return Cell{
			kind: TypeString,
			text: text,
			raw:  raw,
		}
	default:
		return Cell{kind: TypeJSON, raw: value.value.raw}
	}
}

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
		int64(unsafe.Sizeof(statementScalarOrderRow{})),
		saturatedProduct(int64(len(ordered.order)), int64(unsafe.Sizeof(scalar{}))),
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
			heapBytes := saturatedProduct(int64(k), int64(unsafe.Sizeof(scalarOrderEntry{})))
			if err := frame.intermediate.reserve("scalar ORDER BY top-K heap", heapBytes); err != nil {
				return Cursor{}, err
			}
			orderCharge = saturatedBytes(orderCharge, heapBytes)
			if err := ordered.topK(options.Cancel, k); err != nil {
				return Cursor{}, err
			}
		} else {
			sortScratchBytes := saturatedProduct(
				int64(len(ordered.rows)), int64(unsafe.Sizeof(statementScalarOrderRow{})),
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
	cellBytes := saturatedProduct(int64(cellCount), int64(unsafe.Sizeof(Cell{})))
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
		saturatedProduct(int64(nodes), int64(unsafe.Sizeof(statementScalarValue{}))),
		saturatedProduct(int64(outputs), int64(unsafe.Sizeof(statementScalarValue{}))),
	)
}
