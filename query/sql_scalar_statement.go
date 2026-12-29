package query

import (
	"errors"
	"fmt"
	"reflect"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibetin/tin"
)

var (
	scalarOrderRowBytes   = int64(reflect.TypeFor[statementScalarOrderRow]().Size())
	scalarValueEntryBytes = int64(scalarStructBytes)
	scalarOrderEntryBytes = int64(reflect.TypeFor[scalarOrderEntry]().Size())
	scalarCellBytes       = int64(reflect.TypeFor[Cell]().Size())
	scalarStmtValueBytes  = int64(reflect.TypeFor[statementScalarValue]().Size())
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
	isJSONB           bool
	isQChar           bool
	isOID             bool
	isName            bool
	isInterval        bool
	isTimestamp       bool
	timestampKind     sqlast.TimestampTypeKind
	typeMod           int32
	subqueryIndex     int32
	// sqlType is the node's static SQL type, resolved at compile time from
	// literal spellings, cast targets, catalog-bound path types, and
	// PostgreSQL's operator result rules. Arithmetic semantics follow it,
	// never the runtime value: an integer-typed / truncates and an
	// integer-typed result is range checked against its width.
	sqlType  sqlast.SQLType
	jsonStep bool
}

type statementScalarDependencySpec struct {
	path *sqlast.PathExpr
	agg  sqlast.AggKind
	spec string
}

type statementScalarPredicate struct {
	kind        sqlast.ExprKind
	op          sqlast.CmpOp
	sem         semanticOrder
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
