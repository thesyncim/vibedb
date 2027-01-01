package query

import (
	"fmt"

	"github.com/thesyncim/vibedb-ext/qcell"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
)

var condJSONNullBytes = []byte("null")

func isSQLNullValue(v statementScalarValue) bool {
	if v.Direct {
		return v.Cell.Kind == qcell.KindNull && !v.Exact
	}
	return v.Value.Kind == kindNull && !v.Exact
}

type statementScalarConditional struct {
	left, right statementScalarRange
	domain      scalarCaseDomain
	sem         semanticOrder
}

func (r *statementScalar) compileConditional(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	root := int32(len(r.state.Nodes))
	index := int32(len(r.conditionals))
	r.conditionals = append(r.conditionals, statementScalarConditional{})
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarConditionalNode, Op: expr.Op, Pos: expr.Pos,
		ConditionalIndex: index,
	})
	left, err := r.compileCaseRange(s, expr.Left)
	if err != nil {
		return 0, err
	}
	right, err := r.compileCaseRange(s, expr.Right)
	if err != nil {
		return 0, err
	}
	sem := mergeSemanticOrder(r.nodeSemanticOrder(left.Root), r.nodeSemanticOrder(right.Root))
	domain, ok := unifyCaseDomain(r.nodeDomain(left.Root), r.nodeDomain(right.Root))
	if !ok {
		if sem == semanticJSONB && expr.Op != sqlast.ScalarCoalesce {
			domain, ok = caseDomainJSON, true
		} else {
			return 0, sqlast.NewFeatureNotSupportedError(s.text, expr.Pos, "conditional expression arguments must have a common type")
		}
	}
	if domain == caseDomainJSON && expr.Op != sqlast.ScalarCoalesce && sem != semanticJSONB {
		return 0, sqlast.NewFeatureNotSupportedError(s.text, expr.Pos, "conditional comparison requires scalar boolean, numeric, or text arguments")
	}
	r.conditionals[index] = statementScalarConditional{left: left, right: right, domain: domain, sem: sem}
	r.state.Nodes[root].Skip = int32(len(r.state.Nodes))
	r.state.Nodes[root].IsJSON = domain == caseDomainJSON
	if !expr.Op.NullSafeComparison() {
		lInt := left.Root >= 0 && int(left.Root) < len(r.state.Nodes) && r.state.Nodes[left.Root].IsInterval
		rInt := right.Root >= 0 && int(right.Root) < len(r.state.Nodes) && r.state.Nodes[right.Root].IsInterval
		mergedTS := mergeTimestampKind(r.nodeTimestampKind(left.Root), r.nodeTimestampKind(right.Root))
		r.state.Nodes[root].IsInterval = lInt || rInt
		r.state.Nodes[root].IsTimestamp = mergedTS != sqlast.TimestampTypeNone
		r.state.Nodes[root].TimestampKind = mergedTS
	}
	return root, nil
}

func (r *statementScalar) validateConditionalOperand(
	node *statementScalarNode, program *statementScalarConditional,
	value statementScalarValue, root int32,
) (statementScalarValue, error) {
	if program.sem == semanticJSONB && node.Op != sqlast.ScalarCoalesce {
		return value, nil
	}
	actual := r.nodeDomain(root)
	if actual == caseDomainDynamic {
		actual = scalarValueDomain(fromSScalar(value.Value))
	}
	if node.Op != sqlast.ScalarCoalesce && value.Value.Kind != kindNull &&
		value.Value.Kind != kindBool && value.Value.Kind != kindNumber && value.Value.Kind != kindString {
		return statementScalarValue{}, &ScalarTypeError{Pos: node.Pos, Operation: conditionalOperationName(node.Op), Left: valueTypeOfScalar(fromSScalar(value.Value)), Right: TypeAny}
	}
	if value.Value.Kind != kindNull && program.domain != caseDomainDynamic &&
		program.domain != caseDomainNull && actual != program.domain {
		return statementScalarValue{}, &ScalarTypeError{Pos: node.Pos,
			Operation: conditionalOperationName(node.Op), Left: valueTypeOfScalar(fromSScalar(value.Value)), Right: caseDomainValueType(program.domain)}
	}
	return value, nil
}

func (r *statementScalar) evalConditional(ctx scalarEvalCtx, node *statementScalarNode) (statementScalarValue, error) {
	program := &r.conditionals[node.ConditionalIndex]
	if err := r.evalNodes(ctx.result, ctx.row, int(program.left.Start), int(program.left.End), ctx.arena,
		ctx.budget, ctx.intermediate, ctx.charge, ctx.cancel); err != nil {
		return statementScalarValue{}, err
	}
	left := r.state.Values[program.left.Root]
	if node.Op == sqlast.ScalarCoalesce && !isSQLNullValue(left) {
		return r.validateConditionalOperand(node, program, left, program.left.Root)
	}
	if err := r.evalNodes(ctx.result, ctx.row, int(program.right.Start), int(program.right.End), ctx.arena,
		ctx.budget, ctx.intermediate, ctx.charge, ctx.cancel); err != nil {
		return statementScalarValue{}, err
	}
	right := r.state.Values[program.right.Root]
	if _, err := r.validateConditionalOperand(node, program, left, program.left.Root); err != nil {
		return statementScalarValue{}, err
	}
	if _, err := r.validateConditionalOperand(node, program, right, program.right.Root); err != nil {
		return statementScalarValue{}, err
	}
	if node.Op == sqlast.ScalarCoalesce {
		return right, nil
	}
	leftNull := isSQLNullValue(left)
	rightNull := isSQLNullValue(right)
	if node.Op.NullSafeComparison() && (leftNull || rightNull) {
		equal := leftNull && rightNull
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindBool, BVal: equal == (node.Op == sqlast.ScalarNotDistinct)}}, nil
	}
	if leftNull {
		if node.Op == sqlast.ScalarNullIf {
			return left, nil
		}
		return right, nil
	}
	if rightNull {
		return left, nil
	}
	leftCmp := left.Value
	rightCmp := right.Value
	if leftCmp.Kind == kindNull && left.Exact && len(leftCmp.Raw) == 0 {
		leftCmp.Raw = condJSONNullBytes
	}
	if rightCmp.Kind == kindNull && right.Exact && len(rightCmp.Raw) == 0 {
		rightCmp.Raw = condJSONNullBytes
	}
	if program.sem != semanticJSONB {
		if leftCmp.Kind != rightCmp.Kind ||
			(leftCmp.Kind != kindNumber && leftCmp.Kind != kindString && leftCmp.Kind != kindBool) {
			return statementScalarValue{}, &ScalarTypeError{Pos: node.Pos,
				Operation: conditionalOperationName(node.Op), Left: valueTypeOfScalar(fromSScalar(leftCmp)), Right: valueTypeOfScalar(fromSScalar(rightCmp))}
		}
	}
	cmp := sqlscalar.CompareSemantic(program.sem, leftCmp, rightCmp)
	switch node.Op {
	case sqlast.ScalarDistinct, sqlast.ScalarNotDistinct:
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindBool, BVal: (cmp == 0) == (node.Op == sqlast.ScalarNotDistinct)}}, nil
	case sqlast.ScalarGreatest:
		if cmp < 0 {
			return right, nil
		}
	case sqlast.ScalarLeast:
		if cmp > 0 {
			return right, nil
		}
	case sqlast.ScalarNullIf:
		if cmp == 0 {
			return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNull}}, nil
		}
	default:
		return statementScalarValue{}, fmt.Errorf("query: invalid conditional operation %d", node.Op)
	}
	return left, nil
}

func conditionalOperationName(op sqlast.ScalarOp) string {
	switch op {
	case sqlast.ScalarCoalesce:
		return "COALESCE"
	case sqlast.ScalarGreatest:
		return "GREATEST"
	case sqlast.ScalarLeast:
		return "LEAST"
	case sqlast.ScalarDistinct:
		return "IS DISTINCT FROM"
	case sqlast.ScalarNotDistinct:
		return "IS NOT DISTINCT FROM"
	default:
		return "NULLIF"
	}
}
