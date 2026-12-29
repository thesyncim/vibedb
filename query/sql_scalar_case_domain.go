package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// scalarCaseDomain is the SQL type-domain CASE resolves at prepare. Dynamic is
// a schemaless dependency or placeholder; Null is neutral during unification.
// JSON is distinct from Dynamic even though both expose TypeAny metadata.
type scalarCaseDomain uint8

const (
	caseDomainDynamic scalarCaseDomain = iota
	caseDomainNull
	caseDomainBoolean
	caseDomainNumeric
	caseDomainText
	caseDomainJSON
)

// inferTypedCaseParameterTypes records only the PostgreSQL type-resolution
// contexts introduced by a type 'string' expression. Direct unknown
// placeholders in a CASE comparison or result inherit the selected BOOL/TEXT
// domain; ordinary schemaless CASE expressions keep unspecified metadata.
// pgwire can then run boolin once while binding, leaving row execution as a
// native boolean comparison with no conversion or allocation in the hot path.
func (s *Statement) inferTypedCaseParameterTypes(
	expr *sqlast.ScalarExpr,
	program *statementScalarCase,
) error {
	if s == nil || expr == nil || program == nil {
		return nil
	}
	if program.simple && typedSimpleCaseComparison(expr) {
		paramType := caseDomainParameterType(program.simpleDom)
		if paramType != ParameterTypeUnspecified {
			if err := s.mergeDirectCaseComparisonParameterType(expr.Left, paramType, true); err != nil {
				return err
			}
			for i := range expr.Whens {
				if err := s.mergeDirectCaseComparisonParameterType(expr.Whens[i].Match, paramType, false); err != nil {
					return err
				}
			}
		}
	}
	if !typedCaseResults(expr) {
		return nil
	}
	paramType := caseDomainParameterType(program.domain)
	if paramType == ParameterTypeUnspecified {
		return nil
	}
	for i := range expr.Whens {
		if err := s.mergeDirectCaseParameterType(expr.Whens[i].Result, paramType); err != nil {
			return err
		}
	}
	return s.mergeDirectCaseParameterType(expr.Else, paramType)
}

func (s *Statement) mergeDirectCaseComparisonParameterType(
	expr *sqlast.ScalarExpr,
	paramType ParameterType,
	parameterOnLeft bool,
) error {
	if s == nil || expr == nil || expr.Kind != sqlast.ScalarLiteral ||
		expr.Value.Kind != sqlast.OperandParam {
		return nil
	}
	existing := s.ParameterType(expr.Value.Ordinal)
	if existing != ParameterTypeUnspecified && existing != paramType &&
		!parameterTypesShareStringCategory(existing, paramType) {
		left, right := paramType.String(), existing.String()
		if parameterOnLeft {
			left, right = existing.String(), paramType.String()
		}
		return sqlast.NewUndefinedOperatorError(s.text, expr.Value.Pos, left, right)
	}
	return s.mergeDirectCaseParameterType(expr, paramType)
}

func (s *Statement) mergeDirectCaseParameterType(
	expr *sqlast.ScalarExpr,
	paramType ParameterType,
) error {
	if expr == nil || expr.Kind != sqlast.ScalarLiteral ||
		expr.Value.Kind != sqlast.OperandParam {
		return nil
	}
	ordinal := expr.Value.Ordinal
	if ordinal < 0 || s.paramBase > int(^uint(0)>>1)-ordinal {
		return fmt.Errorf("query: scalar CASE parameter ordinal overflows: %w", ErrParameterType)
	}
	return s.mergeParameterType(s.paramBase+ordinal, paramType, expr.Value.Pos)
}

func caseDomainParameterType(domain scalarCaseDomain) ParameterType {
	switch domain {
	case caseDomainBoolean:
		return ParameterTypeBool
	case caseDomainText:
		return ParameterTypeText
	default:
		return ParameterTypeUnspecified
	}
}

func typedSimpleCaseComparison(expr *sqlast.ScalarExpr) bool {
	if expr == nil || expr.Kind != sqlast.ScalarCase || expr.Left == nil {
		return false
	}
	if scalarExpressionHasTypedResult(expr.Left) {
		return true
	}
	for i := range expr.Whens {
		if scalarExpressionHasTypedResult(expr.Whens[i].Match) {
			return true
		}
	}
	return false
}

func typedCaseResults(expr *sqlast.ScalarExpr) bool {
	if expr == nil || expr.Kind != sqlast.ScalarCase {
		return false
	}
	if scalarExpressionHasTypedResult(expr.Else) {
		return true
	}
	for i := range expr.Whens {
		if scalarExpressionHasTypedResult(expr.Whens[i].Result) {
			return true
		}
	}
	return false
}

// scalarExpressionHasTypedResult follows output-producing children only. A
// typed value used solely as a nested simple-CASE selector constrains that
// comparison, not the nested CASE result seen by its parent.
func scalarExpressionHasTypedResult(expr *sqlast.ScalarExpr) bool {
	if expr == nil {
		return false
	}
	if expr.TypedConstant {
		return true
	}
	if expr.Kind != sqlast.ScalarCase {
		return scalarExpressionHasTypedResult(expr.Left) ||
			scalarExpressionHasTypedResult(expr.Right)
	}
	if scalarExpressionHasTypedResult(expr.Else) {
		return true
	}
	for i := range expr.Whens {
		if scalarExpressionHasTypedResult(expr.Whens[i].Result) {
			return true
		}
	}
	return false
}

// validateTypedCaseResultDomains gives the PostgreSQL typed-constant seam the
// same datatype-mismatch class and ELSE-first error position as
// select_common_type. Ordinary schemaless CASE keeps its established explicit
// 0A000 refusal; this preflight activates only when a result descends from the
// type 'string' grammar production.
func (s *Statement) validateTypedCaseResultDomains(expr *sqlast.ScalarExpr) error {
	if s == nil || expr == nil || expr.Kind != sqlast.ScalarCase ||
		!typedCaseResults(expr) {
		return nil
	}
	candidate := caseDomainNull
	if expr.Else != nil {
		candidate = s.scalarASTCaseDomain(expr.Else)
	}
	for i := range expr.Whens {
		result := expr.Whens[i].Result
		domain := s.scalarASTCaseDomain(result)
		merged, ok := unifyCaseDomain(candidate, domain)
		if !ok {
			return &ScalarTypeError{
				Pos: typedCaseResultPosition(result), Operation: "CASE common type",
				Left: candidate.valueType(), Right: domain.valueType(),
			}
		}
		candidate = merged
	}
	return nil
}

func (s *Statement) scalarASTCaseDomain(expr *sqlast.ScalarExpr) scalarCaseDomain {
	if expr == nil || expr.Kind == sqlast.ScalarNull {
		return caseDomainNull
	}
	switch expr.Kind {
	case sqlast.ScalarPath:
		return caseDomainDynamic
	case sqlast.ScalarLiteral:
		switch expr.Value.Kind {
		case sqlast.OperandBool:
			return caseDomainBoolean
		case sqlast.OperandNumber:
			return caseDomainNumeric
		case sqlast.OperandString:
			return caseDomainText
		case sqlast.OperandParam:
			if s == nil {
				return caseDomainDynamic
			}
			switch s.ParameterType(expr.Value.Ordinal) {
			case ParameterTypeBool:
				return caseDomainBoolean
			case ParameterTypeText, ParameterTypeVarchar,
				ParameterTypeName, ParameterTypeBPChar:
				return caseDomainText
			case ParameterTypeInt2, ParameterTypeInt4, ParameterTypeInt8:
				return caseDomainNumeric
			default:
				return caseDomainDynamic
			}
		default:
			return caseDomainDynamic
		}
	case sqlast.ScalarUnary:
		return caseDomainNumeric
	case sqlast.ScalarAggregate:
		return aggregateDomain(expr.Agg, expr.Path)
	case sqlast.ScalarBinary:
		if expr.Op.NullSafeComparison() {
			return caseDomainBoolean
		}
		if expr.Op.Conditional() {
			domain, _ := unifyCaseDomain(s.scalarASTCaseDomain(expr.Left), s.scalarASTCaseDomain(expr.Right))
			return domain
		}
		if expr.Op == sqlast.ScalarConcat {
			return caseDomainText
		}
		return caseDomainNumeric
	case sqlast.ScalarCast:
		switch expr.Cast {
		case sqlast.ScalarCastBoolean:
			return caseDomainBoolean
		case sqlast.ScalarCastText:
			return caseDomainText
		case sqlast.ScalarCastNumeric:
			return caseDomainNumeric
		default:
			return caseDomainJSON
		}
	case sqlast.ScalarCase:
		candidate := caseDomainNull
		if expr.Else != nil {
			candidate = s.scalarASTCaseDomain(expr.Else)
		}
		for i := range expr.Whens {
			result := s.scalarASTCaseDomain(expr.Whens[i].Result)
			merged, ok := unifyCaseDomain(candidate, result)
			if !ok {
				return caseDomainDynamic
			}
			candidate = merged
		}
		return candidate
	case sqlast.ScalarPredicate:
		return caseDomainBoolean
	default:
		return caseDomainDynamic
	}
}

func typedCaseResultPosition(expr *sqlast.ScalarExpr) int {
	if expr == nil {
		return 0
	}
	if expr.Kind == sqlast.ScalarCast && expr.TypedConstant {
		return expr.TargetPos
	}
	return expr.Pos
}

// aggregateDomain is the domain of agg over path, or of path itself.
func aggregateDomain(agg sqlast.AggKind, path *sqlast.PathExpr) scalarCaseDomain {
	switch agg {
	case sqlast.AggNone, sqlast.AggArrayAgg, sqlast.AggJsonAgg:
		return caseDomainDynamic
	case sqlast.AggStringAgg:
		return caseDomainText
	case sqlast.AggBoolAnd, sqlast.AggBoolOr:
		return caseDomainBoolean
	case sqlast.AggMin, sqlast.AggMax:
		switch extremeValueType(pathSQLType(path)) {
		case TypeString:
			return caseDomainText
		case TypeBool:
			return caseDomainBoolean
		}
	}
	return caseDomainNumeric
}

func (r *statementScalar) nodeSemanticOrder(root int32) semanticOrder {
	if root < 0 || int(root) >= len(r.nodes) {
		return semanticDefault
	}
	node := &r.nodes[root]
	if o := semanticOrderOf(node.sqlType); o != semanticDefault {
		return o
	}
	if node.isJSONB {
		return semanticJSONB
	}
	if node.isInterval {
		return semanticInterval
	}
	return semanticDefault
}

func (r *statementScalar) nodeDomain(root int32) scalarCaseDomain {
	if root < 0 || int(root) >= len(r.nodes) {
		return caseDomainDynamic
	}
	node := &r.nodes[root]
	switch node.kind {
	case statementScalarDependency:
		dep := &r.deps[node.dependency]
		return aggregateDomain(dep.agg, dep.path)
	case statementScalarLiteral:
		switch node.operand.Kind {
		case sqlast.OperandBool:
			return caseDomainBoolean
		case sqlast.OperandNumber:
			return caseDomainNumeric
		case sqlast.OperandString:
			return caseDomainText
		default:
			return caseDomainDynamic
		}
	case statementScalarNull:
		return caseDomainNull
	case statementScalarUnary:
		if node.isInterval {
			return caseDomainText
		}
		return caseDomainNumeric
	case statementScalarBinary:
		switch node.op {
		case sqlast.ScalarConcat:
			if node.isJSON {
				return caseDomainJSON
			}
			return caseDomainText
		case sqlast.ScalarSubtract:
			if node.isJSON {
				return caseDomainJSON
			}
			ld, rd := r.nodeDomain(node.left), r.nodeDomain(node.right)
			if (ld == caseDomainText && rd == caseDomainText) || node.isTimestamp || r.nodes[node.right].isInterval {
				return caseDomainText
			}
			return caseDomainNumeric
		case sqlast.ScalarAdd:
			ld, rd := r.nodeDomain(node.left), r.nodeDomain(node.right)
			if ld == caseDomainText || rd == caseDomainText || node.isTimestamp || node.isInterval {
				return caseDomainText
			}
			return caseDomainNumeric
		case sqlast.ScalarMultiply, sqlast.ScalarDivide:
			if node.isInterval {
				return caseDomainText
			}
			return caseDomainNumeric
		case sqlast.ScalarTSMatch, sqlast.ScalarOverlaps:
			return caseDomainBoolean
		case sqlast.ScalarSubscript:
			return caseDomainDynamic
		case sqlast.ScalarModulo:
			ld, rd := r.nodeDomain(node.left), r.nodeDomain(node.right)
			if ld == caseDomainText || rd == caseDomainText {
				return caseDomainBoolean
			}
			if ld == caseDomainNumeric || rd == caseDomainNumeric {
				return caseDomainNumeric
			}
			return caseDomainDynamic
		default:
			return caseDomainNumeric
		}
	case statementScalarCast:
		if node.cast == sqlast.ScalarCastText || node.cast == sqlast.ScalarCastBoolean || node.cast == sqlast.ScalarCastNumeric {
			return castCaseDomain(node)
		}
		return caseDomainJSON
	case statementScalarCaseNode:
		return r.cases[node.caseIndex].domain
	case statementScalarConditionalNode:
		if node.op.NullSafeComparison() {
			return caseDomainBoolean
		}
		return r.conditionals[node.conditionalIndex].domain
	case statementScalarScore:
		return caseDomainNumeric
	case statementScalarPredicateNode:
		return caseDomainBoolean
	default:
		return caseDomainDynamic
	}
}

func unifyCaseDomain(left, right scalarCaseDomain) (scalarCaseDomain, bool) {
	if left == caseDomainNull || left == caseDomainDynamic {
		if right == caseDomainNull {
			return left, true
		}
		return right, true
	}
	if right == caseDomainNull || right == caseDomainDynamic || left == right {
		return left, true
	}
	return caseDomainDynamic, false
}

func caseDomainsConflict(left, right scalarCaseDomain) bool {
	return left != caseDomainDynamic && right != caseDomainDynamic &&
		left != caseDomainNull && right != caseDomainNull && left != right
}

func scalarValueDomain(value scalar) scalarCaseDomain {
	switch value.kind {
	case kindNull:
		return caseDomainNull
	case kindBool:
		return caseDomainBoolean
	case kindNumber:
		return caseDomainNumeric
	case kindString:
		return caseDomainText
	default:
		return caseDomainJSON
	}
}

func (d scalarCaseDomain) valueType() ValueType {
	switch d {
	case caseDomainNull:
		return TypeNull
	case caseDomainBoolean:
		return TypeBool
	case caseDomainNumeric:
		return TypeNumber
	case caseDomainText:
		return TypeString
	case caseDomainJSON:
		return TypeJSON
	default:
		return TypeAny
	}
}

func (d scalarCaseDomain) schemaType() ValueType {
	if d == caseDomainJSON {
		return TypeAny
	}
	return d.valueType()
}

func (d scalarCaseDomain) representation() OutputRepresentation {
	switch d {
	case caseDomainBoolean:
		return OutputSQLBool
	case caseDomainNumeric:
		return OutputSQLNumber
	case caseDomainText:
		return OutputSQLText
	default:
		return OutputJSON
	}
}
