package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type statementScalarRange struct {
	start int32
	end   int32
	root  int32
}

type statementScalarCaseArm struct {
	condition int32
	match     statementScalarRange
	result    statementScalarRange
	matchDom  scalarCaseDomain
	resultDom scalarCaseDomain
	matchPos  int
	resultPos int
}

type statementScalarCase struct {
	simple      bool
	selector    statementScalarRange
	selectorDom scalarCaseDomain
	selectorPos int
	simpleDom   scalarCaseDomain
	armStart    int32
	armCount    int32
	fallback    statementScalarRange
	fallbackDom scalarCaseDomain
	fallbackPos int
	domain      scalarCaseDomain
}

func (r *statementScalar) compileCase(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	if len(expr.Whens) == 0 {
		return 0, fmt.Errorf("query: scalar CASE has no WHEN arms")
	}
	if err := s.validateTypedCaseResultDomains(expr); err != nil {
		return 0, err
	}
	root := int32(len(r.nodes))
	caseIndex := int32(len(r.cases))
	r.cases = append(r.cases, statementScalarCase{})
	armStart := int32(len(r.caseArms))
	r.caseArms = append(r.caseArms, make([]statementScalarCaseArm, len(expr.Whens))...)
	r.nodes = append(r.nodes, statementScalarNode{
		kind: statementScalarCaseNode, left: -1, right: -1,
		caseIndex: caseIndex, skip: -1, pos: expr.Pos,
	})
	program := statementScalarCase{
		simple: expr.Left != nil, armStart: armStart,
		fallback: statementScalarRange{root: -1},
	}
	if program.simple {
		var err error
		program.selector, err = r.compileCaseRange(s, expr.Left)
		if err != nil {
			return 0, err
		}
		program.selectorDom = r.nodeDomain(program.selector.root)
		program.selectorPos = expr.Left.Pos
	}
	simpleSelector, simpleSelectorStatic := staticScalarCaseValue(expr.Left)

	domain := caseDomainNull
	simpleDomain := program.selectorDom
	searchedTerminated := false
	// A NULL selector cannot equal any WHEN value, including NULL. Preserve
	// every arm's validation and semantic dependencies below, but retain only
	// the fallback in the executable program.
	simpleTerminated := program.simple && simpleSelectorStatic && simpleSelector.kind == kindNull
	simpleFallbackDead := false
	runtimeArms := 0
	for i := range expr.Whens {
		authored := &expr.Whens[i]
		arm := statementScalarCaseArm{
			condition: -1, matchPos: authored.Pos, resultPos: authored.Result.Pos,
		}
		var err error
		if program.simple {
			if authored.Match == nil || authored.Predicate != nil {
				return 0, fmt.Errorf("query: malformed simple CASE arm")
			}
			match, matchStatic := staticScalarCaseValue(authored.Match)
			reachable := !simpleTerminated
			staticMatch := simpleSelectorStatic && matchStatic &&
				simpleSelector.kind != kindNull && match.kind != kindNull &&
				compareScalar(simpleSelector, match) == 0
			if simpleSelectorStatic && matchStatic && !staticMatch {
				reachable = false
			}
			if reachable {
				arm.match, err = r.compileCaseRange(s, authored.Match)
				if err == nil {
					arm.matchDom = r.nodeDomain(arm.match.root)
				}
			} else {
				arm.matchDom, err = r.probeCaseRangeDomain(s, authored.Match)
			}
			if err != nil {
				return 0, err
			}
			arm.matchPos = authored.Match.Pos
			if merged, ok := unifyCaseDomain(simpleDomain, arm.matchDom); ok {
				simpleDomain = merged
			} else {
				return 0, sqlast.NewFeatureNotSupportedError(
					s.text, authored.Match.Pos,
					"simple CASE selector and WHEN value have irreconcilable static SQL types",
				)
			}
			if !reachable {
				arm.resultDom, err = r.probeCaseRangeDomain(s, authored.Result)
				if err != nil {
					return 0, err
				}
				arm.resultPos = authored.Result.Pos
				if merged, ok := unifyCaseDomain(domain, arm.resultDom); ok {
					domain = merged
				} else {
					return 0, sqlast.NewFeatureNotSupportedError(
						s.text, authored.Result.Pos,
						"CASE result arms have irreconcilable static SQL types; cast them to one exact type",
					)
				}
				continue
			}
			if staticMatch {
				simpleTerminated = true
				simpleFallbackDead = true
			}
		} else {
			if authored.Predicate == nil || authored.Match != nil {
				return 0, fmt.Errorf("query: malformed searched CASE arm")
			}
			truth, constant := staticScalarCasePredicate(authored.Predicate)
			reachable := !searchedTerminated && (!constant || truth == triTrue)
			if !reachable || constant {
				if err := r.probeCasePredicate(s, authored.Predicate); err != nil {
					return 0, err
				}
			} else {
				arm.condition, err = r.compileCasePredicate(s, authored.Predicate)
				if err != nil {
					return 0, err
				}
			}
			if reachable && constant {
				arm.condition = int32(len(r.predicates))
				r.predicates = append(r.predicates, statementScalarPredicate{
					kind: sqlast.ExprConstant, left: 1, right: -1,
					pos: authored.Predicate.Pos,
				})
			}
			if !reachable {
				arm.resultDom, err = r.probeCaseRangeDomain(s, authored.Result)
				if err != nil {
					return 0, err
				}
				arm.resultPos = authored.Result.Pos
				if merged, ok := unifyCaseDomain(domain, arm.resultDom); ok {
					domain = merged
				} else {
					return 0, sqlast.NewFeatureNotSupportedError(
						s.text, authored.Result.Pos,
						"CASE result arms have irreconcilable static SQL types; cast them to one exact type",
					)
				}
				continue
			}
			if constant && truth == triTrue {
				searchedTerminated = true
			}
		}
		arm.result, err = r.compileCaseRange(s, authored.Result)
		if err != nil {
			return 0, err
		}
		arm.resultDom = r.nodeDomain(arm.result.root)
		if merged, ok := unifyCaseDomain(domain, arm.resultDom); ok {
			domain = merged
		} else {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, authored.Result.Pos,
				"CASE result arms have irreconcilable static SQL types; cast them to one exact type",
			)
		}
		r.caseArms[int(armStart)+runtimeArms] = arm
		runtimeArms++
	}
	program.armCount = int32(runtimeArms)
	program.simpleDom = simpleDomain

	if expr.Else != nil {
		var err error
		if (searchedTerminated && !program.simple) || simpleFallbackDead {
			program.fallbackDom, err = r.probeCaseRangeDomain(s, expr.Else)
		} else {
			program.fallback, err = r.compileCaseRange(s, expr.Else)
			if err == nil {
				program.fallbackDom = r.nodeDomain(program.fallback.root)
			}
		}
		if err != nil {
			return 0, err
		}
		program.fallbackPos = expr.Else.Pos
		if merged, ok := unifyCaseDomain(domain, program.fallbackDom); ok {
			domain = merged
		} else {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Else.Pos,
				"CASE ELSE has an irreconcilable static SQL type; cast all results to one exact type",
			)
		}
	} else {
		program.fallbackDom = caseDomainNull
	}
	program.domain = domain
	if err := s.inferTypedCaseParameterTypes(expr, &program); err != nil {
		return 0, err
	}
	r.cases[caseIndex] = program
	r.nodes[root].skip = int32(len(r.nodes))
	r.nodes[root].isJSON = domain == caseDomainJSON
	hasInterval := false
	hasTimestamp := sqlast.TimestampTypeNone
	mergeTS := func(a, b sqlast.TimestampTypeKind) sqlast.TimestampTypeKind {
		if a == sqlast.TimestampTypeWithTZ || b == sqlast.TimestampTypeWithTZ {
			return sqlast.TimestampTypeWithTZ
		}
		if a != sqlast.TimestampTypeNone {
			return a
		}
		return b
	}
	for i := int32(0); i < int32(len(expr.Whens)); i++ {
		armRoot := r.caseArms[armStart+i].result.root
		if armRoot >= 0 && int(armRoot) < len(r.nodes) {
			if r.nodes[armRoot].isInterval {
				hasInterval = true
			}
			if r.nodes[armRoot].isTimestamp {
				k := r.nodes[armRoot].timestampKind
				if k == sqlast.TimestampTypeNone {
					k = sqlast.TimestampTypeWithTZ
				}
				hasTimestamp = mergeTS(hasTimestamp, k)
			}
		}
	}
	if program.fallback.root >= 0 && int(program.fallback.root) < len(r.nodes) {
		if r.nodes[program.fallback.root].isInterval {
			hasInterval = true
		}
		if r.nodes[program.fallback.root].isTimestamp {
			k := r.nodes[program.fallback.root].timestampKind
			if k == sqlast.TimestampTypeNone {
				k = sqlast.TimestampTypeWithTZ
			}
			hasTimestamp = mergeTS(hasTimestamp, k)
		}
	}
	r.nodes[root].isInterval = hasInterval
	r.nodes[root].isTimestamp = hasTimestamp != sqlast.TimestampTypeNone
	r.nodes[root].timestampKind = hasTimestamp
	return root, nil
}

type scalarCaseCompileMark struct {
	nodes, dependencies, predicates int
	cases, arms, conditionals       int
	hasAggregate                    bool
}

func (r *statementScalar) caseCompileMark() scalarCaseCompileMark {
	return scalarCaseCompileMark{
		nodes: len(r.nodes), dependencies: len(r.deps),
		predicates: len(r.predicates), cases: len(r.cases),
		arms: len(r.caseArms), conditionals: len(r.conditionals), hasAggregate: r.hasAggregate,
	}
}

func (r *statementScalar) rewindCaseCompile(mark scalarCaseCompileMark) {
	clear(r.nodes[mark.nodes:])
	r.nodes = r.nodes[:mark.nodes]
	clear(r.deps[mark.dependencies:])
	r.deps = r.deps[:mark.dependencies]
	clear(r.predicates[mark.predicates:])
	r.predicates = r.predicates[:mark.predicates]
	clear(r.cases[mark.cases:])
	r.cases = r.cases[:mark.cases]
	clear(r.caseArms[mark.arms:])
	r.caseArms = r.caseArms[:mark.arms]
	clear(r.conditionals[mark.conditionals:])
	r.conditionals = r.conditionals[:mark.conditionals]
	r.hasAggregate = mark.hasAggregate
}

// probeCaseRangeDomain performs all prepare-time validation and type
// resolution for a statically unreachable result without retaining its path,
// aggregate, node, or nested-CASE dependencies in the executable plan.
func (r *statementScalar) probeCaseRangeDomain(
	s *Statement,
	expr *sqlast.ScalarExpr,
) (domain scalarCaseDomain, err error) {
	mark := r.caseCompileMark()
	defer r.rewindCaseCompile(mark)
	program, err := r.compileCaseRange(s, expr)
	if err != nil {
		return 0, err
	}
	r.recordCaseSemanticDependencies(mark.dependencies)
	return r.nodeDomain(program.root), nil
}

func (r *statementScalar) probeCasePredicate(
	s *Statement,
	expr *sqlast.Expr,
) (err error) {
	mark := r.caseCompileMark()
	defer r.rewindCaseCompile(mark)
	_, err = r.compileCasePredicate(s, expr)
	if err == nil {
		r.recordCaseSemanticDependencies(mark.dependencies)
	}
	return err
}

func (r *statementScalar) recordCaseSemanticDependencies(start int) {
	for i := start; i < len(r.deps); i++ {
		candidate := r.deps[i]
		seen := false
		for j := range r.semanticDeps {
			dep := &r.semanticDeps[j]
			if dep.agg == candidate.agg && dep.spec == candidate.spec {
				seen = true
				break
			}
		}
		if !seen {
			r.semanticDeps = append(r.semanticDeps, candidate)
		}
	}
}

// staticScalarCaseValue recognizes source-independent SQL literals without
// evaluating casts or arithmetic at prepare time. The returned scalar borrows
// parser-owned text, so exact decimal comparison remains allocation-free and
// uses the same equality relation as every runtime CASE comparison.
func staticScalarCaseValue(expr *sqlast.ScalarExpr) (scalar, bool) {
	if expr == nil {
		return scalar{}, false
	}
	if expr.Kind == sqlast.ScalarNull {
		return scalar{kind: kindNull}, true
	}
	if expr.Kind != sqlast.ScalarLiteral {
		return scalar{}, false
	}
	switch expr.Value.Kind {
	case sqlast.OperandString:
		return scalar{kind: kindString, sval: expr.Value.Text}, true
	case sqlast.OperandNumber:
		raw := byteview.Bytes(expr.Value.Text)
		value := scalar{kind: kindNumber, num: raw, raw: raw}
		value.ival, value.isInt = int64Spelling(expr.Value.Text)
		return value, true
	case sqlast.OperandBool:
		return scalar{kind: kindBool, bval: expr.Value.Bool}, true
	default:
		// Placeholders are constant only for one bind, not for the prepared
		// statement, and JSON operands are not scalar SQL literals.
		return scalar{}, false
	}
}

// staticScalarCasePredicate recognizes only three-valued expressions whose
// answer is independent of every input row. AND/OR still use annihilators, so
// FALSE AND dynamic and TRUE OR dynamic are compile-time constants without
// inspecting the dead side. Anything else remains in the ordinary lazy
// runtime program.
func staticScalarCasePredicate(expr *sqlast.Expr) (tri, bool) {
	if expr == nil {
		return triUnknown, false
	}
	switch expr.Kind {
	case sqlast.ExprConstant:
		if expr.Value.Kind != sqlast.OperandBool {
			return triUnknown, false
		}
		return boolTri(expr.Value.Bool), true
	case sqlast.ExprScalarTruth:
		if expr.ScalarLeft == nil {
			return triUnknown, false
		}
		switch expr.ScalarLeft.Kind {
		case sqlast.ScalarNull:
			return triUnknown, true
		case sqlast.ScalarLiteral:
			if expr.ScalarLeft.Value.Kind == sqlast.OperandBool {
				return boolTri(expr.ScalarLeft.Value.Bool), true
			}
		}
		return triUnknown, false
	case sqlast.ExprNot:
		if len(expr.Kids) != 1 {
			return triUnknown, false
		}
		value, known := staticScalarCasePredicate(expr.Kids[0])
		if !known {
			return triUnknown, false
		}
		return notTri(value), true
	case sqlast.ExprAnd:
		unknown, dynamic := false, false
		for _, child := range expr.Kids {
			value, known := staticScalarCasePredicate(child)
			if !known {
				dynamic = true
				continue
			}
			if value == triFalse {
				return triFalse, true
			}
			unknown = unknown || value == triUnknown
		}
		if dynamic {
			return triUnknown, false
		}
		if unknown {
			return triUnknown, true
		}
		return triTrue, true
	case sqlast.ExprOr:
		unknown, dynamic := false, false
		for _, child := range expr.Kids {
			value, known := staticScalarCasePredicate(child)
			if !known {
				dynamic = true
				continue
			}
			if value == triTrue {
				return triTrue, true
			}
			unknown = unknown || value == triUnknown
		}
		if dynamic {
			return triUnknown, false
		}
		if unknown {
			return triUnknown, true
		}
		return triFalse, true
	default:
		return triUnknown, false
	}
}

func (r *statementScalar) compileCaseRange(
	s *Statement,
	expr *sqlast.ScalarExpr,
) (statementScalarRange, error) {
	if expr == nil {
		return statementScalarRange{}, fmt.Errorf("query: nil scalar CASE branch")
	}
	start := int32(len(r.nodes))
	root, err := r.compileExpr(s, expr)
	if err != nil {
		return statementScalarRange{}, err
	}
	return statementScalarRange{start: start, end: int32(len(r.nodes)), root: root}, nil
}

func (r *statementScalar) compileScalarPredicate(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	pred := expr.Predicate()
	if pred == nil {
		return 0, fmt.Errorf("query: scalar predicate has no predicate expression")
	}
	root := int32(len(r.nodes))
	r.nodes = append(r.nodes, statementScalarNode{
		kind: statementScalarPredicateNode, left: -1, right: -1,
		dependency: -1, caseIndex: -1, conditionalIndex: -1, skip: -1,
		pos: expr.Pos,
	})
	predIdx, err := r.compileCasePredicate(s, pred)
	if err != nil {
		return 0, err
	}
	r.nodes[root].left = predIdx
	r.nodes[root].skip = int32(len(r.nodes))
	return root, nil
}

func (r *statementScalar) compilePredicateShared(
	s *Statement,
	expr *sqlast.Expr,
	node *statementScalarPredicate,
	inCase bool,
) (bool, error) {
	switch expr.Kind {
	case sqlast.ExprLike:
		var left int32
		var err error
		if expr.ScalarLeft != nil {
			left, err = r.compileExpr(s, expr.ScalarLeft)
		} else {
			left, err = r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		}
		if err != nil {
			return true, err
		}
		var right int32
		if expr.ScalarRight != nil {
			right, err = r.compileExpr(s, expr.ScalarRight)
			if err != nil {
				return true, err
			}
		} else {
			right = r.compileCaseOperand(expr.Value)
		}
		node.left, node.right = left, right
		node.insensitive, node.pos = expr.Insensitive, expr.Pos
		if inCase {
			node.end = int32(len(r.nodes))
			node.leftDom, node.rightDom = r.nodeDomain(left), r.nodeDomain(right)
			if caseDomainsConflict(node.leftDom, caseDomainText) || caseDomainsConflict(node.rightDom, caseDomainText) {
				return true, sqlast.NewFeatureNotSupportedError(s.text, expr.Pos, "LIKE predicate requires string operands")
			}
		}
		if expr.ScalarRight == nil && expr.Value.Kind == sqlast.OperandString {
			if err := validateLikePattern(expr.Value.Text); err != nil {
				return true, fmt.Errorf("query: invalid LIKE pattern: %w", err)
			}
		}
		return true, nil
	case sqlast.ExprArrayQuant:
		node.insensitive = expr.Insensitive
		if expr.ScalarLeft != nil {
			left, err := r.compileExpr(s, expr.ScalarLeft)
			if err != nil {
				return true, err
			}
			node.left = left
		} else if inCase && expr.ScalarRight != nil {
			left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
			if err != nil {
				return true, err
			}
			node.left = left
		} else if inCase {
			node.left = r.compileCaseOperand(expr.Value)
		}
		if expr.ScalarRight != nil {
			rhsIdx, err := r.compileExpr(s, expr.ScalarRight)
			if err != nil {
				return true, err
			}
			r.nodes[rhsIdx].arrayParam = r.nodes[rhsIdx].kind == statementScalarLiteral
			node.right = rhsIdx
		} else if expr.Path != nil {
			rhsIdx, err := r.compileDependency(s, expr.Path, sqlast.AggNone, expr.Pos)
			if err != nil {
				return true, err
			}
			node.right = rhsIdx
		} else {
			return true, fmt.Errorf("query: malformed scalar ANY/ALL predicate")
		}
		if inCase {
			node.end = int32(len(r.nodes))
		}
		return true, nil
	case sqlast.ExprScalarCompare:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return true, err
		}
		right, err := r.compileExpr(s, expr.ScalarRight)
		if err != nil {
			return true, err
		}
		node.left, node.right = left, right
		if inCase {
			node.end = int32(len(r.nodes))
			node.leftDom, node.rightDom = r.nodeDomain(left), r.nodeDomain(right)
			if caseDomainsConflict(node.leftDom, node.rightDom) {
				return true, sqlast.NewFeatureNotSupportedError(s.text, expr.Pos, "searched CASE comparison has irreconcilable static SQL types")
			}
		}
		return true, nil
	case sqlast.ExprScalarIsNull:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return true, err
		}
		node.left = left
		if inCase {
			node.end = int32(len(r.nodes))
			node.leftDom = r.nodeDomain(left)
		}
		return true, nil
	case sqlast.ExprScalarTruth:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return true, err
		}
		domain := r.nodeDomain(left)
		if domain != caseDomainDynamic && domain != caseDomainNull && domain != caseDomainBoolean {
			if inCase {
				return true, sqlast.NewFeatureNotSupportedError(s.text, expr.Pos, "searched CASE WHEN requires a boolean condition")
			}
			return true, &ScalarTypeError{Pos: expr.Pos, Operation: "Boolean predicate", Left: r.nodeType(left), Right: TypeBool}
		}
		if inCase {
			node.left, node.end, node.leftDom = left, int32(len(r.nodes)), domain
		} else {
			r.nodes = append(r.nodes, statementScalarNode{kind: statementScalarBooleanNode, left: left, pos: expr.Pos})
			node.left = int32(len(r.nodes) - 1)
		}
		return true, nil
	}
	return false, nil
}

func (r *statementScalar) compileCasePredicate(s *Statement, expr *sqlast.Expr) (int32, error) {
	if expr == nil {
		return 0, fmt.Errorf("query: nil searched CASE predicate")
	}
	node := statementScalarPredicate{
		kind: expr.Kind, op: expr.Op, left: -1, right: -1,
		negated: expr.Negated, pos: expr.Pos, start: int32(len(r.nodes)),
	}
	if expr.Kind == sqlast.ExprExists {
		// EXISTS (subquery) is a boolean scalar evaluated per row.
		return r.compileCasePredicate(s, existsTruth(expr))
	}
	if handled, err := r.compilePredicateShared(s, expr, &node, true); handled {
		if err != nil {
			return 0, err
		}
		r.predicates = append(r.predicates, node)
		return int32(len(r.predicates) - 1), nil
	}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		if expr.Kind == sqlast.ExprNot && len(expr.Kids) != 1 ||
			expr.Kind != sqlast.ExprNot && len(expr.Kids) < 2 {
			return 0, fmt.Errorf("query: malformed searched CASE boolean predicate")
		}
		for _, kid := range expr.Kids {
			index, err := r.compileCasePredicate(s, kid)
			if err != nil {
				return 0, err
			}
			node.kids = append(node.kids, index)
		}
	case sqlast.ExprConstant:
		if expr.Value.Kind != sqlast.OperandBool {
			return 0, fmt.Errorf("query: searched CASE constant is not boolean")
		}
		node.left = 1
		if !expr.Value.Bool {
			node.left = 0
		}
	case sqlast.ExprCompare:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left = left
		if expr.RightPath != nil {
			node.pathCompare = true
			node.pos = expr.Value.Pos
			node.right, err = r.compileDependency(s, expr.RightPath, sqlast.AggNone, expr.RightPath.Pos)
		} else if expr.Subquery != nil {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Pos, "subqueries in searched CASE WHEN require a correlated scalar-subquery stage",
			)
		} else {
			node.right = r.compileCaseOperand(expr.Value)
		}
		if err != nil {
			return 0, err
		}
		node.end = int32(len(r.nodes))
		node.leftDom, node.rightDom = r.nodeDomain(node.left), r.nodeDomain(node.right)
		if caseDomainsConflict(node.leftDom, node.rightDom) {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Pos, "searched CASE comparison has irreconcilable static SQL types",
			)
		}
	case sqlast.ExprIsNull, sqlast.ExprIsMissing:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left, node.end = left, int32(len(r.nodes))
	case sqlast.ExprIn:
		if expr.Subquery != nil {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Pos, "subqueries in scalar IN predicates require a correlated scalar-subquery stage",
			)
		}
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left = left
		node.leftDom = r.nodeDomain(left)
		for i := range expr.List {
			item := r.compileCaseOperand(expr.List[i])
			if caseDomainsConflict(node.leftDom, r.nodeDomain(item)) {
				return 0, sqlast.NewFeatureNotSupportedError(
					s.text, expr.Pos, "IN comparison has irreconcilable static SQL types",
				)
			}
			node.kids = append(node.kids, item)
		}
		node.end = int32(len(r.nodes))
	case sqlast.ExprBetween:
		if len(expr.List) != 2 {
			return 0, fmt.Errorf("query: malformed BETWEEN predicate with %d bounds", len(expr.List))
		}
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		low := r.compileCaseOperand(expr.List[0])
		high := r.compileCaseOperand(expr.List[1])
		node.left = left
		node.leftDom = r.nodeDomain(left)
		if caseDomainsConflict(node.leftDom, r.nodeDomain(low)) ||
			caseDomainsConflict(node.leftDom, r.nodeDomain(high)) {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Pos, "BETWEEN comparison has irreconcilable static SQL types",
			)
		}
		node.kids = append(node.kids, low, high)
		node.end = int32(len(r.nodes))
	case sqlast.ExprRegex:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left = left
		node.right = r.compileCaseOperand(expr.Value)
		node.insensitive = expr.Insensitive
		node.end = int32(len(r.nodes))
		node.leftDom, node.rightDom = r.nodeDomain(node.left), r.nodeDomain(node.right)
		if caseDomainsConflict(node.leftDom, caseDomainText) ||
			caseDomainsConflict(node.rightDom, caseDomainText) {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Pos, "regular-expression match requires string operands",
			)
		}
		if expr.Value.Kind == sqlast.OperandString {
			if _, err := cachedPGRegexp(expr.Value.Text, regexFlags(expr.Insensitive)); err != nil {
				return 0, fmt.Errorf("query: invalid regex pattern: %w", err)
			}
		}
	case sqlast.ExprContains:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left = left
		if len(expr.List) > 0 {
			for i := range expr.List {
				node.kids = append(node.kids, r.compileCaseOperand(expr.List[i]))
			}
		} else {
			rhs := expr.Value
			if rhs.Kind == sqlast.OperandJSON {
				if err := vibejson.Validate(byteview.Bytes(rhs.Text)); err != nil {
					return 0, fmt.Errorf("query: Contains literal: %w", err)
				}
				rhs = sqlast.Operand{Kind: sqlast.OperandString, Text: rhs.Text, Pos: rhs.Pos}
			}
			node.right = r.compileCaseOperand(rhs)
		}
		node.end = int32(len(r.nodes))
	case sqlast.ExprJSONExists:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left = left
		node.insensitive = expr.Insensitive
		if len(expr.List) > 0 {
			for i := range expr.List {
				node.kids = append(node.kids, r.compileCaseOperand(expr.List[i]))
			}
		} else {
			node.right = r.compileCaseOperand(expr.Value)
		}
		node.end = int32(len(r.nodes))
	default:
		return 0, sqlast.NewFeatureNotSupportedError(
			s.text, expr.Pos,
			"this searched CASE predicate is not executable yet; use boolean comparisons, IS NULL, AND, OR, or NOT",
		)
	}
	r.predicates = append(r.predicates, node)
	return int32(len(r.predicates) - 1), nil
}

func (r *statementScalar) compileCaseOperand(operand sqlast.Operand) int32 {
	r.nodes = append(r.nodes, statementScalarNode{
		kind: statementScalarLiteral, operand: operand, left: -1, right: -1,
		pos: operand.Pos,
	})
	return int32(len(r.nodes) - 1)
}
