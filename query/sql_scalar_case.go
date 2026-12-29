package query

import (
	"fmt"
	"slices"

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
	sem         semanticOrder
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
		program.sem = r.nodeSemanticOrder(program.selector.root)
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
	mergeResultDomain := func(pos int, resDom scalarCaseDomain, msg string) error {
		merged, ok := unifyCaseDomain(domain, resDom)
		if !ok {
			return sqlast.NewFeatureNotSupportedError(s.text, pos, msg)
		}
		domain = merged
		return nil
	}
	const errArmTypes = "CASE result arms have irreconcilable static SQL types; cast them to one exact type"
	for i := range expr.Whens {
		authored := &expr.Whens[i]
		arm := statementScalarCaseArm{
			condition: -1, matchPos: authored.Pos, resultPos: authored.Result.Pos,
		}
		var err error
		reachable := false
		if program.simple {
			if authored.Match == nil || authored.Predicate != nil {
				return 0, fmt.Errorf("query: malformed simple CASE arm")
			}
			match, matchStatic := staticScalarCaseValue(authored.Match)
			reachable = !simpleTerminated
			staticMatch := simpleSelectorStatic && matchStatic &&
				program.sem == semanticDefault &&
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
			merged, ok := unifyCaseDomain(simpleDomain, arm.matchDom)
			if !ok {
				if program.sem == semanticJSONB {
					merged = caseDomainJSON
				} else {
					return 0, sqlast.NewFeatureNotSupportedError(s.text, authored.Match.Pos,
						"simple CASE selector and WHEN value have irreconcilable static SQL types")
				}
			}
			simpleDomain = merged
			if reachable && staticMatch {
				simpleTerminated, simpleFallbackDead = true, true
			}
		} else {
			if authored.Predicate == nil || authored.Match != nil {
				return 0, fmt.Errorf("query: malformed searched CASE arm")
			}
			truth, constant := staticScalarCasePredicate(authored.Predicate)
			reachable = !searchedTerminated && (!constant || truth == triTrue)
			if !reachable || constant {
				if err := r.probeCasePredicate(s, authored.Predicate); err != nil {
					return 0, err
				}
			} else if arm.condition, err = r.compileCasePredicate(s, authored.Predicate); err != nil {
				return 0, err
			}
			if reachable && constant {
				arm.condition = int32(len(r.predicates))
				r.predicates = append(r.predicates, statementScalarPredicate{
					kind: sqlast.ExprConstant, left: 1, right: -1, pos: authored.Predicate.Pos,
				})
				searchedTerminated = true
			}
		}
		if !reachable {
			if arm.resultDom, err = r.probeCaseRangeDomain(s, authored.Result); err != nil {
				return 0, err
			}
			arm.resultPos = authored.Result.Pos
			if err := mergeResultDomain(authored.Result.Pos, arm.resultDom, errArmTypes); err != nil {
				return 0, err
			}
			continue
		}
		if arm.result, err = r.compileCaseRange(s, authored.Result); err != nil {
			return 0, err
		}
		arm.resultDom = r.nodeDomain(arm.result.root)
		if err := mergeResultDomain(authored.Result.Pos, arm.resultDom, errArmTypes); err != nil {
			return 0, err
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
	for i := int32(0); i < int32(len(expr.Whens)); i++ {
		child := r.caseArms[armStart+i].result.root
		if child >= 0 && int(child) < len(r.nodes) {
			hasInterval = hasInterval || r.nodes[child].isInterval
		}
		hasTimestamp = mergeTimestampKind(hasTimestamp, r.nodeTimestampKind(child))
	}
	if child := program.fallback.root; child >= 0 && int(child) < len(r.nodes) {
		hasInterval = hasInterval || r.nodes[child].isInterval
	}
	hasTimestamp = mergeTimestampKind(hasTimestamp, r.nodeTimestampKind(program.fallback.root))
	r.nodes[root].isInterval = hasInterval
	r.nodes[root].isTimestamp = hasTimestamp != sqlast.TimestampTypeNone
	r.nodes[root].timestampKind = hasTimestamp
	return root, nil
}

type scalarCaseCompileMark struct {
	nodes, dependencies, predicates int
	cases, arms, conditionals       int
	subqueries                      int
	hasAggregate                    bool
}

func (r *statementScalar) caseCompileMark() scalarCaseCompileMark {
	subqueries := 0
	if r.subqueries != nil {
		subqueries = len(r.subqueries.entries)
	}
	return scalarCaseCompileMark{
		nodes: len(r.nodes), dependencies: len(r.deps),
		predicates: len(r.predicates), cases: len(r.cases),
		arms: len(r.caseArms), conditionals: len(r.conditionals),
		subqueries: subqueries, hasAggregate: r.hasAggregate,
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
	if r.subqueries != nil && len(r.subqueries.entries) > mark.subqueries {
		for i := mark.subqueries; i < len(r.subqueries.entries); i++ {
			e := &r.subqueries.entries[i]
			e.stmt.Release()
			e.exec.Release()
			e.cachedArena, e.args, e.slots = nil, nil, nil
		}
		clear(r.subqueries.entries[mark.subqueries:])
		r.subqueries.entries = r.subqueries.entries[:mark.subqueries]
		if len(r.subqueries.entries) == 0 {
			r.subqueries = nil
		}
	}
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
	case sqlast.ExprAnd, sqlast.ExprOr:
		shortCircuit, identity := triFalse, triTrue
		if expr.Kind == sqlast.ExprOr {
			shortCircuit, identity = triTrue, triFalse
		}
		unknown, dynamic := false, false
		for _, child := range expr.Kids {
			value, known := staticScalarCasePredicate(child)
			if !known {
				dynamic = true
				continue
			}
			if value == shortCircuit {
				return shortCircuit, true
			}
			unknown = unknown || value == triUnknown
		}
		if dynamic {
			return triUnknown, false
		}
		if unknown {
			return triUnknown, true
		}
		return identity, true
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

func (r *statementScalar) checkCaseDomainConflict(s *Statement, pos int, sem semanticOrder, left, right scalarCaseDomain, msg string) error {
	if sem != semanticJSONB && caseDomainsConflict(left, right) {
		return sqlast.NewFeatureNotSupportedError(s.text, pos, msg)
	}
	return nil
}

func (r *statementScalar) checkCaseTextDomains(s *Statement, pos int, left, right scalarCaseDomain, msg string) error {
	if caseDomainsConflict(left, caseDomainText) || caseDomainsConflict(right, caseDomainText) {
		return sqlast.NewFeatureNotSupportedError(s.text, pos, msg)
	}
	return nil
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
			if err := r.checkCaseTextDomains(s, expr.Pos, node.leftDom, node.rightDom, "LIKE predicate requires string operands"); err != nil {
				return true, err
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
		node.sem = mergeSemanticOrder(r.nodeSemanticOrder(left), r.nodeSemanticOrder(right))
		if inCase {
			node.end = int32(len(r.nodes))
			node.leftDom, node.rightDom = r.nodeDomain(left), r.nodeDomain(right)
			if err := r.checkCaseDomainConflict(s, expr.Pos, node.sem, node.leftDom, node.rightDom, "searched CASE comparison has irreconcilable static SQL types"); err != nil {
				return true, err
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
			if len(expr.Subquery.Columns) != 1 {
				return 0, fmt.Errorf("query: a scalar or IN subquery must return exactly one column")
			}
			subExpr := &sqlast.ScalarExpr{
				Kind: sqlast.ScalarSubquery,
				Pos:  expr.Pos,
				Whens: []sqlast.ScalarWhen{{
					Predicate: &sqlast.Expr{Kind: sqlast.ExprCompare, Subquery: expr.Subquery, Pos: expr.Pos},
					Pos:       expr.Pos,
				}},
			}
			node.right, err = r.compileScalarSubquery(s, subExpr)
		} else {
			node.right = r.compileCaseOperand(expr.Value)
		}
		if err != nil {
			return 0, err
		}
		node.end = int32(len(r.nodes))
		node.sem = mergeSemanticOrder(r.nodeSemanticOrder(node.left), r.nodeSemanticOrder(node.right))
		node.leftDom, node.rightDom = r.nodeDomain(node.left), r.nodeDomain(node.right)
		if err := r.checkCaseDomainConflict(s, expr.Pos, node.sem, node.leftDom, node.rightDom, "searched CASE comparison has irreconcilable static SQL types"); err != nil {
			return 0, err
		}
	case sqlast.ExprIsNull, sqlast.ExprIsMissing:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left, node.end = left, int32(len(r.nodes))
	case sqlast.ExprIn:
		if expr.Subquery != nil {
			return r.compileInSubqueryCasePredicate(s, expr)
		}
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.left = left
		node.sem = r.nodeSemanticOrder(left)
		node.leftDom = r.nodeDomain(left)
		for i := range expr.List {
			item := r.compileCaseOperand(expr.List[i])
			if err := r.checkCaseDomainConflict(s, expr.Pos, node.sem, node.leftDom, r.nodeDomain(item), "IN comparison has irreconcilable static SQL types"); err != nil {
				return 0, err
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
		node.sem = r.nodeSemanticOrder(left)
		node.leftDom = r.nodeDomain(left)
		if err := r.checkCaseDomainConflict(s, expr.Pos, node.sem, node.leftDom, r.nodeDomain(low), "BETWEEN comparison has irreconcilable static SQL types"); err != nil {
			return 0, err
		}
		if err := r.checkCaseDomainConflict(s, expr.Pos, node.sem, node.leftDom, r.nodeDomain(high), "BETWEEN comparison has irreconcilable static SQL types"); err != nil {
			return 0, err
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
		if err := r.checkCaseTextDomains(s, expr.Pos, node.leftDom, node.rightDom, "regular-expression match requires string operands"); err != nil {
			return 0, err
		}
		if expr.Value.Kind == sqlast.OperandString {
			if _, err := cachedPGRegexp(expr.Value.Text, regexFlags(expr.Insensitive)); err != nil {
				return 0, fmt.Errorf("query: invalid regex pattern: %w", err)
			}
		}
	case sqlast.ExprContains, sqlast.ExprJSONExists:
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
			rhs := expr.Value
			if expr.Kind == sqlast.ExprContains && rhs.Kind == sqlast.OperandJSON {
				if err := vibejson.Validate(byteview.Bytes(rhs.Text)); err != nil {
					return 0, fmt.Errorf("query: Contains literal: %w", err)
				}
				rhs = sqlast.Operand{Kind: sqlast.OperandString, Text: rhs.Text, Pos: rhs.Pos}
			}
			node.right = r.compileCaseOperand(rhs)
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

// compileInSubqueryCasePredicate lowers a scalar/3VL IN (SELECT ...) predicate
// to exact PostgreSQL three-valued logic over three EXISTS probes:
//
//	x IN (Q)  <=>  (x IS NOT NULL AND E_match)
//	            OR (E_any AND (x IS NULL OR E_null) AND UNKNOWN)
//
// This keeps empty-subquery semantics exact (NULL IN (empty) is FALSE), keeps
// NULL-element semantics exact (non-matching x with NULL in Q is UNKNOWN), and
// works for both NOT (...) and (...) IS NULL wrappers as well as CASE WHEN.
func (r *statementScalar) compileInSubqueryCasePredicate(s *Statement, expr *sqlast.Expr) (int32, error) {
	sub := expr.Subquery
	if len(sub.Columns) != 1 {
		return 0, fmt.Errorf("query: a scalar or IN subquery must return exactly one column")
	}
	if expr.Agg != sqlast.AggNone || expr.Path == nil || len(expr.Path.Segments) == 0 {
		return 0, sqlast.NewFeatureNotSupportedError(
			s.text, expr.Pos, "subqueries in scalar IN predicates require a correlated scalar-subquery stage",
		)
	}
	col := &sub.Columns[0]
	var (
		baseSub   sqlast.SelectStmt
		colScalar *sqlast.ScalarExpr
	)
	simpleDirect := sub.Set == nil &&
		len(sub.GroupBy) == 0 && sub.Having == nil &&
		sub.Limit == nil && sub.Offset == nil &&
		len(sub.Windows) == 0 && len(sub.DistinctOnExprs()) == 0 &&
		col.Agg == sqlast.AggNone && !scalarHasAggregate(col.Scalar) &&
		(col.Scalar != nil || (col.Path != nil && len(col.Path.Segments) > 0))
	if simpleDirect {
		baseSub = *sub
		baseSub.Distinct = false
		if col.Scalar != nil {
			colScalar = col.Scalar
		} else {
			colScalar = &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: col.Path, Pos: col.Pos}
		}
	} else if sub.Correlation == nil && sub.Set == nil {
		derived := *sub
		cols := make([]sqlast.ResultColumn, len(sub.Columns))
		copy(cols, sub.Columns)
		cols[0].Alias = "__in_val"
		derived.Columns = cols
		derivedPath := &sqlast.PathExpr{
			Source:   0,
			Segments: []sqlast.Segment{{Key: "__in_val"}},
			Pos:      col.Pos,
		}
		colScalar = &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: derivedPath, Pos: col.Pos}
		baseSub = sqlast.SelectStmt{
			Columns: []sqlast.ResultColumn{{Path: derivedPath, Pos: col.Pos}},
			From: []sqlast.TableRef{{
				Kind:  sqlast.RelationDerived,
				Query: &derived,
				Alias: "__in_sub",
				Pos:   expr.Pos,
			}},
			ParamBase: sub.ParamBase,
			Params:    sub.Params,
		}
	} else {
		return 0, sqlast.NewFeatureNotSupportedError(
			s.text, expr.Pos, "subqueries in scalar IN predicates require a correlated scalar-subquery stage",
		)
	}

	andWhere := func(base, extra *sqlast.Expr) *sqlast.Expr {
		if base == nil {
			return extra
		}
		return &sqlast.Expr{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{base, extra}, Column: -1, Pos: expr.Pos}
	}
	existsOf := func(stmt sqlast.SelectStmt) *sqlast.Expr {
		return &sqlast.Expr{Kind: sqlast.ExprExists, Subquery: &stmt, Column: -1, Pos: expr.Pos}
	}

	// 1. E_any: whether Q produces at least one row.
	qAny := baseSub

	// 2. E_null: whether Q produces at least one row with a NULL value.
	qNull := baseSub
	qNull.Where = andWhere(baseSub.Where, &sqlast.Expr{
		Kind: sqlast.ExprScalarIsNull, ScalarLeft: colScalar, Column: -1, Pos: expr.Pos,
	})

	// 3. E_match: whether Q produces at least one row equal to the outer operand.
	outerPath := &sqlast.PathExpr{
		Source:   expr.Path.Source,
		Segments: expr.Path.Segments,
		Type:     expr.Path.Type,
		Pos:      expr.Path.Pos,
	}
	outerScalar := &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: outerPath, Pos: expr.Pos}
	var corr sqlast.CorrelationSpec
	if baseSub.Correlation != nil {
		corr = *baseSub.Correlation
		corr.Bindings = append([]sqlast.CorrelationBinding(nil), baseSub.Correlation.Bindings...)
		corr.References = append([]sqlast.CorrelationReference(nil), baseSub.Correlation.References...)
	} else {
		corr.Pos = expr.Pos
	}
	bindingIdx := -1
	for i := range corr.Bindings {
		b := &corr.Bindings[i]
		if b.Depth == 1 && b.Source == outerPath.Source && slices.Equal(b.Segments, outerPath.Segments) {
			bindingIdx = i
			break
		}
	}
	if bindingIdx < 0 {
		bindingIdx = len(corr.Bindings)
		corr.Bindings = append(corr.Bindings, sqlast.CorrelationBinding{
			Depth:    1,
			Source:   outerPath.Source,
			Segments: outerPath.Segments,
			Pos:      outerPath.Pos,
		})
	}
	corr.References = append(corr.References, sqlast.CorrelationReference{
		Path:    outerPath,
		Binding: bindingIdx,
	})
	qMatch := baseSub
	qMatch.Correlation = &corr
	qMatch.Where = andWhere(baseSub.Where, &sqlast.Expr{
		Kind:        sqlast.ExprScalarCompare,
		Op:          sqlast.OpEq,
		ScalarLeft:  colScalar,
		ScalarRight: outerScalar,
		Column:      -1,
		Pos:         expr.Pos,
	})

	xIsNull := &sqlast.Expr{Kind: sqlast.ExprIsNull, Path: expr.Path, Column: -1, Pos: expr.Pos}
	xNotNull := &sqlast.Expr{Kind: sqlast.ExprIsNull, Path: expr.Path, Negated: true, Column: -1, Pos: expr.Pos}
	unknownConst := &sqlast.Expr{
		Kind:       sqlast.ExprScalarTruth,
		ScalarLeft: &sqlast.ScalarExpr{Kind: sqlast.ScalarNull, Pos: expr.Pos},
		Column:     -1,
		Pos:        expr.Pos,
	}
	matchBranch := &sqlast.Expr{
		Kind:   sqlast.ExprAnd,
		Kids:   []*sqlast.Expr{xNotNull, existsOf(qMatch)},
		Column: -1,
		Pos:    expr.Pos,
	}
	// Evaluate E_any first so empty subqueries short-circuit to FALSE without
	// probing E_null, and check x IS NULL before E_null.
	nullBranch := &sqlast.Expr{
		Kind: sqlast.ExprAnd,
		Kids: []*sqlast.Expr{
			existsOf(qAny),
			{Kind: sqlast.ExprOr, Kids: []*sqlast.Expr{xIsNull, existsOf(qNull)}, Column: -1, Pos: expr.Pos},
			unknownConst,
		},
		Column: -1,
		Pos:    expr.Pos,
	}
	rewritten := &sqlast.Expr{
		Kind:   sqlast.ExprOr,
		Kids:   []*sqlast.Expr{matchBranch, nullBranch},
		Column: -1,
		Pos:    expr.Pos,
	}
	if expr.Negated {
		rewritten = &sqlast.Expr{
			Kind:   sqlast.ExprNot,
			Kids:   []*sqlast.Expr{rewritten},
			Column: -1,
			Pos:    expr.Pos,
		}
	}
	return r.compileCasePredicate(s, rewritten)
}
