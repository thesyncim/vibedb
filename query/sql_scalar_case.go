package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (r *statementScalar) compileCase(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	if len(expr.Whens) == 0 {
		return 0, fmt.Errorf("query: scalar CASE has no WHEN arms")
	}
	if err := s.validateTypedCaseResultDomains(expr); err != nil {
		return 0, err
	}
	root := int32(len(r.state.Nodes))
	caseIndex := int32(len(r.state.Cases))
	r.state.Cases = append(r.state.Cases, statementScalarCase{})
	armStart := int32(len(r.state.CaseArms))
	r.state.CaseArms = append(r.state.CaseArms, make([]statementScalarCaseArm, len(expr.Whens))...)
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarCaseNode, Left: -1, Right: -1,
		CaseIndex: caseIndex, Skip: -1, Pos: expr.Pos,
	})
	program := statementScalarCase{
		Simple: expr.Left != nil, ArmStart: armStart,
		Fallback: statementScalarRange{Root: -1},
	}
	if program.Simple {
		var err error
		program.Selector, err = r.compileCaseRange(s, expr.Left)
		if err != nil {
			return 0, err
		}
		program.SelectorDom = r.nodeDomain(program.Selector.Root)
		program.SelectorPos = expr.Left.Pos
		program.Sem = r.nodeSemanticOrder(program.Selector.Root)
	}
	simpleSelector, simpleSelectorStatic := staticScalarCaseValue(expr.Left)

	domain := caseDomainNull
	simpleDomain := program.SelectorDom
	searchedTerminated := false
	// A NULL selector cannot equal any WHEN value, including NULL. Preserve
	// every arm's validation and semantic dependencies below, but retain only
	// the fallback in the executable program.
	simpleTerminated := program.Simple && simpleSelectorStatic && simpleSelector.kind == kindNull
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
			Condition: -1, MatchPos: authored.Pos, ResultPos: authored.Result.Pos,
		}
		var err error
		reachable := false
		if program.Simple {
			if authored.Match == nil || authored.Predicate != nil {
				return 0, fmt.Errorf("query: malformed simple CASE arm")
			}
			match, matchStatic := staticScalarCaseValue(authored.Match)
			reachable = !simpleTerminated
			staticMatch := simpleSelectorStatic && matchStatic &&
				program.Sem == semanticDefault &&
				simpleSelector.kind != kindNull && match.kind != kindNull &&
				compareScalar(simpleSelector, match) == 0
			if simpleSelectorStatic && matchStatic && !staticMatch {
				reachable = false
			}
			if reachable {
				arm.Match, err = r.compileCaseRange(s, authored.Match)
				if err == nil {
					arm.MatchDom = r.nodeDomain(arm.Match.Root)
				}
			} else {
				arm.MatchDom, err = r.probeCaseRangeDomain(s, authored.Match)
			}
			if err != nil {
				return 0, err
			}
			arm.MatchPos = authored.Match.Pos
			merged, ok := unifyCaseDomain(simpleDomain, arm.MatchDom)
			if !ok {
				if program.Sem == semanticJSONB {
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
			} else if arm.Condition, err = r.compileCasePredicate(s, authored.Predicate); err != nil {
				return 0, err
			}
			if reachable && constant {
				arm.Condition = int32(len(r.state.Predicates))
				r.state.Predicates = append(r.state.Predicates, statementScalarPredicate{
					Kind: sqlast.ExprConstant, Left: 1, Right: -1, Pos: authored.Predicate.Pos,
				})
				searchedTerminated = true
			}
		}
		if !reachable {
			if arm.ResultDom, err = r.probeCaseRangeDomain(s, authored.Result); err != nil {
				return 0, err
			}
			arm.ResultPos = authored.Result.Pos
			if err := mergeResultDomain(authored.Result.Pos, arm.ResultDom, errArmTypes); err != nil {
				return 0, err
			}
			continue
		}
		if arm.Result, err = r.compileCaseRange(s, authored.Result); err != nil {
			return 0, err
		}
		arm.ResultDom = r.nodeDomain(arm.Result.Root)
		if err := mergeResultDomain(authored.Result.Pos, arm.ResultDom, errArmTypes); err != nil {
			return 0, err
		}
		r.state.CaseArms[int(armStart)+runtimeArms] = arm
		runtimeArms++
	}
	program.ArmCount = int32(runtimeArms)
	program.SimpleDom = simpleDomain

	if expr.Else != nil {
		var err error
		if (searchedTerminated && !program.Simple) || simpleFallbackDead {
			program.FallbackDom, err = r.probeCaseRangeDomain(s, expr.Else)
		} else {
			program.Fallback, err = r.compileCaseRange(s, expr.Else)
			if err == nil {
				program.FallbackDom = r.nodeDomain(program.Fallback.Root)
			}
		}
		if err != nil {
			return 0, err
		}
		program.FallbackPos = expr.Else.Pos
		if merged, ok := unifyCaseDomain(domain, program.FallbackDom); ok {
			domain = merged
		} else {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Else.Pos,
				"CASE ELSE has an irreconcilable static SQL type; cast all results to one exact type",
			)
		}
	} else {
		program.FallbackDom = caseDomainNull
	}
	program.Domain = domain
	if err := s.inferTypedCaseParameterTypes(expr, &program); err != nil {
		return 0, err
	}
	r.state.Cases[caseIndex] = program
	r.state.Nodes[root].Skip = int32(len(r.state.Nodes))
	r.state.Nodes[root].IsJSON = domain == caseDomainJSON
	hasInterval := false
	hasTimestamp := sqlast.TimestampTypeNone
	for i := int32(0); i < int32(len(expr.Whens)); i++ {
		child := r.state.CaseArms[armStart+i].Result.Root
		if child >= 0 && int(child) < len(r.state.Nodes) {
			hasInterval = hasInterval || r.state.Nodes[child].IsInterval
		}
		hasTimestamp = mergeTimestampKind(hasTimestamp, r.nodeTimestampKind(child))
	}
	if child := program.Fallback.Root; child >= 0 && int(child) < len(r.state.Nodes) {
		hasInterval = hasInterval || r.state.Nodes[child].IsInterval
	}
	hasTimestamp = mergeTimestampKind(hasTimestamp, r.nodeTimestampKind(program.Fallback.Root))
	r.state.Nodes[root].IsInterval = hasInterval
	r.state.Nodes[root].IsTimestamp = hasTimestamp != sqlast.TimestampTypeNone
	r.state.Nodes[root].TimestampKind = hasTimestamp
	return root, nil
}

type scalarCaseCompileMark struct {
	nodes, dependencies, predicates int
	cases, arms, conditionals       int
	hasAggregate                    bool
}

func (r *statementScalar) caseCompileMark() scalarCaseCompileMark {
	return scalarCaseCompileMark{
		nodes: len(r.state.Nodes), dependencies: len(r.deps),
		predicates: len(r.state.Predicates), cases: len(r.state.Cases),
		arms: len(r.state.CaseArms), conditionals: len(r.conditionals), hasAggregate: r.hasAggregate,
	}
}

func (r *statementScalar) rewindCaseCompile(mark scalarCaseCompileMark) {
	clear(r.state.Nodes[mark.nodes:])
	r.state.Nodes = r.state.Nodes[:mark.nodes]
	clear(r.deps[mark.dependencies:])
	r.deps = r.deps[:mark.dependencies]
	clear(r.state.Predicates[mark.predicates:])
	r.state.Predicates = r.state.Predicates[:mark.predicates]
	clear(r.state.Cases[mark.cases:])
	r.state.Cases = r.state.Cases[:mark.cases]
	clear(r.state.CaseArms[mark.arms:])
	r.state.CaseArms = r.state.CaseArms[:mark.arms]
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
	return r.nodeDomain(program.Root), nil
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
	start := int32(len(r.state.Nodes))
	root, err := r.compileExpr(s, expr)
	if err != nil {
		return statementScalarRange{}, err
	}
	return statementScalarRange{Start: start, End: int32(len(r.state.Nodes)), Root: root}, nil
}

func (r *statementScalar) compileScalarPredicate(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	pred := expr.Predicate()
	if pred == nil {
		return 0, fmt.Errorf("query: scalar predicate has no predicate expression")
	}
	root := int32(len(r.state.Nodes))
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarPredicateNode, Left: -1, Right: -1,
		Dependency: -1, CaseIndex: -1, ConditionalIndex: -1, Skip: -1,
		Pos: expr.Pos,
	})
	predIdx, err := r.compileCasePredicate(s, pred)
	if err != nil {
		return 0, err
	}
	r.state.Nodes[root].Left = predIdx
	r.state.Nodes[root].Skip = int32(len(r.state.Nodes))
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
		node.Left, node.Right = left, right
		node.Insensitive, node.Pos = expr.Insensitive, expr.Pos
		if inCase {
			node.End = int32(len(r.state.Nodes))
			node.LeftDom, node.RightDom = r.nodeDomain(left), r.nodeDomain(right)
			if err := r.checkCaseTextDomains(s, expr.Pos, node.LeftDom, node.RightDom, "LIKE predicate requires string operands"); err != nil {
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
		node.Insensitive = expr.Insensitive
		if expr.ScalarLeft != nil {
			left, err := r.compileExpr(s, expr.ScalarLeft)
			if err != nil {
				return true, err
			}
			node.Left = left
		} else if inCase && expr.ScalarRight != nil {
			left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
			if err != nil {
				return true, err
			}
			node.Left = left
		} else if inCase {
			node.Left = r.compileCaseOperand(expr.Value)
		}
		if expr.ScalarRight != nil {
			rhsIdx, err := r.compileExpr(s, expr.ScalarRight)
			if err != nil {
				return true, err
			}
			r.state.Nodes[rhsIdx].ArrayParam = r.state.Nodes[rhsIdx].Kind == statementScalarLiteral
			node.Right = rhsIdx
		} else if expr.Path != nil {
			rhsIdx, err := r.compileDependency(s, expr.Path, sqlast.AggNone, expr.Pos)
			if err != nil {
				return true, err
			}
			node.Right = rhsIdx
		} else {
			return true, fmt.Errorf("query: malformed scalar ANY/ALL predicate")
		}
		if inCase {
			node.End = int32(len(r.state.Nodes))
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
		node.Left, node.Right = left, right
		node.Sem = mergeSemanticOrder(r.nodeSemanticOrder(left), r.nodeSemanticOrder(right))
		if inCase {
			node.End = int32(len(r.state.Nodes))
			node.LeftDom, node.RightDom = r.nodeDomain(left), r.nodeDomain(right)
			if err := r.checkCaseDomainConflict(s, expr.Pos, node.Sem, node.LeftDom, node.RightDom, "searched CASE comparison has irreconcilable static SQL types"); err != nil {
				return true, err
			}
		}
		return true, nil
	case sqlast.ExprScalarIsNull:
		left, err := r.compileExpr(s, expr.ScalarLeft)
		if err != nil {
			return true, err
		}
		node.Left = left
		if inCase {
			node.End = int32(len(r.state.Nodes))
			node.LeftDom = r.nodeDomain(left)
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
			node.Left, node.End, node.LeftDom = left, int32(len(r.state.Nodes)), domain
		} else {
			r.state.Nodes = append(r.state.Nodes, statementScalarNode{Kind: statementScalarBooleanNode, Left: left, Pos: expr.Pos})
			node.Left = int32(len(r.state.Nodes) - 1)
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
		Kind: expr.Kind, Op: expr.Op, Left: -1, Right: -1,
		Negated: expr.Negated, Pos: expr.Pos, Start: int32(len(r.state.Nodes)),
	}
	if expr.Kind == sqlast.ExprExists {
		// EXISTS (subquery) is a boolean scalar evaluated per row.
		return r.compileCasePredicate(s, existsTruth(expr))
	}
	if handled, err := r.compilePredicateShared(s, expr, &node, true); handled {
		if err != nil {
			return 0, err
		}
		r.state.Predicates = append(r.state.Predicates, node)
		return int32(len(r.state.Predicates) - 1), nil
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
			node.Kids = append(node.Kids, index)
		}
	case sqlast.ExprConstant:
		if expr.Value.Kind != sqlast.OperandBool {
			return 0, fmt.Errorf("query: searched CASE constant is not boolean")
		}
		node.Left = 1
		if !expr.Value.Bool {
			node.Left = 0
		}
	case sqlast.ExprCompare:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.Left = left
		if expr.RightPath != nil {
			node.PathCompare = true
			node.Pos = expr.Value.Pos
			node.Right, err = r.compileDependency(s, expr.RightPath, sqlast.AggNone, expr.RightPath.Pos)
		} else if expr.Subquery != nil {
			return 0, sqlast.NewFeatureNotSupportedError(
				s.text, expr.Pos, "subqueries in searched CASE WHEN require a correlated scalar-subquery stage",
			)
		} else {
			node.Right = r.compileCaseOperand(expr.Value)
		}
		if err != nil {
			return 0, err
		}
		node.End = int32(len(r.state.Nodes))
		node.Sem = mergeSemanticOrder(r.nodeSemanticOrder(node.Left), r.nodeSemanticOrder(node.Right))
		node.LeftDom, node.RightDom = r.nodeDomain(node.Left), r.nodeDomain(node.Right)
		if err := r.checkCaseDomainConflict(s, expr.Pos, node.Sem, node.LeftDom, node.RightDom, "searched CASE comparison has irreconcilable static SQL types"); err != nil {
			return 0, err
		}
	case sqlast.ExprIsNull, sqlast.ExprIsMissing:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.Left, node.End = left, int32(len(r.state.Nodes))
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
		node.Left = left
		node.Sem = r.nodeSemanticOrder(left)
		node.LeftDom = r.nodeDomain(left)
		for i := range expr.List {
			item := r.compileCaseOperand(expr.List[i])
			if err := r.checkCaseDomainConflict(s, expr.Pos, node.Sem, node.LeftDom, r.nodeDomain(item), "IN comparison has irreconcilable static SQL types"); err != nil {
				return 0, err
			}
			node.Kids = append(node.Kids, item)
		}
		node.End = int32(len(r.state.Nodes))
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
		node.Left = left
		node.Sem = r.nodeSemanticOrder(left)
		node.LeftDom = r.nodeDomain(left)
		if err := r.checkCaseDomainConflict(s, expr.Pos, node.Sem, node.LeftDom, r.nodeDomain(low), "BETWEEN comparison has irreconcilable static SQL types"); err != nil {
			return 0, err
		}
		if err := r.checkCaseDomainConflict(s, expr.Pos, node.Sem, node.LeftDom, r.nodeDomain(high), "BETWEEN comparison has irreconcilable static SQL types"); err != nil {
			return 0, err
		}
		node.Kids = append(node.Kids, low, high)
		node.End = int32(len(r.state.Nodes))
	case sqlast.ExprRegex:
		left, err := r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
		if err != nil {
			return 0, err
		}
		node.Left = left
		node.Right = r.compileCaseOperand(expr.Value)
		node.Insensitive = expr.Insensitive
		node.End = int32(len(r.state.Nodes))
		node.LeftDom, node.RightDom = r.nodeDomain(node.Left), r.nodeDomain(node.Right)
		if err := r.checkCaseTextDomains(s, expr.Pos, node.LeftDom, node.RightDom, "regular-expression match requires string operands"); err != nil {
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
		node.Left = left
		node.Insensitive = expr.Insensitive
		if len(expr.List) > 0 {
			for i := range expr.List {
				node.Kids = append(node.Kids, r.compileCaseOperand(expr.List[i]))
			}
		} else {
			rhs := expr.Value
			if expr.Kind == sqlast.ExprContains && rhs.Kind == sqlast.OperandJSON {
				if err := vibejson.Validate(byteview.Bytes(rhs.Text)); err != nil {
					return 0, fmt.Errorf("query: Contains literal: %w", err)
				}
				rhs = sqlast.Operand{Kind: sqlast.OperandString, Text: rhs.Text, Pos: rhs.Pos}
			}
			node.Right = r.compileCaseOperand(rhs)
		}
		node.End = int32(len(r.state.Nodes))
	default:
		return 0, sqlast.NewFeatureNotSupportedError(
			s.text, expr.Pos,
			"this searched CASE predicate is not executable yet; use boolean comparisons, IS NULL, AND, OR, or NOT",
		)
	}
	r.state.Predicates = append(r.state.Predicates, node)
	return int32(len(r.state.Predicates) - 1), nil
}

func (r *statementScalar) compileCaseOperand(operand sqlast.Operand) int32 {
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarLiteral, Operand: operand, Left: -1, Right: -1,
		Pos: operand.Pos,
	})
	return int32(len(r.state.Nodes) - 1)
}
