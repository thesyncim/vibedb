package sql

import "github.com/thesyncim/vibedb/internal/pginput"

// parseScalarCase retains CASE as ordered control flow. In particular, it does
// not normalize searched CASE to arithmetic or eager boolean expressions:
// lowering needs the authored arm order to keep dead WHEN and result branches
// unobserved.
func (p *Parser) parseScalarCase(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	p.advance() // CASE

	state := p.scalarState()
	base := len(state.whenScratch)
	defer func() { state.whenScratch = state.whenScratch[:base] }()

	var selector *ScalarExpr
	var err error
	if !p.atKeyword(kwWhen) {
		selector, err = p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
	}
	if !p.atKeyword(kwWhen) {
		return nil, p.errHere("CASE requires at least one WHEN arm")
	}

	for p.atKeyword(kwWhen) {
		whenPos := p.tok.pos
		p.advance()
		state.caseItems++
		if state.caseItems > maxClauseItems {
			return nil, p.errfAt(whenPos,
				"a statement may hold at most %d CASE WHEN arms", maxClauseItems)
		}
		arm := ScalarWhen{Pos: whenPos}
		if selector == nil {
			state.caseTruth++
			arm.Predicate, err = p.parseCasePredicate(ctx)
			state.caseTruth--
		} else {
			arm.Match, err = p.parseScalarExpression(ctx)
		}
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword(kwThen, "THEN after CASE WHEN condition"); err != nil {
			return nil, err
		}
		arm.Result, err = p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
		state.whenScratch = append(state.whenScratch, arm)
	}

	var fallback *ScalarExpr
	if p.acceptKeyword(kwElse) {
		fallback, err = p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
	}
	if err := p.expectKeyword(kwEnd, "END after CASE arms"); err != nil {
		return nil, err
	}
	if err := p.coerceTypedSimpleCaseUnknownMatches(selector, state.whenScratch[base:]); err != nil {
		return nil, err
	}
	if err := p.coerceTypedCaseUnknownResults(state.whenScratch[base:], fallback); err != nil {
		return nil, err
	}

	arms := state.whenRuns.allocDirty(len(state.whenScratch) - base)
	copy(arms, state.whenScratch[base:])
	node := p.newScalar(ScalarCase, pos)
	node.Left, node.Whens, node.Else = selector, arms, fallback
	return node, nil
}

// coerceTypedSimpleCaseUnknownMatches mirrors transformCaseExpr's asymmetric
// comparison rule. PostgreSQL first fixes the selector's type; an unknown WHEN
// value can then be coerced to that type, but an unknown selector has already
// become TEXT and is not retrospectively changed by a typed WHEN value. Thus
// CASE BOOL 't' WHEN 't' is boolean, while CASE 't' WHEN BOOL 't' is the
// (unsupported) text = boolean operator, exactly as PostgreSQL 18.6 reports.
func (p *Parser) coerceTypedSimpleCaseUnknownMatches(
	selector *ScalarExpr,
	arms []ScalarWhen,
) error {
	selectorTarget, known := selector.caseConcreteTarget()
	if !known && selector.unknownSelectorFinalizesText() {
		// transformCaseExpr coerces an unknown CaseTestExpr to TEXT before
		// transforming any WHEN equality. A later typed boolean therefore
		// cannot infer the selector backward to boolean.
		selectorTarget, known = ScalarCastText, true
	}
	if !known || (selectorTarget != ScalarCastBoolean && selectorTarget != ScalarCastText) {
		return nil
	}
	haveTyped := false
	selectorTyped := false
	if typed, ok := selector.typedConstantCastType(); ok && typed == selectorTarget {
		haveTyped = true
		selectorTyped = true
	}
	for i := range arms {
		match := arms[i].Match
		matchTyped := false
		if typed, ok := match.typedConstantCastType(); ok {
			matchTyped = true
			if typed == selectorTarget {
				haveTyped = true
			}
		}
		if target, concrete := match.caseConcreteTarget(); concrete && target != selectorTarget {
			if selectorTyped || matchTyped {
				return newUndefinedOperatorError(
					p.lx.src, match.casePosition(),
					scalarCastTypeName(selectorTarget), scalarCastTypeName(target),
				)
			}
			// Preserve the established dynamic path for an ordinary untyped
			// CASE. This typed-constant seam must not broaden its behavior.
			return nil
		}
	}
	if !haveTyped || selectorTarget == ScalarCastText {
		return nil
	}
	for i := range arms {
		if err := p.coerceCaseUnknownBoolean(arms[i].Match); err != nil {
			return err
		}
	}
	return nil
}

func (e *ScalarExpr) casePosition() int {
	if e != nil && e.Kind == ScalarCast && e.TypedConstant {
		return e.TargetPos
	}
	if e == nil {
		return 0
	}
	return e.Pos
}

func (e *ScalarExpr) unknownSelectorFinalizesText() bool {
	if e == nil || e.Kind == ScalarNull {
		return e != nil
	}
	return e.Kind == ScalarLiteral &&
		(e.Value.Kind == OperandString || e.Value.Kind == OperandParam)
}

// coerceTypedCaseUnknownResults performs the bounded part of PostgreSQL's
// CASE common-type analysis that is observable for the typed-string domains
// this parser admits. A bare string literal has pseudo-type unknown until its
// surrounding expression selects a real type. When one result arm is a
// PostgreSQL BOOL/BOOLEAN typed constant, every bare unknown result is passed
// through boolin during analysis -- including a statically dead arm. TEXT is
// the corresponding identity coercion.
func (p *Parser) coerceTypedCaseUnknownResults(
	arms []ScalarWhen,
	fallback *ScalarExpr,
) error {
	target, ok := typedCaseCommonTarget(arms, fallback)
	if !ok || target == ScalarCastText {
		return nil
	}
	for i := range arms {
		if err := p.coerceCaseUnknownBoolean(arms[i].Result); err != nil {
			return err
		}
	}
	return p.coerceCaseUnknownBoolean(fallback)
}

// typedCaseCommonTarget returns a candidate only when every statically known
// result belongs to one SQL domain and at least one result is a typed BOOL or
// TEXT constant (possibly followed by explicit casts). Unknown strings, NULL,
// parameters, and schemaless paths are neutral, just as they are during
// PostgreSQL common-type selection.
func typedCaseCommonTarget(
	arms []ScalarWhen,
	fallback *ScalarExpr,
) (ScalarCastTarget, bool) {
	var candidate ScalarCastTarget
	haveCandidate, haveTyped := false, false
	visit := func(expr *ScalarExpr) bool {
		domain, known, typed := expr.caseResolution()
		haveTyped = haveTyped || typed
		if !known {
			return true
		}
		if !haveCandidate {
			candidate, haveCandidate = domain, true
			return true
		}
		return candidate == domain
	}
	// PostgreSQL considers ELSE first for CASE, but only category agreement is
	// relevant in this closed BOOL/TEXT coercion seam.
	if fallback != nil && !visit(fallback) {
		return 0, false
	}
	for i := range arms {
		if !visit(arms[i].Result) {
			return 0, false
		}
	}
	if !haveCandidate || !haveTyped ||
		(candidate != ScalarCastBoolean && candidate != ScalarCastText) {
		return 0, false
	}
	return candidate, true
}

func (e *ScalarExpr) caseConcreteTarget() (ScalarCastTarget, bool) {
	target, known, typed := e.caseResolution()
	if e != nil && e.Kind == ScalarCase && !typed {
		// Keep ordinary nested CASE behavior on the runtime descriptor path.
		// Only the typed-string seam needs its resolved domain at parse time.
		return 0, false
	}
	return target, known
}

// caseResolution returns the concrete output domain and
// whether it descends from PostgreSQL's type 'string' production. It performs
// one depth-first walk, so a maximally nested CASE remains linear rather than
// recursively asking separate domain and provenance questions at each level.
func (e *ScalarExpr) caseResolution() (target ScalarCastTarget, known, typed bool) {
	if e == nil {
		return 0, false, false
	}
	switch e.Kind {
	case ScalarLiteral:
		switch e.Value.Kind {
		case OperandBool:
			return ScalarCastBoolean, true, false
		case OperandNumber:
			return ScalarCastNumeric, true, false
		case OperandJSON:
			return ScalarCastJSON, true, false
		default:
			// Strings, parameters, and SQL NULL are unknown until context
			// selects a type.
			return 0, false, false
		}
	case ScalarNull, ScalarPath:
		return 0, false, false
	case ScalarUnary, ScalarAggregate:
		return ScalarCastNumeric, true, false
	case ScalarBinary:
		if e.Op.NullSafeComparison() || e.Op.RangePredicate() {
			return ScalarCastBoolean, true, false
		}
		if e.Op.Conditional() {
			left, lk, lt := e.Left.caseResolution()
			right, rk, rt := e.Right.caseResolution()
			if lk && rk && left != right {
				return 0, false, lt || rt
			}
			if lk {
				return left, true, lt || rt
			}
			return right, rk, lt || rt
		}
		if e.Op == ScalarConcat {
			return ScalarCastText, true, false
		}
		return ScalarCastNumeric, true, false
	case ScalarCast:
		_, _, childTyped := e.Left.caseResolution()
		return e.Cast, true, e.TypedConstant || childTyped
	case ScalarCase:
		var candidate ScalarCastTarget
		haveCandidate, haveTyped := false, false
		visit := func(result *ScalarExpr) bool {
			domain, concrete, resultTyped := result.caseResolution()
			haveTyped = haveTyped || resultTyped
			if !concrete {
				return true
			}
			if !haveCandidate {
				candidate, haveCandidate = domain, true
				return true
			}
			return candidate == domain
		}
		if e.Else != nil && !visit(e.Else) {
			return 0, false, haveTyped
		}
		for i := range e.Whens {
			if !visit(e.Whens[i].Result) {
				return 0, false, haveTyped
			}
		}
		return candidate, haveCandidate, haveTyped
	default:
		return 0, false, false
	}
}

func (p *Parser) coerceCaseUnknownBoolean(expr *ScalarExpr) error {
	if expr == nil || expr.Kind != ScalarLiteral || expr.Value.Kind != OperandString {
		return nil
	}
	value, ok := pginput.Boolean(expr.Value.Text)
	if !ok {
		return newInvalidTextRepresentationError(
			p.lx.src, expr.Value.Pos, "boolean",
			"invalid input syntax for type boolean: \""+expr.Value.Text+"\"",
		)
	}
	expr.Value.Kind = OperandBool
	expr.Value.Text = ""
	expr.Value.Bool = value
	return nil
}

func (p *Parser) parseCasePredicate(ctx scalarExprContext) (*Expr, error) {
	// CASE conditions run per input row in the scalar stage. Aggregates inside
	// the condition would need a combined grouped predicate stage; result arms
	// still retain the caller's scalar context and may contain aggregates.
	if ctx == scalarHaving {
		return p.parseExpr(ctxHaving)
	}
	return p.parseExpr(ctxWhere)
}

func (p *Parser) inCaseTruth() bool {
	return p.scalar != nil && p.scalar.caseTruth != 0
}

func caseTruthTerminator(tok token) bool {
	if tok.kind == tokRParen {
		return true
	}
	return tok.kind == tokIdent && (tok.kw == kwAnd || tok.kw == kwOr ||
		tok.kw == kwThen)
}

func conditionalScalarOp(tok token) (ScalarOp, bool) {
	if tok.kind != tokIdent {
		return 0, false
	}
	switch {
	case equalFoldASCII(tok.text, "coalesce"):
		return ScalarCoalesce, true
	case equalFoldASCII(tok.text, "greatest"):
		return ScalarGreatest, true
	case equalFoldASCII(tok.text, "least"):
		return ScalarLeast, true
	case equalFoldASCII(tok.text, "nullif"):
		return ScalarNullIf, true
	}
	return 0, false
}

func (p *Parser) parseConditionalScalar(op ScalarOp, ctx scalarExprContext) (*ScalarExpr, error) {
	head := p.tok
	p.advance()
	if p.tok.kind != tokLParen {
		path, err := p.continuePath(head, ctx == scalarSelect)
		if err != nil {
			return nil, err
		}
		node := p.newScalar(ScalarPath, head.pos)
		node.Path = path
		return node, nil
	}
	p.advance()
	state := p.scalarState()
	start := len(state.arguments)
	defer func() {
		clear(state.arguments[start:])
		state.arguments = state.arguments[:start]
	}()
	for {
		if len(state.arguments)-start == 1024 {
			return nil, p.errHere("a conditional expression accepts at most 1024 arguments")
		}
		arg, err := p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
		state.arguments = append(state.arguments, arg)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after conditional expression arguments"); err != nil {
		return nil, err
	}
	args := state.arguments[start:]
	if op == ScalarNullIf && len(args) != 2 {
		return nil, p.errfAt(head.pos, "NULLIF requires exactly two arguments")
	}
	// Reuse the BOOL/TEXT typed-string common-type rule already used by CASE.
	// This also validates an invalid unknown Boolean in an unselected argument.
	base := len(state.whenScratch)
	for _, arg := range args {
		state.whenScratch = append(state.whenScratch, ScalarWhen{Result: arg})
	}
	err := p.coerceTypedCaseUnknownResults(state.whenScratch[base:], nil)
	clear(state.whenScratch[base:])
	state.whenScratch = state.whenScratch[:base]
	if err != nil {
		return nil, err
	}
	// Balance associative operators to keep large argument lists within the
	// existing bounded scalar traversal stack. COALESCE still visits left to
	// right; unlike a CASE rewrite, no argument subtree is duplicated.
	if len(args) == 1 {
		node := p.newScalar(ScalarBinary, head.pos)
		node.Op, node.Left, node.Right = op, args[0], p.newScalar(ScalarNull, head.pos)
		return node, nil
	}
	return p.conditionalScalarTree(op, args, head.pos), nil
}

func (p *Parser) conditionalScalarTree(op ScalarOp, args []*ScalarExpr, pos int) *ScalarExpr {
	if len(args) == 1 {
		return args[0]
	}
	mid := len(args) / 2
	node := p.newScalar(ScalarBinary, pos)
	node.Op = op
	node.Left = p.conditionalScalarTree(op, args[:mid], pos)
	node.Right = p.conditionalScalarTree(op, args[mid:], pos)
	return node
}
