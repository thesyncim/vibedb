package sql

// The predicate grammar.
//
// Precedence, loosest to tightest:
//
//	OR
//	AND
//	NOT
//	= <> < <= > >=, IS [NOT] NULL, IS [NOT] MISSING, [NOT] IN, [NOT] BETWEEN, @>
//	( ), path, literal
//
// It is a plain recursive descent rather than a Pratt table because the ladder
// has four fixed rungs and no user-extensible operator set: a table would add a
// binding-power lookup per token to express four functions that never change.
//
// Two placements of NOT are easy to get wrong and are both tested. `NOT a = b`
// binds as `NOT (a = b)`, because NOT is looser than comparison — the reading
// that makes `NOT a = b` mean what an author expects. And the AND inside
// `a BETWEEN 1 AND 2` is part of BETWEEN rather than a conjunction, which falls
// out of parsing the bounds at leaf level, below the rung AND lives on.

// An exprContext says which clause a predicate is being parsed for. It exists
// because the clauses admit genuinely different leaves: WHERE runs before any
// reduction, so an aggregate there has nothing to read, while HAVING runs after
// one and may test only what the reduction produced.
type exprContext uint8

const (
	ctxWhere exprContext = iota
	ctxHaving
	ctxJoin
)

const joinOnPredicateSubqueryUnsupported = "predicate subqueries in JOIN ON are not supported yet; move the predicate to WHERE or materialize and join the nested relation explicitly"

func (c exprContext) String() string {
	if c == ctxHaving {
		return "HAVING"
	}
	if c == ctxJoin {
		return "ON"
	}
	return "WHERE"
}

func (p *Parser) parseExpr(ctx exprContext) (*Expr, error) {
	return p.parseOr(ctx)
}

// parseOr parses OR-separated conjunctions into one n-ary node.
func (p *Parser) parseOr(ctx exprContext) (*Expr, error) {
	if p.depth++; p.depth > maxExprDepth {
		p.depth--
		return nil, p.errfHere("predicate nests deeper than %d levels", maxExprDepth)
	}
	first, err := p.parseAnd(ctx)
	if err != nil || !p.atKeyword(kwOr) {
		p.depth--
		return first, err
	}
	out, err := p.continueBoolean(ctx, ExprOr, first)
	p.depth--
	return out, err
}

// parseAnd parses AND-separated negations into one n-ary node.
func (p *Parser) parseAnd(ctx exprContext) (*Expr, error) {
	first, err := p.parseNot(ctx)
	if err != nil || !p.atKeyword(kwAnd) {
		return first, err
	}
	return p.continueBoolean(ctx, ExprAnd, first)
}

// continueBoolean parses the operands after first of one OR or AND, or answers
// first when none follow.
func (p *Parser) continueBoolean(ctx exprContext, kind ExprKind, first *Expr) (*Expr, error) {
	word := kwAnd
	if kind == ExprOr {
		word = kwOr
	}
	if !p.atKeyword(word) {
		return first, nil
	}
	pos := p.tok.pos
	base := len(p.kidStack)
	p.pushKid(kind, first)
	for p.acceptKeyword(word) {
		var next *Expr
		var err error
		if kind == ExprOr {
			next, err = p.parseAnd(ctx)
		} else {
			next, err = p.parseNot(ctx)
		}
		if err != nil {
			p.kidStack = p.kidStack[:base]
			return nil, err
		}
		p.pushKid(kind, next)
	}
	e := p.newBoolean(kind, base, pos)
	p.kidStack = p.kidStack[:base]
	return e, nil
}

// pushKid appends one operand of an n-ary boolean node, splicing in the
// operands of a same-kind child instead of nesting it.
//
// Flattening is a normalization, not an optimization: `a OR b OR c` and
// `(a OR b) OR c` denote the same predicate, and a consumer that had to handle
// both shapes would be handling an accident of where the author put brackets.
// It also hands query's OR-to-IN coalescing every disjunct of one disjunction
// in one list, which is exactly what that rewrite scans.
func (p *Parser) pushKid(kind ExprKind, kid *Expr) {
	if kid.Kind == kind {
		p.kidStack = append(p.kidStack, kid.Kids...)
		return
	}
	p.kidStack = append(p.kidStack, kid)
}

// newBoolean builds an n-ary AND or OR from the operands above base.
func (p *Parser) newBoolean(kind ExprKind, base, pos int) *Expr {
	operands := p.kidStack[base:]
	kids := p.kids.allocDirty(len(operands))
	copy(kids, operands)
	e := p.exprs.one()
	*e = Expr{Kind: kind, Column: -1, Kids: kids, Pos: pos}
	return e
}

// parseNot parses an optional NOT prefix over a primary predicate.
func (p *Parser) parseNot(ctx exprContext) (*Expr, error) {
	if !p.atKeyword(kwNot) {
		return p.parsePrimary(ctx)
	}
	if p.depth++; p.depth > maxExprDepth {
		p.depth--
		return nil, p.errfHere("predicate nests deeper than %d levels", maxExprDepth)
	}
	pos := p.tok.pos
	p.advance()
	inner, err := p.parseNot(ctx)
	p.depth--
	if err != nil {
		return nil, err
	}
	return p.wrapNegated(inner, pos, true), nil
}

// finishParenScalarOperand handles a parenthesized group that turned out to be
// a scalar value rather than a condition: "(a + b) >= 5" or "(x)::numeric = 1".
// The group parsed as a bare scalar truth; when a comparison or scalar operator
// follows the closing parenthesis, that scalar is the left operand of the
// condition that continues here. Any other group is returned unchanged.
func (p *Parser) finishParenScalarOperand(ctx exprContext, inner *Expr, openPos int) (*Expr, error) {
	if inner == nil {
		return inner, nil
	}
	if p.atKeyword(kwIs) {
		var left *ScalarExpr
		if inner.Kind == ExprScalarTruth && !inner.Negated && inner.ScalarLeft != nil {
			left = inner.ScalarLeft
		} else {
			left = p.newScalarPredicate(inner, openPos)
		}
		return p.parseScalarCondition(ctx, left, openPos)
	}
	if inner.Kind != ExprScalarTruth || inner.Negated || inner.ScalarLeft == nil {
		return inner, nil
	}
	if p.atKeyword(kwAnd) || p.atKeyword(kwOr) || !scalarContinues(p.tok) && !p.booleanContinues() {
		return inner, nil
	}
	return p.parseScalarCondition(ctx, inner.ScalarLeft, openPos)
}

func (p *Parser) newScalarTruth(left *ScalarExpr, negated bool, pos int) *Expr {
	node := p.exprs.one()
	*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: left, Negated: negated, Pos: pos}
	return node
}

func (p *Parser) finishPathLeaf(ctx exprContext, agg AggKind, path *PathExpr, pos int) (*Expr, error) {
	if scalarContinues(p.tok) {
		return p.parseScalarCondition(ctx, p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}), pos)
	}
	if p.atBooleanTruthTerminator() {
		return p.newScalarTruth(p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}), false, pos), nil
	}
	return p.parseLeafTail(ctx, agg, path, pos)
}

func (p *Parser) finishPathCompareRight(
	ctx exprContext,
	agg AggKind,
	path, right *PathExpr,
	op CmpOp,
	operatorPos, pos int,
) (*Expr, error) {
	if scalarContinues(p.tok) {
		rightScalar, err := p.continueScalarExpression(
			p.scalarFromColumn(ResultColumn{Path: right, Pos: right.Pos}),
			scalarContextForPredicate(ctx),
		)
		if err != nil {
			return nil, err
		}
		return p.compareWithScalarRight(op, agg, path, rightScalar, operatorPos, pos), nil
	}
	e := p.exprs.one()
	*e = Expr{
		Kind: ExprCompare, Op: op, Agg: agg, Column: -1,
		Path: path, RightPath: right, Value: Operand{Pos: operatorPos}, Pos: pos,
	}
	return e, nil
}

func (p *Parser) finishScalarFuncPrimary(ctx exprContext, left *ScalarExpr, pos int) (*Expr, error) {
	if left.Kind == ScalarPath && !scalarContinues(p.tok) {
		if p.atBooleanTruthTerminator() {
			return p.newScalarTruth(left, false, pos), nil
		}
		return p.parseLeafTail(ctx, AggNone, left.Path, pos)
	}
	return p.parseScalarCondition(ctx, left, pos)
}

// parsePrimary parses a parenthesized predicate or a path-led leaf.
func (p *Parser) parsePrimary(ctx exprContext) (*Expr, error) {
	if op, ok := conditionalScalarOp(p.tok); ok {
		pos := p.tok.pos
		left, err := p.parseConditionalScalar(op, scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		return p.finishScalarFuncPrimary(ctx, left, pos)
	}
	if fnName, ok := p.resolveScalarFuncName(p.tok); ok {
		pos := p.tok.pos
		left, err := p.parseBuiltinScalarFunc(fnName, scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		return p.finishScalarFuncPrimary(ctx, left, pos)
	}
	if _, _, known := scalarTypedStringHead(p.tok); known {
		return p.parseTypedHeadPrimary(ctx)
	}
	switch {
	case p.tok.kind == tokLParen:
		openPos := p.tok.pos
		p.advance()
		if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
			var sub *SelectStmt
			var err error
			if p.inSelectList {
				sub, err = p.parseDeferredSelectScalarSubquery(openPos, false)
			} else {
				sub, err = p.parsePredicateSubquery(false)
			}
			if err != nil {
				return nil, err
			}
			if !p.inSelectList {
				if err := p.validateScalarSubqueryColumns(sub, openPos); err != nil {
					return nil, err
				}
			}
			if p.atBooleanTruthTerminator() || predicateTruthTerminator(p.tok) {
				return nil, p.errAt(openPos+1, "a SELECT subquery cannot stand alone as a condition; use EXISTS (SELECT ...)")
			}
			return p.parseScalarCondition(ctx, p.newScalarSubquery(sub, openPos), openPos)
		}
		// Check for PostgreSQL row-value comparison: (p1, p2, ...) <op> (v1, v2, ...).
		// Only inspect when the first token is a plain path head (not a boolean
		// prefix keyword, subquery, or nested paren) so ordinary parenthesized
		// predicates pay zero extra work and never backtrack.
		if p.isRowValuePathStart() {
			firstPos := p.tok.pos
			firstPath, err := p.parsePath(false)
			if err != nil {
				return nil, err
			}
			if p.tok.kind == tokComma {
				return p.parseRowValueComparison(ctx, firstPath, openPos)
			}
			// Not a row value: finish this leaf predicate and any AND/OR tail inside (...).
			firstExpr, err := p.finishPathLeaf(ctx, AggNone, firstPath, firstPos)
			if err != nil {
				return nil, err
			}
			inner, err := p.finishParenBoolExpr(ctx, firstExpr)
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRParen, "')'"); err != nil {
				return nil, err
			}
			return p.finishParenScalarOperand(ctx, inner, openPos)
		}
		inner, err := p.parseOr(ctx)
		if err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return p.finishParenScalarOperand(ctx, inner, openPos)
	case p.atKeyword(kwExists):
		pos := p.tok.pos
		p.advance()
		openPos := p.tok.pos
		if err := p.expect(tokLParen, "'(' after EXISTS"); err != nil {
			return nil, err
		}
		var sub *SelectStmt
		var err error
		if p.inSelectList {
			// A SELECT-list condition resolves its outer references once
			// the FROM clause is known.
			sub, err = p.parseDeferredSelectScalarSubquery(openPos, true)
		} else {
			sub, err = p.parsePredicateSubquery(true)
		}
		if err != nil {
			return nil, err
		}
		if ctx == ctxJoin {
			// Parse the complete nested query first so malformed EXISTS syntax
			// remains a ParseError. A valid shape is then refused at its operator;
			// no executable ON expression is ever returned.
			return nil, newFeatureNotSupportedError(
				p.lx.src, pos, joinOnPredicateSubqueryUnsupported,
			)
		}
		e := p.exprs.one()
		*e = Expr{Kind: ExprExists, Column: -1, Subquery: sub, Pos: pos}
		return e, nil
	case p.atKeyword(kwCase), p.atKeyword(kwCast),
		p.tok.kind == tokNumber, p.tok.kind == tokString,
		p.tok.kind == tokParam, p.tok.kind == tokPlus, p.tok.kind == tokMinus,
		p.atKeyword(kwNull):
		return p.parseScalarCondition(ctx, nil, p.tok.pos)
	case p.atKeyword(kwTrue) || p.atKeyword(kwFalse):
		pos := p.tok.pos
		value, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		notPredTail := false
		if p.atKeyword(kwNot) {
			peek := p.lx
			next := peek.next()
			notPredTail = next.kind == tokIdent &&
				(next.kw == kwIn || next.kw == kwBetween || next.kw == kwSimilar)
		}
		if _, isCmp := comparisonOp(p.tok.kind); isCmp || p.atKeyword(kwIs) || p.atKeyword(kwIn) || p.atKeyword(kwBetween) || notPredTail {
			left := p.newScalar(ScalarLiteral, pos)
			left.Value = value
			return p.parseScalarCondition(ctx, left, pos)
		}
		e := p.exprs.one()
		*e = Expr{Kind: ExprConstant, Column: -1, Value: value, Pos: pos}
		return e, nil
	}

	// The leaf's position is where its left operand starts, captured before
	// anything is consumed. An aggregate leaf would otherwise report at its
	// argument's path, which points inside SUM(...) rather than at the SUM the
	// author has to change.
	leafPos := p.tok.pos
	if p.tok.kind == tokIdent && (equalFoldASCII(p.tok.text, "booleq") || equalFoldASCII(p.tok.text, "boolne")) {
		peek := p.lx
		if peek.next().kind == tokLParen {
			cmpOp := OpEq
			if equalFoldASCII(p.tok.text, "boolne") {
				cmpOp = OpNe
			}
			p.advance() // booleq/boolne
			p.advance() // '('
			scalarCtx := scalarContextForPredicate(ctx)
			left, err := p.parseScalarExpression(scalarCtx)
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokComma, "',' in "+string(cmpOp)); err != nil {
				return nil, err
			}
			right, err := p.parseScalarExpression(scalarCtx)
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRParen, "')' after function arguments"); err != nil {
				return nil, err
			}
			e := p.exprs.one()
			*e = Expr{
				Kind: ExprScalarCompare, Op: cmpOp, Column: -1,
				ScalarLeft: left, ScalarRight: right, Pos: leafPos,
			}
			return e, nil
		}
	}
	agg := AggNone
	var path *PathExpr
	// SCORE() enters scalar parsing only with its parentheses: a bare score
	// is an ordinary path leaf because a field can be named score, exactly
	// like count and sum stay paths without '('. The head is consumed either
	// way, so a head-only SCORE continues through the shared leaf tail below.
	scoreHead := false
	if p.tok.kind == tokIdent && p.tok.kw == kwScore {
		node, head, state, err := p.tryScore(scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		if state == scoreCall {
			return p.parseScalarCondition(ctx, node, head.pos)
		}
		if state == scoreHeadOnly {
			p2, err := p.continuePath(head, false)
			if err != nil {
				return nil, err
			}
			path, scoreHead = p2, true
		}
	}
	if !scoreHead {
		switch kind, head, state := p.tryAggregate(); state {
		case aggCall:
			if ctx != ctxHaving {
				if p.inCaseTruth() {
					return nil, newFeatureNotSupportedError(
						p.lx.src, leafPos,
						"aggregate predicates inside searched CASE require a combined grouped CASE stage",
					)
				}
				return nil, p.errfHere("an aggregate is not allowed in %s: rows are filtered before they are reduced; use HAVING", ctx)
			}
			arg, argScalar, distinctPos, aggSep, aggOrder, err := p.parseAggregateArgsAllowDistinct(kind)
			if err != nil {
				return nil, err
			}
			filter, err := p.parseAggregateFilter()
			if err != nil {
				return nil, err
			}
			if argScalar != nil || filter != nil || aggSep != "" || len(aggOrder) > 0 {
				// A computed argument, FILTER, or ordered input is an
				// aggregate call the predicate leaf cannot encode; it
				// continues as a scalar condition over the call.
				call := p.newAggregateCall(kind, leafPos, arg, argScalar, distinctPos >= 0, aggSep, aggOrder, filter)
				return p.parseScalarCondition(ctx, call, leafPos)
			}
			agg, path = kind, arg
			if distinctPos >= 0 && scalarContinues(p.tok) {
				// An expression over the DISTINCT call, such as
				// COUNT(DISTINCT a) + 1 > 2, is a scalar condition.
				call := p.newAggregateCall(kind, leafPos, arg, nil, true, "", nil, nil)
				return p.parseScalarCondition(ctx, call, leafPos)
			}
			if distinctPos >= 0 {
				node, tailErr := p.parseLeafTail(ctx, agg, path, leafPos)
				if tailErr != nil {
					return nil, tailErr
				}
				node.markDistinct(path)
				return node, nil
			}
		case aggHeadOnly:
			p2, err := p.continuePath(head, false)
			if err != nil {
				return nil, err
			}
			path = p2
		default:
			p2, err := p.parsePath(false)
			if err != nil {
				return nil, err
			}
			path = p2
		}
	}
	return p.finishPathLeaf(ctx, agg, path, leafPos)
}

// markDistinct makes every condition that a leaf over an aggregate of path
// lowered to read its distinct values.
func (e *Expr) markDistinct(path *PathExpr) {
	for _, kid := range e.Kids {
		kid.markDistinct(path)
	}
	if left := e.ScalarLeft; left != nil {
		if left.Kind == ScalarBinary {
			left = left.Left
		}
		if left.Kind == ScalarAggregate && left.Path == path {
			left.TypedConstant = true
		}
	}
	e.AggDistinct = e.Agg != AggNone && e.Path == path
}

// parseTypedHeadPrimary consumes a fixed candidate type name exactly once.
// A following string becomes a typed constant; every other token continues
// through the ordinary path lane so columns named bool, boolean, text, or one
// of the explicitly refused future types retain the native predicate plan.
func (p *Parser) parseTypedHeadPrimary(ctx exprContext) (*Expr, error) {
	leafPos := p.tok.pos
	target, supported, _ := scalarTypedStringHead(p.tok)
	head := p.tok
	p.advance()
	if fnNode, matched, err := p.tryPGCatalogScalarFunc(head, scalarContextForPredicate(ctx)); matched {
		if err != nil {
			return nil, err
		}
		return p.parseScalarCondition(ctx, fnNode, leafPos)
	}
	p.consumeTypedHeadTimestampQualifier(&head)
	if p.tok.kind == tokString {
		value, err := p.parseTypedStringAfterHead(head, target, supported)
		if err != nil {
			return nil, err
		}
		cast := p.newTypedStringCast(head, target, value)
		return p.parseScalarCondition(ctx, cast, leafPos)
	}
	if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
		return nil, err
	}
	path, err := p.continuePath(head, false)
	if err != nil {
		return nil, err
	}
	if err := p.rejectQualifiedTypedStringPath(head, path); err != nil {
		return nil, err
	}
	return p.finishPathLeaf(ctx, AggNone, path, leafPos)
}

func scalarContextForPredicate(ctx exprContext) scalarExprContext {
	switch ctx {
	case ctxHaving:
		return scalarHaving
	case ctxJoin:
		return scalarJoin
	default:
		return scalarWhere
	}
}

// parseScalarCondition parses one computed value followed by a comparison or
// IS [NOT] NULL. Boolean composition remains in the existing predicate ladder,
// so AND/OR/NOT keep their established precedence and flattened AST shape.
func (p *Parser) parseScalarCondition(
	ctx exprContext,
	left *ScalarExpr,
	pos int,
) (*Expr, error) {
	var err error
	scalarCtx := scalarContextForPredicate(ctx)
	if left == nil {
		left, err = p.parseScalarExpression(scalarCtx)
	} else {
		left, err = p.continueScalarExpression(left, scalarCtx)
	}
	if err != nil {
		return nil, err
	}
	if p.atBooleanTruthTerminator() || predicateTruthTerminator(p.tok) {
		if value, typed := left.directTypedConstantOperand(); typed && value.Kind == OperandBool {
			node := p.exprs.one()
			*node = Expr{
				Kind: ExprConstant, Column: -1, Value: value, Pos: pos,
			}
			return node, nil
		}
		return p.newScalarTruth(left, false, pos), nil
	}
	if p.acceptKeyword(kwIs) {
		negated := p.acceptKeyword(kwNot)
		if p.acceptKeyword(kwDistinct) {
			return p.parseDistinctTail(ctx, left, negated, pos)
		}
		if p.atKeyword(kwTrue) || p.atKeyword(kwFalse) {
			truth := p.atKeyword(kwTrue)
			p.advance()
			return p.scalarBooleanTest(left, truth, negated, pos)
		}
		if tokenTextEqual(p.tok, "UNKNOWN") {
			p.advance()
		} else if !p.acceptKeyword(kwNull) {
			return nil, p.errHere("a computed scalar supports IS [NOT] NULL; IS MISSING applies only to a stored path")
		}
		node := p.exprs.one()
		*node = Expr{
			Kind: ExprScalarIsNull, Negated: negated, Column: -1,
			ScalarLeft: left, Pos: pos,
		}
		return node, nil
	}
	if p.tok.kind == tokOverlaps {
		return p.parseScalarBinaryTruthTail(ctx, left, pos, ScalarOverlaps)
	}
	if p.tok.kind == tokTSMatch {
		return p.parseScalarBinaryTruthTail(ctx, left, pos, ScalarTSMatch)
	}
	if isRegexOp(p.tok.kind) {
		return p.parseRegexTail(scalarCtx, left, pos)
	}
	negated := p.acceptKeyword(kwNot)
	switch {
	case p.atKeyword(kwSimilar):
		p.advance() // SIMILAR
		return p.parseSimilarToTail(scalarCtx, left, pos, negated)
	case p.atKeyword(kwLike), p.atKeyword(kwIlike):
		insensitive := p.atKeyword(kwIlike)
		p.advance()
		return p.parseScalarLikeTail(scalarCtx, left, pos, negated, insensitive)
	case p.atKeyword(kwIn):
		p.advance() // IN
		return p.parseScalarInTail(scalarCtx, left, pos, negated)
	case p.atKeyword(kwBetween):
		p.advance() // BETWEEN
		return p.parseScalarBetweenTail(scalarCtx, left, pos, negated)
	case negated:
		return nil, p.errHere("expected IN, BETWEEN, LIKE, ILIKE, or SIMILAR TO after NOT on a computed scalar expression")
	}
	op, ok := comparisonOp(p.tok.kind)
	if !ok {
		return nil, p.errHere("expected a comparison operator or IS [NOT] NULL after a computed scalar expression")
	}
	opPos := p.tok.pos
	p.advance()
	if isArrayQuantifierToken(p.tok) {
		return p.parseArrayQuantTail(scalarCtx, arrayQuantifier{
			scalar: left, op: op, pos: pos,
		}, opPos)
	}
	right, err := p.parseScalarExpression(scalarCtx)
	if err != nil {
		return nil, err
	}
	node := p.exprs.one()
	*node = Expr{
		Kind: ExprScalarCompare, Op: op, Column: -1,
		ScalarLeft: left, ScalarRight: right, Pos: pos,
	}
	if node.lowerConstantPathComparison() {
		return node, nil
	}
	node.lowerTextPathEquality()
	return node, nil
}

// parseLeafTail parses what follows a leaf's left operand.
func (p *Parser) parseLeafTail(
	ctx exprContext,
	agg AggKind,
	path *PathExpr,
	pos int,
) (*Expr, error) {
	if predicateTruthTerminator(p.tok) || p.atBooleanTruthTerminator() {
		return p.newScalarTruth(p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}), false, pos), nil
	}
	if p.acceptKeyword(kwIs) {
		return p.parseIsTail(ctx, agg, path, pos)
	}
	negated := p.acceptKeyword(kwNot)
	switch {
	case p.atKeyword(kwIn):
		operatorPos := p.tok.pos
		p.advance()
		return p.parseInTail(ctx, agg, path, pos, operatorPos, negated)
	case p.atKeyword(kwBetween):
		p.advance()
		return p.parseBetweenTail(scalarContextForPredicate(ctx), agg, path, pos, negated)
	case p.atKeyword(kwLike), p.atKeyword(kwIlike):
		insensitive := p.atKeyword(kwIlike)
		p.advance()
		return p.parseLikeTail(ctx, agg, path, pos, negated, insensitive)
	case p.atKeyword(kwSimilar):
		p.advance()
		return p.parsePathSimilarToTail(scalarContextForPredicate(ctx), agg, path, pos, negated)
	case negated:
		// NOT ==> parses below beside @>; anything else after NOT is
		// refused with the keyword list.
		if p.tok.kind != tokMatch {
			return nil, p.errHere("expected IN, BETWEEN, LIKE, or ==> after NOT")
		}
	}
	if p.tok.kind == tokContains {
		return p.parseContainsTail(agg, path, pos)
	}
	if p.tok.kind == tokOverlaps {
		if agg != AggNone {
			return nil, p.errHere("&& does not apply to an aggregate result")
		}
		return p.parseScalarBinaryTruthTail(ctx, p.scalarFromColumn(ResultColumn{Path: path, Pos: pos}), pos, ScalarOverlaps)
	}
	if p.tok.kind == tokTSMatch {
		if agg != AggNone {
			return nil, p.errHere("@@ does not apply to an aggregate result")
		}
		return p.parseScalarBinaryTruthTail(ctx, p.scalarFromColumn(ResultColumn{Path: path, Pos: pos}), pos, ScalarTSMatch)
	}
	if p.tok.kind == tokMatch {
		return p.parseMatchTail(agg, path, pos, negated)
	}
	if p.tok.kind == tokParam {
		return p.parseJSONKeyExistsTail(agg, path, pos)
	}
	if p.tok.kind == tokJSONAnyKey || p.tok.kind == tokJSONAllKeys {
		return p.parseJSONMultiKeyExistsTail(agg, path, pos, p.tok.kind == tokJSONAllKeys)
	}
	if isRegexOp(p.tok.kind) {
		return p.parsePathRegexTail(ctx, agg, path, pos)
	}
	op, ok := comparisonOp(p.tok.kind)
	if !ok {
		return nil, p.errHere("expected a comparison operator, IS, IN, BETWEEN, or @> after a path; a bare path is not a condition, so a boolean field is tested as `flag = TRUE`")
	}
	operatorPos := p.tok.pos
	p.advance()
	if isArrayQuantifierToken(p.tok) {
		return p.parseArrayQuantTail(scalarContextForPredicate(ctx), arrayQuantifier{
			agg: agg, path: path, op: op, pos: pos,
		}, operatorPos)
	}
	pathComparison := ctx == ctxWhere || ctx == ctxJoin || p.inCaseTruth() ||
		p.correlation != nil && p.correlation.capture != nil
	if ctx == ctxHaving {
		saveTok, saveLx := p.tok, p.lx
		if _, _, state := p.tryAggregate(); state == aggCall {
			p.tok, p.lx = saveTok, saveLx
			right, err := p.parseScalarExpression(scalarHaving)
			if err != nil {
				return nil, err
			}
			return p.compareLeafScalarRight(scalarHaving, agg, path, op, pos, operatorPos, right, false)
		}
		p.tok, p.lx = saveTok, saveLx
	}
	if fnName, ok := p.resolveScalarFuncName(p.tok); ok {
		scalarCtx := scalarContextForPredicate(ctx)
		right, err := p.parseBuiltinScalarFunc(fnName, scalarCtx)
		if err != nil {
			return nil, err
		}
		return p.compareLeafScalarRight(scalarCtx, agg, path, op, pos, operatorPos, right, pathComparison)
	}
	if function, ok := conditionalScalarOp(p.tok); ok {
		scalarCtx := scalarContextForPredicate(ctx)
		right, err := p.parseConditionalScalar(function, scalarCtx)
		if err != nil {
			return nil, err
		}
		return p.compareLeafScalarRight(scalarCtx, agg, path, op, pos, operatorPos, right, pathComparison)
	}
	if target, supported, known := scalarTypedStringHead(p.tok); known {
		head := p.tok
		p.advance()
		if fnNode, matched, err := p.tryPGCatalogScalarFunc(head, scalarContextForPredicate(ctx)); matched {
			if err != nil {
				return nil, err
			}
			right, err := p.continueScalarExpression(fnNode, scalarContextForPredicate(ctx))
			if err != nil {
				return nil, err
			}
			e := p.exprs.one()
			*e = Expr{
				Kind: ExprScalarCompare, Op: op, Column: -1,
				ScalarLeft:  p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}),
				ScalarRight: right,
				Value:       Operand{Pos: operatorPos},
				Pos:         pos,
			}
			return e, nil
		}
		p.consumeTypedHeadTimestampQualifier(&head)
		if p.tok.kind == tokString {
			value, err := p.parseTypedStringAfterHead(head, target, supported)
			if err != nil {
				return nil, err
			}
			right := p.newTypedStringCast(head, target, value)
			right, err = p.parseScalarTypecasts(right, scalarWhere)
			if err != nil {
				return nil, err
			}
			if folded, ok := right.directTypedConstantOperand(); ok {
				e := p.exprs.one()
				*e = Expr{
					Kind: ExprCompare, Op: op, Agg: agg, Column: -1,
					Path: path, Value: folded, Pos: pos,
				}
				return e, nil
			}
			e := p.exprs.one()
			*e = Expr{
				Kind: ExprScalarCompare, Op: op, Column: -1,
				ScalarLeft: p.scalarFromColumn(ResultColumn{
					Agg: agg, Path: path, Pos: pos,
				}),
				ScalarRight: right, Pos: pos,
			}
			return e, nil
		}
		if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
			return nil, err
		}
		qualified := head.kind == tokIdent && equalFoldASCII(head.text, "pg_catalog") &&
			p.tok.kind == tokDot
		if !pathComparison && !qualified {
			return nil, p.errHere("expected a literal or '?' on the right side of the comparison")
		}
		right, err := p.continuePath(head, false)
		if err != nil {
			return nil, err
		}
		if err := p.rejectQualifiedTypedStringPath(head, right); err != nil {
			return nil, err
		}
		if !pathComparison {
			return nil, p.errHere("expected a literal or '?' on the right side of the comparison")
		}
		return p.finishPathCompareRight(ctx, agg, path, right, op, operatorPos, pos)
	}
	// kwScore rides the nameable-word lane: SCORE is a relevance function
	// only with '(', so a bare score is a field reference exactly like an
	// unkeyworded identifier. Without this, WHERE id=score misparses as a
	// constant-operand violation instead of reaching schema analysis.
	if pathComparison &&
		(p.tok.kind == tokQuotedIdent ||
			p.tok.kind == tokIdent && (p.tok.kw == kwNone || p.tok.kw == kwScore)) {
		right, err := p.parsePath(false)
		if err != nil {
			return nil, err
		}
		return p.finishPathCompareRight(ctx, agg, path, right, op, operatorPos, pos)
	}
	if p.tok.kind == tokLParen {
		peek := p.lx
		if next := peek.next(); p.inSelectList || !(next.kind == tokIdent && (next.kw == kwSelect || next.kw == kwWith)) {
			// A SELECT target (including CASE WHEN) must defer scalar subquery
			// resolution until FROM is known. WHERE keeps its predicate plan.
			right, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
			if err != nil {
				return nil, err
			}
			// Parentheses around a plain operand change nothing.
			switch {
			case right.Kind == ScalarLiteral && right.Value.Type == SQLTypeUnknown:
				e := p.exprs.one()
				*e = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: right.Value, Pos: pos}
				return e, nil
			case right.Kind == ScalarPath && pathComparison && agg == AggNone:
				e := p.exprs.one()
				*e = Expr{
					Kind: ExprCompare, Op: op, Column: -1,
					Path: path, RightPath: right.Path, Value: Operand{Pos: operatorPos}, Pos: pos,
				}
				return e, nil
			}
			return p.compareWithScalarRight(op, agg, path, right, operatorPos, pos), nil
		}
		subqueryPos := p.tok.pos
		p.advance()
		if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
			sub, err := p.parsePredicateSubquery(false)
			if err != nil {
				return nil, err
			}
			if ctx == ctxJoin {
				return nil, newFeatureNotSupportedError(
					p.lx.src, subqueryPos, joinOnPredicateSubqueryUnsupported,
				)
			}
			e := p.exprs.one()
			*e = Expr{
				Kind: ExprCompare, Op: op, Agg: agg, Column: -1,
				Path: path, Subquery: sub, Value: Operand{Pos: operatorPos}, Pos: pos,
			}
			return e, nil
		}
		return nil, p.errHere("a comparison parenthesis must contain a SELECT subquery")
	}
	if p.atKeyword(kwCase) || p.atKeyword(kwCast) || p.tok.kind == tokPlus || p.tok.kind == tokMinus {
		right, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		return p.compareWithScalarRight(op, agg, path, right, operatorPos, pos), nil
	}
	value, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	if scalarContinues(p.tok) {
		// A literal that continues as an expression: s <> ''::text, n = 1 + 2.
		literal := p.newScalar(ScalarLiteral, value.Pos)
		literal.Value = value
		right, err := p.continueScalarExpression(literal, scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		return p.compareWithScalarRight(op, agg, path, right, operatorPos, pos), nil
	}
	e := p.exprs.one()
	*e = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: value, Pos: pos}
	return e, nil
}

func (p *Parser) compareLeafScalarRight(
	scalarCtx scalarExprContext,
	agg AggKind,
	path *PathExpr,
	op CmpOp,
	pos, operatorPos int,
	right *ScalarExpr,
	pathComparison bool,
) (*Expr, error) {
	if right.Kind == ScalarPath && !scalarContinues(p.tok) {
		if !pathComparison {
			return nil, p.errHere("expected a literal or '?' on the right side of the comparison")
		}
		e := p.exprs.one()
		*e = Expr{
			Kind: ExprCompare, Op: op, Agg: agg, Column: -1,
			Path: path, RightPath: right.Path, Value: Operand{Pos: operatorPos}, Pos: pos,
		}
		return e, nil
	}
	var err error
	right, err = p.continueScalarExpression(right, scalarCtx)
	if err != nil {
		return nil, err
	}
	e := p.exprs.one()
	*e = Expr{
		Kind: ExprScalarCompare, Op: op, Column: -1,
		ScalarLeft:  p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}),
		ScalarRight: right,
		Value:       Operand{Pos: operatorPos},
		Pos:         pos,
	}
	return e, nil
}

func (p *Parser) isRowValuePathStart() bool {
	if p.tok.kind == tokQuotedIdent {
		return true
	}
	if p.tok.kind != tokIdent {
		return false
	}
	switch p.tok.kw {
	case kwNot, kwExists, kwTrue, kwFalse, kwNull, kwCase, kwCast, kwSelect, kwWith, kwScore:
		return false
	}
	if _, ok := aggregateOf(p.tok.kw); ok {
		return false
	}
	if _, ok := conditionalScalarOp(p.tok); ok {
		return false
	}
	if _, ok := p.resolveScalarFuncName(p.tok); ok {
		return false
	}
	if _, _, known := scalarTypedStringHead(p.tok); known {
		return false
	}
	return true
}

// finishParenBoolExpr continues a condition whose first operand was parsed
// before its AND or OR was seen.
func (p *Parser) finishParenBoolExpr(ctx exprContext, first *Expr) (*Expr, error) {
	left, err := p.continueBoolean(ctx, ExprAnd, first)
	if err != nil {
		return nil, err
	}
	return p.continueBoolean(ctx, ExprOr, left)
}

// parseRowValueComparison lowers PostgreSQL row-value comparisons
// (p0, p1, ...) <op> (v0, v1, ...) algebraically into native ExprAnd / ExprOr /
// ExprCompare trees so index range pruning and all execution paths work natively.
func (p *Parser) parseRowValueComparison(ctx exprContext, firstPath *PathExpr, pos int) (*Expr, error) {
	var pathBuf [8]*PathExpr
	pathBuf[0] = firstPath
	paths := pathBuf[:1]
	for p.tok.kind == tokComma {
		p.advance()
		next, err := p.parsePath(false)
		if err != nil {
			return nil, err
		}
		paths = append(paths, next)
	}
	if err := p.expect(tokRParen, "')' after row value"); err != nil {
		return nil, err
	}
	op, ok := comparisonOp(p.tok.kind)
	if !ok {
		return nil, p.errHere("expected a comparison operator (=, <>, <, <=, >, >=) after row value")
	}
	p.advance()
	if err := p.expect(tokLParen, "'(' for right-hand row value"); err != nil {
		return nil, err
	}
	var valBuf [8]Operand
	vals := valBuf[:0]
	for {
		v, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		vals = append(vals, v)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after right-hand row value"); err != nil {
		return nil, err
	}
	if len(vals) != len(paths) {
		return nil, p.errfAt(pos, "row value comparison has %d columns on the left and %d on the right", len(paths), len(vals))
	}
	makeCmp := func(i int, cmp CmpOp) *Expr {
		e := p.exprs.one()
		*e = Expr{Kind: ExprCompare, Op: cmp, Column: -1, Path: paths[i], Value: vals[i], Pos: pos}
		return e
	}
	switch op {
	case OpEq:
		kids := p.kids.allocDirty(len(paths))
		for i := range paths {
			kids[i] = makeCmp(i, OpEq)
		}
		e := p.exprs.one()
		*e = Expr{Kind: ExprAnd, Column: -1, Kids: kids, Pos: pos}
		return e, nil
	case OpNe:
		kids := p.kids.allocDirty(len(paths))
		for i := range paths {
			kids[i] = makeCmp(i, OpNe)
		}
		e := p.exprs.one()
		*e = Expr{Kind: ExprOr, Column: -1, Kids: kids, Pos: pos}
		return e, nil
	default:
		// Strict op for prefix branches: > for >/>=, < for </<=.
		strictOp := op
		if op == OpGe {
			strictOp = OpGt
		} else if op == OpLe {
			strictOp = OpLt
		}
		branches := p.kids.allocDirty(len(paths))
		for i := range paths {
			branchOp := strictOp
			if i == len(paths)-1 {
				branchOp = op
			}
			if i == 0 {
				branches[0] = makeCmp(0, branchOp)
				continue
			}
			conj := p.kids.allocDirty(i + 1)
			for j := 0; j < i; j++ {
				conj[j] = makeCmp(j, OpEq)
			}
			conj[i] = makeCmp(i, branchOp)
			andNode := p.exprs.one()
			*andNode = Expr{Kind: ExprAnd, Column: -1, Kids: conj, Pos: pos}
			branches[i] = andNode
		}
		orNode := p.exprs.one()
		*orNode = Expr{Kind: ExprOr, Column: -1, Kids: branches, Pos: pos}
		return orNode, nil
	}
}

func comparisonOp(k tokenKind) (CmpOp, bool) {
	switch k {
	case tokEq:
		return OpEq, true
	case tokNe:
		return OpNe, true
	case tokLt:
		return OpLt, true
	case tokLe:
		return OpLe, true
	case tokGt:
		return OpGt, true
	case tokGe:
		return OpGe, true
	}
	return OpEq, false
}

func predicateTruthTerminator(tok token) bool {
	if tok.kind == tokEOF || tok.kind == tokSemicolon || tok.kind == tokRParen || tok.kind == tokComma {
		return true
	}
	if tok.kind != tokIdent {
		return false
	}
	switch tok.kw {
	case kwAnd, kwOr, kwGroup, kwHaving, kwOrder, kwLimit, kwOffset, kwReturning, kwWindow, kwUnion, kwIntersect, kwExcept,
		// A JOIN ... ON condition is followed by the next FROM item or clause.
		kwWhere, kwJoin, kwLeft, kwRight, kwInner, kwFull, kwCross, kwNatural, kwFetch,
		// A searched CASE condition is followed by THEN.
		kwThen:
		return true
	}
	return false
}
