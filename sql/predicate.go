package sql

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/pginput"
)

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
		return nil, p.errfHere("predicate nests deeper than %d levels", maxExprDepth)
	}
	defer func() { p.depth-- }()

	first, err := p.parseAnd(ctx)
	if err != nil {
		return nil, err
	}
	if !p.atKeyword(kwOr) {
		return first, nil
	}
	pos := p.tok.pos
	base := len(p.kidStack)
	defer func() { p.kidStack = p.kidStack[:base] }()
	p.pushKid(ExprOr, first)
	for p.acceptKeyword(kwOr) {
		next, err := p.parseAnd(ctx)
		if err != nil {
			return nil, err
		}
		p.pushKid(ExprOr, next)
	}
	return p.newBoolean(ExprOr, base, pos), nil
}

// parseAnd parses AND-separated negations into one n-ary node.
func (p *Parser) parseAnd(ctx exprContext) (*Expr, error) {
	first, err := p.parseNot(ctx)
	if err != nil {
		return nil, err
	}
	if !p.atKeyword(kwAnd) {
		return first, nil
	}
	pos := p.tok.pos
	base := len(p.kidStack)
	defer func() { p.kidStack = p.kidStack[:base] }()
	p.pushKid(ExprAnd, first)
	for p.acceptKeyword(kwAnd) {
		next, err := p.parseNot(ctx)
		if err != nil {
			return nil, err
		}
		p.pushKid(ExprAnd, next)
	}
	return p.newBoolean(ExprAnd, base, pos), nil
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
		return nil, p.errfHere("predicate nests deeper than %d levels", maxExprDepth)
	}
	defer func() { p.depth-- }()
	pos := p.tok.pos
	p.advance()
	inner, err := p.parseNot(ctx)
	if err != nil {
		return nil, err
	}
	kids := p.kids.allocDirty(1)
	kids[0] = inner
	e := p.exprs.one()
	*e = Expr{Kind: ExprNot, Column: -1, Kids: kids, Pos: pos}
	return e, nil
}

// finishParenScalarOperand handles a parenthesized group that turned out to be
// a scalar value rather than a condition: "(a + b) >= 5" or "(x)::numeric = 1".
// The group parsed as a bare scalar truth; when a comparison or scalar operator
// follows the closing parenthesis, that scalar is the left operand of the
// condition that continues here. Any other group is returned unchanged.
func (p *Parser) finishParenScalarOperand(ctx exprContext, inner *Expr, openPos int) (*Expr, error) {
	if inner == nil || inner.Kind != ExprScalarTruth || inner.Negated || inner.ScalarLeft == nil {
		return inner, nil
	}
	if _, isCmp := comparisonOp(p.tok.kind); !isCmp && !scalarContinues(p.tok) &&
		!p.atKeyword(kwIs) && !p.atKeyword(kwIn) && !p.atKeyword(kwBetween) &&
		!p.atKeyword(kwLike) && !p.atKeyword(kwIlike) {
		return inner, nil
	}
	return p.parseScalarCondition(ctx, inner.ScalarLeft, openPos)
}

// compareWithScalarRight builds the comparison of a stored path or aggregate
// with a computed right operand. A right side that folds to a typed constant
// ('x'::text, ('5'::bigint)::numeric is not one, 'true'::bool is) keeps the
// native path/literal lane so index planning still sees a plain comparison.
func (p *Parser) compareWithScalarRight(
	op CmpOp, agg AggKind, path *PathExpr, right *ScalarExpr, operatorPos, pos int,
) *Expr {
	e := p.exprs.one()
	if value, ok := directTypedConstantOperand(right); ok {
		*e = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: value, Pos: pos}
		return e
	}
	// 'x'::text is the string itself: a text-domain cast applied directly to
	// a string literal converts nothing; for ordered/equality comparison
	// operators (OpEq..OpGe), timestamp casts canonicalize their literal so
	// index-pushable ExprCompare matches canonical stored values.
	if right.Kind == ScalarCast && right.Cast == ScalarCastText && right.Left != nil &&
		right.Left.Kind == ScalarLiteral && right.Left.Value.Kind == OperandString {
		val := right.Left.Value
		val.Type = castLiteralType(right)
		if op >= OpEq && op <= OpGe {
			switch right.CastHint {
			case ScalarCastHintTimestamptz:
				if canon, ok := CanonicalizeTimestamptzUTC(val.Text); ok {
					val.Text = canon
				}
			case ScalarCastHintTimestamp:
				if canon, ok := CanonicalizeTimestampNoTZ(val.Text); ok {
					val.Text = canon
				}
			}
		}
		*e = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: val, Pos: pos}
		return e
	}
	*e = Expr{
		Kind: ExprScalarCompare, Op: op, Column: -1,
		ScalarLeft:  p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}),
		ScalarRight: right,
		Value:       Operand{Pos: operatorPos},
		Pos:         pos,
	}
	return e
}

// parsePrimary parses a parenthesized predicate or a path-led leaf.
func (p *Parser) parsePrimary(ctx exprContext) (*Expr, error) {
	if op, ok := conditionalScalarOp(p.tok); ok {
		pos := p.tok.pos
		left, err := p.parseConditionalScalar(op, scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		if left.Kind == ScalarPath && !scalarContinues(p.tok) {
			if p.atBooleanTruthTerminator() {
				node := p.exprs.one()
				*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: left, Pos: pos}
				return node, nil
			}
			return p.parseLeafTail(ctx, AggNone, left.Path, pos)
		}
		return p.parseScalarCondition(ctx, left, pos)
	}
	if fnName, ok := p.resolveScalarFuncName(p.tok); ok {
		pos := p.tok.pos
		left, err := p.parseBuiltinScalarFunc(fnName, scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		if left.Kind == ScalarPath && !scalarContinues(p.tok) {
			if p.atBooleanTruthTerminator() {
				node := p.exprs.one()
				*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: left, Pos: pos}
				return node, nil
			}
			return p.parseLeafTail(ctx, AggNone, left.Path, pos)
		}
		return p.parseScalarCondition(ctx, left, pos)
	}
	if _, _, known := scalarTypedStringHead(p.tok); known {
		return p.parseTypedHeadPrimary(ctx)
	}
	switch {
	case p.tok.kind == tokLParen:
		openPos := p.tok.pos
		p.advance()
		if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
			return nil, p.errHere("a SELECT subquery cannot stand alone as a condition; use EXISTS (SELECT ...)")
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
			var firstExpr *Expr
			if scalarContinues(p.tok) {
				col := ResultColumn{Path: firstPath, Pos: firstPos}
				firstExpr, err = p.parseScalarCondition(ctx, p.scalarFromColumn(col), firstPos)
			} else if p.atBooleanTruthTerminator() {
				node := p.exprs.one()
				*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: p.scalarFromColumn(ResultColumn{Path: firstPath, Pos: firstPos}), Pos: firstPos}
				firstExpr = node
			} else {
				firstExpr, err = p.parseLeafTail(ctx, AggNone, firstPath, firstPos)
			}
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
				node.AggDistinct = true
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
	if scalarContinues(p.tok) {
		column := ResultColumn{Agg: agg, Path: path, Pos: leafPos}
		return p.parseScalarCondition(ctx, p.scalarFromColumn(column), leafPos)
	}
	if p.atBooleanTruthTerminator() {
		node := p.exprs.one()
		*node = Expr{
			Kind: ExprScalarTruth, Column: -1,
			ScalarLeft: p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: leafPos}),
			Pos:        leafPos,
		}
		return node, nil
	}
	return p.parseLeafTail(ctx, agg, path, leafPos)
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
	if scalarContinues(p.tok) {
		column := ResultColumn{Path: path, Pos: leafPos}
		return p.parseScalarCondition(ctx, p.scalarFromColumn(column), leafPos)
	}
	if p.atBooleanTruthTerminator() {
		node := p.exprs.one()
		*node = Expr{
			Kind: ExprScalarTruth, Column: -1,
			ScalarLeft: p.scalarFromColumn(ResultColumn{Path: path, Pos: leafPos}),
			Pos:        leafPos,
		}
		return node, nil
	}
	return p.parseLeafTail(ctx, AggNone, path, leafPos)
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
		if value, typed := directTypedConstantOperand(left); typed && value.Kind == OperandBool {
			node := p.exprs.one()
			*node = Expr{
				Kind: ExprConstant, Column: -1, Value: value, Pos: pos,
			}
			return node, nil
		}
		node := p.exprs.one()
		*node = Expr{
			Kind: ExprScalarTruth, Column: -1,
			ScalarLeft: left, Pos: pos,
		}
		return node, nil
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
			e := p.exprs.one()
			*e = Expr{Kind: ExprScalarIsNull, Negated: negated, Column: -1, ScalarLeft: left, Pos: pos}
			return e, nil
		}
		if !p.acceptKeyword(kwNull) {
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
		return p.parseOverlapsTail(ctx, left, pos)
	}
	if p.tok.kind == tokTSMatch {
		return p.parseTSMatchTail(ctx, left, pos)
	}
	if isRegexOp(p.tok.kind) {
		return p.parseRegexTail(scalarCtx, left, pos)
	}
	if p.atKeyword(kwSimilar) {
		p.advance() // SIMILAR
		return p.parseSimilarToTail(scalarCtx, left, pos, false)
	}
	if p.atKeyword(kwLike) || p.atKeyword(kwIlike) {
		insensitive := p.atKeyword(kwIlike)
		p.advance()
		return p.parseScalarLikeTail(scalarCtx, left, pos, false, insensitive)
	}
	if p.atKeyword(kwIn) {
		p.advance() // IN
		return p.parseScalarInTail(scalarCtx, left, pos, false)
	}
	if p.atKeyword(kwBetween) {
		p.advance() // BETWEEN
		return p.parseScalarBetweenTail(scalarCtx, left, pos, false)
	}
	if p.acceptKeyword(kwNot) {
		if p.atKeyword(kwSimilar) {
			p.advance() // SIMILAR
			return p.parseSimilarToTail(scalarCtx, left, pos, true)
		}
		if p.atKeyword(kwLike) || p.atKeyword(kwIlike) {
			insensitive := p.atKeyword(kwIlike)
			p.advance()
			return p.parseScalarLikeTail(scalarCtx, left, pos, true, insensitive)
		}
		if p.atKeyword(kwIn) {
			p.advance() // IN
			return p.parseScalarInTail(scalarCtx, left, pos, true)
		}
		if p.atKeyword(kwBetween) {
			p.advance() // BETWEEN
			return p.parseScalarBetweenTail(scalarCtx, left, pos, true)
		}
		return nil, p.errHere("expected IN, BETWEEN, LIKE, ILIKE, or SIMILAR TO after NOT on a computed scalar expression")
	}
	op, ok := comparisonOp(p.tok.kind)
	if !ok {
		return nil, p.errHere("expected a comparison operator or IS [NOT] NULL after a computed scalar expression")
	}
	opPos := p.tok.pos
	p.advance()
	if isArrayQuantifierToken(p.tok) {
		return p.parseScalarArrayQuantTail(scalarCtx, left, op, pos, opPos)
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
	if lowerConstantPathComparison(node) {
		return node, nil
	}
	lowerTextPathEquality(node)
	return node, nil
}

// lowerConstantPathComparison keeps typed constants and reversed numeric
// comparisons on the same path/literal plan as their forward forms. This
// lets the join planner filter a table before building intermediate rows.
func lowerConstantPathComparison(node *Expr) bool {
	if node == nil || node.Kind != ExprScalarCompare {
		return false
	}
	if path, ok := scalarPathExpression(node.ScalarLeft); ok {
		if value, typed := directTypedConstantOperand(node.ScalarRight); typed {
			*node = Expr{
				Kind: ExprCompare, Op: node.Op, Column: -1,
				Path: path, Value: value, Pos: node.Pos,
			}
			return true
		}
		return false
	}
	path, ok := scalarPathExpression(node.ScalarRight)
	if !ok {
		return false
	}
	value, typed := directTypedConstantOperand(node.ScalarLeft)
	if !typed && (node.ScalarLeft == nil || node.ScalarLeft.Kind != ScalarLiteral || value.Kind != OperandNumber) {
		return false
	}
	*node = Expr{
		Kind: ExprCompare, Op: reverseComparisonOp(node.Op), Column: -1,
		Path: path, Value: value, Pos: node.Pos,
	}
	return true
}

func scalarPathExpression(expr *ScalarExpr) (*PathExpr, bool) {
	if expr == nil || expr.Kind != ScalarPath || expr.Path == nil {
		return nil, false
	}
	return expr.Path, true
}

func directTypedConstantOperand(expr *ScalarExpr) (Operand, bool) {
	value, typed, ok := foldTypedConstantOperand(expr)
	return value, typed && ok
}

// castLiteralType is the type a cast in the text domain gives a string
// constant: text for a string type. Any other type is stored as text too, and
// its constant takes the type of the column it is compared with.
func castLiteralType(cast *ScalarExpr) SQLType {
	if cast.CastHint == ScalarCastHintNone {
		return SQLTypeText
	}
	return SQLTypeUnknown
}

// foldTypedConstantOperand recognizes typed integers and source-independent BOOL/TEXT cast
// chains. Successful allocation-free conversions can retain the native
// path/literal predicate lane. Bad input on a valid outer cast deliberately
// returns ok=false so execution remains lazy, including in dead CASE arms.
func foldTypedConstantOperand(expr *ScalarExpr) (Operand, bool, bool) {
	if expr == nil {
		return Operand{}, false, false
	}
	if expr.Kind == ScalarLiteral {
		if expr.Value.Kind == OperandParam {
			return Operand{}, false, false
		}
		return expr.Value, false, true
	}
	if expr.Kind == ScalarCast && expr.TypedConstant && expr.Cast == ScalarCastNumeric && expr.Left != nil && expr.Left.Kind == ScalarLiteral && expr.Left.Value.Kind == OperandNumber {
		return expr.Left.Value, true, true
	}
	if expr.Kind != ScalarCast ||
		(expr.Cast != ScalarCastText && expr.Cast != ScalarCastBoolean) {
		return Operand{}, false, false
	}
	value, typed, ok := foldTypedConstantOperand(expr.Left)
	if !ok {
		return Operand{}, typed, false
	}
	typed = typed || expr.TypedConstant
	if !typed {
		return value, false, true
	}
	if expr.Cast == ScalarCastText {
		switch value.Kind {
		case OperandString:
			value.Type = castLiteralType(expr)
			return value, true, true
		case OperandBool:
			text := "false"
			if value.Bool {
				text = "true"
			}
			return Operand{Kind: OperandString, Text: text, Type: castLiteralType(expr), Pos: expr.Pos}, true, true
		case OperandNumber:
			return Operand{Kind: OperandString, Text: value.Text, Type: castLiteralType(expr), Pos: expr.Pos}, true, true
		default:
			return Operand{}, true, false
		}
	}
	switch value.Kind {
	case OperandBool:
		return value, true, true
	case OperandString:
		boolean, valid := pginput.Boolean(value.Text)
		if !valid {
			return Operand{}, true, false
		}
		return Operand{Kind: OperandBool, Bool: boolean, Pos: expr.Pos}, true, true
	default:
		return Operand{}, true, false
	}
}

func reverseComparisonOp(op CmpOp) CmpOp {
	switch op {
	case OpLt:
		return OpGt
	case OpLe:
		return OpGe
	case OpGt:
		return OpLt
	case OpGe:
		return OpLe
	default:
		return op
	}
}

// parseLeafTail parses what follows a leaf's left operand.
func (p *Parser) parseLeafTail(
	ctx exprContext,
	agg AggKind,
	path *PathExpr,
	pos int,
) (*Expr, error) {
	if predicateTruthTerminator(p.tok) || p.atBooleanTruthTerminator() {
		node := p.exprs.one()
		*node = Expr{Kind: ExprScalarTruth, Column: -1, Pos: pos, ScalarLeft: p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos})}
		return node, nil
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
		return p.parseOverlapsTail(ctx, p.scalarFromColumn(ResultColumn{Path: path, Pos: pos}), pos)
	}
	if p.tok.kind == tokTSMatch {
		if agg != AggNone {
			return nil, p.errHere("@@ does not apply to an aggregate result")
		}
		return p.parseTSMatchTail(ctx, p.scalarFromColumn(ResultColumn{Path: path, Pos: pos}), pos)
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
		return p.parsePathArrayQuantTail(ctx, agg, path, op, pos, operatorPos)
	}
	pathComparison := ctx == ctxWhere || ctx == ctxJoin || p.inCaseTruth() ||
		p.correlation != nil && p.correlation.capture != nil
	if fnName, ok := p.resolveScalarFuncName(p.tok); ok {
		scalarCtx := scalarContextForPredicate(ctx)
		right, err := p.parseBuiltinScalarFunc(fnName, scalarCtx)
		if err != nil {
			return nil, err
		}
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
	if function, ok := conditionalScalarOp(p.tok); ok {
		scalarCtx := scalarContextForPredicate(ctx)
		right, err := p.parseConditionalScalar(function, scalarCtx)
		if err != nil {
			return nil, err
		}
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
		right, err = p.continueScalarExpression(right, scalarCtx)
		if err != nil {
			return nil, err
		}
		e := p.exprs.one()
		*e = Expr{
			Kind: ExprScalarCompare, Op: op, Column: -1,
			ScalarLeft:  p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}),
			ScalarRight: right, Pos: pos,
		}
		return e, nil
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
			if folded, ok := directTypedConstantOperand(right); ok {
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
	if p.tok.kind == tokLParen {
		peek := p.lx
		if next := peek.next(); p.inSelectList || !(next.kind == tokIdent && (next.kw == kwSelect || next.kw == kwWith)) {
			// A SELECT target (including CASE WHEN) must defer scalar subquery
			// resolution until FROM is known. WHERE keeps its predicate plan.
			right, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
			if err != nil {
				return nil, err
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

// parseLikeTail parses LIKE and ILIKE. Pattern matching is a scalar string
// predicate in the query engine, so its RHS is intentionally narrower than a
// general comparison: accepting numbers or booleans would turn a type error
// into a surprising string conversion.
func (p *Parser) parseLikeTail(
	ctx exprContext, agg AggKind, path *PathExpr, pos int, negated, insensitive bool,
) (*Expr, error) {
	if agg != AggNone {
		return nil, p.errHere("LIKE does not apply to an aggregate result")
	}
	if p.tok.kind == tokString || p.tok.kind == tokParam {
		value, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if scalarContinues(p.tok) {
			scalarCtx := scalarContextForPredicate(ctx)
			patStart := p.newScalar(ScalarLiteral, value.Pos)
			patStart.Value = value
			pattern, err := p.continueScalarExpression(patStart, scalarCtx)
			if err != nil {
				return nil, err
			}
			return p.finishScalarLikeExpr(nil, path, pattern, pos, negated, insensitive)
		}
		if p.atKeyword(kwEscape) {
			p.advance() // ESCAPE
			escOp, err := p.parseOperand()
			if err != nil {
				return nil, err
			}
			if escOp.Kind != OperandString || len([]rune(escOp.Text)) > 1 {
				return nil, p.errAt(escOp.Pos, "ESCAPE string must be empty or one character")
			}
			if value.Kind != OperandString {
				return nil, p.errAt(escOp.Pos, "LIKE ... ESCAPE with a parameterized pattern is not supported")
			}
			value.Text = rewriteLikeEscapeToBackslash(value.Text, escOp.Text)
		}
		e := p.exprs.one()
		*e = Expr{
			Kind: ExprLike, Negated: negated, Insensitive: insensitive,
			Column: -1, Path: path, Value: value, Pos: pos,
		}
		return e, nil
	}
	// Preserve strict error for bare numeric/boolean/null literals (e.g. `col LIKE 123`),
	// while permitting computed scalar pattern expressions (e.g. `col ILIKE lower(pat)`).
	if p.tok.kind == tokNumber || p.tok.kind == tokMinus || p.tok.kind == tokPlus ||
		p.atKeyword(kwTrue) || p.atKeyword(kwFalse) || p.atKeyword(kwNull) {
		value, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		return nil, p.errAt(value.Pos, "LIKE pattern must be a string literal or a placeholder")
	}
	scalarCtx := scalarContextForPredicate(ctx)
	pattern, err := p.parseScalarExpression(scalarCtx)
	if err != nil {
		return nil, err
	}
	return p.finishScalarLikeExpr(nil, path, pattern, pos, negated, insensitive)
}

func (p *Parser) parseScalarLikeTail(
	scalarCtx scalarExprContext, left *ScalarExpr, pos int, negated, insensitive bool,
) (*Expr, error) {
	pattern, err := p.parseScalarExpression(scalarCtx)
	if err != nil {
		return nil, err
	}
	return p.finishScalarLikeExpr(left, nil, pattern, pos, negated, insensitive)
}

func (p *Parser) finishScalarLikeExpr(
	scalarLeft *ScalarExpr, path *PathExpr, pattern *ScalarExpr, pos int, negated, insensitive bool,
) (*Expr, error) {
	if p.atKeyword(kwEscape) {
		p.advance() // ESCAPE
		escOp, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if escOp.Kind != OperandString || len([]rune(escOp.Text)) > 1 {
			return nil, p.errAt(escOp.Pos, "ESCAPE string must be empty or one character")
		}
		if pattern.Kind != ScalarLiteral || pattern.Value.Kind != OperandString {
			return nil, p.errAt(escOp.Pos, "LIKE ... ESCAPE with a dynamic pattern is not supported")
		}
		pattern.Value.Text = rewriteLikeEscapeToBackslash(pattern.Value.Text, escOp.Text)
	}
	e := p.exprs.one()
	if pattern.Kind == ScalarLiteral && (pattern.Value.Kind == OperandString || pattern.Value.Kind == OperandParam) {
		*e = Expr{
			Kind: ExprLike, Negated: negated, Insensitive: insensitive,
			Column: -1, Path: path, ScalarLeft: scalarLeft, Value: pattern.Value, Pos: pos,
		}
		return e, nil
	}
	*e = Expr{
		Kind: ExprLike, Negated: negated, Insensitive: insensitive,
		Column: -1, Path: path, ScalarLeft: scalarLeft, ScalarRight: pattern, Pos: pos,
	}
	return e, nil
}

func rewriteLikeEscapeToBackslash(pattern, esc string) string {
	out := make([]rune, 0, len(pattern))
	var escRune rune
	hasEsc := false
	for _, r := range esc {
		escRune = r
		hasEsc = true
		break
	}
	runes := []rune(pattern)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if hasEsc && r == escRune && i+1 < len(runes) {
			i++
			out = append(out, '\\', runes[i])
			continue
		}
		if r == '\\' {
			out = append(out, '\\', '\\')
			continue
		}
		out = append(out, r)
	}
	return string(out)
}

func isRegexOp(k tokenKind) bool {
	return k == tokRegexMatch || k == tokRegexIMatch || k == tokRegexNotMatch || k == tokRegexNotIMatch
}

func isArrayQuantifierToken(tok token) bool {
	return tok.kind == tokIdent && (tokenTextEqual(tok, "ANY") || tokenTextEqual(tok, "SOME") || tokenTextEqual(tok, "ALL"))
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

func (p *Parser) finishParenBoolExpr(ctx exprContext, first *Expr) (*Expr, error) {
	// Complete any AND chain starting from first.
	left := first
	if p.atKeyword(kwAnd) {
		start := len(p.kidStack)
		p.kidStack = append(p.kidStack, left)
		for p.acceptKeyword(kwAnd) {
			next, err := p.parseNot(ctx)
			if err != nil {
				p.kidStack = p.kidStack[:start]
				return nil, err
			}
			p.kidStack = append(p.kidStack, next)
		}
		kids := p.kids.allocDirty(len(p.kidStack) - start)
		copy(kids, p.kidStack[start:])
		p.kidStack = p.kidStack[:start]
		e := p.exprs.one()
		*e = Expr{Kind: ExprAnd, Column: -1, Kids: kids, Pos: left.Pos}
		left = e
	}
	// Complete any OR chain starting from left.
	if p.atKeyword(kwOr) {
		start := len(p.kidStack)
		p.kidStack = append(p.kidStack, left)
		for p.acceptKeyword(kwOr) {
			next, err := p.parseAnd(ctx)
			if err != nil {
				p.kidStack = p.kidStack[:start]
				return nil, err
			}
			p.kidStack = append(p.kidStack, next)
		}
		kids := p.kids.allocDirty(len(p.kidStack) - start)
		copy(kids, p.kidStack[start:])
		p.kidStack = p.kidStack[:start]
		e := p.exprs.one()
		*e = Expr{Kind: ExprOr, Column: -1, Kids: kids, Pos: left.Pos}
		left = e
	}
	return left, nil
}

// parseRowValueComparison lowers PostgreSQL row-value comparisons
// (p0, p1, ...) <op> (v0, v1, ...) algebraically into native ExprAnd / ExprOr /
// ExprCompare trees so index range pruning and all execution paths work natively.
func (p *Parser) parseRowValueComparison(ctx exprContext, firstPath *PathExpr, pos int) (*Expr, error) {
	paths := []*PathExpr{firstPath}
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
	vals := make([]Operand, 0, len(paths))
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

func (p *Parser) parseJSONKeyExistsTail(agg AggKind, path *PathExpr, pos int) (*Expr, error) {
	if agg != AggNone {
		return nil, p.errHere("JSONB '?' does not apply to an aggregate result")
	}
	p.advance() // '?'
	key, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	if key.Kind != OperandString && key.Kind != OperandParam {
		return nil, p.errAt(key.Pos, "JSONB '?' key must be a string literal or placeholder")
	}
	e := p.exprs.one()
	*e = Expr{Kind: ExprJSONExists, Column: -1, Path: path, Value: key, Pos: pos}
	return e, nil
}

func (p *Parser) parseJSONMultiKeyExistsTail(agg AggKind, path *PathExpr, pos int, allKeys bool) (*Expr, error) {
	if agg != AggNone {
		return nil, p.errHere("JSONB '?|' / '?&' does not apply to an aggregate result")
	}
	p.advance() // '?|' or '?&'
	var closeKind tokenKind
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "ARRAY") {
		p.advance()
		if err := p.expect(tokLBracket, "'[' after ARRAY"); err != nil {
			return nil, err
		}
		closeKind = tokRBracket
	} else if p.tok.kind == tokLParen {
		p.advance()
		closeKind = tokRParen
	} else {
		return nil, p.errHere("expected ARRAY[...] or (...) after JSONB '?|' / '?&'")
	}
	start := len(p.opScratch)
	if p.tok.kind != closeKind {
		for {
			op, err := p.parseOperand()
			if err != nil {
				return nil, err
			}
			if op.Kind != OperandString && op.Kind != OperandParam {
				return nil, p.errAt(op.Pos, "JSONB '?|' / '?&' keys must be strings or placeholders")
			}
			p.opScratch = append(p.opScratch, op)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if err := p.expect(closeKind, "closing delimiter after JSONB key list"); err != nil {
		return nil, err
	}
	list := p.ops.allocDirty(len(p.opScratch) - start)
	copy(list, p.opScratch[start:])
	p.opScratch = p.opScratch[:start]
	e := p.exprs.one()
	*e = Expr{Kind: ExprJSONExists, Insensitive: allKeys, Column: -1, Path: path, List: list, Pos: pos}
	return e, nil
}

func (p *Parser) parseOverlapsTail(ctx exprContext, left *ScalarExpr, pos int) (*Expr, error) {
	opPos := p.tok.pos
	p.advance() // &&
	right, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
	if err != nil {
		return nil, err
	}
	cmp := p.newScalar(ScalarBinary, opPos)
	cmp.Op, cmp.Left, cmp.Right = ScalarOverlaps, left, right
	node := p.exprs.one()
	*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: cmp, Pos: pos}
	return node, nil
}

func (p *Parser) parseTSMatchTail(ctx exprContext, left *ScalarExpr, pos int) (*Expr, error) {
	opPos := p.tok.pos
	p.advance() // @@
	right, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
	if err != nil {
		return nil, err
	}
	cmp := p.newScalar(ScalarBinary, opPos)
	cmp.Op, cmp.Left, cmp.Right = ScalarTSMatch, left, right
	node := p.exprs.one()
	*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: cmp, Pos: pos}
	return node, nil
}

// consumeOptionalArrayElementCast consumes an optional PostgreSQL `::type` cast
// on a constant or placeholder element inside ARRAY[...] (e.g. 'em_vigor'::text
// as emitted by pg_dump CHECK constraints).
func (p *Parser) consumeOptionalArrayElementCast(v Operand) (Operand, error) {
	for p.tok.kind == tokDoubleColon {
		p.advance() // '::'
		if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog") {
			p.advance()
			if err := p.expect(tokDot, "'.' after pg_catalog in cast"); err != nil {
				return Operand{}, err
			}
		}
		if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
			return Operand{}, p.errHere("expected type name after '::'")
		}
		typeName := p.tok.text
		castPos := p.tok.pos
		p.advance()
		// Consume optional multi-word SQL type tails (e.g. double precision,
		// character varying, timestamp with/without time zone).
		if equalFoldASCII(typeName, "double") && p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "precision") {
			p.advance()
		} else if equalFoldASCII(typeName, "character") && p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "varying") {
			typeName = "varchar"
			p.advance()
		} else if (equalFoldASCII(typeName, "timestamp") || equalFoldASCII(typeName, "time")) &&
			p.tok.kind == tokIdent && (equalFoldASCII(p.tok.text, "with") || equalFoldASCII(p.tok.text, "without")) {
			p.advance()
			if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "time") {
				p.advance()
			}
			if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "zone") {
				p.advance()
			}
		}
		// Optional type length/precision modifier: varchar(64), numeric(10,2).
		if p.tok.kind == tokLParen {
			p.advance()
			for p.tok.kind != tokRParen && p.tok.kind != tokEOF {
				p.advance()
			}
			if err := p.expect(tokRParen, "')' after type modifier"); err != nil {
				return Operand{}, err
			}
		}
		// Optional array brackets: text[], int[].
		for p.tok.kind == tokLBracket {
			p.advance()
			if err := p.expect(tokRBracket, "']' after '[' in array type cast"); err != nil {
				return Operand{}, err
			}
		}
		// Coerce literal values for well-known scalar casts.
		switch {
		case equalFoldASCII(typeName, "text") || equalFoldASCII(typeName, "varchar") ||
			equalFoldASCII(typeName, "bpchar") || equalFoldASCII(typeName, "name") ||
			equalFoldASCII(typeName, "char") || equalFoldASCII(typeName, "character"):
			switch v.Kind {
			case OperandNumber:
				v = Operand{Kind: OperandString, Text: v.Text, Pos: v.Pos}
			case OperandBool:
				if v.Bool {
					v = Operand{Kind: OperandString, Text: "true", Pos: v.Pos}
				} else {
					v = Operand{Kind: OperandString, Text: "false", Pos: v.Pos}
				}
			}
		case equalFoldASCII(typeName, "bool") || equalFoldASCII(typeName, "boolean"):
			if v.Kind == OperandString {
				b, ok := pginput.Boolean(v.Text)
				if !ok {
					return Operand{}, p.errAt(castPos, "invalid boolean literal in cast")
				}
				v = Operand{Kind: OperandBool, Bool: b, Pos: v.Pos}
			}
		case equalFoldASCII(typeName, "int") || equalFoldASCII(typeName, "int2") ||
			equalFoldASCII(typeName, "int4") || equalFoldASCII(typeName, "int8") ||
			equalFoldASCII(typeName, "integer") || equalFoldASCII(typeName, "smallint") ||
			equalFoldASCII(typeName, "bigint") || equalFoldASCII(typeName, "numeric") ||
			equalFoldASCII(typeName, "decimal") || equalFoldASCII(typeName, "real") ||
			equalFoldASCII(typeName, "float4") || equalFoldASCII(typeName, "float8") ||
			equalFoldASCII(typeName, "double"):
			if v.Kind == OperandString {
				v = Operand{Kind: OperandNumber, Text: v.Text, Pos: v.Pos}
			}
		}
	}
	return v, nil
}

// consumeOptionalArrayTypeCast consumes an optional trailing `::type[]` or
// `::json` / `::jsonb` cast on an ARRAY[...] literal or array parameter.
func (p *Parser) consumeOptionalArrayTypeCast() error {
	for p.tok.kind == tokDoubleColon {
		p.advance() // '::'
		if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog") {
			p.advance()
			if err := p.expect(tokDot, "'.' after pg_catalog in cast"); err != nil {
				return err
			}
		}
		if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
			return p.errHere("expected type name after '::'")
		}
		typeName := p.tok.text
		p.advance()
		if equalFoldASCII(typeName, "double") && p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "precision") {
			p.advance()
		} else if equalFoldASCII(typeName, "character") && p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "varying") {
			p.advance()
		}
		if p.tok.kind == tokLParen {
			p.advance()
			for p.tok.kind != tokRParen && p.tok.kind != tokEOF {
				p.advance()
			}
			if err := p.expect(tokRParen, "')' after type modifier"); err != nil {
				return err
			}
		}
		for p.tok.kind == tokLBracket {
			p.advance()
			if err := p.expect(tokRBracket, "']' after '[' in array type cast"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *Parser) parseCurrentSchemasList(opPos int) ([]Operand, error) {
	if equalFoldASCII(p.tok.text, "pg_catalog") {
		p.advance()
		if err := p.expect(tokDot, "'.' after pg_catalog inside ANY/ALL"); err != nil {
			return nil, err
		}
		if p.tok.kind != tokIdent || !equalFoldASCII(p.tok.text, "current_schemas") {
			return nil, newFeatureNotSupportedError(p.lx.src, opPos, "expected ARRAY[...] or current_schemas(bool) inside ANY/ALL(...)")
		}
	}
	fnPos := p.tok.pos
	p.advance() // current_schemas
	if err := p.expect(tokLParen, "'(' after current_schemas"); err != nil {
		return nil, err
	}
	var includeImplicit bool
	switch {
	case p.atKeyword(kwTrue):
		includeImplicit = true
		p.advance()
	case p.atKeyword(kwFalse):
		includeImplicit = false
		p.advance()
	default:
		return nil, newFeatureNotSupportedError(p.lx.src, p.tok.pos, "current_schemas inside ANY/ALL requires a boolean literal (true or false)")
	}
	if err := p.expect(tokRParen, "')' after current_schemas argument"); err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after ANY/ALL(...)"); err != nil {
		return nil, err
	}
	if includeImplicit {
		list := p.ops.allocDirty(2)
		list[0] = Operand{Kind: OperandString, Text: "pg_catalog", Pos: fnPos}
		list[1] = Operand{Kind: OperandString, Text: "public", Pos: fnPos}
		return list, nil
	}
	list := p.ops.allocDirty(1)
	list[0] = Operand{Kind: OperandString, Text: "public", Pos: fnPos}
	return list, nil
}

func (p *Parser) combineScalarQuantItems(
	left *ScalarExpr,
	items []*ScalarExpr,
	op CmpOp,
	isAll bool,
	pos int,
) *Expr {
	if len(items) == 0 {
		e := p.exprs.one()
		*e = Expr{Kind: ExprConstant, Column: -1, Value: Operand{Kind: OperandBool, Bool: isAll, Pos: pos}, Pos: pos}
		return e
	}
	if len(items) == 1 {
		e := p.exprs.one()
		*e = Expr{Kind: ExprScalarCompare, Op: op, Column: -1, ScalarLeft: left, ScalarRight: items[0], Pos: pos}
		return e
	}
	kids := p.kids.allocDirty(len(items))
	for i, item := range items {
		cmp := p.exprs.one()
		*cmp = Expr{Kind: ExprScalarCompare, Op: op, Column: -1, ScalarLeft: left, ScalarRight: item, Pos: pos}
		kids[i] = cmp
	}
	kind := ExprOr
	if isAll {
		kind = ExprAnd
	}
	e := p.exprs.one()
	*e = Expr{Kind: kind, Column: -1, Kids: kids, Pos: pos}
	return e
}

func (p *Parser) parseScalarArrayQuantTail(
	scalarCtx scalarExprContext,
	left *ScalarExpr,
	op CmpOp,
	pos, opPos int,
) (*Expr, error) {
	isAll := tokenTextEqual(p.tok, "ALL")
	p.advance() // ANY / SOME / ALL
	if err := p.expect(tokLParen, "'(' after ANY/ALL"); err != nil {
		return nil, err
	}
	if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
		return nil, newFeatureNotSupportedError(p.lx.src, opPos, "quantified subqueries in ANY/ALL(SELECT ...) are not supported yet")
	}
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "ARRAY") {
		p.advance()
		if err := p.expect(tokLBracket, "'[' after ARRAY"); err != nil {
			return nil, err
		}
		var items []*ScalarExpr
		if p.tok.kind != tokRBracket {
			for {
				item, err := p.parseScalarExpression(scalarCtx)
				if err != nil {
					return nil, err
				}
				items = append(items, item)
				if len(items) > maxClauseItems {
					return nil, p.errfHere("an ARRAY[...] literal may hold at most %d items", maxClauseItems)
				}
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
		}
		if err := p.expect(tokRBracket, "']' after ARRAY[...]"); err != nil {
			return nil, err
		}
		if err := p.consumeOptionalArrayTypeCast(); err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen, "')' after ANY/ALL(...)"); err != nil {
			return nil, err
		}
		return p.combineScalarQuantItems(left, items, op, isAll, pos), nil
	}
	if p.tok.kind == tokIdent && (equalFoldASCII(p.tok.text, "current_schemas") || equalFoldASCII(p.tok.text, "pg_catalog")) {
		list, err := p.parseCurrentSchemasList(opPos)
		if err != nil {
			return nil, err
		}
		items := make([]*ScalarExpr, len(list))
		for i, opnd := range list {
			sc := p.newScalar(ScalarLiteral, opnd.Pos)
			sc.Value = opnd
			items[i] = sc
		}
		return p.combineScalarQuantItems(left, items, op, isAll, pos), nil
	}
	if p.tok.kind == tokParam || p.tok.kind == tokString || p.atKeyword(kwNull) {
		v, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if err := p.consumeOptionalArrayTypeCast(); err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen, "')' after ANY/ALL(...)"); err != nil {
			return nil, err
		}
		rhs := p.newScalar(ScalarLiteral, v.Pos)
		if v.Kind == OperandNull {
			rhs.Kind = ScalarNull
		} else {
			rhs.Value = v
		}
		e := p.exprs.one()
		*e = Expr{
			Kind:        ExprArrayQuant,
			Op:          op,
			Insensitive: isAll,
			Column:      -1,
			ScalarLeft:  left,
			ScalarRight: rhs,
			Pos:         pos,
		}
		return e, nil
	}
	if p.atFunctionCall() {
		// ANY(f(...)): the array is a computed scalar such as
		// string_to_array(...) or tsvector_to_array(...).
		arr, err := p.parseScalarExpression(scalarCtx)
		if err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen, "')' after ANY/ALL array"); err != nil {
			return nil, err
		}
		e := p.exprs.one()
		*e = Expr{
			Kind:        ExprArrayQuant,
			Op:          op,
			Insensitive: isAll,
			Column:      -1,
			ScalarLeft:  left,
			ScalarRight: arr,
			Pos:         pos,
		}
		return e, nil
	}
	arrPath, err := p.parsePath(false)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after ANY/ALL array"); err != nil {
		return nil, err
	}
	if left.Kind == ScalarLiteral {
		e := p.exprs.one()
		*e = Expr{
			Kind:        ExprArrayQuant,
			Op:          op,
			Insensitive: isAll,
			Column:      -1,
			Path:        arrPath,
			Value:       left.Value,
			Pos:         pos,
		}
		return e, nil
	}
	e := p.exprs.one()
	*e = Expr{
		Kind:        ExprArrayQuant,
		Op:          op,
		Insensitive: isAll,
		Column:      -1,
		Path:        arrPath,
		ScalarLeft:  left,
		Pos:         pos,
	}
	return e, nil
}

func (p *Parser) parsePathArrayQuantTail(
	ctx exprContext,
	agg AggKind,
	path *PathExpr,
	op CmpOp,
	pos, opPos int,
) (*Expr, error) {
	isAll := tokenTextEqual(p.tok, "ALL")
	p.advance() // ANY / SOME / ALL
	if err := p.expect(tokLParen, "'(' after ANY/ALL"); err != nil {
		return nil, err
	}
	if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
		return nil, newFeatureNotSupportedError(p.lx.src, opPos, "quantified subqueries in ANY/ALL(SELECT ...) are not supported yet")
	}
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "ARRAY") {
		p.advance()
		if err := p.expect(tokLBracket, "'[' after ARRAY"); err != nil {
			return nil, err
		}
		start := len(p.opScratch)
		var scalarItems []*ScalarExpr
		allOperands := true
		scalarCtx := scalarContextForPredicate(ctx)
		if p.tok.kind != tokRBracket {
			for {
				if allOperands && (p.atSimpleOperandStart() || p.atParenthesizedArrayElement()) {
					v, err := p.parseSimpleArrayElementOperand()
					if err != nil {
						p.opScratch = p.opScratch[:start]
						return nil, err
					}
					if p.tok.kind == tokComma || p.tok.kind == tokRBracket {
						p.opScratch = append(p.opScratch, v)
					} else {
						// Element continues as a compound scalar expression (e.g. 'a' || 'b').
						allOperands = false
						for _, prev := range p.opScratch[start:] {
							sc := p.newScalar(ScalarLiteral, prev.Pos)
							if prev.Kind == OperandNull {
								sc.Kind = ScalarNull
							} else {
								sc.Value = prev
							}
							scalarItems = append(scalarItems, sc)
						}
						p.opScratch = p.opScratch[:start]
						firstSc := p.newScalar(ScalarLiteral, v.Pos)
						if v.Kind == OperandNull {
							firstSc.Kind = ScalarNull
						} else {
							firstSc.Value = v
						}
						cont, err := p.continueScalarExpression(firstSc, scalarCtx)
						if err != nil {
							return nil, err
						}
						scalarItems = append(scalarItems, cont)
					}
				} else {
					if allOperands {
						allOperands = false
						for _, prev := range p.opScratch[start:] {
							sc := p.newScalar(ScalarLiteral, prev.Pos)
							if prev.Kind == OperandNull {
								sc.Kind = ScalarNull
							} else {
								sc.Value = prev
							}
							scalarItems = append(scalarItems, sc)
						}
						p.opScratch = p.opScratch[:start]
					}
					item, err := p.parseScalarExpression(scalarCtx)
					if err != nil {
						return nil, err
					}
					scalarItems = append(scalarItems, item)
				}
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
		}
		if err := p.expect(tokRBracket, "']' after ARRAY[...]"); err != nil {
			p.opScratch = p.opScratch[:start]
			return nil, err
		}
		if err := p.consumeOptionalArrayTypeCast(); err != nil {
			p.opScratch = p.opScratch[:start]
			return nil, err
		}
		if err := p.expect(tokRParen, "')' after ANY/ALL(...)"); err != nil {
			p.opScratch = p.opScratch[:start]
			return nil, err
		}
		if !allOperands {
			left := p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos})
			return p.combineScalarQuantItems(left, scalarItems, op, isAll, pos), nil
		}
		n := len(p.opScratch) - start
		if n == 0 {
			p.opScratch = p.opScratch[:start]
			e := p.exprs.one()
			*e = Expr{Kind: ExprConstant, Column: -1, Value: Operand{Kind: OperandBool, Bool: isAll, Pos: pos}, Pos: pos}
			return e, nil
		}
		list := p.ops.allocDirty(n)
		copy(list, p.opScratch[start:])
		p.opScratch = p.opScratch[:start]
		if !isAll && op == OpEq {
			e := p.exprs.one()
			*e = Expr{Kind: ExprIn, Agg: agg, Column: -1, Path: path, List: list, Pos: pos}
			return e, nil
		}
		if isAll && op == OpNe {
			e := p.exprs.one()
			*e = Expr{Kind: ExprIn, Negated: true, Agg: agg, Column: -1, Path: path, List: list, Pos: pos}
			return e, nil
		}
		if len(list) == 1 {
			e := p.exprs.one()
			*e = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: list[0], Pos: pos}
			return e, nil
		}
		kids := p.kids.allocDirty(len(list))
		for i, item := range list {
			cmp := p.exprs.one()
			*cmp = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: item, Pos: pos}
			kids[i] = cmp
		}
		kind := ExprOr
		if isAll {
			kind = ExprAnd
		}
		e := p.exprs.one()
		*e = Expr{Kind: kind, Column: -1, Kids: kids, Pos: pos}
		return e, nil
	}
	if p.tok.kind == tokIdent && (equalFoldASCII(p.tok.text, "current_schemas") || equalFoldASCII(p.tok.text, "pg_catalog")) {
		list, err := p.parseCurrentSchemasList(opPos)
		if err != nil {
			return nil, err
		}
		if !isAll && op == OpEq {
			e := p.exprs.one()
			*e = Expr{Kind: ExprIn, Agg: agg, Column: -1, Path: path, List: list, Pos: pos}
			return e, nil
		}
		if isAll && op == OpNe {
			e := p.exprs.one()
			*e = Expr{Kind: ExprIn, Negated: true, Agg: agg, Column: -1, Path: path, List: list, Pos: pos}
			return e, nil
		}
		kids := p.kids.allocDirty(len(list))
		for i, item := range list {
			cmp := p.exprs.one()
			*cmp = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: item, Pos: pos}
			kids[i] = cmp
		}
		kind := ExprOr
		if isAll {
			kind = ExprAnd
		}
		e := p.exprs.one()
		*e = Expr{Kind: kind, Column: -1, Kids: kids, Pos: pos}
		return e, nil
	}
	if p.tok.kind == tokParam || p.tok.kind == tokString || p.atKeyword(kwNull) {
		v, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if err := p.consumeOptionalArrayTypeCast(); err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen, "')' after ANY/ALL(...)"); err != nil {
			return nil, err
		}
		rhs := p.newScalar(ScalarLiteral, v.Pos)
		if v.Kind == OperandNull {
			rhs.Kind = ScalarNull
		} else {
			rhs.Value = v
		}
		e := p.exprs.one()
		*e = Expr{
			Kind:        ExprArrayQuant,
			Op:          op,
			Agg:         agg,
			Insensitive: isAll,
			Column:      -1,
			Path:        path,
			ScalarRight: rhs,
			Pos:         pos,
		}
		return e, nil
	}
	if p.atFunctionCall() {
		arr, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen, "')' after ANY/ALL(...)"); err != nil {
			return nil, err
		}
		e := p.exprs.one()
		*e = Expr{
			Kind:        ExprArrayQuant,
			Op:          op,
			Insensitive: isAll,
			Column:      -1,
			ScalarLeft:  p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}),
			ScalarRight: arr,
			Pos:         pos,
		}
		return e, nil
	}
	arrPath, err := p.parsePath(false)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after ANY/ALL(...)"); err != nil {
		return nil, err
	}
	left := p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos})
	e := p.exprs.one()
	*e = Expr{
		Kind:        ExprArrayQuant,
		Op:          op,
		Insensitive: isAll,
		Column:      -1,
		Path:        arrPath,
		ScalarLeft:  left,
		Pos:         pos,
	}
	return e, nil
}

func (p *Parser) atSimpleOperandStart() bool {
	switch p.tok.kind {
	case tokString, tokNumber, tokParam, tokMinus, tokPlus:
		return true
	case tokIdent:
		return p.tok.kw == kwTrue || p.tok.kw == kwFalse || p.tok.kw == kwNull
	default:
		return false
	}
}

func (p *Parser) atParenthesizedArrayElement() bool {
	if p.tok.kind != tokLParen {
		return false
	}
	peek := p.lx
	tok := peek.next()
	for tok.kind == tokLParen {
		tok = peek.next()
	}
	switch tok.kind {
	case tokString, tokNumber, tokParam, tokMinus, tokPlus:
		return true
	case tokIdent:
		return tok.kw == kwTrue || tok.kw == kwFalse || tok.kw == kwNull
	default:
		return false
	}
}

func (p *Parser) parseSimpleArrayElementOperand() (Operand, error) {
	var v Operand
	var err error
	if p.tok.kind == tokLParen {
		p.advance()
		v, err = p.parseSimpleArrayElementOperand()
		if err != nil {
			return Operand{}, err
		}
		if err := p.expect(tokRParen, "')' after ARRAY element"); err != nil {
			return Operand{}, err
		}
	} else {
		v, err = p.parseOperand()
		if err != nil {
			return Operand{}, err
		}
	}
	return p.consumeOptionalArrayElementCast(v)
}

// parseArrayElementOperand parses one literal or placeholder inside an
// ARRAY[...] constructor, accepting PostgreSQL pg_dump element casts such as
// 'em_vigor'::text or ('em_vigor'::text).
func (p *Parser) parseArrayElementOperand() (Operand, error) {
	var val Operand
	var err error
	if p.tok.kind == tokLParen {
		p.advance()
		val, err = p.parseArrayElementOperand()
		if err != nil {
			return Operand{}, err
		}
		if err := p.expect(tokRParen, "')' after ARRAY element"); err != nil {
			return Operand{}, err
		}
	} else {
		val, err = p.parseOperand()
		if err != nil {
			return Operand{}, err
		}
	}
	for p.tok.kind == tokDoubleColon {
		castPos := p.tok.pos
		p.advance() // '::'
		if p.tok.kind != tokIdent {
			return Operand{}, newFeatureNotSupportedError(p.lx.src, p.tok.pos, "expected a type name after '::'")
		}
		target, ok := scalarCastTargetOf(p.tok.text)
		if !ok {
			return Operand{}, newFeatureNotSupportedError(p.lx.src, p.tok.pos, "unsupported ARRAY element cast target "+p.tok.text)
		}
		// Accept PostgreSQL's pg_dump spelling `::character varying`.
		isChar := equalFoldASCII(p.tok.text, "character")
		p.advance()
		if isChar && p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "varying") {
			p.advance()
		}
		if p.tok.kind == tokLParen || p.tok.kind == tokLBracket || p.tok.kind == tokDot {
			return Operand{}, newFeatureNotSupportedError(p.lx.src, p.tok.pos, "cast type modifiers, arrays, collations, and qualified targets are not supported on ARRAY elements")
		}
		val, err = p.foldArrayElementCast(val, target, castPos)
		if err != nil {
			return Operand{}, err
		}
	}
	return val, nil
}

func (p *Parser) foldArrayElementCast(val Operand, target ScalarCastTarget, castPos int) (Operand, error) {
	if val.Kind == OperandParam {
		return val, nil
	}
	switch target {
	case ScalarCastText:
		// ARRAY elements carry no type: pg_dump casts each one to text.
		switch val.Kind {
		case OperandString:
			return val, nil
		case OperandNumber:
			return Operand{Kind: OperandString, Text: val.Text, Pos: val.Pos}, nil
		case OperandBool:
			text := "false"
			if val.Bool {
				text = "true"
			}
			return Operand{Kind: OperandString, Text: text, Pos: val.Pos}, nil
		}
	case ScalarCastNumeric:
		if val.Kind == OperandNumber {
			return val, nil
		}
	case ScalarCastBoolean:
		switch val.Kind {
		case OperandBool:
			return val, nil
		case OperandString:
			b, ok := pginput.Boolean(val.Text)
			if !ok {
				return Operand{}, newInvalidTextRepresentationError(p.lx.src, val.Pos, "boolean", "invalid input syntax for type boolean")
			}
			return Operand{Kind: OperandBool, Bool: b, Pos: val.Pos}, nil
		}
	case ScalarCastJSON:
		if val.Kind == OperandString || val.Kind == OperandJSON {
			return Operand{Kind: OperandJSON, Text: val.Text, Pos: val.Pos}, nil
		}
	}
	return Operand{}, newFeatureNotSupportedError(p.lx.src, castPos, "this ARRAY element cast requires scalar evaluation")
}

// consumeOptionalArrayCast consumes an optional PostgreSQL `::<type>[]` suffix
// after an ARRAY[...] literal (for example `ARRAY['a'::text]::text[]`).
func (p *Parser) consumeOptionalArrayCast() error {
	if p.tok.kind != tokDoubleColon {
		return nil
	}
	p.advance() // '::'
	if p.tok.kind != tokIdent {
		return p.errHere("expected array type name after '::'")
	}
	if _, ok := scalarCastTargetOf(p.tok.text); !ok {
		return newFeatureNotSupportedError(p.lx.src, p.tok.pos, "unsupported array cast target "+p.tok.text)
	}
	isChar := equalFoldASCII(p.tok.text, "character")
	p.advance()
	if isChar && p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "varying") {
		p.advance()
	}
	if err := p.expect(tokLBracket, "'[' for array cast target"); err != nil {
		return err
	}
	return p.expect(tokRBracket, "']' for array cast target")
}

// parsePathRegexTail lowers Path ~ / ~* / !~ / !~* Pattern into a first-class
// ExprRegex node when Pattern is a string literal or placeholder so the query
// engine compiles the regex once at prepare time with zero per-row allocation.
// Computed RHS expressions fall back to the scalar REGEXP_LIKE path.
func (p *Parser) parsePathRegexTail(ctx exprContext, agg AggKind, path *PathExpr, pos int) (*Expr, error) {
	opKind := p.tok.kind
	opPos := p.tok.pos
	insensitive := opKind == tokRegexIMatch || opKind == tokRegexNotIMatch
	negated := opKind == tokRegexNotMatch || opKind == tokRegexNotIMatch
	p.advance()
	if agg == AggNone && (p.tok.kind == tokString || p.tok.kind == tokParam) {
		value, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if !scalarContinues(p.tok) {
			e := p.exprs.one()
			*e = Expr{
				Kind: ExprRegex, Negated: negated, Insensitive: insensitive,
				Column: -1, Path: path, Value: value, Pos: pos,
			}
			return e, nil
		}
		// Computed RHS starting with a string/param (e.g. w ~ '^' || prefix).
		lit := p.newScalar(ScalarLiteral, value.Pos)
		lit.Value = value
		pattern, err := p.continueScalarExpression(lit, scalarContextForPredicate(ctx))
		if err != nil {
			return nil, err
		}
		left := p.scalarFromColumn(ResultColumn{Path: path, Pos: pos})
		return p.buildRegexpLikePredicate(left, pattern, insensitive, negated, pos, opPos), nil
	}
	pattern, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
	if err != nil {
		return nil, err
	}
	left := p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos})
	return p.buildRegexpLikePredicate(left, pattern, insensitive, negated, pos, opPos), nil
}

// parsePathSimilarToTail lowers Path [NOT] SIMILAR TO pattern [ESCAPE e].
// A constant pattern becomes a first-class ExprRegex node compiled once at
// prepare time; any other pattern matches through similar_to_escape.
func (p *Parser) parsePathSimilarToTail(scalarCtx scalarExprContext, agg AggKind, path *PathExpr, pos int, negated bool) (*Expr, error) {
	if agg != AggNone {
		return nil, p.errHere("SIMILAR TO does not apply to an aggregate result")
	}
	opPos := p.tok.pos
	regex, literal, err := p.parseSimilarToPattern(scalarCtx)
	if err != nil {
		return nil, err
	}
	if !literal {
		left := p.scalarFromColumn(ResultColumn{Path: path, Pos: pos})
		return p.buildRegexpLikePredicate(left, regex, false, negated, pos, opPos), nil
	}
	e := p.exprs.one()
	*e = Expr{
		Kind: ExprRegex, Negated: negated,
		Column: -1, Path: path, Value: regex.Value, Pos: pos,
	}
	return e, nil
}

func (p *Parser) parseRegexTail(scalarCtx scalarExprContext, left *ScalarExpr, pos int) (*Expr, error) {
	opKind := p.tok.kind
	opPos := p.tok.pos
	p.advance()
	pattern, err := p.parseScalarExpression(scalarCtx)
	if err != nil {
		return nil, err
	}
	insensitive := opKind == tokRegexIMatch || opKind == tokRegexNotIMatch
	negated := opKind == tokRegexNotMatch || opKind == tokRegexNotIMatch
	return p.buildRegexpLikePredicate(left, pattern, insensitive, negated, pos, opPos), nil
}

func (p *Parser) parseSimilarToTail(scalarCtx scalarExprContext, left *ScalarExpr, pos int, negated bool) (*Expr, error) {
	opPos := p.tok.pos
	regex, _, err := p.parseSimilarToPattern(scalarCtx)
	if err != nil {
		return nil, err
	}
	return p.buildRegexpLikePredicate(left, regex, false, negated, pos, opPos), nil
}

func (p *Parser) buildRegexpLikePredicate(
	left, pattern *ScalarExpr,
	insensitive, negated bool,
	pos, opPos int,
) *Expr {
	fn := p.newScalar(ScalarFunc, opPos)
	fn.Value = Operand{Kind: OperandString, Text: "regexp_like", Pos: opPos}
	fn.Whens = append(fn.Whens, ScalarWhen{Result: left, Pos: left.Pos})
	fn.Whens = append(fn.Whens, ScalarWhen{Result: pattern, Pos: pattern.Pos})
	if insensitive {
		flags := p.newScalar(ScalarLiteral, opPos)
		flags.Value = Operand{Kind: OperandString, Text: "i", Pos: opPos}
		fn.Whens = append(fn.Whens, ScalarWhen{Result: flags, Pos: opPos})
	}
	target := p.newScalar(ScalarLiteral, opPos)
	target.Value = Operand{Kind: OperandBool, Bool: !negated, Pos: opPos}
	node := p.exprs.one()
	*node = Expr{
		Kind:        ExprScalarCompare,
		Op:          OpEq,
		Column:      -1,
		ScalarLeft:  fn,
		ScalarRight: target,
		Pos:         pos,
	}
	return node
}

// parseMatchTail parses Path [NOT] ==> TINQL. The right side is a string
// literal or placeholder holding a TINQL query; the lowerer resolves it
// against the table's tin index for the path, exactly like LIKE resolves
// its pattern, so prepare-time shape checks and placeholder binding behave
// the same way.
func (p *Parser) parseMatchTail(
	agg AggKind, path *PathExpr, pos int, negated bool,
) (*Expr, error) {
	if agg != AggNone {
		return nil, p.errHere("==> does not apply to an aggregate result")
	}
	p.advance() // ==>
	value, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	if value.Kind != OperandString && value.Kind != OperandParam {
		return nil, p.errAt(value.Pos, "==> query must be a string literal or a placeholder")
	}
	e := p.exprs.one()
	*e = Expr{
		Kind: ExprMatch, Negated: negated,
		Column: -1, Path: path, Value: value, Pos: pos,
	}
	return e, nil
}

// parseIsTail parses IS [NOT] NULL/MISSING/TRUE/FALSE.
func (p *Parser) parseIsTail(ctx exprContext, agg AggKind, path *PathExpr, pos int) (*Expr, error) {
	negated := p.acceptKeyword(kwNot)
	kind := ExprIsNull
	switch {
	case p.acceptKeyword(kwDistinct):
		return p.parseDistinctTail(ctx, p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}), negated, pos)
	case p.acceptKeyword(kwNull):
	case tokenTextEqual(p.tok, "UNKNOWN"):
		p.advance()
	case p.acceptKeyword(kwMissing):
		kind = ExprIsMissing
	case p.atKeyword(kwTrue), p.atKeyword(kwFalse):
		truth := p.atKeyword(kwTrue)
		p.advance()
		return p.scalarBooleanTest(p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}), truth, negated, pos)
	default:
		return nil, p.errHere("expected NULL, MISSING, TRUE, or FALSE after IS")
	}
	e := p.exprs.one()
	*e = Expr{Kind: kind, Negated: negated, Agg: agg, Column: -1, Path: path, Pos: pos}
	return e, nil
}

// scalarBooleanTest lowers the total Boolean tests to existing lazy CASE
// control flow. A NULL WHEN is not selected, and CASE's Boolean input check
// rejects non-Boolean values rather than interpreting them as false.
func (p *Parser) scalarBooleanTest(left *ScalarExpr, truth, negated bool, pos int) (*Expr, error) {
	state := p.scalarState()
	state.caseItems++
	if state.caseItems > maxClauseItems {
		return nil, p.errfAt(pos, "a statement may hold at most %d CASE and Boolean test arms", maxClauseItems)
	}
	condition := p.exprs.one()
	*condition = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: left, Pos: pos}
	if !truth {
		child := condition
		condition = p.exprs.one()
		kids := p.kids.allocDirty(1)
		kids[0] = child
		*condition = Expr{Kind: ExprNot, Column: -1, Kids: kids, Pos: pos}
	}
	yes, no := p.newScalar(ScalarLiteral, pos), p.newScalar(ScalarLiteral, pos)
	yes.Value = Operand{Kind: OperandBool, Bool: true, Pos: pos}
	no.Value = Operand{Kind: OperandBool, Bool: false, Pos: pos}
	arms := state.whenRuns.allocDirty(1)
	arms[0] = ScalarWhen{Predicate: condition, Result: yes, Pos: pos}
	value := p.newScalar(ScalarCase, pos)
	value.Whens, value.Else = arms, no
	result := p.exprs.one()
	*result = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: value, Negated: negated, Pos: pos}
	return result, nil
}

// parseInTail parses the alternatives of IN, which the engine answers with a
// sorted membership rather than a chain of equalities.
func (p *Parser) parseInTail(
	ctx exprContext,
	agg AggKind,
	path *PathExpr,
	pos, operatorPos int,
	negated bool,
) (*Expr, error) {
	if err := p.expect(tokLParen, "'(' after IN"); err != nil {
		return nil, err
	}
	if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
		sub, err := p.parsePredicateSubquery(false)
		if err != nil {
			return nil, err
		}
		if ctx == ctxJoin {
			return nil, newFeatureNotSupportedError(
				p.lx.src, operatorPos, joinOnPredicateSubqueryUnsupported,
			)
		}
		e := p.exprs.one()
		*e = Expr{
			Kind: ExprIn, Negated: negated, Agg: agg, Column: -1,
			Path: path, Subquery: sub, Value: Operand{Pos: operatorPos}, Pos: pos,
		}
		return e, nil
	}
	if p.tok.kind == tokRParen {
		return nil, p.errHere("IN () has no alternatives; an empty membership matches nothing, so the statement is a mistake rather than a filter")
	}
	base := len(p.opScratch)
	defer func() { p.opScratch = p.opScratch[:base] }()
	for {
		if !p.atSimpleInOperand() {
			return p.parseInExprListTail(ctx, agg, path, pos, operatorPos, negated, p.opScratch[base:])
		}
		var value Operand
		if p.atKeyword(kwNull) {
			value = Operand{Kind: OperandNull, Pos: p.tok.pos}
			p.advance()
		} else {
			var err error
			value, err = p.parseOperand()
			if err != nil {
				return nil, err
			}
		}
		p.opScratch = append(p.opScratch, value)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return nil, err
	}
	values := p.opScratch[base:]
	list := p.ops.allocDirty(len(values))
	copy(list, values)
	e := p.exprs.one()
	*e = Expr{Kind: ExprIn, Negated: negated, Agg: agg, Column: -1, Path: path, List: list, Pos: pos}
	return e, nil
}

// atSimpleInOperand reports whether the current token starts a constant/param
// IN list element that belongs on the native ExprIn fast path (including typed
// constants like BOOL 'f' or TEXT 't'::BOOL and bare NULL so existing parse
// diagnostics remain intact). Column paths and computed expressions return
// false and lower through parseInExprListTail.
func (p *Parser) atSimpleInOperand() bool {
	if p.atKeyword(kwNull) {
		return true
	}
	if _, _, known := scalarTypedStringHead(p.tok); known {
		peek := p.lx
		next := peek.next()
		if next.kind == tokString || (equalFoldASCII(p.tok.text, "pg_catalog") && next.kind == tokDot) {
			return true
		}
		if equalFoldASCII(p.tok.text, "timestamp") && next.kind == tokIdent &&
			(equalFoldASCII(next.text, "with") || equalFoldASCII(next.text, "without")) {
			t := peek.next()
			z := peek.next()
			lit := peek.next()
			if t.kind == tokIdent && equalFoldASCII(t.text, "time") &&
				z.kind == tokIdent && equalFoldASCII(z.text, "zone") &&
				lit.kind == tokString {
				return true
			}
		}
		return false
	}
	switch p.tok.kind {
	case tokNumber, tokString, tokParam:
		peek := p.lx
		next := peek.next()
		return next.kind == tokComma || next.kind == tokRParen
	case tokIdent:
		if p.tok.kw == kwTrue || p.tok.kw == kwFalse {
			peek := p.lx
			next := peek.next()
			return next.kind == tokComma || next.kind == tokRParen
		}
		return false
	default:
		return false
	}
}

func (p *Parser) parseInExprListTail(
	ctx exprContext,
	agg AggKind,
	path *PathExpr,
	pos, operatorPos int,
	negated bool,
	prefix []Operand,
) (*Expr, error) {
	scalarCtx := scalarContextForPredicate(ctx)
	var leftScalar *ScalarExpr
	getLeftScalar := func() *ScalarExpr {
		if leftScalar == nil {
			leftScalar = p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos})
		}
		return leftScalar
	}
	base := len(p.kidStack)
	count := 0
	for _, op := range prefix {
		cmp := p.exprs.one()
		*cmp = Expr{Kind: ExprCompare, Op: OpEq, Agg: agg, Column: -1, Path: path, Value: op, Pos: pos}
		p.kidStack = append(p.kidStack, cmp)
		count++
	}
	for {
		item, err := p.parseScalarExpression(scalarCtx)
		if err != nil {
			p.kidStack = p.kidStack[:base]
			return nil, err
		}
		cmp := p.exprs.one()
		switch {
		case item.Kind == ScalarPath && agg == AggNone:
			*cmp = Expr{
				Kind:      ExprCompare,
				Op:        OpEq,
				Column:    -1,
				Path:      path,
				RightPath: item.Path,
				Value:     Operand{Pos: operatorPos},
				Pos:       pos,
			}
		case item.Kind == ScalarLiteral:
			*cmp = Expr{
				Kind:   ExprCompare,
				Op:     OpEq,
				Agg:    agg,
				Column: -1,
				Path:   path,
				Value:  item.Value,
				Pos:    pos,
			}
		default:
			*cmp = Expr{
				Kind:        ExprScalarCompare,
				Op:          OpEq,
				Column:      -1,
				ScalarLeft:  getLeftScalar(),
				ScalarRight: item,
				Pos:         pos,
			}
		}
		p.kidStack = append(p.kidStack, cmp)
		count++
		if count > maxClauseItems {
			p.kidStack = p.kidStack[:base]
			return nil, p.errfHere("an IN list may hold at most %d items", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after IN list"); err != nil {
		p.kidStack = p.kidStack[:base]
		return nil, err
	}
	var out *Expr
	if count == 1 {
		out = p.kidStack[base]
	} else {
		out = p.newBoolean(ExprOr, base, pos)
	}
	p.kidStack = p.kidStack[:base]
	if negated {
		kids := p.kids.allocDirty(1)
		kids[0] = out
		notNode := p.exprs.one()
		*notNode = Expr{Kind: ExprNot, Column: -1, Kids: kids, Pos: pos}
		return notNode, nil
	}
	return out, nil
}

// parsePredicateSubquery parses a nested predicate query with the complete
// current FROM scope visible for qualified outer references. Local range
// aliases are still resolved first by the child parser, so aliases and CTE
// references shadow outer names lexically. Only a proven capture is frozen
// into the AST; uncorrelated predicate subqueries retain a nil sidecar.
func (p *Parser) parsePredicateSubquery(exists bool) (*SelectStmt, error) {
	capture := p.beginPredicateCorrelation()
	sub, err := p.parseSubqueryScoped(exists, &capture.scope, capture)
	if err != nil {
		return nil, err
	}
	sub.Correlation = p.finishCorrelationCapture(capture, false, false)
	return sub, nil
}

func (p *Parser) beginPredicateCorrelation() *correlationCapture {
	state := p.correlationState()
	capture := state.captures.one()
	capture.owner = p
	capture.bindingBase = len(state.bindingScratch)
	capture.referenceBase = len(state.referenceScratch)
	capture.forwardBase = len(state.forward)
	capture.source = len(p.from)
	// parseSubqueryScoped rebases the child before this capture is frozen, so
	// use the query's position in the current parser source. An enclosing parse
	// will rebase the complete SelectStmt, including this sidecar, once more.
	capture.pos = p.tok.pos
	capture.scope = correlationRangeScope{
		parser: p,
		limit:  len(p.from),
		outer:  state.outerRanges,
	}
	return capture
}

// parseSubquery parses an independently scoped SELECT beginning at the current
// token and consumes the ')' belonging to its caller.
//
// A child Parser is intentional. A nested statement has its own FROM scope and
// its tree must remain live beside the outer tree; sharing the outer clause
// scratch would either overwrite the outer SELECT list or require copying the
// whole tree. Child parsers retain and refill their arenas, so after a warm-up
// the shape remains allocation-free.
func (p *Parser) parseSubquery(exists bool) (*SelectStmt, error) {
	return p.parseSubqueryScopedInternal(exists, nil, nil, false)
}

func (p *Parser) parseSubqueryAllowValues(exists bool) (*SelectStmt, error) {
	return p.parseSubqueryScopedInternal(exists, nil, nil, true)
}

// parseSubqueryScoped is the correlation-aware form shared by LATERAL derived
// relations and predicate subqueries. Ordinary derived tables pass nil scope.
func (p *Parser) parseSubqueryScoped(
	exists bool,
	outerRanges *correlationRangeScope,
	capture *correlationCapture,
) (*SelectStmt, error) {
	return p.parseSubqueryScopedInternal(exists, outerRanges, capture, false)
}

func (p *Parser) parseSubqueryScopedInternal(
	exists bool,
	outerRanges *correlationRangeScope,
	capture *correlationCapture,
	allowValues bool,
) (*SelectStmt, error) {
	start := p.tok.pos
	if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) && p.tok.kind != tokLParen &&
		(!allowValues || !p.atKeyword(kwValues)) {
		return nil, p.errHere("expected SELECT, WITH ... SELECT, or a parenthesized query expression in a subquery")
	}
	if p.nesting >= maxSubqueryDepth {
		return nil, p.errfAt(start,
			"subqueries nest deeper than %d levels", maxSubqueryDepth)
	}
	depth := 0
	end := -1
	for {
		switch p.tok.kind {
		case tokEOF:
			return nil, p.errHere("unterminated subquery: expected ')'")
		case tokError:
			return nil, p.errHere(p.tok.text)
		case tokLParen:
			depth++
		case tokRParen:
			if depth == 0 {
				end = p.tok.pos
			} else {
				depth--
			}
		}
		if end >= 0 {
			break
		}
		p.advance()
	}
	if p.nested == nil {
		p.nested = new(nestedParsers)
	}
	if p.nested.used == len(p.nested.parsers) {
		p.nested.parsers = append(p.nested.parsers, new(Parser))
	}
	child := p.nested.parsers[p.nested.used]
	p.nested.used++
	child.cancel = p.cancel
	child.binding = p.binding
	if p.deferResolve {
		// The enclosing SELECT-list subquery is parsed again once the outer
		// FROM is known; only that pass can bind outer references.
		child.binding = columnBinding{}
	}
	child.funcResolver = p.funcResolver
	child.hiddenMutationTable = p.hiddenMutationTable
	child.hiddenMutationAlias = p.hiddenMutationAlias
	sub := &child.sel
	if err := child.parseSelectText(
		sub, p.lx.src[start:end], &p.activeCTEs,
		outerRanges, capture, p.nesting+1, exists,
	); err != nil {
		return nil, p.rebaseSubqueryError(err, start)
	}
	if p.params+sub.Params > maxParams {
		return nil, p.errfAt(start, "a statement may hold at most %d placeholders", maxParams)
	}
	sub.ParamBase = p.params
	p.params += sub.Params
	shiftSelectPositions(sub, start)
	p.advance() // consume the caller's ')'
	return sub, nil
}

// parseDeferredSelectScalarSubquery parses a scalar subquery authored in a
// SELECT target list before the outer FROM clause has been parsed. Syntax and
// parameter ordinals are parsed immediately so lexical placeholder numbering
// stays exact across the whole statement, while path resolution and correlation
// capture are finalized inside resolveDeferredSelectSubqueries once outer FROM
// is populated.
func (p *Parser) parseDeferredSelectScalarSubquery(openPos int, exists bool) (*SelectStmt, error) {
	start := p.tok.pos
	if p.nesting >= maxSubqueryDepth {
		return nil, p.errfAt(start, "subqueries nest deeper than %d levels", maxSubqueryDepth)
	}
	depth := 0
	end := -1
	for {
		switch p.tok.kind {
		case tokEOF:
			return nil, p.errHere("unterminated subquery: expected ')'")
		case tokError:
			return nil, p.errHere(p.tok.text)
		case tokLParen:
			depth++
		case tokRParen:
			if depth == 0 {
				end = p.tok.pos
			} else {
				depth--
			}
		}
		if end >= 0 {
			break
		}
		p.advance()
	}
	if p.nested == nil {
		p.nested = new(nestedParsers)
	}
	if p.nested.used == len(p.nested.parsers) {
		p.nested.parsers = append(p.nested.parsers, new(Parser))
	}
	child := p.nested.parsers[p.nested.used]
	p.nested.used++
	child.cancel = p.cancel
	child.binding = p.binding
	child.hiddenMutationTable = p.hiddenMutationTable
	child.hiddenMutationAlias = p.hiddenMutationAlias
	sub := &child.sel
	child.deferResolve = true
	err := child.parseSelectText(
		sub, p.lx.src[start:end], &p.activeCTEs,
		nil, nil, p.nesting+1, false,
	)
	child.deferResolve = false
	if err != nil {
		return nil, p.rebaseSubqueryError(err, start)
	}
	if p.params+sub.Params > maxParams {
		return nil, p.errfAt(start, "a statement may hold at most %d placeholders", maxParams)
	}
	sub.ParamBase = p.params
	p.params += sub.Params
	p.nested.deferredSelect = append(p.nested.deferredSelect, deferredSelectSubquery{
		child:  child,
		sub:    sub,
		start:  start,
		end:    end,
		openAt: openPos,
		exists: exists,
	})
	p.advance() // consume ')'
	return sub, nil
}

func (p *Parser) validateScalarSubqueryColumns(sub *SelectStmt, openPos int) error {
	if sub == nil {
		return nil
	}
	if sub.Set != nil {
		if !sub.Set.ArityDeferred && len(sub.Set.Outputs) != 1 {
			return p.errAt(openPos, "subquery must return only one column")
		}
		return nil
	}
	if len(sub.Columns) != 1 {
		return p.errAt(openPos, "subquery must return only one column")
	}
	col := &sub.Columns[0]
	if col.Agg == AggNone && col.Scalar == nil && col.Window == nil &&
		col.Path != nil && len(col.Path.Segments) == 0 {
		return p.errAt(openPos, "subquery must return only one column")
	}
	return nil
}

func (p *Parser) resolveDeferredSelectSubqueries() error {
	if p.nested == nil || len(p.nested.deferredSelect) == 0 {
		return nil
	}
	for i := range p.nested.deferredSelect {
		ds := p.nested.deferredSelect[i]
		if ds.sub.Set == nil && (ds.child.nested == nil || ds.child.nested.used == 0) {
			capture := p.beginPredicateCorrelation()
			capture.pos = ds.start
			childState := ds.child.correlationState()
			childState.outerRanges = &capture.scope
			childState.capture = capture
			if err := ds.child.resolvePaths(); err != nil {
				return p.rebaseSubqueryError(err, ds.start)
			}
			if err := ds.child.validate(); err != nil {
				return p.rebaseSubqueryError(err, ds.start)
			}
			shiftSelectPositions(ds.sub, ds.start)
			ds.sub.Correlation = p.finishCorrelationCapture(capture, false, false)
		} else {
			// A set operation, like a nested subquery, resolves while it is
			// parsed, so the subquery is parsed again now that the outer FROM
			// scope is known; the first pass only fixed its syntax and
			// placeholder count.
			capture := p.beginPredicateCorrelation()
			capture.pos = ds.start
			paramBase, params := ds.sub.ParamBase, ds.sub.Params
			if err := ds.child.parseSelectText(
				ds.sub, p.lx.src[ds.start:ds.end], &p.activeCTEs,
				&capture.scope, capture, p.nesting+1, ds.exists,
			); err != nil {
				return p.rebaseSubqueryError(err, ds.start)
			}
			if ds.sub.Params != params {
				return p.errfAt(ds.start, "set subquery placeholder count changed on resolution")
			}
			ds.sub.ParamBase = paramBase
			shiftSelectPositions(ds.sub, ds.start)
			ds.sub.Correlation = p.finishCorrelationCapture(capture, false, false)
		}
		if ds.exists {
			continue
		}
		if err := p.validateScalarSubqueryColumns(ds.sub, ds.openAt); err != nil {
			return err
		}
	}
	return nil
}

// rebaseSubqueryError moves a child parser's source-relative position into the
// containing statement while preserving its semantic error class. In
// particular, a valid-but-unsupported construct inside a nested SELECT must
// remain a FeatureNotSupportedError so protocol adapters can still map it to
// SQLSTATE 0A000 without matching prose.
func (p *Parser) rebaseSubqueryError(err error, start int) error {
	var invalidTable *InvalidTableReferenceError
	if errors.As(err, &invalidTable) {
		return newInvalidTableReferenceError(
			p.lx.src, start+invalidTable.Pos,
			invalidTable.Table, invalidTable.Alias,
		)
	}
	// A child binder returns these unwrapped; a type switch keeps the
	// rejection path free of the allocations errors.As targets would cost.
	switch bound := err.(type) {
	case *UndefinedColumnError:
		rebased := *bound
		rebased.ParseError = parseErrorAt(p.lx.src, start+bound.Pos, bound.Msg)
		return &rebased
	case *MissingFromEntryError:
		return newMissingFromEntryError(p.lx.src, start+bound.Pos, bound.Table)
	case *AmbiguousColumnError:
		rebased := *bound
		rebased.ParseError = parseErrorAt(p.lx.src, start+bound.Pos, bound.Msg)
		return &rebased
	}
	var qualifiedTarget *QualifiedAssignmentTargetError
	if errors.As(err, &qualifiedTarget) {
		return newQualifiedAssignmentTargetError(
			p.lx.src, start+qualifiedTarget.Pos,
			qualifiedTarget.Table, qualifiedTarget.Qualifier,
		)
	}
	var duplicate *DuplicateCTEError
	if errors.As(err, &duplicate) {
		return newDuplicateCTEError(
			p.lx.src, start+duplicate.Pos, duplicate.Name,
			start+duplicate.FirstPos,
		)
	}
	var arity *CTEColumnAliasArityError
	if errors.As(err, &arity) {
		return newCTEColumnAliasArityError(
			p.lx.src, start+arity.Pos, arity.Name,
			arity.Aliases, arity.Outputs,
		)
	}
	var invalidText *InvalidTextRepresentationError
	if errors.As(err, &invalidText) {
		return newInvalidTextRepresentationError(
			p.lx.src, start+invalidText.Pos, invalidText.Target, invalidText.Msg,
		)
	}
	var cannotCoerce *CannotCoerceError
	if errors.As(err, &cannotCoerce) {
		return newCannotCoerceError(
			p.lx.src, start+cannotCoerce.Pos,
			cannotCoerce.Source, cannotCoerce.Target,
		)
	}
	var undefinedOperator *UndefinedOperatorError
	if errors.As(err, &undefinedOperator) {
		return newUndefinedOperatorError(
			p.lx.src, start+undefinedOperator.Pos,
			undefinedOperator.Left, undefinedOperator.Right,
		)
	}
	var unsupported *FeatureNotSupportedError
	if errors.As(err, &unsupported) {
		return newFeatureNotSupportedError(
			p.lx.src, start+unsupported.Pos, unsupported.Msg,
		)
	}
	var parse *ParseError
	if errors.As(err, &parse) {
		return newParseError(p.lx.src, start+parse.Pos, parse.Msg)
	}
	return err
}

func shiftSelectPositions(s *SelectStmt, delta int) {
	if s.Correlation != nil {
		s.Correlation.Pos += delta
		for i := range s.Correlation.Bindings {
			s.Correlation.Bindings[i].Pos += delta
		}
	}
	if s.With != nil {
		s.With.Pos += delta
		for i := range s.With.CTEs {
			s.With.CTEs[i].Pos += delta
			for j := range s.With.CTEs[i].ColumnPos {
				s.With.CTEs[i].ColumnPos[j] += delta
			}
			if s.With.CTEs[i].HintPos >= 0 {
				s.With.CTEs[i].HintPos += delta
			}
			shiftSelectPositions(s.With.CTEs[i].Query, delta)
		}
	}
	for i := range s.Windows {
		s.Windows[i].Pos += delta
		shiftWindowSpecPositions(&s.Windows[i].Spec, delta)
	}
	for i := range s.Columns {
		s.Columns[i].Pos += delta
		shiftPathPosition(s.Columns[i].Path, delta)
		shiftWindowPositions(s.Columns[i].Window, delta)
		shiftScalarPositions(s.Columns[i].Scalar, delta)
	}
	for i := range s.From {
		s.From[i].Pos += delta
		if s.From[i].Lateral != nil {
			s.From[i].Lateral.Pos += delta
			for binding := range s.From[i].Lateral.Bindings {
				s.From[i].Lateral.Bindings[binding].Pos += delta
			}
		}
		if s.From[i].Kind == RelationDerived && s.From[i].Query != nil {
			shiftSelectPositions(s.From[i].Query, delta)
		}
		if s.From[i].UnresolvedCTE.Kind != CTEReferenceNone {
			s.From[i].UnresolvedCTE.DefinitionPos += delta
		}
		if s.From[i].On != nil {
			s.From[i].On.Pos += delta
			for k := range s.From[i].On.Keys {
				s.From[i].On.Keys[k].Pos += delta
			}
			if s.From[i].On.Expr != nil {
				shiftExprPositions(s.From[i].On.Expr, delta)
			} else {
				for k := range s.From[i].On.Keys {
					shiftPathPosition(s.From[i].On.Keys[k].Left, delta)
					shiftPathPosition(s.From[i].On.Keys[k].Right, delta)
				}
			}
		}
	}
	shiftExprPositions(s.Where, delta)
	for _, path := range s.GroupBy {
		shiftPathPosition(path, delta)
	}
	shiftExprPositions(s.Having, delta)
	for i := range s.OrderBy {
		s.OrderBy[i].Pos += delta
		shiftPathPosition(s.OrderBy[i].Path, delta)
		shiftScalarPositions(s.OrderBy[i].Scalar, delta)
	}
	if s.Limit != nil {
		s.Limit.Pos += delta
	}
	if s.Offset != nil {
		s.Offset.Pos += delta
	}
	var mirroredFirst *SelectStmt
	if s.Set != nil {
		mirroredFirst = s.Set.First
	}
	shiftSetExpressionPositions(s.Set, delta, mirroredFirst)
}

func shiftWindowPositions(w *WindowExpr, delta int) {
	if w == nil {
		return
	}
	w.Pos += delta
	shiftPathPosition(w.Argument, delta)
	shiftScalarPositions(w.ArgumentScalar, delta)
	if w.HasOffset {
		w.Offset.Pos += delta
	}
	if w.HasBuckets {
		w.Buckets.Pos += delta
	}
	if w.HasNth {
		w.Nth.Pos += delta
	}
	if w.HasDefault {
		w.Default.Pos += delta
	}
	shiftWindowSpecPositions(&w.Spec, delta)
}

func shiftWindowSpecPositions(spec *WindowSpec, delta int) {
	if spec == nil {
		return
	}
	spec.Pos += delta
	if spec.Name != "" {
		spec.NamePos += delta
	}
	if len(spec.PartitionBy) != 0 {
		spec.PartitionPos += delta
	}
	if len(spec.OrderBy) != 0 {
		spec.OrderPos += delta
	}
	if !spec.PartitionInherited {
		for _, path := range spec.PartitionBy {
			shiftPathPosition(path, delta)
		}
		for _, sc := range spec.PartitionScalars {
			shiftScalarPositions(sc, delta)
		}
	}
	if !spec.OrderInherited {
		for i := range spec.OrderBy {
			spec.OrderBy[i].Pos += delta
			shiftPathPosition(spec.OrderBy[i].Path, delta)
			shiftScalarPositions(spec.OrderBy[i].Scalar, delta)
		}
	}
	if spec.Frame.Explicit {
		spec.Frame.Pos += delta
		if spec.Frame.ExclusionExplicit {
			spec.Frame.ExclusionPos += delta
		}
		spec.Frame.Start.Pos += delta
		if spec.Frame.Start.Kind == WindowPreceding ||
			spec.Frame.Start.Kind == WindowFollowing {
			spec.Frame.Start.Offset.Pos += delta
		}
		spec.Frame.End.Pos += delta
		if spec.Frame.End.Kind == WindowPreceding ||
			spec.Frame.End.Kind == WindowFollowing {
			spec.Frame.End.Offset.Pos += delta
		}
	}
}

func shiftPathPosition(path *PathExpr, delta int) {
	if path != nil {
		path.Pos += delta
	}
}

func shiftExprPositions(e *Expr, delta int) {
	if e == nil {
		return
	}
	e.Pos += delta
	shiftPathPosition(e.Path, delta)
	shiftPathPosition(e.RightPath, delta)
	shiftScalarPositions(e.ScalarLeft, delta)
	shiftScalarPositions(e.ScalarRight, delta)
	e.Value.Pos += delta
	for i := range e.List {
		e.List[i].Pos += delta
	}
	for _, kid := range e.Kids {
		shiftExprPositions(kid, delta)
	}
	if e.Subquery != nil {
		shiftSelectPositions(e.Subquery, delta)
	}
}

// parseBetweenBound keeps ordinary literals and parameters out of the scalar
// arena. A column, function or arithmetic expression can vary on every row.
func (p *Parser) parseBetweenBound(ctx scalarExprContext) (Operand, *ScalarExpr, error) {
	if p.tok.kind == tokNumber || p.tok.kind == tokString || p.tok.kind == tokParam ||
		p.atKeyword(kwTrue) || p.atKeyword(kwFalse) {
		v, err := p.parseOperand()
		if err != nil || !scalarContinues(p.tok) {
			return v, nil, err
		}
		head := p.newScalar(ScalarLiteral, v.Pos)
		head.Value = v
		x, err := p.continueScalarExpression(head, ctx)
		return Operand{}, x, err
	}
	x, err := p.parseScalarExpression(ctx)
	if err != nil {
		return Operand{}, nil, err
	}
	if v, ok := directTypedConstantOperand(x); ok {
		return v, nil, nil
	}
	return Operand{}, x, nil
}

// Keep two constant bounds together for native range scans. A computed
// bound uses the same three-valued comparison pair as a computed left side.
func (p *Parser) parseBetweenTail(ctx scalarExprContext, agg AggKind, path *PathExpr, pos int, negated bool) (*Expr, error) {
	lo, low, err := p.parseBetweenBound(ctx)
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwAnd, "AND between the bounds of BETWEEN"); err != nil {
		return nil, err
	}
	hi, high, err := p.parseBetweenBound(ctx)
	if err != nil {
		return nil, err
	}
	if low != nil || high != nil {
		if low == nil {
			low = p.newScalar(ScalarLiteral, lo.Pos)
			low.Value = lo
		}
		if high == nil {
			high = p.newScalar(ScalarLiteral, hi.Pos)
			high.Value = hi
		}
		left := p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos})
		return p.scalarBetween(left, low, high, pos, negated), nil
	}
	list := p.ops.allocDirty(2)
	list[0], list[1] = lo, hi
	e := p.exprs.one()
	*e = Expr{Kind: ExprBetween, Negated: negated, Agg: agg, Column: -1, Path: path, List: list, Pos: pos}
	return e, nil
}

func (p *Parser) parseScalarInTail(
	scalarCtx scalarExprContext,
	left *ScalarExpr,
	pos int,
	negated bool,
) (*Expr, error) {
	if err := p.expect(tokLParen, "'(' after IN"); err != nil {
		return nil, err
	}
	if p.tok.kind == tokRParen {
		return nil, p.errHere("IN () has no alternatives; an empty membership matches nothing, so the statement is a mistake rather than a filter")
	}
	base := len(p.kidStack)
	count := 0
	for {
		item, err := p.parseScalarExpression(scalarCtx)
		if err != nil {
			p.kidStack = p.kidStack[:base]
			return nil, err
		}
		cmp := p.exprs.one()
		*cmp = Expr{Kind: ExprScalarCompare, Op: OpEq, Column: -1, ScalarLeft: left, ScalarRight: item, Pos: pos}
		p.kidStack = append(p.kidStack, cmp)
		count++
		if count > maxClauseItems {
			p.kidStack = p.kidStack[:base]
			return nil, p.errfHere("an IN list may hold at most %d items", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after IN list"); err != nil {
		p.kidStack = p.kidStack[:base]
		return nil, err
	}
	var out *Expr
	if count == 1 {
		out = p.kidStack[base]
	} else {
		out = p.newBoolean(ExprOr, base, pos)
	}
	p.kidStack = p.kidStack[:base]
	if negated {
		kids := p.kids.allocDirty(1)
		kids[0] = out
		notNode := p.exprs.one()
		*notNode = Expr{Kind: ExprNot, Column: -1, Kids: kids, Pos: pos}
		return notNode, nil
	}
	return out, nil
}

func (p *Parser) parseScalarBetweenTail(
	scalarCtx scalarExprContext,
	left *ScalarExpr,
	pos int,
	negated bool,
) (*Expr, error) {
	lo, err := p.parseScalarExpression(scalarCtx)
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwAnd, "AND between the bounds of BETWEEN"); err != nil {
		return nil, err
	}
	hi, err := p.parseScalarExpression(scalarCtx)
	if err != nil {
		return nil, err
	}
	return p.scalarBetween(left, lo, hi, pos, negated), nil
}

func (p *Parser) scalarBetween(left, lo, hi *ScalarExpr, pos int, negated bool) *Expr {
	ge := p.exprs.one()
	*ge = Expr{Kind: ExprScalarCompare, Op: OpGe, Column: -1, ScalarLeft: left, ScalarRight: lo, Pos: pos}
	le := p.exprs.one()
	*le = Expr{Kind: ExprScalarCompare, Op: OpLe, Column: -1, ScalarLeft: left, ScalarRight: hi, Pos: pos}
	kids := p.kids.allocDirty(2)
	kids[0], kids[1] = ge, le
	out := p.exprs.one()
	*out = Expr{Kind: ExprAnd, Column: -1, Kids: kids, Pos: pos}
	if negated {
		notKids := p.kids.allocDirty(1)
		notKids[0] = out
		notNode := p.exprs.one()
		*notNode = Expr{Kind: ExprNot, Column: -1, Kids: notKids, Pos: pos}
		return notNode
	}
	return out
}

// parseContainsTail parses '@>' and its right-hand operand.
// It accepts PostgreSQL single-quoted JSON literals ('{"a":1}' with optional
// ::json/::jsonb cast), DATERANGE containment ('[2020-01-01,2021-01-01)'::daterange
// and DATE '2018-06-15'), ARRAY[...] constant containment literals, '?'
// placeholders, and the dialect's unquoted raw JSON literal form ({"a":1}).
func (p *Parser) parseContainsTail(agg AggKind, path *PathExpr, pos int) (*Expr, error) {
	if agg != AggNone {
		return nil, p.errHere("containment does not apply to an aggregate, whose result is a number")
	}
	opPos := p.tok.pos
	// The current token is '@>', so the lexer's position sits right after '@>'.
	i := p.lx.pos
	for i < len(p.lx.src) && isJSONSpace(p.lx.src[i]) {
		i++
	}
	// PostgreSQL ARRAY[...] literal containment: col @> ARRAY['a', 'b'] (with
	// optional ::text[] / ::jsonb cast). Constant arrays lower directly to a
	// canonical JSON array needle so they share the exact indexed @> path; arrays
	// containing '?' placeholders preserve their operand list for bind-time JSON
	// assembly.
	if i+5 <= len(p.lx.src) && equalFoldASCII(p.lx.src[i:i+5], "ARRAY") &&
		(i+5 == len(p.lx.src) || !isIdentPart(p.lx.src[i+5])) {
		p.advance() // ARRAY
		arrPos := p.tok.pos
		p.advance() // '['
		if err := p.expect(tokLBracket, "'[' after ARRAY"); err != nil {
			return nil, err
		}
		start := len(p.opScratch)
		hasParam := false
		if p.tok.kind != tokRBracket {
			for {
				v, err := p.parseOperand()
				if err != nil {
					p.opScratch = p.opScratch[:start]
					return nil, err
				}
				v, err = p.consumeOptionalArrayElementCast(v)
				if err != nil {
					p.opScratch = p.opScratch[:start]
					return nil, err
				}
				if v.Kind == OperandParam {
					hasParam = true
				}
				p.opScratch = append(p.opScratch, v)
				if len(p.opScratch)-start > maxClauseItems {
					p.opScratch = p.opScratch[:start]
					return nil, p.errfHere("an ARRAY[...] literal may hold at most %d items", maxClauseItems)
				}
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
		}
		if err := p.expect(tokRBracket, "']' after ARRAY[...]"); err != nil {
			p.opScratch = p.opScratch[:start]
			return nil, err
		}
		if err := p.consumeOptionalArrayTypeCast(); err != nil {
			p.opScratch = p.opScratch[:start]
			return nil, err
		}
		elems := p.opScratch[start:]
		if hasParam {
			list := p.ops.allocDirty(len(elems))
			copy(list, elems)
			p.opScratch = p.opScratch[:start]
			e := p.exprs.one()
			*e = Expr{Kind: ExprContains, Column: -1, Path: path, List: list, Pos: pos}
			return e, nil
		}
		buf := p.tmp[:0]
		buf = append(buf, '[')
		for idx, el := range elems {
			if idx > 0 {
				buf = append(buf, ',')
			}
			buf = appendOperandJSON(buf, el)
		}
		buf = append(buf, ']')
		p.tmp = buf
		p.opScratch = p.opScratch[:start]
		e := p.exprs.one()
		*e = Expr{
			Kind: ExprContains, Column: -1, Path: path, Pos: pos,
			Value: Operand{Kind: OperandJSON, Text: p.intern(buf), Pos: arrPos},
		}
		return e, nil
	}
	if i < len(p.lx.src) && (p.lx.src[i] == '\'' || p.lx.src[i] == '?') {
		p.advance() // lex the SQL string literal or '?' placeholder
		var val Operand
		switch p.tok.kind {
		case tokString:
			val = Operand{Kind: OperandJSON, Text: p.internToken(p.tok), Pos: p.tok.pos}
			p.advance()
		case tokParam:
			if p.params >= maxParams {
				return nil, p.errfHere("a statement may hold at most %d placeholders", maxParams)
			}
			ordinal := p.params
			p.params++
			val = Operand{Kind: OperandParam, Ordinal: ordinal, Pos: p.tok.pos}
			p.advance()
		case tokError:
			return nil, p.errAt(p.tok.pos, p.tok.text)
		default:
			return nil, p.errHere("expected a JSON document after '@>'")
		}
		cast, err := p.consumeOptionalContainsTypecast()
		if err != nil {
			return nil, err
		}
		if cast != containsCastJSON {
			rhsVal := val
			if rhsVal.Kind == OperandJSON {
				rhsVal.Kind = OperandString
			}
			fnName := "daterange_contains_range"
			if cast == containsCastDate {
				// range @> element: '2020-01-01'::date and $1::date spell the
				// same operand as DATE '2020-01-01'.
				fnName = "daterange_contains_date"
			}
			return p.buildDateRangeContainsPredicate(fnName, path, rhsVal, pos, opPos), nil
		}
		e := p.exprs.one()
		*e = Expr{
			Kind: ExprContains, Column: -1, Path: path, Pos: pos,
			Value: val,
		}
		return e, nil
	}
	if i < len(p.lx.src) && (p.lx.src[i] == 'D' || p.lx.src[i] == 'd') {
		peek := p.lx
		t1 := peek.next()
		t2 := peek.next()
		if t1.kind == tokIdent && equalFoldASCII(t1.text, "DATE") && t2.kind == tokString {
			p.advance() // DATE
			p.advance() // 'YYYY-MM-DD'
			dateVal := Operand{Kind: OperandString, Text: p.internToken(p.tok), Pos: p.tok.pos}
			p.advance()
			return p.buildDateRangeContainsPredicate("daterange_contains_date", path, dateVal, pos, opPos), nil
		}
	}
	if i < len(p.lx.src) && (p.lx.src[i] == 'A' || p.lx.src[i] == 'a') {
		peek := p.lx
		t1 := peek.next()
		t2 := peek.next()
		if t1.kind == tokIdent && equalFoldASCII(t1.text, "ARRAY") && t2.kind == tokLBracket {
			p.advance() // ARRAY
			arrPos := p.tok.pos
			p.advance() // '['
			p.advance() // first element or ']'
			start := len(p.opScratch)
			if p.tok.kind != tokRBracket {
				for {
					v, err := p.parseArrayElementOperand()
					if err != nil {
						p.opScratch = p.opScratch[:start]
						return nil, err
					}
					if v.Kind == OperandParam {
						p.opScratch = p.opScratch[:start]
						return nil, newFeatureNotSupportedError(p.lx.src, v.Pos, "parameterized ARRAY[...] operands after '@>' are not supported")
					}
					p.opScratch = append(p.opScratch, v)
					if len(p.opScratch)-start > maxClauseItems {
						p.opScratch = p.opScratch[:start]
						return nil, p.errfHere("an ARRAY literal may hold at most %d items", maxClauseItems)
					}
					if p.tok.kind != tokComma {
						break
					}
					p.advance()
				}
			}
			if err := p.expect(tokRBracket, "']' after ARRAY[...]"); err != nil {
				p.opScratch = p.opScratch[:start]
				return nil, err
			}
			if err := p.consumeOptionalArrayCast(); err != nil {
				p.opScratch = p.opScratch[:start]
				return nil, err
			}
			jsonArray := p.encodeOperandsAsJSONArray(p.opScratch[start:])
			p.opScratch = p.opScratch[:start]
			e := p.exprs.one()
			*e = Expr{
				Kind: ExprContains, Column: -1, Path: path, Pos: pos,
				Value: Operand{Kind: OperandJSON, Text: jsonArray, Pos: arrPos},
			}
			return e, nil
		}
	}
	// Unquoted raw JSON document: read straight from source rather than
	// reassembling from SQL tokens, preserving exact-decimal spelling.
	text, needleStart, end, err := p.scanJSONValue(p.lx.pos)
	if err != nil {
		return nil, err
	}
	p.lx.pos = end
	p.advance()
	e := p.exprs.one()
	*e = Expr{
		Kind: ExprContains, Column: -1, Path: path, Pos: pos,
		Value: Operand{Kind: OperandJSON, Text: p.internString(text), Pos: needleStart},
	}
	return e, nil
}

func (p *Parser) buildDateRangeContainsPredicate(fnName string, path *PathExpr, rhs Operand, pos, opPos int) *Expr {
	fn := p.newScalar(ScalarFunc, opPos)
	fn.Value = Operand{Kind: OperandString, Text: fnName, Pos: opPos}
	left := p.scalarFromColumn(ResultColumn{Path: path, Pos: pos})
	right := p.newScalar(ScalarLiteral, rhs.Pos)
	right.Value = rhs
	arms := p.scalarState().whenRuns.allocDirty(2)
	arms[0] = ScalarWhen{Result: left, Pos: left.Pos}
	arms[1] = ScalarWhen{Result: right, Pos: right.Pos}
	fn.Whens = arms
	node := p.exprs.one()
	*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: fn, Pos: pos}
	return node
}

func (p *Parser) encodeOperandsAsJSONArray(ops []Operand) string {
	p.tmp = append(p.tmp[:0], '[')
	for i, op := range ops {
		if i > 0 {
			p.tmp = append(p.tmp, ',')
		}
		switch op.Kind {
		case OperandString:
			p.tmp = appendJSONQuotedString(p.tmp, op.Text)
		case OperandNumber, OperandJSON:
			p.tmp = append(p.tmp, op.Text...)
		case OperandBool:
			if op.Bool {
				p.tmp = append(p.tmp, "true"...)
			} else {
				p.tmp = append(p.tmp, "false"...)
			}
		default:
			p.tmp = append(p.tmp, "null"...)
		}
	}
	p.tmp = append(p.tmp, ']')
	return p.internString(string(p.tmp))
}

func appendJSONQuotedString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"', '\\':
			dst = append(dst, '\\', c)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			if c < 0x20 {
				const hex = "0123456789abcdef"
				dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			} else {
				dst = append(dst, c)
			}
		}
	}
	return append(dst, '"')
}

// containsCast is the type a '@>' operand was cast to.
type containsCast uint8

const (
	// containsCastJSON is no cast, or a cast to JSON or JSONB.
	containsCastJSON containsCast = iota
	containsCastDateRange
	containsCastDate
)

// consumeOptionalContainsTypecast consumes optional ::json, ::jsonb,
// ::daterange, or ::date casts (with optional pg_catalog. qualification)
// following a '@>' operand and reports the last one.
func (p *Parser) consumeOptionalContainsTypecast() (containsCast, error) {
	cast := containsCastJSON
	for p.tok.kind == tokDoubleColon {
		p.advance() // '::'
		if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog") {
			p.advance()
			if err := p.expect(tokDot, "'.' after pg_catalog"); err != nil {
				return cast, err
			}
		}
		if p.tok.kind != tokIdent {
			return cast, p.errHere("expected JSON, JSONB, DATERANGE, or DATE type name after '::'")
		}
		switch {
		case equalFoldASCII(p.tok.text, "daterange"):
			cast = containsCastDateRange
		case equalFoldASCII(p.tok.text, "date"):
			cast = containsCastDate
		default:
			target, ok := scalarCastTargetOf(p.tok.text)
			if !ok || target != ScalarCastJSON {
				return cast, p.errfHere("containment '@>' operand cast must be JSON, JSONB, DATERANGE, or DATE, not %q", p.tok.text)
			}
			cast = containsCastJSON
		}
		p.advance()
	}
	return cast, nil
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

// parseOperand parses a comparison right-hand side: a literal or a placeholder.
//
// NULL is rejected rather than accepted as a literal, and the reason is the
// deepest semantic difference between this dialect and SQL. In SQL `x = NULL`
// is UNKNOWN, never true, so writing it is always a mistake; in the engine a
// null cell satisfies no comparison at all, so the same expression is always
// false. Both readings make the expression useless, and both make IS NULL the
// thing the author meant, so refusing it costs nothing and removes the one
// spelling whose meaning would depend on which of the two semantics a reader
// had in mind.
func (p *Parser) parseOperand() (Operand, error) {
	pos := p.tok.pos
	if target, supported, known := scalarTypedStringHead(p.tok); known {
		head := p.tok
		p.advance()
		p.consumeTypedHeadTimestampQualifier(&head)
		if p.tok.kind != tokString && head.kind == tokIdent &&
			equalFoldASCII(head.text, "pg_catalog") && p.tok.kind == tokDot {
			path, err := p.continuePath(head, false)
			if err != nil {
				return Operand{}, err
			}
			if err := p.rejectQualifiedTypedStringPath(head, path); err != nil {
				return Operand{}, err
			}
			return Operand{}, p.errHere("expected a scalar comparison operand")
		}
		return p.parseTypedOperandAfterHead(head, target, supported)
	}
	switch p.tok.kind {
	case tokNumber:
		text := p.internString(p.tok.text)
		p.advance()
		return Operand{Kind: OperandNumber, Text: text, Pos: pos}, nil
	case tokString:
		text := p.internToken(p.tok)
		p.advance()
		return Operand{Kind: OperandString, Text: text, Pos: pos}, nil
	case tokParam:
		if p.params >= maxParams {
			return Operand{}, p.errfHere("a statement may hold at most %d placeholders", maxParams)
		}
		ordinal := p.params
		p.params++
		p.advance()
		return Operand{Kind: OperandParam, Ordinal: ordinal, Pos: pos}, nil
	case tokIdent:
		switch p.tok.kw {
		case kwTrue:
			p.advance()
			return Operand{Kind: OperandBool, Bool: true, Pos: pos}, nil
		case kwFalse:
			p.advance()
			return Operand{Kind: OperandBool, Pos: pos}, nil
		case kwNull:
			return Operand{}, p.errHere("NULL is not a comparison operand: no value compares equal to it; write `IS NULL` or `IS NOT NULL`")
		}
		return Operand{}, p.errHere("expected a literal or '?': the right side of a comparison is a constant, because the engine compares a stored value against one")
	case tokQuotedIdent:
		return Operand{}, p.errHere("a double-quoted name is an identifier, not a string; string literals use single quotes")
	}
	return Operand{}, p.errHere("expected a literal or '?'")
}

// parseTypedOperandAfterHead retains legacy operand lanes (IN, BETWEEN, and
// DML VALUES) when a BOOL/TEXT cast chain has a final native literal. Chains
// that require a row-time scalar conversion are refused explicitly instead of
// leaving a trailing :: token to degrade into a syntax error.
func (p *Parser) parseTypedOperandAfterHead(
	head token, target ScalarCastTarget, supported bool,
) (Operand, error) {
	value, err := p.parseTypedStringAfterHead(head, target, supported)
	if err != nil || p.tok.kind != tokDoubleColon {
		return value, err
	}
	castPos := p.tok.pos
	expr := p.newTypedStringCast(head, target, value)
	expr, err = p.parseScalarTypecasts(expr, scalarWhere)
	if err != nil {
		return Operand{}, err
	}
	if folded, ok := directTypedConstantOperand(expr); ok {
		return folded, nil
	}
	return Operand{}, newFeatureNotSupportedError(
		p.lx.src, castPos,
		"this typed-constant cast chain needs scalar evaluation in an operand-only clause; use it in a SELECT expression or direct comparison",
	)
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

func appendOperandJSON(dst []byte, op Operand) []byte {
	switch op.Kind {
	case OperandString:
		return appendJSONQuoted(dst, op.Text)
	case OperandNumber:
		return append(dst, op.Text...)
	case OperandBool:
		if op.Bool {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case OperandNull:
		return append(dst, "null"...)
	case OperandJSON:
		return append(dst, op.Text...)
	default:
		return append(dst, "null"...)
	}
}

func appendJSONQuoted(dst []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			if c < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
			} else {
				dst = append(dst, c)
			}
		}
	}
	return append(dst, '"')
}
