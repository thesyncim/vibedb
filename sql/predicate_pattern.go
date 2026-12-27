package sql

import "unicode/utf8"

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
			rewritten, err := p.parseLikeEscapeClause(value.Kind == OperandString, value.Text, "LIKE ... ESCAPE with a parameterized pattern is not supported")
			if err != nil {
				return nil, err
			}
			value.Text = rewritten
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
		isStatic := pattern.Kind == ScalarLiteral && pattern.Value.Kind == OperandString
		rewritten, err := p.parseLikeEscapeClause(isStatic, pattern.Value.Text, "LIKE ... ESCAPE with a dynamic pattern is not supported")
		if err != nil {
			return nil, err
		}
		pattern.Value.Text = rewritten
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

func (p *Parser) parseLikeEscapeClause(isStatic bool, pattern, dynamicMsg string) (string, error) {
	p.advance() // ESCAPE
	escOp, err := p.parseOperand()
	if err != nil {
		return "", err
	}
	if escOp.Kind != OperandString || utf8.RuneCountInString(escOp.Text) > 1 {
		return "", p.errAt(escOp.Pos, "ESCAPE string must be empty or one character")
	}
	if !isStatic {
		return "", p.errAt(escOp.Pos, dynamicMsg)
	}
	return rewriteLikeEscapeToBackslash(pattern, escOp.Text), nil
}

func isRegexOp(k tokenKind) bool {
	return k == tokRegexMatch || k == tokRegexIMatch || k == tokRegexNotMatch || k == tokRegexNotIMatch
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
	n := 2
	if insensitive {
		n = 3
	}
	args := p.scalarState().whenRuns.allocDirty(n)
	args[0] = ScalarWhen{Result: left, Pos: left.Pos}
	args[1] = ScalarWhen{Result: pattern, Pos: pattern.Pos}
	if insensitive {
		flags := p.newScalar(ScalarLiteral, opPos)
		flags.Value = Operand{Kind: OperandString, Text: "i", Pos: opPos}
		args[2] = ScalarWhen{Result: flags, Pos: opPos}
	}
	fn.Whens = args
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
