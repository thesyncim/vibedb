package sql

import (
	"strconv"
	"strings"
)

// scalarExprContext records where a computed value is authored. Aggregates
// are legal in SELECT, HAVING, and ORDER BY after grouping, but not in WHERE,
// ON, or UPDATE SET, whose expressions run over one input row at a time.
type scalarExprContext uint8

const (
	scalarSelect scalarExprContext = iota
	scalarWhere
	scalarHaving
	scalarJoin
	scalarOrder
	scalarUpdate
)

func (c scalarExprContext) clause() string {
	switch c {
	case scalarWhere:
		return "WHERE"
	case scalarHaving:
		return "HAVING"
	case scalarJoin:
		return "ON"
	case scalarOrder:
		return "ORDER BY"
	case scalarUpdate:
		return "UPDATE SET"
	default:
		return "SELECT"
	}
}

type scalarParserState struct {
	nodes       chunkArena[ScalarExpr]
	whenRuns    chunkArena[ScalarWhen]
	whenScratch []ScalarWhen
	depth       int
	caseItems   int
	caseTruth   int
	selectTruth int
	arguments   []*ScalarExpr
	sized       bool
}

func (s *scalarParserState) reset() {
	if !s.sized {
		s.nodes.first = 16
		s.whenRuns.first = 8
		s.sized = true
	}
	s.nodes.rewind()
	s.whenRuns.rewind()
	s.whenScratch = s.whenScratch[:0]
	s.depth = 0
	s.caseItems = 0
	s.caseTruth = 0
	s.selectTruth = 0
	clear(s.arguments)
	s.arguments = s.arguments[:0]
}

func (p *Parser) scalarState() *scalarParserState {
	if p.scalar == nil {
		p.scalar = new(scalarParserState)
		p.scalar.reset()
	}
	return p.scalar
}

func (p *Parser) newScalar(kind ScalarExprKind, pos int) *ScalarExpr {
	node := p.scalarState().nodes.one()
	*node = ScalarExpr{Kind: kind, Pos: pos}
	return node
}

func (p *Parser) newScalarPredicate(pred *Expr, pos int) *ScalarExpr {
	node := p.newScalar(ScalarPredicate, pos)
	arms := p.scalarState().whenRuns.allocDirty(1)
	arms[0] = ScalarWhen{Predicate: pred, Pos: pos}
	node.Whens = arms
	return node
}

// parseScalarExists parses EXISTS (subquery) as a boolean scalar: TRUE when
// the subquery yields a row, otherwise FALSE (never NULL). It is a
// ScalarSubquery whose holder is the ExprExists predicate.
func (p *Parser) parseScalarExists(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	p.advance() // EXISTS
	openPos := p.tok.pos
	p.advance() // '('
	if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) {
		return nil, p.errHere("expected SELECT after EXISTS (")
	}
	if ctx == scalarUpdate || ctx == scalarJoin {
		return nil, newFeatureNotSupportedError(p.lx.src, pos,
			"EXISTS (SELECT ...) is not supported in "+ctx.clause())
	}
	var sub *SelectStmt
	var err error
	if ctx == scalarSelect || p.inSelectList {
		sub, err = p.parseDeferredSelectScalarSubquery(openPos, true)
	} else {
		sub, err = p.parsePredicateSubquery(true)
	}
	if err != nil {
		return nil, err
	}
	node := p.newScalarSubquery(sub, pos)
	node.Whens[0].Predicate.Kind = ExprExists
	return node, nil
}

// IsExists reports whether a ScalarSubquery node is EXISTS (subquery).
func (e *ScalarExpr) IsExists() bool {
	return e != nil && e.Kind == ScalarSubquery && len(e.Whens) != 0 &&
		e.Whens[0].Predicate != nil && e.Whens[0].Predicate.Kind == ExprExists
}

func (p *Parser) newScalarSubquery(sub *SelectStmt, pos int) *ScalarExpr {
	node := p.newScalar(ScalarSubquery, pos)
	holder := p.exprs.one()
	*holder = Expr{Kind: ExprConstant, Column: -1, Subquery: sub, Pos: pos}
	arms := p.scalarState().whenRuns.allocDirty(1)
	arms[0] = ScalarWhen{Predicate: holder, Pos: pos}
	node.Whens = arms
	return node
}

func (p *Parser) inSelectTruth() bool {
	return p.scalar != nil && p.scalar.selectTruth != 0
}

func (p *Parser) atBooleanTruthTerminator() bool {
	return (p.inCaseTruth() && caseTruthTerminator(p.tok)) ||
		(p.inSelectTruth() && selectTruthTerminator(p.tok))
}

func (p *Parser) booleanContinues() bool {
	switch p.tok.kind {
	case tokEq, tokNe, tokLt, tokLe, tokGt, tokGe, tokContains, tokOverlaps, tokTSMatch, tokParam, tokJSONAnyKey, tokJSONAllKeys,
		tokRegexMatch, tokRegexIMatch, tokRegexNotMatch, tokRegexNotIMatch:
		return true
	case tokIdent:
		switch p.tok.kw {
		case kwAnd, kwOr, kwIs, kwIn, kwBetween, kwNot, kwLike, kwIlike, kwSimilar:
			// PostgreSQL allows these keywords as BareColLabel when they end a
			// SELECT item (e.g. `SELECT 1 and`). They continue a boolean
			// expression only when followed by another expression token rather
			// than a SELECT-item or clause boundary.
			peek := p.lx
			next := peek.next()
			return !selectAliasFollows(next)
		}
	}
	return false
}

func selectAliasFollows(tok token) bool {
	switch tok.kind {
	case tokEOF, tokSemicolon, tokComma, tokRParen:
		return true
	case tokIdent:
		switch tok.kw {
		case kwFrom, kwWhere, kwGroup, kwHaving, kwOrder, kwLimit, kwOffset,
			kwUnion, kwIntersect, kwExcept, kwWindow, kwReturning, kwInto:
			return true
		}
	}
	return false
}

func selectTruthTerminator(tok token) bool {
	switch tok.kind {
	case tokEOF, tokSemicolon, tokComma, tokRParen, tokQuotedIdent:
		return true
	case tokIdent:
		switch tok.kw {
		case kwIs, kwNot, kwIn, kwBetween, kwLike, kwIlike, kwSimilar:
			return false
		default:
			return true
		}
	default:
		return false
	}
}

func (p *Parser) parseSelectPredicate() (*ScalarExpr, error) {
	pos := p.tok.pos
	state := p.scalarState()
	state.selectTruth++
	pred, err := p.parseExpr(ctxWhere)
	state.selectTruth--
	if err != nil {
		return nil, err
	}
	return p.newScalarPredicate(pred, pos), nil
}

func (p *Parser) continueScalarPredicate(expr *ScalarExpr) (*ScalarExpr, error) {
	if expr.Kind == ScalarPath && expr.Path != nil {
		return p.continueSelectPredicate(ResultColumn{Path: expr.Path, Pos: expr.Pos}, nil)
	}
	return p.continueSelectPredicate(ResultColumn{Pos: expr.Pos}, expr)
}

func (p *Parser) continueSelectPredicate(
	leftCol ResultColumn,
	leftScalar *ScalarExpr,
) (*ScalarExpr, error) {
	pos := leftCol.Pos
	if leftScalar != nil {
		pos = leftScalar.Pos
	}
	state := p.scalarState()
	state.selectTruth++

	var first *Expr
	var err error
	if p.atKeyword(kwAnd) || p.atKeyword(kwOr) {
		if leftScalar != nil && leftScalar.Kind == ScalarPredicate && leftScalar.Predicate() != nil {
			first = leftScalar.Predicate()
		} else if leftScalar != nil && leftScalar.Kind == ScalarLiteral && leftScalar.Value.Kind == OperandBool {
			node := p.exprs.one()
			*node = Expr{Kind: ExprConstant, Column: -1, Value: leftScalar.Value, Pos: pos}
			first = node
		} else {
			if leftScalar == nil {
				leftScalar = p.scalarFromColumn(leftCol)
			}
			first = p.newScalarTruth(leftScalar, false, pos)
		}
	} else if leftScalar == nil {
		first, err = p.parseLeafTail(ctxWhere, leftCol.Agg, leftCol.Path, pos)
	} else {
		first, err = p.parseScalarCondition(ctxWhere, leftScalar, pos)
	}
	if err != nil {
		state.selectTruth--
		return nil, err
	}
	pred, err := p.finishParenBoolExpr(ctxWhere, first)
	state.selectTruth--
	if err != nil {
		return nil, err
	}
	if pred.Kind == ExprScalarTruth && !pred.Negated && pred.ScalarLeft.Kind == ScalarFunc {
		return pred.ScalarLeft, nil // an operator that is spelled as its function
	}
	return p.newScalarPredicate(pred, pos), nil
}

func scalarStarts(tok token) bool {
	switch tok.kind {
	case tokNumber, tokString, tokParam, tokLParen, tokPlus, tokMinus:
		return true
	case tokIdent:
		if _, ok := conditionalScalarOp(tok); ok {
			return true
		}
		if _, ok := builtinScalarFuncName(tok); ok {
			return true
		}
		return tok.kw == kwTrue || tok.kw == kwFalse || tok.kw == kwNull ||
			tok.kw == kwCase || tok.kw == kwCast || tokenTextEqual(tok, "ARRAY")
	default:
		return false
	}
}

func isJSONScalarExpr(e *ScalarExpr) bool {
	if e == nil {
		return false
	}
	if e.Kind == ScalarCast && e.Cast == ScalarCastJSON {
		return true
	}
	if e.Kind == ScalarFunc {
		switch e.Value.Text {
		case "json_extract_path", "jsonb_extract_path",
			"to_json", "to_jsonb",
			"json_build_object", "jsonb_build_object",
			"json_build_array", "jsonb_build_array",
			"json_set", "jsonb_set",
			"json_strip_nulls", "jsonb_strip_nulls":
			return true
		}
	}
	return false
}

func scalarContinues(tok token) bool {
	switch tok.kind {
	case tokPlus, tokMinus, tokStar, tokSlash, tokPercent, tokConcat, tokDoubleColon, tokJSONArrow, tokJSONText,
		tokVecCosineDist, tokVecL2Dist, tokVecInnerProduct, tokLBracket, tokLShift, tokRShift:
		return true
	case tokNumber:
		// The legacy lexer keeps a directly adjacent negative sign in a JSON
		// number token. After a completed left operand, "a-1" is therefore
		// subtraction; the parser peels the sign without changing literal
		// handling in the many non-expression clauses that accept -1.
		return len(tok.text) > 1 && tok.text[0] == '-'
	default:
		return false
	}
}

func (p *Parser) scalarFromColumn(col ResultColumn) *ScalarExpr {
	if col.Agg != AggNone {
		return p.newAggregateCall(col.Agg, col.Pos, col.Path, nil, col.AggDistinct, col.AggSeparator, col.AggOrder, col.AggFilter)
	}
	node := p.newScalar(ScalarPath, col.Pos)
	node.Path = col.Path
	return node
}

// newAggregateCall builds the scalar form of one aggregate call, the shape
// PostgreSQL plans as an Agg over a projection of its inputs. A plain-path
// argument stays in Path; any other argument expression is Left and is
// evaluated per input row before the reduction. FILTER is Right, wrapped as a
// predicate node. Walkers that descend Left and Right therefore see every
// input reference of the call.
func (p *Parser) newAggregateCall(
	agg AggKind,
	pos int,
	path *PathExpr,
	arg *ScalarExpr,
	distinct bool,
	sep string,
	order []WindowOrderTerm,
	filter *Expr,
) *ScalarExpr {
	node := p.newScalar(ScalarAggregate, pos)
	node.Agg, node.Path, node.Left = agg, path, arg
	node.TypedConstant = distinct
	if sep != "" {
		node.Value = Operand{Kind: OperandString, Text: sep, Pos: pos}
	}
	if len(order) > 0 {
		node.Whens = p.encodeAggOrderWhens(order)
	}
	if filter != nil {
		node.Right = p.newScalarPredicate(filter, filter.Pos)
	}
	return node
}

// parseAggregateFilter parses an optional FILTER (WHERE ...) clause after an
// aggregate call's argument list.
func (p *Parser) parseAggregateFilter() (*Expr, error) {
	if !tokenTextEqual(p.tok, "FILTER") {
		return nil, nil
	}
	p.advance() // FILTER
	if err := p.expect(tokLParen, "'(' after FILTER"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwWhere, "WHERE inside FILTER (...)"); err != nil {
		return nil, err
	}
	filter, err := p.parseExpr(ctxWhere)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after FILTER (WHERE ...)"); err != nil {
		return nil, err
	}
	return filter, nil
}

func (p *Parser) encodeAggOrderWhens(order []WindowOrderTerm) []ScalarWhen {
	if len(order) == 0 {
		return nil
	}
	whens := p.scalarState().whenRuns.allocDirty(len(order))
	for i, term := range order {
		matchExpr := term.Scalar
		if matchExpr == nil && term.Path != nil {
			matchExpr = p.newScalar(ScalarPath, term.Path.Pos)
			matchExpr.Path = term.Path
		}
		var dirTag string
		switch {
		case term.Desc && term.Nulls == WindowNullsFirst:
			dirTag = "DF"
		case term.Desc && term.Nulls == WindowNullsLast:
			dirTag = "DL"
		case term.Desc:
			dirTag = "D"
		case term.Nulls == WindowNullsFirst:
			dirTag = "AF"
		case term.Nulls == WindowNullsLast:
			dirTag = "AL"
		}
		var resExpr *ScalarExpr
		if dirTag != "" {
			resExpr = p.newScalar(ScalarLiteral, term.Pos)
			resExpr.Value = Operand{Kind: OperandString, Text: dirTag, Pos: term.Pos}
		}
		whens[i] = ScalarWhen{Match: matchExpr, Result: resExpr, Pos: term.Pos}
	}
	return whens
}

func (p *Parser) parseScalarExpression(ctx scalarExprContext) (*ScalarExpr, error) {
	return p.parseScalarBinary(nil, 1, ctx)
}

func (p *Parser) continueScalarExpression(
	left *ScalarExpr,
	ctx scalarExprContext,
) (*ScalarExpr, error) {
	return p.parseScalarBinary(left, 1, ctx)
}

// parseScalarBinary is precedence climbing over the fixed SQL scalar ladder:
// concatenation, addition/subtraction, multiplication/division/modulo.
func (p *Parser) parseScalarBinary(
	left *ScalarExpr,
	minimum int,
	ctx scalarExprContext,
) (*ScalarExpr, error) {
	var err error
	if left == nil {
		left, err = p.parseScalarUnary(ctx)
	} else {
		left, err = p.parseScalarTypecasts(left, ctx)
	}
	if err != nil {
		return nil, err
	}
	for {
		if p.tok.kind == tokJSONText || p.tok.kind == tokJSONArrow {
			isText := p.tok.kind == tokJSONText
			if isText && left.Kind == ScalarPath && left.Path != nil {
				pos := p.tok.pos
				p.advance()
				seg, err := p.parseJSONAccessor()
				if err != nil {
					return nil, err
				}
				path := left.Path
				if len(path.Segments) >= 2 {
					for i := len(p.pending) - 1; i >= 0; i-- {
						entry := &p.pending[i]
						if entry.path == path {
							if entry.nestedPos == 0 {
								entry.nestedPos = pos + 1
							}
							break
						}
					}
				}
				segments := p.segs.allocDirty(len(path.Segments) + 1)
				copy(segments, path.Segments)
				segments[len(path.Segments)] = seg
				path.Segments, path.JSONStep = segments, false
				node := p.newScalar(ScalarCast, pos)
				node.Cast, node.Left, node.TargetPos = ScalarCastText, left, pos
				left = node
				continue
			}
			if !isJSONScalarExpr(left) {
				if isText {
					return nil, newFeatureNotSupportedError(p.lx.src, p.tok.pos,
						"JSON ->> requires a stored JSON path; text extraction must end the accessor chain")
				}
				return nil, newFeatureNotSupportedError(p.lx.src, p.tok.pos,
					"JSON -> requires a stored JSON path or json/jsonb expression")
			}
			pos := p.tok.pos
			p.advance()
			seg, err := p.parseJSONAccessor()
			if err != nil {
				return nil, err
			}
			keyText := seg.Key
			if seg.IsIndex {
				keyText = strconv.Itoa(seg.Index)
			}
			keyNode := p.newScalar(ScalarLiteral, pos)
			keyNode.Value = Operand{Kind: OperandString, Text: keyText, Pos: pos}
			fnName := "jsonb_extract_path"
			if isText {
				fnName = "jsonb_extract_path_text"
			}
			node := p.newScalar(ScalarFunc, pos)
			node.Value = Operand{Kind: OperandString, Text: fnName, Pos: pos}
			args := p.scalarState().whenRuns.allocDirty(2)
			args[0] = ScalarWhen{Result: left, Pos: left.Pos}
			args[1] = ScalarWhen{Result: keyNode, Pos: pos}
			node.Whens = args
			left = node
			continue
		}
		op, precedence, pos, embedded := scalarBinaryToken(p.tok)
		if precedence < minimum {
			return left, nil
		}
		if embedded {
			// Re-expose the positive numeric body as the right primary. It still
			// aliases the source only until parseOperand interns it below.
			p.tok.text = p.tok.text[1:]
			p.tok.pos++
		} else {
			p.advance()
		}
		right, parseErr := p.parseScalarBinary(nil, precedence+1, ctx)
		if parseErr != nil {
			return nil, parseErr
		}
		node := p.newScalar(ScalarBinary, pos)
		node.Op, node.Left, node.Right = op, left, right
		left = node
	}
}

func scalarBinaryToken(tok token) (ScalarOp, int, int, bool) {
	switch tok.kind {
	case tokConcat:
		return ScalarConcat, 1, tok.pos, false
	case tokLShift:
		return ScalarShiftLeft, 1, tok.pos, false
	case tokRShift:
		return ScalarShiftRight, 1, tok.pos, false
	case tokVecCosineDist:
		return ScalarVecCosineDist, 1, tok.pos, false
	case tokVecL2Dist:
		return ScalarVecL2Dist, 1, tok.pos, false
	case tokVecInnerProduct:
		return ScalarVecInnerProduct, 1, tok.pos, false
	case tokPlus:
		return ScalarAdd, 2, tok.pos, false
	case tokMinus:
		return ScalarSubtract, 2, tok.pos, false
	case tokStar:
		return ScalarMultiply, 3, tok.pos, false
	case tokSlash:
		return ScalarDivide, 3, tok.pos, false
	case tokPercent:
		return ScalarModulo, 3, tok.pos, false
	case tokNumber:
		if len(tok.text) > 1 && tok.text[0] == '-' {
			return ScalarSubtract, 2, tok.pos, true
		}
	}
	return 0, 0, tok.pos, false
}

func (p *Parser) parseScalarUnary(ctx scalarExprContext) (*ScalarExpr, error) {
	state := p.scalarState()
	if state.depth >= maxExprDepth {
		return nil, p.errHere("a scalar expression may nest at most 64 levels")
	}
	state.depth++
	defer func() { state.depth-- }()
	if p.tok.kind != tokPlus && p.tok.kind != tokMinus {
		left, err := p.parseScalarPrimary(ctx)
		if err != nil {
			return nil, err
		}
		return p.parseScalarTypecasts(left, ctx)
	}
	pos, op := p.tok.pos, ScalarPositive
	if p.tok.kind == tokMinus {
		op = ScalarNegative
	}
	p.advance()
	child, err := p.parseScalarUnary(ctx)
	if err != nil {
		return nil, err
	}
	node := p.newScalar(ScalarUnary, pos)
	node.Op, node.Left = op, child
	return node, nil
}

func (p *Parser) parseScalarPrimary(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	if op, ok := conditionalScalarOp(p.tok); ok {
		return p.parseConditionalScalar(op, ctx)
	}
	if p.atGroupingFunc() {
		return p.parseGroupingFunc(ctx)
	}
	if fnName, ok := p.resolveScalarFuncName(p.tok); ok {
		return p.parseBuiltinScalarFunc(fnName, ctx)
	}
	if p.atPGCatalogScalarFunc() {
		head := p.tok
		p.advance()
		if node, matched, err := p.tryPGCatalogScalarFunc(head, ctx); matched {
			return node, err
		}
	}
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "ARRAY") {
		head := p.tok
		p.advance()
		if p.tok.kind == tokLBracket {
			p.advance() // '['
			state := p.scalarState()
			base := len(state.whenScratch)
			if p.tok.kind != tokRBracket {
				for {
					elem, err := p.parseScalarExpression(ctx)
					if err != nil {
						state.whenScratch = state.whenScratch[:base]
						return nil, err
					}
					state.whenScratch = append(state.whenScratch, ScalarWhen{Result: elem, Pos: elem.Pos})
					if len(state.whenScratch)-base > maxClauseItems {
						state.whenScratch = state.whenScratch[:base]
						return nil, p.errfHere("an ARRAY[...] literal may hold at most %d items", maxClauseItems)
					}
					if p.tok.kind != tokComma {
						break
					}
					p.advance()
				}
			}
			if err := p.expect(tokRBracket, "']' after ARRAY[...] elements"); err != nil {
				state.whenScratch = state.whenScratch[:base]
				return nil, err
			}
			node := p.newScalar(ScalarFunc, head.pos)
			node.Value = Operand{Kind: OperandString, Text: "jsonb_build_array", Type: SQLTypeArray, Pos: head.pos}
			if n := len(state.whenScratch) - base; n > 0 {
				args := state.whenRuns.allocDirty(n)
				copy(args, state.whenScratch[base:])
				node.Whens = args
			}
			state.whenScratch = state.whenScratch[:base]
			return node, nil
		}
		path, err := p.continuePath(head, ctx == scalarSelect)
		return p.newScalarPath(ctx, pos, path, err)
	}
	if target, supported, known := scalarTypedStringHead(p.tok); known {
		head := p.tok
		p.advance()
		if node, matched, err := p.tryPGCatalogScalarFunc(head, ctx); matched {
			return node, err
		}
		p.consumeTypedHeadTimestampQualifier(&head)
		if p.tok.kind == tokString {
			value, err := p.parseTypedStringAfterHead(head, target, supported)
			if err != nil {
				return nil, err
			}
			return p.newTypedStringCast(head, target, value), nil
		}
		if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
			return nil, err
		}
		path, err := p.continuePath(head, ctx == scalarSelect)
		if err != nil {
			return nil, p.normalizeUpdateScalarPrimaryError(ctx, pos, err)
		}
		if err := p.rejectQualifiedTypedStringPath(head, path); err != nil {
			return nil, err
		}
		return p.newScalarPath(ctx, pos, path, nil)
	}
	if p.atKeyword(kwExists) {
		if peek := p.lx; peek.next().kind == tokLParen {
			return p.parseScalarExists(ctx)
		}
	}
	switch {
	case p.tok.kind == tokLParen:
		openPos := p.tok.pos
		p.advance()
		if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
			if ctx == scalarUpdate {
				if _, err := p.parsePredicateSubquery(false); err != nil {
					return nil, err
				}
				return nil, newFeatureNotSupportedError(
					p.lx.src, openPos,
					"scalar subqueries are not supported in UPDATE SET; compute the value before the mutation",
				)
			}
			if ctx == scalarSelect || p.inSelectList {
				sub, err := p.parseDeferredSelectScalarSubquery(openPos, false)
				if err != nil {
					return nil, err
				}
				return p.newScalarSubquery(sub, openPos), nil
			}
			sub, err := p.parsePredicateSubquery(false)
			if err != nil {
				return nil, err
			}
			if err := p.validateScalarSubqueryColumns(sub, openPos); err != nil {
				return nil, err
			}
			return p.newScalarSubquery(sub, openPos), nil
		}
		if ctx == scalarUpdate && scalarQueryExpressionStarts(p.tok) {
			return nil, newFeatureNotSupportedError(
				p.lx.src, openPos,
				"scalar subqueries are not supported in UPDATE SET; compute the value before the mutation",
			)
		}
		if ctx != scalarUpdate && p.atKeyword(kwNot) {
			expr, err := p.parseSelectPredicate()
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRParen, "')' after scalar expression"); err != nil {
				return nil, err
			}
			return expr, nil
		}
		expr, err := p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
		if ctx != scalarUpdate && p.booleanContinues() {
			if expr, err = p.continueScalarPredicate(expr); err != nil {
				return nil, err
			}
		}
		if err := p.expect(tokRParen, "')' after scalar expression"); err != nil {
			return nil, err
		}
		return expr, nil
	case p.atKeyword(kwNull):
		p.advance()
		return p.newScalar(ScalarNull, pos), nil
	case p.atKeyword(kwCase):
		return p.parseScalarCase(ctx)
	case p.atKeyword(kwCast):
		return p.parseScalarCast(ctx)
	case p.tok.kind == tokNumber, p.tok.kind == tokString,
		p.tok.kind == tokParam, p.atKeyword(kwTrue), p.atKeyword(kwFalse):
		value, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		node := p.newScalar(ScalarLiteral, pos)
		node.Value = value
		return node, nil
	}

	if node, head, state, err := p.tryScore(ctx); err != nil || state != scoreNothing {
		if err != nil {
			return nil, err
		}
		if state == scoreCall {
			return node, nil
		}
		path, err := p.continuePath(head, false)
		return p.newScalarPath(ctx, pos, path, err)
	}
	switch agg, head, state := p.tryAggregate(); state {
	case aggCall:
		if ctx == scalarWhere || ctx == scalarJoin || ctx == scalarUpdate {
			return nil, newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"an aggregate is not allowed in "+ctx.clause()+" because the expression is evaluated once per input row",
			)
		}
		path, argScalar, distinctPos, aggSep, aggOrder, err := p.parseAggregateArgsAllowDistinct(agg)
		if err != nil {
			return nil, err
		}
		filter, err := p.parseAggregateFilter()
		if err != nil {
			return nil, err
		}
		node := p.newAggregateCall(agg, head.pos, path, argScalar, distinctPos >= 0, aggSep, aggOrder, filter)
		return node, nil
	case aggHeadOnly:
		path, err := p.continuePath(head, false)
		return p.newScalarPath(ctx, pos, path, err)
	default:
		path, err := p.parsePath(false)
		return p.newScalarPath(ctx, pos, path, err)
	}
}

func (p *Parser) newScalarPath(ctx scalarExprContext, pos int, path *PathExpr, err error) (*ScalarExpr, error) {
	if err != nil {
		return nil, p.normalizeUpdateScalarPrimaryError(ctx, pos, err)
	}
	node := p.newScalar(ScalarPath, path.Pos)
	node.Path = path
	return node, nil
}

func scalarQueryExpressionStarts(tok token) bool {
	return tok.kind == tokIdent && (tok.kw == kwSelect || tok.kw == kwWith ||
		tok.kw == kwValues || tok.kw == kwTable)
}

func (p *Parser) normalizeUpdateScalarPrimaryError(
	ctx scalarExprContext,
	pos int,
	err error,
) error {
	if ctx != scalarUpdate {
		return err
	}
	parse, ok := err.(*ParseError)
	if !ok || !strings.Contains(parse.Msg, "is not a supported function") {
		return err
	}
	return newFeatureNotSupportedError(p.lx.src, pos, parse.Msg)
}

// normalizeUpdateScalarError preserves ordinary syntax failures while turning
// a syntactically valid scalar-function call into the typed unsupported class
// used by protocol adapters. Function calls are diagnosed by parsePath after
// consuming their complete name, including calls nested inside CASE truth
// predicates where the scalar context is intentionally translated to WHERE.
func (p *Parser) normalizeUpdateScalarError(err error) error {
	parse, ok := err.(*ParseError)
	if !ok || !strings.Contains(parse.Msg, "is not a supported function") {
		return err
	}
	return newFeatureNotSupportedError(p.lx.src, parse.Pos, parse.Msg)
}

func (p *Parser) validateUpdateScalarExpression(expr *ScalarExpr) error {
	return p.validateMutationScalar(expr, false)
}

func (p *Parser) validateUpdatePredicateExpression(expr *Expr) error {
	return p.validateMutationPredicate(expr, false)
}

func (p *Parser) validateMutationScalar(expr *ScalarExpr, insertValues bool) error {
	if expr == nil {
		return nil
	}
	if insertValues {
		switch expr.Kind {
		case ScalarPath:
			return p.errAt(expr.Pos, "column references are not allowed in INSERT VALUES")
		case ScalarAggregate:
			return p.errAt(expr.Pos, "aggregate functions are not allowed in INSERT VALUES")
		case ScalarScore:
			return p.errAt(expr.Pos, "SCORE() is not allowed in INSERT VALUES")
		}
	} else if expr.Kind == ScalarAggregate {
		return newFeatureNotSupportedError(p.lx.src, expr.Pos, "an aggregate is not allowed in UPDATE SET because the expression is evaluated once per input row")
	}
	if err := p.validateMutationScalar(expr.Left, insertValues); err != nil {
		return err
	}
	if err := p.validateMutationScalar(expr.Right, insertValues); err != nil {
		return err
	}
	for i := range expr.Whens {
		if err := p.validateMutationPredicate(expr.Whens[i].Predicate, insertValues); err != nil {
			return err
		}
		if err := p.validateMutationScalar(expr.Whens[i].Match, insertValues); err != nil {
			return err
		}
		if err := p.validateMutationScalar(expr.Whens[i].Result, insertValues); err != nil {
			return err
		}
	}
	return p.validateMutationScalar(expr.Else, insertValues)
}

func (p *Parser) validateMutationPredicate(expr *Expr, insertValues bool) error {
	if expr == nil {
		return nil
	}
	if expr.Subquery != nil {
		msg := "subqueries are not supported in UPDATE SET expressions; compute the value before the mutation"
		if insertValues {
			msg = "subqueries are not supported in INSERT VALUES; compute the value before the mutation"
		}
		return newFeatureNotSupportedError(p.lx.src, expr.Pos, msg)
	}
	if expr.Agg != AggNone {
		if insertValues {
			return p.errAt(expr.Pos, "aggregate functions are not allowed in INSERT VALUES")
		}
		return newFeatureNotSupportedError(p.lx.src, expr.Pos, "an aggregate is not allowed in UPDATE SET because the expression is evaluated once per input row")
	}
	if insertValues && (expr.Path != nil || expr.RightPath != nil) {
		return p.errAt(expr.Pos, "column references are not allowed in INSERT VALUES")
	}
	if err := p.validateMutationScalar(expr.ScalarLeft, insertValues); err != nil {
		return err
	}
	if err := p.validateMutationScalar(expr.ScalarRight, insertValues); err != nil {
		return err
	}
	for _, child := range expr.Kids {
		if err := p.validateMutationPredicate(child, insertValues); err != nil {
			return err
		}
	}
	return nil
}

func equalFoldASCII(left, right string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range len(left) {
		a, b := left[i], right[i]
		if a == b {
			continue
		}
		al := a | 0x20
		if al != b|0x20 || al < 'a' || al > 'z' {
			return false
		}
	}
	return true
}

func (e *ScalarExpr) shiftPositions(delta int) {
	if e == nil {
		return
	}
	e.Pos += delta
	e.Path.shiftPosition(delta)
	if e.Kind == ScalarLiteral {
		e.Value.Pos += delta
	}
	if e.Kind == ScalarCast {
		e.TargetPos += delta
	}
	e.Left.shiftPositions(delta)
	e.Right.shiftPositions(delta)
	e.Else.shiftPositions(delta)
	for i := range e.Whens {
		e.Whens[i].Pos += delta
		e.Whens[i].Predicate.shiftPositions(delta)
		e.Whens[i].Match.shiftPositions(delta)
		e.Whens[i].Result.shiftPositions(delta)
	}
}
