package sql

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
	if p.tok.kind == closeKind {
		return nil, p.errHere("cannot determine type of empty array")
	}
	start := len(p.opScratch)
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

func (p *Parser) parseScalarBinaryTruthTail(ctx exprContext, left *ScalarExpr, pos int, op ScalarOp) (*Expr, error) {
	opPos := p.tok.pos
	p.advance()
	right, err := p.parseScalarExpression(scalarContextForPredicate(ctx))
	if err != nil {
		return nil, err
	}
	cmp := p.newScalar(ScalarBinary, opPos)
	cmp.Op, cmp.Left, cmp.Right = op, left, right
	return p.newScalarTruth(cmp, false, pos), nil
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
	condition := p.newScalarTruth(left, false, pos)
	if !truth {
		condition = p.wrapNegated(condition, pos, true)
	}
	yes, no := p.newScalar(ScalarLiteral, pos), p.newScalar(ScalarLiteral, pos)
	yes.Value = Operand{Kind: OperandBool, Bool: true, Pos: pos}
	no.Value = Operand{Kind: OperandBool, Bool: false, Pos: pos}
	arms := state.whenRuns.allocDirty(1)
	arms[0] = ScalarWhen{Predicate: condition, Result: yes, Pos: pos}
	value := p.newScalar(ScalarCase, pos)
	value.Whens, value.Else = arms, no
	return p.newScalarTruth(value, negated, pos), nil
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
	for {
		if !p.atSimpleInOperand() {
			e, err := p.parseInExprListTail(ctx, agg, path, pos, operatorPos, negated, p.opScratch[base:])
			p.opScratch = p.opScratch[:base]
			return e, err
		}
		var value Operand
		if p.atKeyword(kwNull) {
			value = Operand{Kind: OperandNull, Pos: p.tok.pos}
			p.advance()
		} else {
			var err error
			value, err = p.parseOperand()
			if err != nil {
				p.opScratch = p.opScratch[:base]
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
		p.opScratch = p.opScratch[:base]
		return nil, err
	}
	values := p.opScratch[base:]
	list := p.ops.allocDirty(len(values))
	copy(list, values)
	p.opScratch = p.opScratch[:base]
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
	return p.wrapNegated(out, pos, negated), nil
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
	if v, ok := x.directTypedConstantOperand(); ok {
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
	// Parentheses around a plain bound change nothing.
	if low != nil && low.Kind == ScalarLiteral && low.Value.Type == SQLTypeUnknown {
		lo, low = low.Value, nil
	}
	if high != nil && high.Kind == ScalarLiteral && high.Value.Type == SQLTypeUnknown {
		hi, high = high.Value, nil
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
	return p.wrapNegated(out, pos, negated), nil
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
	return p.wrapNegated(out, pos, negated)
}

func (p *Parser) wrapNegated(expr *Expr, pos int, negated bool) *Expr {
	if !negated {
		return expr
	}
	kids := p.kids.allocDirty(1)
	kids[0] = expr
	notNode := p.exprs.one()
	*notNode = Expr{Kind: ExprNot, Column: -1, Kids: kids, Pos: pos}
	return notNode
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
	isNull := i+4 <= len(p.lx.src) && equalFoldASCII(p.lx.src[i:i+4], "NULL") &&
		(i+4 == len(p.lx.src) || !isIdentPart(p.lx.src[i+4]))
	if i < len(p.lx.src) && (p.lx.src[i] == '\'' || p.lx.src[i] == '?' || isNull) {
		p.advance() // lex the SQL string literal, '?' placeholder or NULL
		var val Operand
		switch p.tok.kind {
		case tokIdent:
			val = Operand{Kind: OperandNull, Pos: p.tok.pos}
			p.advance()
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
	return p.newScalarTruth(fn, false, pos)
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
