package sql

import (
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/pginput"
)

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

func isArrayQuantifierToken(tok token) bool {
	return tok.kind == tokIdent && (tokenTextEqual(tok, "ANY") || tokenTextEqual(tok, "SOME") || tokenTextEqual(tok, "ALL"))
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

// consumeArrayCastType parses one trailing `::[pg_catalog.]type [mod] [[]]*`
// cast clause and returns the normalized base type name and source position.
func (p *Parser) consumeArrayCastType() (typeName string, castPos int, err error) {
	p.advance() // '::'
	if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog") {
		p.advance()
		if err := p.expect(tokDot, "'.' after pg_catalog in cast"); err != nil {
			return "", 0, err
		}
	}
	if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
		return "", 0, p.errHere("expected type name after '::'")
	}
	typeName = p.tok.text
	castPos = p.tok.pos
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
			return "", 0, err
		}
	}
	// Optional array brackets: text[], int[].
	for p.tok.kind == tokLBracket {
		p.advance()
		if err := p.expect(tokRBracket, "']' after '[' in array type cast"); err != nil {
			return "", 0, err
		}
	}
	return typeName, castPos, nil
}

// consumeOptionalArrayElementCast consumes an optional PostgreSQL `::type` cast
// on a constant or placeholder element inside ARRAY[...] (e.g. 'em_vigor'::text
// as emitted by pg_dump CHECK constraints).
func (p *Parser) consumeOptionalArrayElementCast(v Operand) (Operand, error) {
	for p.tok.kind == tokDoubleColon {
		typeName, castPos, err := p.consumeArrayCastType()
		if err != nil {
			return Operand{}, err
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
		if _, _, err := p.consumeArrayCastType(); err != nil {
			return err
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
		var itemBuf [8]*ScalarExpr
		items := itemBuf[:0]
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
		// parseCurrentSchemasList returns at most two entries.
		var itemBuf [2]*ScalarExpr
		items := itemBuf[:len(list)]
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
		var scalarItemBuf [8]*ScalarExpr
		scalarItems := scalarItemBuf[:0]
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
		condition = p.wrapNegated(condition, pos, true)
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
	node := p.exprs.one()
	*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: fn, Pos: pos}
	return node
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
