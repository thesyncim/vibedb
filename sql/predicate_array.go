package sql

import "github.com/thesyncim/vibedb/internal/pginput"

func isArrayQuantifierToken(tok token) bool {
	return tok.kind == tokIdent && (tokenTextEqual(tok, "ANY") || tokenTextEqual(tok, "SOME") || tokenTextEqual(tok, "ALL"))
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

// Keep a path or aggregate in its native form until a computed right
// side requires a scalar comparison.
type arrayQuantifier struct {
	scalar *ScalarExpr
	path   *PathExpr
	pos    int
	agg    AggKind
	op     CmpOp
	all    bool
}

func (q arrayQuantifier) scalarLeft(p *Parser) *ScalarExpr {
	if q.scalar != nil {
		return q.scalar
	}
	return p.scalarFromColumn(ResultColumn{Agg: q.agg, Path: q.path, Pos: q.pos})
}

// combineQuantItems receives either simple operands or computed scalars.
// An empty ALL is true and an empty ANY or SOME is false.
func (p *Parser) combineQuantItems(q arrayQuantifier, list []Operand, items []*ScalarExpr) *Expr {
	n := len(list) + len(items)
	if n == 0 {
		e := p.exprs.one()
		*e = Expr{Kind: ExprConstant, Column: -1, Value: Operand{Kind: OperandBool, Bool: q.all, Pos: q.pos}, Pos: q.pos}
		return e
	}
	if len(list) > 0 && ((!q.all && q.op == OpEq) || (q.all && q.op == OpNe)) {
		e := p.exprs.one()
		*e = Expr{Kind: ExprIn, Negated: q.all, Agg: q.agg, Column: -1, Path: q.path, List: list, Pos: q.pos}
		return e
	}
	var kids []*Expr
	if n > 1 {
		kids = p.kids.allocDirty(n)
	}
	for i := range n {
		cmp := p.exprs.one()
		if len(items) > 0 {
			*cmp = Expr{Kind: ExprScalarCompare, Op: q.op, Column: -1, ScalarLeft: q.scalar, ScalarRight: items[i], Pos: q.pos}
		} else {
			*cmp = Expr{Kind: ExprCompare, Op: q.op, Agg: q.agg, Column: -1, Path: q.path, Value: list[i], Pos: q.pos}
		}
		if n == 1 {
			return cmp
		}
		kids[i] = cmp
	}
	kind := ExprOr
	if q.all {
		kind = ExprAnd
	}
	e := p.exprs.one()
	*e = Expr{Kind: kind, Column: -1, Kids: kids, Pos: q.pos}
	return e
}

func (p *Parser) scalarFromOperand(v Operand) *ScalarExpr {
	sc := p.newScalar(ScalarLiteral, v.Pos)
	if v.Kind == OperandNull {
		sc.Kind = ScalarNull
	} else {
		sc.Value = v
	}
	return sc
}

func (p *Parser) parseArrayQuantLiteralRHS() (*ScalarExpr, error) {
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
	return p.scalarFromOperand(v), nil
}

func (p *Parser) newArrayQuantExpr(q arrayQuantifier) *Expr {
	e := p.exprs.one()
	*e = Expr{Kind: ExprArrayQuant, Op: q.op, Insensitive: q.all, Column: -1, Pos: q.pos}
	return e
}

func (p *Parser) parseArrayQuantTail(ctx scalarExprContext, q arrayQuantifier, opPos int) (*Expr, error) {
	q.all = tokenTextEqual(p.tok, "ALL")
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
		return p.parseQuantArrayItems(ctx, q)
	}
	if p.tok.kind == tokIdent && (equalFoldASCII(p.tok.text, "current_schemas") || equalFoldASCII(p.tok.text, "pg_catalog")) {
		list, err := p.parseCurrentSchemasList(opPos)
		if err != nil {
			return nil, err
		}
		if q.scalar == nil {
			return p.combineQuantItems(q, list, nil), nil
		}
		// current_schemas returns at most two entries.
		var items [2]*ScalarExpr
		for i, v := range list {
			items[i] = p.scalarFromOperand(v)
		}
		return p.combineQuantItems(q, nil, items[:len(list)]), nil
	}
	if p.tok.kind == tokParam || p.tok.kind == tokString || p.atKeyword(kwNull) {
		rhs, err := p.parseArrayQuantLiteralRHS()
		if err != nil {
			return nil, err
		}
		e := p.newArrayQuantExpr(q)
		e.Agg, e.Path = q.agg, q.path
		e.ScalarLeft, e.ScalarRight = q.scalar, rhs
		return e, nil
	}

	var err error
	var arr *ScalarExpr
	var path *PathExpr
	if p.atFunctionCall() {
		arr, err = p.parseScalarExpression(ctx)
	} else {
		path, err = p.parsePath(false)
	}
	if err != nil {
		return nil, err
	}
	closeMsg := "')' after ANY/ALL(...)"
	if q.scalar != nil {
		closeMsg = "')' after ANY/ALL array"
	}
	if err := p.expect(tokRParen, closeMsg); err != nil {
		return nil, err
	}
	e := p.newArrayQuantExpr(q)
	e.Path, e.ScalarRight = path, arr
	if path != nil && q.scalar != nil && q.scalar.Kind == ScalarLiteral {
		e.Value = q.scalar.Value
	} else {
		e.ScalarLeft = q.scalarLeft(p)
	}
	return e, nil
}

// Start with operands for a path comparison. On the first computed item,
// promote the preceding operands once and continue in the scalar grammar.
func (p *Parser) parseQuantArrayItems(ctx scalarExprContext, q arrayQuantifier) (*Expr, error) {
	start := len(p.opScratch)
	defer func() { p.opScratch = p.opScratch[:start] }()
	var buf [8]*ScalarExpr
	items := buf[:0]
	operands := q.scalar == nil
	if p.tok.kind != tokRBracket {
		for count := 1; ; count++ {
			// Path comparisons check the limit before reading an operand.
			// Scalar comparisons first report errors in the expression itself.
			if q.scalar == nil && count > maxClauseItems {
				return nil, p.errfHere("an ARRAY[...] literal may hold at most %d items", maxClauseItems)
			}
			var v Operand
			var err error
			simple := operands && p.atSimpleArrayElement()
			if simple {
				v, err = p.parseSimpleArrayElementOperand()
				if err != nil {
					return nil, err
				}
			}
			if simple && (p.tok.kind == tokComma || p.tok.kind == tokRBracket) {
				p.opScratch = append(p.opScratch, v)
			} else {
				if operands {
					for _, prev := range p.opScratch[start:] {
						items = append(items, p.scalarFromOperand(prev))
					}
					p.opScratch = p.opScratch[:start]
					operands = false
				}
				var item *ScalarExpr
				if simple {
					// The operand starts a compound expression such as 'a' || 'b'.
					item, err = p.continueScalarExpression(p.scalarFromOperand(v), ctx)
				} else {
					item, err = p.parseScalarExpression(ctx)
				}
				if err != nil {
					return nil, err
				}
				if count > maxClauseItems {
					return nil, p.errfHere("an ARRAY[...] literal may hold at most %d items", maxClauseItems)
				}
				items = append(items, item)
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
	if !operands {
		q.scalar = q.scalarLeft(p)
		return p.combineQuantItems(q, nil, items), nil
	}
	list := p.ops.allocDirty(len(p.opScratch) - start)
	copy(list, p.opScratch[start:])
	return p.combineQuantItems(q, list, nil), nil
}

func (p *Parser) atSimpleArrayElement() bool {
	tok := p.tok
	if tok.kind == tokLParen {
		peek := p.lx
		for tok.kind == tokLParen {
			tok = peek.next()
		}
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
	if p.tok.kind != tokDoubleColon {
		return v, nil
	}
	return p.consumeOptionalArrayElementCast(v)
}
