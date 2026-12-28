package sqlfunc

import (
	"fmt"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// Expression Parser (PostgreSQL precedence)
// ---------------------------------------------------------------------------

func (p *parser) parseExpr() (exprNode, error) {
	return p.parseOr()
}

func (p *parser) parseOr() (exprNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if !pk.isKeyword("OR") {
			return left, nil
		}
		_, _ = p.l.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{kwOp: "OR", left: left, right: right}
	}
}

func (p *parser) parseAnd() (exprNode, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if !pk.isKeyword("AND") {
			return left, nil
		}
		_, _ = p.l.next()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{kwOp: "AND", left: left, right: right}
	}
}

func (p *parser) parseNot() (exprNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("NOT") {
		_, _ = p.l.next()
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &unaryExpr{not: true, expr: e}, nil
	}
	return p.parseIs()
}

func (p *parser) parseIs() (exprNode, error) {
	left, err := p.parseComparison()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if !pk.isKeyword("IS") {
			return left, nil
		}
		_, _ = p.l.next()
		not := false
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("NOT") {
			not = true
			_, _ = p.l.next()
			pk, err = p.l.peek()
			if err != nil {
				return nil, err
			}
		}
		switch {
		case pk.isKeyword("NULL"):
			_, _ = p.l.next()
			left = &isExpr{expr: left, target: "NULL", not: not}
		case pk.isKeyword("TRUE"):
			_, _ = p.l.next()
			left = &isExpr{expr: left, target: "TRUE", not: not}
		case pk.isKeyword("FALSE"):
			_, _ = p.l.next()
			left = &isExpr{expr: left, target: "FALSE", not: not}
		case pk.isKeyword("DISTINCT"):
			_, _ = p.l.next()
			fromTok, err := p.l.next()
			if err != nil || !fromTok.isKeyword("FROM") {
				return nil, fmt.Errorf("%w: expected FROM after IS [NOT] DISTINCT", ErrCompile)
			}
			right, err := p.parseComparison()
			if err != nil {
				return nil, err
			}
			kw := "IS_DISTINCT"
			if not {
				kw = "IS_NOT_DISTINCT"
			}
			left = &binaryExpr{kwOp: kw, left: left, right: right}
		default:
			return nil, fmt.Errorf("%w: unexpected token %q after IS", ErrCompile, pk.raw)
		}
	}
}

func (p *parser) parseComparison() (exprNode, error) {
	left, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		switch pk.kind {
		case tokEq, tokNeq, tokLt, tokLte, tokGt, tokGte,
			tokRegexMatch, tokRegexIMatch, tokRegexNotMatch, tokRegexNotIMat:
			opTok, _ := p.l.next()
			right, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			left = &binaryExpr{op: opTok.kind, left: left, right: right}
			continue
		}

		// [NOT] LIKE / ILIKE / BETWEEN / IN
		not := false
		if pk.isKeyword("NOT") {
			p2, err := p.l.peek2()
			if err != nil {
				return nil, err
			}
			if p2.isKeyword("LIKE") || p2.isKeyword("ILIKE") || p2.isKeyword("BETWEEN") || p2.isKeyword("IN") {
				not = true
				_, _ = p.l.next()
				pk, err = p.l.peek()
				if err != nil {
					return nil, err
				}
			} else {
				return left, nil
			}
		}

		if pk.isKeyword("LIKE") || pk.isKeyword("ILIKE") {
			kw := "LIKE"
			if pk.isKeyword("ILIKE") {
				kw = "ILIKE"
			}
			_, _ = p.l.next()
			right, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			var esc byte = '\\'
			ep, err := p.l.peek()
			if err != nil {
				return nil, err
			}
			if ep.isKeyword("ESCAPE") {
				_, _ = p.l.next()
				et, err := p.l.next()
				if err != nil || et.kind != tokString {
					return nil, fmt.Errorf("%w: expected string literal after ESCAPE", ErrCompile)
				}
				if len(et.lit) == 0 {
					esc = 0
				} else if len(et.lit) == 1 {
					esc = et.lit[0]
				} else {
					return nil, fmt.Errorf("%w: ESCAPE string must be zero or one byte", ErrCompile)
				}
			}
			left = &binaryExpr{kwOp: kw, not: not, esc: esc, left: left, right: right}
			continue
		}

		if pk.isKeyword("BETWEEN") {
			_, _ = p.l.next()
			low, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			andTok, err := p.l.next()
			if err != nil || !andTok.isKeyword("AND") {
				return nil, fmt.Errorf("%w: expected AND in BETWEEN expression", ErrCompile)
			}
			high, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			left = &betweenExpr{expr: left, low: low, high: high, not: not}
			continue
		}

		if pk.isKeyword("IN") {
			_, _ = p.l.next()
			lp, err := p.l.next()
			if err != nil || lp.kind != tokLParen {
				return nil, fmt.Errorf("%w: expected '(' after IN", ErrCompile)
			}
			var items []exprNode
			for {
				item, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				items = append(items, item)
				sep, err := p.l.next()
				if err != nil {
					return nil, err
				}
				if sep.kind == tokRParen {
					break
				}
				if sep.kind != tokComma {
					return nil, fmt.Errorf("%w: expected ',' or ')' in IN list", ErrCompile)
				}
			}
			left = &inExpr{expr: left, items: items, not: not}
			continue
		}

		return left, nil
	}
}

func (p *parser) parseConcat() (exprNode, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind != tokConcat {
			return left, nil
		}
		_, _ = p.l.next()
		right, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: tokConcat, left: left, right: right}
	}
}

func (p *parser) parseAdditive() (exprNode, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind != tokPlus && pk.kind != tokMinus {
			return left, nil
		}
		opTok, _ := p.l.next()
		right, err := p.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: opTok.kind, left: left, right: right}
	}
}

func (p *parser) parseMultiplicative() (exprNode, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind != tokStar && pk.kind != tokSlash && pk.kind != tokPercent {
			return left, nil
		}
		opTok, _ := p.l.next()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: opTok.kind, left: left, right: right}
	}
}

func (p *parser) parseUnary() (exprNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.kind == tokMinus || pk.kind == tokPlus {
		opTok, _ := p.l.next()
		e, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &unaryExpr{op: opTok.kind, expr: e}, nil
	}
	return p.parsePostfix()
}

func (p *parser) parsePostfix() (exprNode, error) {
	expr, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokLBracket {
			// Array element access: m[1], regexp_match(...)[2].
			_, _ = p.l.next()
			index, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			rb, err := p.l.next()
			if err != nil {
				return nil, err
			}
			if rb.kind != tokRBracket {
				return nil, fmt.Errorf("%w: expected ']' after array subscript, got %q", ErrCompile, rb.raw)
			}
			expr = &callExpr{name: arraySubscriptBuiltinName, args: []exprNode{expr, index}}
			continue
		}
		if pk.kind != tokColonCast {
			return expr, nil
		}
		_, _ = p.l.next()
		typeName, err := p.parseCastTypeName()
		if err != nil {
			return nil, err
		}
		target, err := parseCastTarget(typeName)
		if err != nil {
			return nil, err
		}
		expr = &castExpr{expr: expr, target: target}
	}
}

func (p *parser) parseCastTypeName() (string, error) {
	t0, err := p.l.next()
	if err != nil || t0.kind != tokIdent {
		return "", fmt.Errorf("%w: expected type name in cast, got %q", ErrCompile, t0.raw)
	}
	var b strings.Builder
	b.WriteString(t0.lit)

	// Handle multi-word PostgreSQL type names: double precision, character varying.
	pk, err := p.l.peek()
	if err != nil {
		return "", err
	}
	if (strings.EqualFold(t0.lit, "DOUBLE") && pk.isKeyword("PRECISION")) ||
		(strings.EqualFold(t0.lit, "CHARACTER") && pk.isKeyword("VARYING")) {
		t1, _ := p.l.next()
		b.WriteByte(' ')
		b.WriteString(t1.lit)
		pk, err = p.l.peek()
		if err != nil {
			return "", err
		}
	}

	// Optional type modifier: varchar(255), numeric(10, 2)
	if pk.kind == tokLParen {
		_, _ = p.l.next()
		depth := 1
		for depth > 0 {
			t, err := p.l.next()
			if err != nil || t.kind == tokEOF {
				return "", fmt.Errorf("%w: unterminated type modifier in cast", ErrCompile)
			}
			if t.kind == tokLParen {
				depth++
			} else if t.kind == tokRParen {
				depth--
			}
		}
		pk, err = p.l.peek()
		if err != nil {
			return "", err
		}
	}

	// Optional array brackets: text[]
	for pk.kind == tokLBracket {
		_, _ = p.l.next()
		rb, err := p.l.next()
		if err != nil || rb.kind != tokRBracket {
			return "", fmt.Errorf("%w: expected ']' in array type cast", ErrCompile)
		}
		b.WriteString("[]")
		pk, err = p.l.peek()
		if err != nil {
			return "", err
		}
	}
	return b.String(), nil
}

func (p *parser) parsePrimary() (exprNode, error) {
	tok, err := p.l.next()
	if err != nil {
		return nil, err
	}
	switch tok.kind {
	case tokInt:
		v, err := strconv.ParseInt(tok.lit, 10, 64)
		if err != nil {
			// Fall back to float64 for out-of-int64 literals like 99999999999999999999.
			f, fErr := strconv.ParseFloat(tok.lit, 64)
			if fErr != nil {
				return nil, fmt.Errorf("%w: invalid numeric literal %q", ErrCompile, tok.lit)
			}
			return &litExpr{kind: KindFloat64, f: f}, nil
		}
		return &litExpr{kind: KindInt64, i: v}, nil

	case tokFloat:
		f, err := strconv.ParseFloat(tok.lit, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid float literal %q", ErrCompile, tok.lit)
		}
		return &litExpr{kind: KindFloat64, f: f}, nil

	case tokString:
		return &litExpr{kind: KindText, s: tok.lit}, nil

	case tokParam:
		return &paramExpr{index: tok.paramIdx}, nil

	case tokLParen:
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')', got %q", ErrCompile, rp.raw)
		}
		return e, nil

	case tokIdent:
		if !tok.quoted {
			switch {
			case tok.isKeyword("NULL"):
				return &litExpr{kind: KindNull}, nil
			case tok.isKeyword("TRUE"):
				return &litExpr{kind: KindBool, b: true}, nil
			case tok.isKeyword("FALSE"):
				return &litExpr{kind: KindBool, b: false}, nil
			case tok.isKeyword("CASE"):
				return p.parseCaseExpr()
			case tok.isKeyword("CAST"):
				return p.parseCastFuncExpr()
			case tok.isKeyword("COALESCE"):
				return p.parseCoalesceExpr()
			case tok.isKeyword("TRIM"):
				pk, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if pk.kind == tokLParen {
					return p.parseTrimExpr()
				}
			case tok.isKeyword("SUBSTRING"):
				pk, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if pk.kind == tokLParen {
					return p.parseSubstringExpr()
				}
			case tok.isKeyword("POSITION"):
				pk, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if pk.kind == tokLParen {
					return p.parsePositionExpr()
				}
			}
		}

		// Check for schema.func(...) or func(...)
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokDot {
			_, _ = p.l.next()
			fnTok, err := p.l.next()
			if err != nil || fnTok.kind != tokIdent {
				return nil, fmt.Errorf("%w: expected identifier after '.'", ErrCompile)
			}
			lp, err := p.l.peek()
			if err != nil {
				return nil, err
			}
			if lp.kind != tokLParen {
				return &identExpr{name: p.names.qualified(tok.lit, fnTok.lit)}, nil
			}
			_, _ = p.l.next()
			args, err := p.parseCallArgs()
			if err != nil {
				return nil, err
			}
			return &callExpr{
				schema: p.names.lower(tok.lit),
				name:   p.names.lower(fnTok.lit),
				args:   args,
			}, nil
		}
		if pk.kind == tokLParen {
			_, _ = p.l.next()
			args, err := p.parseCallArgs()
			if err != nil {
				return nil, err
			}
			return &callExpr{
				name: p.names.lower(tok.lit),
				args: args,
			}, nil
		}
		return &identExpr{name: p.names.lower(tok.lit)}, nil

	default:
		return nil, fmt.Errorf("%w: unexpected token %q in expression", ErrCompile, tok.raw)
	}
}

func (p *parser) parseCallArgs() ([]exprNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.kind == tokRParen {
		_, _ = p.l.next()
		return nil, nil
	}
	var args []exprNode
	for {
		arg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
		sep, err := p.l.next()
		if err != nil {
			return nil, err
		}
		if sep.kind == tokRParen {
			break
		}
		if sep.kind != tokComma {
			return nil, fmt.Errorf("%w: expected ',' or ')' in function call, got %q", ErrCompile, sep.raw)
		}
	}
	return args, nil
}

func (p *parser) parseCastFuncExpr() (exprNode, error) {
	lp, err := p.l.next()
	if err != nil || lp.kind != tokLParen {
		return nil, fmt.Errorf("%w: expected '(' after CAST", ErrCompile)
	}
	e, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	asTok, err := p.l.next()
	if err != nil || !asTok.isKeyword("AS") {
		return nil, fmt.Errorf("%w: expected AS inside CAST(...)", ErrCompile)
	}
	typeName, err := p.parseCastTypeName()
	if err != nil {
		return nil, err
	}
	rp, err := p.l.next()
	if err != nil || rp.kind != tokRParen {
		return nil, fmt.Errorf("%w: expected ')' after CAST type", ErrCompile)
	}
	target, err := parseCastTarget(typeName)
	if err != nil {
		return nil, err
	}
	return &castExpr{expr: e, target: target}, nil
}

func (p *parser) parseCoalesceExpr() (exprNode, error) {
	lp, err := p.l.next()
	if err != nil || lp.kind != tokLParen {
		return nil, fmt.Errorf("%w: expected '(' after COALESCE", ErrCompile)
	}
	args, err := p.parseCallArgs()
	if err != nil {
		return nil, err
	}
	if len(args) == 0 {
		return nil, fmt.Errorf("%w: COALESCE requires at least 1 argument", ErrCompile)
	}
	return &coalesceExpr{args: args}, nil
}

func (p *parser) parseCaseExpr() (exprNode, error) {
	ce := &caseExpr{}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if !pk.isKeyword("WHEN") {
		ce.switchExpr, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	for {
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("WHEN") {
			_, _ = p.l.next()
			cond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			thenTok, err := p.l.next()
			if err != nil || !thenTok.isKeyword("THEN") {
				return nil, fmt.Errorf("%w: expected THEN in CASE expression", ErrCompile)
			}
			val, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			ce.whens = append(ce.whens, caseWhen{cond: cond, then: val})
			continue
		}
		if pk.isKeyword("ELSE") {
			_, _ = p.l.next()
			ce.elseExpr, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		break
	}
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END to close CASE expression, got %q", ErrCompile, endTok.raw)
	}
	if len(ce.whens) == 0 {
		return nil, fmt.Errorf("%w: CASE expression requires at least one WHEN branch", ErrCompile)
	}
	return ce, nil
}

func (p *parser) parseTrimExpr() (exprNode, error) {
	_, _ = p.l.next() // '('
	fnName := "trim"
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	hasMode := false
	switch {
	case pk.isKeyword("LEADING"):
		_, _ = p.l.next()
		fnName = "ltrim"
		hasMode = true
	case pk.isKeyword("TRAILING"):
		_, _ = p.l.next()
		fnName = "rtrim"
		hasMode = true
	case pk.isKeyword("BOTH"):
		_, _ = p.l.next()
		fnName = "trim"
		hasMode = true
	}

	pk, err = p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("FROM") {
		_, _ = p.l.next()
		src, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in TRIM", ErrCompile)
		}
		return &callExpr{name: fnName, args: []exprNode{src}}, nil
	}

	first, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	pk, err = p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("FROM") {
		_, _ = p.l.next()
		src, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in TRIM(... FROM ...)", ErrCompile)
		}
		return &callExpr{name: fnName, args: []exprNode{src, first}}, nil
	}
	if hasMode {
		if pk.kind == tokRParen {
			_, _ = p.l.next()
			return &callExpr{name: fnName, args: []exprNode{first}}, nil
		}
		return nil, fmt.Errorf("%w: expected FROM in TRIM(LEADING|TRAILING|BOTH ...)", ErrCompile)
	}
	if pk.kind == tokComma {
		_, _ = p.l.next()
		second, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in trim(a, b)", ErrCompile)
		}
		return &callExpr{name: fnName, args: []exprNode{first, second}}, nil
	}
	if pk.kind == tokRParen {
		_, _ = p.l.next()
		return &callExpr{name: fnName, args: []exprNode{first}}, nil
	}
	return nil, fmt.Errorf("%w: unexpected token %q in trim(...)", ErrCompile, pk.raw)
}

func (p *parser) parseSubstringExpr() (exprNode, error) {
	_, _ = p.l.next() // '('
	src, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("FROM") {
		_, _ = p.l.next()
		startExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args := []exprNode{src, startExpr}
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("FOR") {
			_, _ = p.l.next()
			lenExpr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			args = append(args, lenExpr)
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in SUBSTRING(... FROM ...)", ErrCompile)
		}
		return &callExpr{name: "substring", args: args}, nil
	}
	// Regular comma form: substring(src, start [, len])
	args := []exprNode{src}
	for {
		sep, err := p.l.next()
		if err != nil {
			return nil, err
		}
		if sep.kind == tokRParen {
			break
		}
		if sep.kind != tokComma {
			return nil, fmt.Errorf("%w: expected ',' or ')' in substring(...)", ErrCompile)
		}
		a, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, a)
	}
	return &callExpr{name: "substring", args: args}, nil
}

func (p *parser) parsePositionExpr() (exprNode, error) {
	_, _ = p.l.next() // '('
	// Parse with parseConcat so the 'IN' delimiter keyword is not consumed as
	// an SQL `expr IN (...)` comparison operator.
	first, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("IN") {
		_, _ = p.l.next()
		haystack, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in POSITION(sub IN str)", ErrCompile)
		}
		// builtinStrpos takes (haystack, needle).
		return &callExpr{name: "strpos", args: []exprNode{haystack, first}}, nil
	}
	// Fallback: position(str, sub) if called with comma.
	if pk.kind == tokComma {
		_, _ = p.l.next()
		second, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in position(...)", ErrCompile)
		}
		return &callExpr{name: "strpos", args: []exprNode{first, second}}, nil
	}
	return nil, fmt.Errorf("%w: expected IN inside POSITION(sub IN str)", ErrCompile)
}
