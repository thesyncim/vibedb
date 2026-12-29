package sqlfunc

import (
	"fmt"
	"strings"
)

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

type parser struct {
	names     identifierBuffer
	hasCursor bool
	l         *lexer
	allowDML  bool
}

func newParser(src string) *parser {
	return &parser{l: newLexer(src)}
}

func (p *parser) parseSQLBody() ([]exprNode, error) {
	var exprs []exprNode
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokEOF {
			break
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
			continue
		}
		if pk.isKeyword("SELECT") {
			_, _ = p.l.next()
		}
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		// Optional column alias: SELECT expr [AS alias]
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("AS") {
			_, _ = p.l.next()
			alias, err := p.l.next()
			if err != nil || alias.kind != tokIdent {
				return nil, fmt.Errorf("%w: expected alias after AS", ErrCompile)
			}
			pk, err = p.l.peek()
			if err != nil {
				return nil, err
			}
		}
		if pk.isKeyword("FROM") {
			return nil, fmt.Errorf("%w: SELECT ... FROM is not supported in scalar LANGUAGE sql functions", ErrCompile)
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
		} else if pk.kind != tokEOF {
			return nil, fmt.Errorf("%w: unexpected token %q in SQL function body", ErrCompile, pk.raw)
		}
		exprs = append(exprs, e)
	}
	if len(exprs) == 0 {
		return nil, fmt.Errorf("%w: empty LANGUAGE sql function body", ErrCompile)
	}
	return exprs, nil
}

func (p *parser) parsePLpgSQLBody() (*blockStmt, error) {
	blk, err := p.parseBlock()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
			continue
		}
		if pk.kind != tokEOF {
			return nil, fmt.Errorf("%w: unexpected trailing token %q after END", ErrCompile, pk.raw)
		}
		break
	}
	return blk, nil
}

func (p *parser) parseBlock() (*blockStmt, error) {
	// Optional <<label>>
	var label string
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.kind == tokLabelStart {
		_, _ = p.l.next()
		lbl, err := p.l.next()
		if err != nil || lbl.kind != tokIdent {
			return nil, fmt.Errorf("%w: expected label identifier after <<", ErrCompile)
		}
		label = lbl.lit
		endLbl, err := p.l.next()
		if err != nil || endLbl.kind != tokLabelEnd {
			return nil, fmt.Errorf("%w: expected >> after block label", ErrCompile)
		}
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
	}

	var decls []declVar
	if pk.isKeyword("DECLARE") {
		_, _ = p.l.next()
		for {
			dp, err := p.l.peek()
			if err != nil {
				return nil, err
			}
			if dp.isKeyword("BEGIN") || dp.kind == tokEOF {
				break
			}
			if dp.kind == tokSemi {
				_, _ = p.l.next()
				continue
			}
			d, err := p.parseDeclVar()
			if err != nil {
				return nil, err
			}
			decls = append(decls, d)
		}
	}

	beginTok, err := p.l.next()
	if err != nil {
		return nil, err
	}
	if !beginTok.isKeyword("BEGIN") {
		return nil, fmt.Errorf("%w: expected BEGIN in PL/pgSQL block, got %q", ErrCompile, beginTok.raw)
	}

	stmts, err := p.parseStmtList("END", "EXCEPTION")
	if err != nil {
		return nil, err
	}
	handlers, err := p.parseExceptionClauses()
	if err != nil {
		return nil, err
	}
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END to close BEGIN block", ErrCompile)
	}
	// Optional block label after END
	afterEnd, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if afterEnd.kind == tokIdent && !afterEnd.isKeyword("IF") && !afterEnd.isKeyword("LOOP") && !afterEnd.isKeyword("CASE") {
		if label == "" || !strings.EqualFold(label, afterEnd.lit) {
			return nil, fmt.Errorf("%w: unmatched END label %q", ErrCompile, afterEnd.raw)
		}
		_, _ = p.l.next()
	}
	return &blockStmt{decls: decls, stmts: stmts, handlers: handlers}, nil
}

func (p *parser) parseDeclVar() (declVar, error) {
	nameTok, err := p.l.next()
	if err != nil {
		return declVar{}, err
	}
	if nameTok.kind != tokIdent {
		return declVar{}, fmt.Errorf("%w: expected variable name in DECLARE, got %q", ErrCompile, nameTok.raw)
	}
	d := declVar{name: p.names.lower(nameTok.lit)}

	pk, err := p.l.peek()
	if err != nil {
		return declVar{}, err
	}
	if p.allowDML && (pk.isKeyword("CURSOR") || pk.isKeyword("REFCURSOR") || pk.isKeyword("SCROLL") || pk.isKeyword("NO")) {
		return p.parseCursorDecl(d)
	}
	if pk.isKeyword("CONSTANT") {
		_, _ = p.l.next()
		d.isConst = true
	}

	// Parse type name up to NOT NULL / := / = / DEFAULT / ;
	var typeToks []token
	depth := 0
	for {
		tp, err := p.l.peek()
		if err != nil {
			return declVar{}, err
		}
		if tp.kind == tokEOF || depth == 0 && (tp.kind == tokSemi || tp.kind == tokAssign || tp.kind == tokEq ||
			tp.isKeyword("DEFAULT") || tp.isKeyword("NOT")) {
			break
		}
		t, err := p.l.next()
		if err != nil {
			return declVar{}, err
		}
		if t.kind == tokLParen {
			depth++
		} else if t.kind == tokRParen {
			depth--
		}
		typeToks = append(typeToks, t)
	}
	if len(typeToks) == 0 {
		return declVar{}, fmt.Errorf("%w: missing type for declared variable %q", ErrCompile, d.name)
	}
	d.typeName = joinTypeTokens(typeToks)

	pk, err = p.l.peek()
	if err != nil {
		return declVar{}, err
	}
	if pk.isKeyword("NOT") {
		_, _ = p.l.next()
		nullTok, err := p.l.next()
		if err != nil || !nullTok.isKeyword("NULL") {
			return declVar{}, fmt.Errorf("%w: expected NULL after NOT in DECLARE", ErrCompile)
		}
		d.notNull = true
		pk, err = p.l.peek()
		if err != nil {
			return declVar{}, err
		}
	}

	if pk.kind == tokAssign || pk.kind == tokEq || pk.isKeyword("DEFAULT") {
		_, _ = p.l.next()
		initExpr, err := p.parseExpr()
		if err != nil {
			return declVar{}, err
		}
		d.initExpr = initExpr
	}

	semi, err := p.l.next()
	if err != nil || semi.kind != tokSemi {
		return declVar{}, fmt.Errorf("%w: expected ';' after variable declaration %q, got %q", ErrCompile, d.name, semi.raw)
	}
	return d, nil
}

func (p *parser) parseStmtList(stopKeywords ...string) ([]stmtNode, error) {
	var stmts []stmtNode
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokEOF {
			break
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
			continue
		}
		stop := false
		for _, kw := range stopKeywords {
			if pk.isKeyword(kw) {
				stop = true
				break
			}
		}
		if stop {
			break
		}
		st, err := p.parseStmt()
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, st)
	}
	return stmts, nil
}

func (p *parser) parseStmt() (stmtNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	switch {
	case p.allowDML && (pk.isKeyword("OPEN") || pk.isKeyword("MOVE") || pk.isKeyword("FETCH") || pk.isKeyword("CLOSE")):
		return p.parseCursorStmt()
	case p.allowDML && pk.isKeyword("EXECUTE"):
		return p.parseExecute()
	case p.allowDML && (pk.isKeyword("INSERT") || pk.isKeyword("UPDATE") || pk.isKeyword("DELETE")):
		return p.parseMutation()
	case pk.isKeyword("GET") && p.isStackedDiagnostics():
		return p.parseDiagnostics()
	case pk.isKeyword("RAISE"):
		return p.parseRaise()
	case pk.isKeyword("ASSERT"):
		return p.parseAssert()
	case pk.isKeyword("RETURN"):
		_, _ = p.l.next()
		nextPk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		var e exprNode
		if nextPk.kind != tokSemi {
			e, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		if err := p.expectSemi("RETURN"); err != nil {
			return nil, err
		}
		return &returnStmt{expr: e}, nil

	case pk.isKeyword("NULL"):
		_, _ = p.l.next()
		if err := p.expectSemi("NULL"); err != nil {
			return nil, err
		}
		return &nullStmt{}, nil

	case pk.isKeyword("PERFORM"):
		_, _ = p.l.next()
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSemi("PERFORM"); err != nil {
			return nil, err
		}
		return &performStmt{expr: e}, nil

	case p.allowDML && pk.isKeyword("SELECT") && p.tableSelect():
		return p.parseMutation()
	case pk.isKeyword("SELECT"):
		// SELECT expr INTO [STRICT] var;
		_, _ = p.l.next()
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		intoTok, err := p.l.next()
		if err != nil || !intoTok.isKeyword("INTO") {
			return nil, fmt.Errorf("%w: expected INTO in PL/pgSQL SELECT statement, got %q", ErrCompile, intoTok.raw)
		}
		t2, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if t2.isKeyword("STRICT") {
			_, _ = p.l.next()
		}
		varTok, err := p.l.next()
		if err != nil || varTok.kind != tokIdent {
			return nil, fmt.Errorf("%w: expected target variable after INTO", ErrCompile)
		}
		if err := p.expectSemi("SELECT INTO"); err != nil {
			return nil, err
		}
		return &assignStmt{varName: p.names.lower(varTok.lit), expr: e}, nil

	case pk.isKeyword("IF"):
		return p.parseIfStmt()

	case pk.isKeyword("WHILE"):
		return p.parseWhileStmt()

	case pk.isKeyword("FOR"):
		return p.parseForStmt()

	case pk.isKeyword("LOOP"):
		return p.parseLoopStmt()

	case pk.isKeyword("CASE"):
		return p.parseCaseStmt()

	case pk.isKeyword("EXIT"), pk.isKeyword("CONTINUE"):
		isCont := pk.isKeyword("CONTINUE")
		_, _ = p.l.next()
		var whenExpr exprNode
		nxt, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if nxt.isKeyword("WHEN") {
			_, _ = p.l.next()
			whenExpr, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		if err := p.expectSemi("EXIT/CONTINUE"); err != nil {
			return nil, err
		}
		return &exitContinueStmt{isContinue: isCont, whenExpr: whenExpr}, nil

	case pk.isKeyword("DECLARE"), pk.isKeyword("BEGIN"), pk.kind == tokLabelStart:
		blk, err := p.parseBlock()
		if err != nil {
			return nil, err
		}
		if err := p.expectSemi("nested block END"); err != nil {
			return nil, err
		}
		return blk, nil

	case pk.kind == tokIdent:
		// Variable assignment: var := expr; or var = expr;
		p2, err := p.l.peek2()
		if err != nil {
			return nil, err
		}
		if p2.kind == tokAssign || p2.kind == tokEq {
			varTok, _ := p.l.next()
			_, _ = p.l.next()
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expectSemi("assignment"); err != nil {
				return nil, err
			}
			return &assignStmt{varName: p.names.lower(varTok.lit), expr: e}, nil
		}
		if p2.kind == tokDot {
			l := *p.l
			_, _ = l.next() // var
			_, _ = l.next() // .
			if fieldTok, err := l.next(); err == nil && fieldTok.kind == tokIdent {
				if op, err := l.next(); err == nil && (op.kind == tokAssign || op.kind == tokEq) {
					varTok, _ := p.l.next()
					_, _ = p.l.next()
					fieldTok, _ = p.l.next()
					_, _ = p.l.next()
					e, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					if err := p.expectSemi("assignment"); err != nil {
						return nil, err
					}
					return &assignStmt{
						varName:   p.names.lower(varTok.lit),
						fieldName: p.names.lower(fieldTok.lit),
						expr:      e,
					}, nil
				}
			}
		}
		return nil, fmt.Errorf("%w starting with %q", ErrUnsupportedBlock, pk.raw)

	default:
		return nil, fmt.Errorf("%w: unexpected token %q in PL/pgSQL statement", ErrCompile, pk.raw)
	}
}

func (p *parser) expectSemi(ctx string) error {
	t, err := p.l.next()
	if err != nil {
		return err
	}
	if t.kind != tokSemi {
		return fmt.Errorf("%w: expected ';' after %s, got %q", ErrCompile, ctx, t.raw)
	}
	return nil
}

func (p *parser) parseIfStmt() (*ifStmt, error) {
	_, _ = p.l.next() // IF
	cond, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	thenTok, err := p.l.next()
	if err != nil || !thenTok.isKeyword("THEN") {
		return nil, fmt.Errorf("%w: expected THEN after IF condition, got %q", ErrCompile, thenTok.raw)
	}
	body, err := p.parseStmtList("ELSIF", "ELSEIF", "ELSE", "END")
	if err != nil {
		return nil, err
	}
	stmt := &ifStmt{branches: []ifBranch{{cond: cond, stmts: body}}}

	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("ELSIF") || pk.isKeyword("ELSEIF") {
			_, _ = p.l.next()
			eCond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			tTok, err := p.l.next()
			if err != nil || !tTok.isKeyword("THEN") {
				return nil, fmt.Errorf("%w: expected THEN after ELSIF condition, got %q", ErrCompile, tTok.raw)
			}
			eBody, err := p.parseStmtList("ELSIF", "ELSEIF", "ELSE", "END")
			if err != nil {
				return nil, err
			}
			stmt.branches = append(stmt.branches, ifBranch{cond: eCond, stmts: eBody})
			continue
		}
		if pk.isKeyword("ELSE") {
			_, _ = p.l.next()
			elseBody, err := p.parseStmtList("END")
			if err != nil {
				return nil, err
			}
			stmt.elseStmts = elseBody
		}
		break
	}

	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END IF, got %q", ErrCompile, endTok.raw)
	}
	ifTok, err := p.l.next()
	if err != nil || !ifTok.isKeyword("IF") {
		return nil, fmt.Errorf("%w: expected IF after END, got %q", ErrCompile, ifTok.raw)
	}
	if err := p.expectSemi("END IF"); err != nil {
		return nil, err
	}
	return stmt, nil
}

func (p *parser) parseWhileStmt() (*whileStmt, error) {
	_, _ = p.l.next() // WHILE
	cond, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	loopTok, err := p.l.next()
	if err != nil || !loopTok.isKeyword("LOOP") {
		return nil, fmt.Errorf("%w: expected LOOP after WHILE condition, got %q", ErrCompile, loopTok.raw)
	}
	body, err := p.parseLoopBody()
	if err != nil {
		return nil, err
	}
	return &whileStmt{cond: cond, stmts: body}, nil
}

func (p *parser) parseLoopStmt() (*loopStmt, error) {
	_, _ = p.l.next() // LOOP
	body, err := p.parseLoopBody()
	if err != nil {
		return nil, err
	}
	return &loopStmt{stmts: body}, nil
}

func (p *parser) parseForStmt() (*forRangeStmt, error) {
	_, _ = p.l.next() // FOR
	varTok, err := p.l.next()
	if err != nil || varTok.kind != tokIdent {
		return nil, fmt.Errorf("%w: expected loop variable after FOR, got %q", ErrCompile, varTok.raw)
	}
	inTok, err := p.l.next()
	if err != nil || !inTok.isKeyword("IN") {
		return nil, fmt.Errorf("%w: expected IN after FOR variable, got %q", ErrCompile, inTok.raw)
	}
	reverse := false
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("REVERSE") {
		_, _ = p.l.next()
		reverse = true
	}
	startExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	dd, err := p.l.next()
	if err != nil || dd.kind != tokDotDot {
		return nil, fmt.Errorf("%w: expected '..' in FOR range loop, got %q", ErrCompile, dd.raw)
	}
	endExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	var stepExpr exprNode
	pk, err = p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("BY") {
		_, _ = p.l.next()
		stepExpr, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	loopTok, err := p.l.next()
	if err != nil || !loopTok.isKeyword("LOOP") {
		return nil, fmt.Errorf("%w: expected LOOP in FOR statement, got %q", ErrCompile, loopTok.raw)
	}
	body, err := p.parseLoopBody()
	if err != nil {
		return nil, err
	}
	return &forRangeStmt{
		varName:   p.names.lower(varTok.lit),
		reverse:   reverse,
		startExpr: startExpr,
		endExpr:   endExpr,
		stepExpr:  stepExpr,
		stmts:     body,
	}, nil
}

func (p *parser) parseLoopBody() ([]stmtNode, error) {
	body, err := p.parseStmtList("END")
	if err != nil {
		return nil, err
	}
	if err := p.expectEndLoop(); err != nil {
		return nil, err
	}
	return body, nil
}

func (p *parser) expectEndLoop() error {
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return fmt.Errorf("%w: expected END LOOP, got %q", ErrCompile, endTok.raw)
	}
	loopTok, err := p.l.next()
	if err != nil || !loopTok.isKeyword("LOOP") {
		return fmt.Errorf("%w: expected LOOP after END, got %q", ErrCompile, loopTok.raw)
	}
	return p.expectSemi("END LOOP")
}

func (p *parser) parseCaseStmt() (*caseStmt, error) {
	_, _ = p.l.next() // CASE
	cs := &caseStmt{}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if !pk.isKeyword("WHEN") {
		cs.switchExpr, err = p.parseExpr()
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
			var conds []exprNode
			for {
				c, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				conds = append(conds, c)
				cp, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if cp.kind == tokComma {
					_, _ = p.l.next()
					continue
				}
				break
			}
			thenTok, err := p.l.next()
			if err != nil || !thenTok.isKeyword("THEN") {
				return nil, fmt.Errorf("%w: expected THEN in CASE statement, got %q", ErrCompile, thenTok.raw)
			}
			body, err := p.parseStmtList("WHEN", "ELSE", "END")
			if err != nil {
				return nil, err
			}
			cs.branches = append(cs.branches, caseStmtBranch{conds: conds, stmts: body})
			continue
		}
		if pk.isKeyword("ELSE") {
			_, _ = p.l.next()
			cs.hasElse = true
			cs.elseStmts, err = p.parseStmtList("END")
			if err != nil {
				return nil, err
			}
		}
		break
	}
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END CASE, got %q", ErrCompile, endTok.raw)
	}
	caseTok, err := p.l.next()
	if err != nil || !caseTok.isKeyword("CASE") {
		return nil, fmt.Errorf("%w: expected CASE after END, got %q", ErrCompile, caseTok.raw)
	}
	if err := p.expectSemi("END CASE"); err != nil {
		return nil, err
	}
	if len(cs.branches) == 0 {
		return nil, fmt.Errorf("%w: CASE requires a WHEN branch", ErrCompile)
	}
	return cs, nil
}
