package sql

// Table and column constraint parsing.

var excludeOps = [...]struct {
	k  tokenKind
	op string
}{
	{tokEq, "="}, {tokOverlaps, "&&"}, {tokNe, "<>"},
	{tokContains, "@>"}, {tokContainedBy, "<@"},
	{tokLt, "<"}, {tokLe, "<="}, {tokGt, ">"}, {tokGe, ">="},
}

func excludeOpSpelling(k tokenKind) string {
	for _, e := range excludeOps {
		if e.k == k {
			return e.op
		}
	}
	return ""
}

// parseExcludeConstraint parses PostgreSQL EXCLUDE [USING <method>]
// (elem1 WITH <op1>, ...) [WHERE (<expr>)].
func (p *Parser) parseExcludeConstraint(constraintName string) (ExcludeConstraintDef, error) {
	ex := ExcludeConstraintDef{
		Name:   constraintName,
		Method: "gist",
		Pos:    p.tok.pos,
	}
	p.advance() // EXCLUDE
	if p.acceptKeyword(kwUsing) {
		method, err := p.parseIndexMethod()
		if err != nil {
			return ExcludeConstraintDef{}, err
		}
		if method == "" {
			method = "btree"
		}
		ex.Method = method
	}
	if err := p.expect(tokLParen, "'(' after EXCLUDE"); err != nil {
		return ExcludeConstraintDef{}, err
	}
	for {
		elemPos := p.tok.pos
		path, err := p.parsePath(false)
		if err != nil {
			return ExcludeConstraintDef{}, err
		}
		opClass := p.parseOptionalOpClass()
		if !p.acceptKeyword(kwWith) {
			return ExcludeConstraintDef{}, p.errHere("expected WITH <operator> in EXCLUDE element")
		}
		var op string
		switch p.tok.kind {
		case tokEq, tokOverlaps, tokNe, tokContains, tokContainedBy, tokLt, tokLe, tokGt, tokGe:
			op = excludeOpSpelling(p.tok.kind)
		default:
			return ExcludeConstraintDef{}, p.errHere("expected comparison or range operator after WITH in EXCLUDE")
		}
		p.advance()
		ex.Elements = append(ex.Elements, ExcludeElement{
			Path:     path,
			OpClass:  opClass,
			Operator: op,
			Pos:      elemPos,
		})
		if len(ex.Elements) > maxIndexColumns {
			return ExcludeConstraintDef{}, p.errfAt(elemPos, "EXCLUDE constraint may name at most %d elements", maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after EXCLUDE element list"); err != nil {
		return ExcludeConstraintDef{}, err
	}
	if p.acceptKeyword(kwWhere) {
		whereExpr, whereSQL, err := p.parseParenthesizedWhereExpr(
			"'(' after WHERE in EXCLUDE",
			"')' after EXCLUDE WHERE expression",
		)
		if err != nil {
			return ExcludeConstraintDef{}, err
		}
		ex.Where = whereExpr
		ex.WhereSQL = whereSQL
	}
	return ex, nil
}

func (p *Parser) parseColumnPathList(clause string) ([]*PathExpr, error) {
	p.advance() // keyword
	if p.tok.kind != tokLParen {
		return nil, p.errfHere("expected '(' after %s", clause)
	}
	p.advance()
	return p.parseBoundedPathList(clause, false)
}

func (p *Parser) parseBoundedPathList(clause string, rejectWholeDoc bool) ([]*PathExpr, error) {
	var buf [8]*PathExpr
	paths := buf[:0]
	for {
		path, err := p.parsePath(false)
		if err != nil {
			return nil, err
		}
		if rejectWholeDoc && len(path.Segments) == 0 {
			return nil, p.errAt(path.Pos, "a primary key names a path inside the document, not the whole document")
		}
		paths = append(paths, path)
		if len(paths) > maxIndexColumns {
			return nil, p.errfAt(path.Pos, "%s may name at most %d paths", clause, maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return nil, err
	}
	out := p.ddlPaths.allocDirty(len(paths))
	copy(out, paths)
	return out, nil
}

func (p *Parser) parseCheckConstraint() (*Expr, string, error) {
	p.advance() // CHECK
	return p.parseParenthesizedWhereExpr("'(' after CHECK", "')' after CHECK expression")
}

func (p *Parser) parseForeignKeyConstraint(constraintName string) (ForeignKeyDef, error) {
	fk := ForeignKeyDef{
		Name: constraintName,
		Pos:  p.tok.pos,
	}
	p.advance() // FOREIGN
	if err := p.expectKeyword(kwKey, "KEY after FOREIGN"); err != nil {
		return ForeignKeyDef{}, err
	}
	if err := p.expect(tokLParen, "'(' after FOREIGN KEY"); err != nil {
		return ForeignKeyDef{}, err
	}
	fkCols, err := p.parseBoundedPathList("FOREIGN KEY", false)
	if err != nil {
		return ForeignKeyDef{}, err
	}
	fk.Columns = fkCols
	if !tokenTextEqual(p.tok, "REFERENCES") {
		return ForeignKeyDef{}, p.errHere("expected REFERENCES after FOREIGN KEY (...)")
	}
	refTable, refCols, onDelete, onUpdate, err := p.parseReferencesClause()
	if err != nil {
		return ForeignKeyDef{}, err
	}
	fk.RefTable = refTable
	fk.RefColumns = refCols
	fk.OnDelete = onDelete
	fk.OnUpdate = onUpdate
	return fk, nil
}

func (p *Parser) parseReferencesClause() (string, []*PathExpr, ReferentialAction, ReferentialAction, error) {
	p.advance() // REFERENCES
	refTable, _, err := p.parseTableName()
	if err != nil {
		return "", nil, ReferentialNoAction, ReferentialNoAction, err
	}
	var refCols []*PathExpr
	if p.tok.kind == tokLParen {
		p.advance()
		refCols, err = p.parseBoundedPathList("REFERENCES", false)
		if err != nil {
			return "", nil, ReferentialNoAction, ReferentialNoAction, err
		}
	}
	var onDelete, onUpdate ReferentialAction
	seenDelete, seenUpdate := false, false
	for p.atKeyword(kwOn) {
		p.advance() // ON
		isDelete := false
		if p.atKeyword(kwDelete) {
			if seenDelete {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("ON DELETE specified more than once in REFERENCES")
			}
			seenDelete = true
			isDelete = true
			p.advance()
		} else if p.atKeyword(kwUpdate) {
			if seenUpdate {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("ON UPDATE specified more than once in REFERENCES")
			}
			seenUpdate = true
			p.advance()
		} else {
			return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected DELETE or UPDATE after ON in REFERENCES")
		}
		var action ReferentialAction
		switch {
		case tokenTextEqual(p.tok, "CASCADE"):
			action = ReferentialCascade
			p.advance()
		case tokenTextEqual(p.tok, "RESTRICT"):
			action = ReferentialRestrict
			p.advance()
		case tokenTextEqual(p.tok, "NO"):
			p.advance()
			if !tokenTextEqual(p.tok, "ACTION") {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected ACTION after NO")
			}
			action = ReferentialNoAction
			p.advance()
		case p.atKeyword(kwSet):
			p.advance()
			if p.atKeyword(kwNull) {
				action = ReferentialSetNull
				p.advance()
			} else if p.atKeyword(kwDefault) {
				action = ReferentialSetDefault
				p.advance()
			} else {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected NULL or DEFAULT after SET")
			}
		default:
			return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected referential action (CASCADE, RESTRICT, NO ACTION, SET NULL, SET DEFAULT)")
		}
		if isDelete {
			onDelete = action
		} else {
			onUpdate = action
		}
	}
	return refTable, refCols, onDelete, onUpdate, nil
}

func (p *Parser) parsePrimaryKeyList(dst []*PathExpr) ([]*PathExpr, error) {
	p.advance() // PRIMARY
	if err := p.expectKeyword(kwKey, "KEY after PRIMARY"); err != nil {
		return dst, err
	}
	if p.tok.kind != tokLParen {
		return dst, p.errHere("expected '(' after PRIMARY KEY: a table-level primary key names the paths it is derived from")
	}
	p.advance()
	out, err := p.parseBoundedPathList("a primary key", true)
	if err != nil {
		return nil, err
	}
	// Copy out of p.ddlPaths: p.keyPaths persists across parses, while
	// p.ddlPaths is rewound per statement and reused by later constraints.
	return append(dst, out...), nil
}
