package sql

import "strings"

// --- CREATE TABLE ------------------------------------------------------------

func (p *Parser) parseCreateTable() error {
	return p.parseCreateTableWithTemporary(false)
}

func (p *Parser) parseCreateTableWithTemporary(temporary bool) error {
	p.tbl = CreateTableStmt{}
	p.ddlPaths.rewind()
	p.ddlFKPtrs.rewind()
	p.ddlOptions = p.ddlOptions[:0]
	p.ddlParams = p.ddlParams[:0]
	p.ddlUnique = p.ddlUnique[:0]
	p.ddlChecks = p.ddlChecks[:0]
	p.ddlCheckSQL = p.ddlCheckSQL[:0]
	p.ddlCheckNames = p.ddlCheckNames[:0]
	p.ddlFKs = p.ddlFKs[:0]
	p.ddlExcludes = p.ddlExcludes[:0]
	p.out = &p.sel
	*p.out = SelectStmt{}
	// The synthetic single range variable is what lets a column path be parsed
	// and resolved by the same code every other path in the dialect goes
	// through: "profile.tier" in a column list must mean the same thing it
	// means in a WHERE, and the only way to guarantee that is for it to be the
	// same resolution.
	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.tbl.IfNotExists = exists
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	if strings.HasPrefix(name, "pg_temp.") {
		temporary = true
		name = strings.TrimPrefix(name, "pg_temp.")
	}
	p.tbl.Table, p.tbl.Pos, p.tbl.Temporary = name, pos, temporary
	hasOnCommit := false
	if p.atKeyword(kwOn) {
		if err := p.applyOnCommitClause(); err != nil {
			return err
		}
		hasOnCommit = true
	}
	if p.atKeyword(kwAs) {
		p.advance() // AS
		qPos := p.tok.pos
		p.out = &p.sel
		*p.out = SelectStmt{}
		if err := p.parseStatement(); err != nil {
			return err
		}
		p.tbl.AsQuery = &p.sel
		p.tbl.AsQuerySQL = p.internString(normalizedViewQuery(p.lx.src[qPos:]))
		return nil
	}
	if err := p.rejectAlias(); err != nil {
		return err
	}
	p.beginFilter(name, pos)
	if tokenTextEqual(p.tok, "PARTITION") {
		peek := p.lx
		if tokenTextEqual(peek.next(), "OF") {
			p.advance() // PARTITION
			p.advance() // OF
			parent, _, err := p.parseTableName()
			if err != nil {
				return err
			}
			spec, err := p.parseForValuesClause(parent)
			if err != nil {
				return err
			}
			p.tbl.PartitionOf = spec
		}
	}
	if p.tbl.PartitionOf == nil && !hasOnCommit && p.tok.kind == tokLParen {
		if err := p.parseTableItems(); err != nil {
			return err
		}
	}
	for {
		switch {
		case p.atKeyword(kwUsing):
			if p.tbl.AccessMethod != "" {
				return p.errHere("duplicate USING clause in CREATE TABLE")
			}
			p.advance() // USING
			method, err := p.parseAliasName("a table access method")
			if err != nil {
				return err
			}
			p.tbl.AccessMethod = p.internLowerASCII(method)
		case tokenTextEqual(p.tok, "PARTITION"):
			if p.tbl.PartitionOf != nil {
				return p.errHere("child partition cannot also declare PARTITION BY")
			}
			if p.tbl.PartitionBy != nil {
				return p.errHere("duplicate PARTITION BY clause in CREATE TABLE")
			}
			spec, err := p.parsePartitionByClause()
			if err != nil {
				return err
			}
			p.tbl.PartitionBy = spec
		case p.atKeyword(kwWith):
			if len(p.tbl.StorageOptions) != 0 {
				return p.errHere("duplicate WITH clause in CREATE TABLE")
			}
			params, err := p.parseWithParams()
			if err != nil {
				return err
			}
			opts := p.ddlOptions[:0]
			if cap(opts) < len(params) {
				opts = make([]TableOption, len(params))
			} else {
				opts = opts[:len(params)]
			}
			for i := range params {
				opts[i] = TableOption{
					Name:  params[i].Name,
					Value: params[i].Value,
					Pos:   params[i].Pos,
				}
			}
			p.ddlOptions = opts
			p.tbl.StorageOptions = opts
		case p.atKeyword(kwOn):
			if hasOnCommit {
				return p.errHere("ON COMMIT specified more than once in CREATE TABLE")
			}
			if err := p.applyOnCommitClause(); err != nil {
				return err
			}
			hasOnCommit = true
		default:
			goto tableDone
		}
	}
tableDone:
	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.resolveDefinitionPaths(); err != nil {
		return err
	}
	return p.validateTable()
}

func (p *Parser) parsePartitionByClause() (*PartitionSpec, error) {
	pos := p.tok.pos
	p.advance() // PARTITION
	if err := p.expectKeyword(kwBy, "BY after PARTITION"); err != nil {
		return nil, err
	}
	if !tokenTextEqual(p.tok, "RANGE") {
		return nil, p.featureNotSupportedHere("only PARTITION BY RANGE is supported")
	}
	strategy := "RANGE"
	p.advance() // RANGE
	if err := p.expect(tokLParen, "'(' after PARTITION BY RANGE"); err != nil {
		return nil, err
	}
	col, err := p.parsePath(false)
	if err != nil {
		return nil, err
	}
	if len(col.Segments) == 0 {
		return nil, p.errAt(col.Pos, "PARTITION BY RANGE requires a column name")
	}
	if p.tok.kind == tokComma {
		return nil, p.featureNotSupportedHere("multi-column PARTITION BY RANGE is not supported")
	}
	if err := p.expect(tokRParen, "')' after partition key column"); err != nil {
		return nil, err
	}
	return &PartitionSpec{
		Strategy: strategy,
		Column:   col,
		Pos:      pos,
	}, nil
}

func (p *Parser) parseForValuesClause(parent string) (*PartitionOfSpec, error) {
	pos := p.tok.pos
	if !tokenTextEqual(p.tok, "FOR") {
		return nil, p.errHere("expected FOR VALUES after partition table name")
	}
	p.advance() // FOR
	if !p.atKeyword(kwValues) {
		return nil, p.errHere("expected VALUES after FOR")
	}
	p.advance() // VALUES
	spec := &PartitionOfSpec{
		Parent: parent,
		Pos:    pos,
	}
	if p.acceptKeyword(kwDefault) {
		spec.Default = true
		return spec, nil
	}
	if !p.acceptKeyword(kwFrom) {
		return nil, p.errHere("expected FROM (...) TO (...) or DEFAULT after FOR VALUES")
	}
	if err := p.expect(tokLParen, "'(' after FROM"); err != nil {
		return nil, err
	}
	fromBound, err := p.parsePartitionBound(true)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after FROM bound"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwTo, "TO after FROM (...)"); err != nil {
		return nil, err
	}
	if err := p.expect(tokLParen, "'(' after TO"); err != nil {
		return nil, err
	}
	toBound, err := p.parsePartitionBound(false)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after TO bound"); err != nil {
		return nil, err
	}
	spec.From = fromBound
	spec.To = toBound
	return spec, nil
}

func (p *Parser) parsePartitionBound(allowMin bool) (PartitionBound, error) {
	b := PartitionBound{Pos: p.tok.pos}
	if allowMin && tokenTextEqual(p.tok, "MINVALUE") {
		b.Kind = PartitionBoundMinValue
		p.advance()
		return b, nil
	}
	if !allowMin && tokenTextEqual(p.tok, "MAXVALUE") {
		b.Kind = PartitionBoundMaxValue
		p.advance()
		return b, nil
	}
	if tokenTextEqual(p.tok, "MINVALUE") || tokenTextEqual(p.tok, "MAXVALUE") {
		return b, p.errHere("MINVALUE is valid only in FROM and MAXVALUE is valid only in TO")
	}
	op, err := p.parsePartitionLiteralOperand()
	if err != nil {
		return b, err
	}
	b.Kind = PartitionBoundValue
	b.Value = op
	return b, nil
}

func (p *Parser) parsePartitionLiteralOperand() (Operand, error) {
	// Accept optional typed literal prefix: TIMESTAMP '...', TIMESTAMPTZ '...', DATE '...'.
	if p.tok.kind == tokIdent && (tokenTextEqual(p.tok, "TIMESTAMP") || tokenTextEqual(p.tok, "TIMESTAMPTZ") || tokenTextEqual(p.tok, "DATE")) {
		peek := p.lx
		if peek.next().kind == tokString {
			p.advance()
		}
	}
	var op Operand
	op.Pos = p.tok.pos
	switch p.tok.kind {
	case tokNumber:
		op.Kind = OperandNumber
		op.Text = p.internString(p.tok.text)
		p.advance()
	case tokMinus:
		p.advance()
		if p.tok.kind != tokNumber {
			return op, p.errHere("expected number after '-' in partition bound")
		}
		op.Kind = OperandNumber
		op.Text = p.internString("-" + p.tok.text)
		p.advance()
	case tokString:
		op.Kind = OperandString
		op.Text = p.internToken(p.tok)
		p.advance()
	default:
		return op, p.errHere("expected literal value (number or string) for partition bound")
	}
	// Accept optional PostgreSQL cast suffix (e.g. '2026-01-01'::timestamptz).
	if p.tok.kind == tokDoubleColon {
		p.advance()
		if _, _, _, _, _, err := p.parseColumnTypeWithSerial(); err != nil {
			return op, err
		}
	}
	return op, nil
}

func (p *Parser) parsePartitionCutoffExpr() (*Operand, error) {
	startPos := p.tok.pos
	// Accept NOW() [- INTERVAL '<dur>' | - '<dur>'] or CURRENT_TIMESTAMP [- ...]
	if tokenTextEqual(p.tok, "NOW") || tokenTextEqual(p.tok, "CURRENT_TIMESTAMP") {
		p.advance()
		if p.tok.kind == tokLParen {
			p.advance()
			if err := p.expect(tokRParen, "')' after NOW()"); err != nil {
				return nil, err
			}
		}
		if p.tok.kind == tokMinus || p.tok.kind == tokPlus {
			sign := "-"
			if p.tok.kind == tokPlus {
				sign = "+"
			}
			p.advance()
			if tokenTextEqual(p.tok, "INTERVAL") {
				p.advance()
			}
			if p.tok.kind != tokString && p.tok.kind != tokNumber {
				return nil, p.errHere("expected duration literal after NOW() +/-")
			}
			dur := p.internToken(p.tok)
			if p.tok.kind == tokNumber {
				dur = p.internString(p.tok.text)
			}
			p.advance()
			return &Operand{
				Kind: OperandString,
				Text: p.internString("NOW()" + sign + dur),
				Pos:  startPos,
			}, nil
		}
		return &Operand{
			Kind: OperandString,
			Text: "NOW()",
			Pos:  startPos,
		}, nil
	}
	op, err := p.parsePartitionLiteralOperand()
	if err != nil {
		return nil, err
	}
	return &op, nil
}

func (p *Parser) applyOnCommitClause() error {
	action, onPos, err := p.parseOnCommitClause()
	if err != nil {
		return err
	}
	if !p.tbl.Temporary {
		return p.errAt(onPos, "ON COMMIT can only be used on temporary tables")
	}
	p.tbl.OnCommit = action
	return nil
}

func (p *Parser) parseOnCommitClause() (TempTableOnCommit, int, error) {
	pos := p.tok.pos
	p.advance() // ON
	if !tokenTextEqual(p.tok, "COMMIT") {
		return OnCommitPreserveRows, pos, p.errHere("expected COMMIT after ON in CREATE TABLE")
	}
	p.advance() // COMMIT
	switch {
	case tokenTextEqual(p.tok, "PRESERVE"):
		p.advance()
		if err := p.expectKeyword(kwRows, "ROWS after ON COMMIT PRESERVE"); err != nil {
			return OnCommitPreserveRows, pos, err
		}
		return OnCommitPreserveRows, pos, nil
	case p.atKeyword(kwDelete):
		p.advance()
		if err := p.expectKeyword(kwRows, "ROWS after ON COMMIT DELETE"); err != nil {
			return OnCommitPreserveRows, pos, err
		}
		return OnCommitDeleteRows, pos, nil
	case p.atKeyword(kwDrop):
		p.advance()
		return OnCommitDrop, pos, nil
	default:
		return OnCommitPreserveRows, pos, p.errHere("expected PRESERVE ROWS, DELETE ROWS, or DROP after ON COMMIT")
	}
}

func (p *Parser) parseTableItems() error {
	p.advance() // '('
	if p.tok.kind == tokRParen {
		return p.errHere("a column list may not be empty; write CREATE TABLE without one to declare a table with no schema")
	}
	columns := p.cols[:0]
	keys := p.keyPaths[:0]
	for {
		var constraintName string
		if tokenTextEqual(p.tok, "CONSTRAINT") {
			p.advance()
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return err
			}
			constraintName = cname
		}
		if p.atKeyword(kwPrimary) {
			pos := p.tok.pos
			if len(keys) != 0 {
				return p.errAt(pos, "PRIMARY KEY is declared twice")
			}
			p.tbl.PrimaryKeyPos = pos
			var err error
			keys, err = p.parsePrimaryKeyList(keys)
			if err != nil {
				return err
			}
		} else if p.atKeyword(kwUnique) {
			uPaths, err := p.parseColumnPathList("UNIQUE")
			if err != nil {
				return err
			}
			p.ddlUnique = append(p.ddlUnique, uPaths)
			p.tbl.UniqueConstraints = p.ddlUnique
		} else if tokenTextEqual(p.tok, "CHECK") {
			chk, chkSQL, err := p.parseCheckConstraint()
			if err != nil {
				return err
			}
			p.ddlChecks = append(p.ddlChecks, chk)
			p.ddlCheckSQL = append(p.ddlCheckSQL, chkSQL)
			p.ddlCheckNames = append(p.ddlCheckNames, constraintName)
			p.tbl.CheckConstraints = p.ddlChecks
			p.tbl.CheckSQLs = p.ddlCheckSQL
			p.tbl.CheckNames = p.ddlCheckNames
		} else if tokenTextEqual(p.tok, "FOREIGN") {
			fk, err := p.parseForeignKeyConstraint(constraintName)
			if err != nil {
				return err
			}
			p.ddlFKs = append(p.ddlFKs, fk)
			p.tbl.ForeignKeys = p.ddlFKs
		} else if tokenTextEqual(p.tok, "EXCLUDE") {
			ex, err := p.parseExcludeConstraint(constraintName)
			if err != nil {
				return err
			}
			p.ddlExcludes = append(p.ddlExcludes, ex)
			p.tbl.Excludes = p.ddlExcludes
		} else {
			column, err := p.parseColumnDef()
			if err != nil {
				return err
			}
			columns = append(columns, column)
			if len(columns) > maxClauseItems {
				return p.errfAt(column.Pos, "a table may declare at most %d columns", maxClauseItems)
			}
			if column.PrimaryKey {
				if len(keys) != 0 {
					return p.errAt(column.Pos, "PRIMARY KEY is declared twice")
				}
				p.tbl.PrimaryKeyPos = column.Pos
				keys = append(keys, column.Path)
			}
			if column.ForeignKey != nil {
				fk := *column.ForeignKey
				p.ddlFKs = append(p.ddlFKs, fk)
				p.tbl.ForeignKeys = p.ddlFKs
			}
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	p.cols, p.keyPaths = columns, keys
	p.tbl.Columns = columns
	if len(keys) != 0 {
		p.tbl.PrimaryKey = keys
	}
	return p.expect(tokRParen, "')'")
}

// validateTable enforces the rules a declared schema has to satisfy before it
// can be lowered, with a position.
func (p *Parser) validateTable() error {
	for i := range p.tbl.Columns {
		column := &p.tbl.Columns[i]
		for j := 0; j < i; j++ {
			if sameSpec(p.tbl.Columns[j].Path, column.Path) {
				return p.errfAt(column.Pos, "column %q is declared twice", column.Path.Spec())
			}
		}
	}
	for i, key := range p.tbl.PrimaryKey {
		for j := 0; j < i; j++ {
			if sameSpec(p.tbl.PrimaryKey[j], key) {
				return p.errfAt(p.tbl.PrimaryKeyPos, "PRIMARY KEY names %q twice", key.Spec())
			}
		}
		// A key path declared as a column must be a scalar, because a key is
		// derived from a value and a container has no derivation. Checking it
		// here, against the declaration, is what keeps the failure at the byte
		// the author wrote rather than at the first document that violated it.
		for j := range p.tbl.Columns {
			column := &p.tbl.Columns[j]
			if !sameSpec(column.Path, key) {
				continue
			}
			if column.explicitNull {
				return p.errfAt(column.Pos,
					"PRIMARY KEY names %q, which has an explicit NULL constraint: a key must be present in every document", key.Spec())
			}
			// PRIMARY KEY implies NOT NULL even when it is table-level. The
			// parser initially includes TypeNull because SQL columns are
			// nullable by default; remove that implicit bit before validating
			// the key's scalar domain.
			column.Required = true
			column.Type &^= TypeNull
			if column.Type == 0 {
				return p.errfAt(column.Pos,
					"PRIMARY KEY names %q, whose NULL type has no non-null key value: a key must be present in every document", key.Spec())
			}
			if column.Type&(TypeArray|TypeObject) != 0 {
				return p.errfAt(column.Pos,
					"PRIMARY KEY names %q, which is declared %s: a key is derived from a scalar value, and a container has no ordering to derive one from",
					key.Spec(), column.Type)
			}
		}
	}
	if p.tbl.PartitionBy != nil && p.tbl.PartitionBy.Column != nil && len(p.tbl.Columns) > 0 {
		partCol := p.tbl.PartitionBy.Column
		found := false
		for j := range p.tbl.Columns {
			column := &p.tbl.Columns[j]
			if !sameSpec(column.Path, partCol) {
				continue
			}
			found = true
			if column.Type&(TypeArray|TypeObject) != 0 {
				return p.errfAt(partCol.Pos,
					"PARTITION BY RANGE column %q cannot have type %s", partCol.Spec(), column.Type)
			}
			break
		}
		if !found {
			return p.errfAt(partCol.Pos, "PARTITION BY RANGE column %q does not exist in table definition", partCol.Spec())
		}
	}
	return nil
}
