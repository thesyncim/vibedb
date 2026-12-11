package sql

import "strings"

func (p *Parser) parseCreateView(materializedPos int, orReplace bool) error {
	p.view = CreateViewStmt{
		Materialized: materializedPos >= 0,
		OrReplace:    orReplace,
	}
	if p.acceptKeyword(kwIf) {
		if err := p.expectKeyword(kwNot, "NOT after IF"); err != nil {
			return err
		}
		if err := p.expectKeyword(kwExists, "EXISTS after IF NOT"); err != nil {
			return err
		}
		if orReplace {
			return p.errHere("CREATE OR REPLACE VIEW cannot be combined with IF NOT EXISTS")
		}
		p.view.IfNotExists = true
	}
	name, pos, err := p.parseViewName()
	if err != nil {
		return err
	}
	p.view.Name, p.view.Pos = name, pos
	if p.tok.kind == tokLParen {
		if err := p.parseViewColumnNames(); err != nil {
			return err
		}
	}
	if err := p.expectKeyword(kwAs, "AS before the view query"); err != nil {
		return err
	}
	p.view.QueryPos = p.tok.pos
	p.out = &p.sel
	*p.out = SelectStmt{}
	if materializedPos >= 0 {
		p.allowTrailingWithData = true
		p.trailingWithDataPos = -1
		defer func() {
			p.allowTrailingWithData = false
		}()
	}
	if err := p.parseStatement(); err != nil {
		return err
	}
	p.view.Query = &p.sel
	if p.sel.Params != 0 {
		position := firstParameterPosition(
			p.lx.src, p.view.QueryPos,
		)
		return newFeatureNotSupportedError(
			p.lx.src, position,
			"stored view definitions cannot contain parameters; place the predicate and its placeholder in the statement that reads the view",
		)
	}
	queryEnd := len(p.lx.src)
	if materializedPos >= 0 && p.trailingWithDataPos >= 0 {
		queryEnd = p.trailingWithDataPos
	}
	p.view.QuerySQL = p.internString(normalizedViewQuery(
		p.lx.src[p.view.QueryPos:queryEnd],
	))
	return nil
}

func (p *Parser) parseTrailingWithData() error {
	p.trailingWithDataPos = p.tok.pos
	p.advance() // WITH
	if p.acceptKeyword(kwNot) {
		return p.errHere("expected DATA or NO DATA after WITH")
	}
	withNoData := false
	if tokenTextEqual(p.tok, "NO") {
		withNoData = true
		p.advance()
	}
	if !tokenTextEqual(p.tok, "DATA") {
		return p.errHere("expected DATA or NO DATA after WITH")
	}
	p.advance()
	p.view.WithNoData = withNoData
	return nil
}

func (s *setExpressionParser) parseTrailingWithData() error {
	s.owner.trailingWithDataPos = s.tok.pos
	s.advance() // WITH
	withNoData := false
	if tokenTextEqual(s.tok, "NO") {
		withNoData = true
		s.advance()
	}
	if !tokenTextEqual(s.tok, "DATA") {
		return s.errHere("expected DATA or NO DATA after WITH")
	}
	s.advance()
	s.owner.view.WithNoData = withNoData
	return nil
}

func (p *Parser) parseViewColumnNames() error {
	p.advance() // '('
	if p.tok.kind == tokRParen {
		return p.errHere("a view column list may not be empty")
	}
	names := p.cteNameScratch[:0]
	positions := p.cteAliasPosScratch[:0]
	for {
		position := p.tok.pos
		name, err := p.parseAliasName("a view output column name")
		if err != nil {
			return err
		}
		for i := range names {
			if names[i] == name {
				return p.errfAt(position, "view output column %q is declared twice", name)
			}
		}
		names = append(names, name)
		positions = append(positions, position)
		if len(names) > maxClauseItems {
			return p.errfAt(position, "a view may declare at most %d output columns", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return err
	}
	ownedNames := p.names.allocDirty(len(names))
	copy(ownedNames, names)
	ownedPositions := p.ints.allocDirty(len(positions))
	copy(ownedPositions, positions)
	p.cteNameScratch, p.cteAliasPosScratch = names, positions
	p.view.Columns, p.view.ColumnPos = ownedNames, ownedPositions
	return nil
}

func (p *Parser) parseDropView(materialized bool) error {
	p.dropView = DropViewStmt{Materialized: materialized}
	if p.acceptKeyword(kwIf) {
		if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
			return err
		}
		p.dropView.IfExists = true
	}
	name, pos, err := p.parseViewName()
	if err != nil {
		return err
	}
	p.dropView.Name, p.dropView.Pos = name, pos
	switch {
	case tokenTextEqual(p.tok, "RESTRICT"):
		p.dropView.Restrict = true
		p.dropView.BehaviorPos = p.tok.pos
		p.advance()
	case tokenTextEqual(p.tok, "CASCADE"):
		position := p.tok.pos
		p.advance()
		if err := p.expectEnd(); err != nil {
			return err
		}
		if materialized {
			return newFeatureNotSupportedError(
				p.lx.src, position,
				"DROP MATERIALIZED VIEW CASCADE is not supported; drop dependent views explicitly in dependency order",
			)
		}
		return newFeatureNotSupportedError(
			p.lx.src, position,
			"DROP VIEW CASCADE is not supported; drop dependent views explicitly in dependency order",
		)
	}
	return p.expectEnd()
}

func (p *Parser) parseRefreshMaterializedView() error {
	p.refreshMatView = RefreshMaterializedViewStmt{}
	p.advance() // REFRESH
	if err := p.expectKeyword(kwMaterialized, "MATERIALIZED after REFRESH"); err != nil {
		return err
	}
	if err := p.expectKeyword(kwView, "VIEW after REFRESH MATERIALIZED"); err != nil {
		return err
	}
	if tokenTextEqual(p.tok, "CONCURRENTLY") {
		p.refreshMatView.Concurrently = true
		p.advance()
	}
	name, pos, err := p.parseViewName()
	if err != nil {
		return err
	}
	p.refreshMatView.Name, p.refreshMatView.Pos = name, pos
	if tokenTextEqual(p.tok, "WITH") {
		p.advance()
		if tokenTextEqual(p.tok, "NO") {
			p.refreshMatView.WithNoData = true
			p.advance()
		}
		if !tokenTextEqual(p.tok, "DATA") {
			return p.errHere("expected DATA or NO DATA after WITH")
		}
		p.advance()
	}
	return p.expectEnd()
}

func (p *Parser) parseAnalyze() error {
	p.analyze = AnalyzeStmt{Pos: p.tok.pos}
	p.advance() // ANALYZE / ANALYSE
	if p.tok.kind == tokEOF || p.tok.kind == tokSemicolon {
		return p.expectEnd()
	}
	name, pos, err := p.parseCollectionName()
	if err != nil {
		return err
	}
	p.analyze.Table, p.analyze.Pos = name, pos
	if p.tok.kind == tokLParen {
		if err := p.parseAnalyzeColumnNames(); err != nil {
			return err
		}
	}
	return p.expectEnd()
}

func (p *Parser) parseAnalyzeColumnNames() error {
	p.advance() // '('
	if p.tok.kind == tokRParen {
		return p.errHere("an ANALYZE column list may not be empty")
	}
	names := p.cteNameScratch[:0]
	positions := p.cteAliasPosScratch[:0]
	for {
		position := p.tok.pos
		name, err := p.parseAliasName("a column name")
		if err != nil {
			return err
		}
		names = append(names, name)
		positions = append(positions, position)
		if len(names) > maxClauseItems {
			return p.errfAt(position, "ANALYZE may list at most %d columns", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return err
	}
	ownedNames := p.names.allocDirty(len(names))
	copy(ownedNames, names)
	ownedPositions := p.ints.allocDirty(len(positions))
	copy(ownedPositions, positions)
	p.cteNameScratch, p.cteAliasPosScratch = names, positions
	p.analyze.Columns, p.analyze.ColumnPos = ownedNames, ownedPositions
	return nil
}

func (p *Parser) parseViewName() (string, int, error) {
	position := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if err := p.checkNameable("a view name"); err != nil {
			return "", position, err
		}
	case tokQuotedIdent:
	default:
		return "", position, p.errHere("expected a view name")
	}
	if p.tok.text == "" {
		return "", position, p.errHere("a view name may not be empty")
	}
	name := p.internToken(p.tok)
	p.advance()
	if p.tok.kind == tokDot {
		return "", position, p.errHere("qualified view names (schema.view) are not supported")
	}
	return name, position, nil
}

func normalizedViewQuery(source string) string {
	query := strings.TrimSpace(source)
	if strings.HasSuffix(query, ";") {
		query = strings.TrimSpace(query[:len(query)-1])
	}
	return query
}

func firstParameterPosition(source string, start int) int {
	if start < 0 || start > len(source) {
		return max(start, 0)
	}
	lexer := lexer{src: source[start:]}
	for {
		token := lexer.next()
		switch token.kind {
		case tokParam:
			return start + token.pos
		case tokEOF, tokError:
			return start
		}
	}
}
