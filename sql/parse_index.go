package sql

// --- CREATE INDEX ------------------------------------------------------------

func (p *Parser) parseIndexName(expected string) (string, error) {
	head := p.tok
	name, err := p.parseAliasName(expected)
	if err != nil || p.tok.kind != tokDot {
		return name, err
	}
	if !isPublicSchemaToken(head) {
		return "", p.errHere("qualified index names outside public are not supported")
	}
	p.advance()
	return p.parseAliasName("an index name after public.")
}

func (p *Parser) parseCreateIndex(unique bool) error {
	p.idx = CreateIndexStmt{Unique: unique}
	p.out = &p.sel
	*p.out = SelectStmt{}
	if tokenTextEqual(p.tok, "CONCURRENTLY") {
		p.advance()
	}
	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.idx.IfNotExists = exists
	if !p.atKeyword(kwOn) {
		name, err := p.parseIndexName("an index name or ON")
		if err != nil {
			return err
		}
		p.idx.Name, p.idx.HasName = name, true
	}
	if err := p.expectKeyword(kwOn, "ON"); err != nil {
		return err
	}
	if tokenTextEqual(p.tok, "ONLY") {
		p.advance()
	}
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.idx.Table, p.idx.Pos = name, pos
	p.beginFilter(name, pos)
	if err := p.rejectAlias(); err != nil {
		return err
	}
	hasUsing := false
	if p.atKeyword(kwUsing) {
		p.advance() // USING
		method, err := p.parseIndexMethod()
		if err != nil {
			return err
		}
		p.idx.Method = method
		hasUsing = true
	}
	if p.tok.kind != tokLParen {
		return p.errHere("expected '(' after the table name: an index names the paths it indexes")
	}
	p.advance()
	paths := p.idxPaths[:0]
	var opClasses []string
	for {
		path, opClass, err := p.parseIndexPath()
		if err != nil {
			return err
		}
		paths = append(paths, path)
		if opClass != "" || len(opClasses) != 0 {
			for len(opClasses) < len(paths)-1 {
				opClasses = append(opClasses, "")
			}
			opClasses = append(opClasses, opClass)
		}
		if len(paths) > maxIndexColumns {
			return p.errfAt(path.Pos, "an index may name at most %d paths", maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	p.idxPaths = paths
	p.idx.Paths = paths
	if len(opClasses) != 0 {
		p.idx.OpClasses = opClasses
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return err
	}
	for {
		switch {
		case p.tok.kind == tokIdent && tokenTextEqual(p.tok, "INCLUDE"):
			p.advance() // INCLUDE
			if err := p.expect(tokLParen, "'(' after INCLUDE"); err != nil {
				return err
			}
			for {
				incPath, err := p.parsePath(false)
				if err != nil {
					return err
				}
				p.idx.Include = append(p.idx.Include, incPath)
				if len(p.idx.Include) > maxClauseItems {
					return p.errfAt(incPath.Pos, "INCLUDE may name at most %d paths", maxClauseItems)
				}
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
			if err := p.expect(tokRParen, "')' after INCLUDE (...)"); err != nil {
				return err
			}
		case p.atKeyword(kwNulls):
			p.advance() // NULLS
			if p.atKeyword(kwNot) {
				return p.featureNotSupportedHere("NULLS NOT DISTINCT is not supported: a unique index accepts any number of nulls")
			}
			if err := p.expectKeyword(kwDistinct, "DISTINCT"); err != nil {
				return err
			}
		case p.atKeyword(kwWith):
			if err := p.parseIndexWithParams(); err != nil {
				return err
			}
		case p.atKeyword(kwWhere):
			p.advance() // WHERE
			where, err := p.parseExpr(ctxWhere)
			if err != nil {
				return err
			}
			p.idx.Where = where
		case p.atKeyword(kwUsing):
			if hasUsing {
				return p.errHere("duplicate USING clause in CREATE INDEX")
			}
			p.advance() // USING
			method, err := p.parseIndexMethod()
			if err != nil {
				return err
			}
			p.idx.Method = method
			hasUsing = true
		default:
			goto indexDone
		}
	}
indexDone:
	if p.idx.Method == "tin" && len(p.idx.Paths) != 1 {
		return p.errHere("USING tin indexes one text path; compound full-text indexes are not supported")
	}
	if p.idx.Method == "hnsw" || p.idx.Method == "sparse" {
		if len(p.idx.Paths) != 1 {
			return p.errfHere("USING %s indexes one vector path; compound indexes are not supported", p.idx.Method)
		}
		if p.idx.Unique {
			return p.featureNotSupportedHere("access method " + p.idx.Method + " does not support unique indexes")
		}
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.resolveDefinitionPaths(); err != nil {
		return err
	}
	for i, path := range p.idx.Paths {
		for j := 0; j < i; j++ {
			if sameSpec(p.idx.Paths[j], path) {
				return p.errfAt(path.Pos, "index path %q is named twice", path.Spec())
			}
		}
	}
	return nil
}

// parseIndexWithParams parses optional CREATE INDEX ... WITH (k = v, ...) storage
// parameters such as WITH (m = 16, ef_construction = 64) for HNSW indexes.
func (p *Parser) parseIndexWithParams() error {
	if len(p.idx.WithParams) != 0 {
		return p.errHere("duplicate WITH clause in CREATE INDEX")
	}
	params, err := p.parseWithParams()
	if err != nil {
		return err
	}
	p.idx.WithParams = params
	return nil
}

// parseWithParams parses WITH (k = v, ...) into parameters in source order,
// with names lowercased and a bare k meaning k = on. CREATE INDEX storage
// parameters and CREATE PROPERTY GRAPH options share it. The current token is
// WITH.
func (p *Parser) parseWithParams() ([]IndexStorageParam, error) {
	p.advance() // WITH
	if err := p.expect(tokLParen, "'(' after WITH"); err != nil {
		return nil, err
	}
	if p.tok.kind == tokRParen {
		return nil, p.errHere("WITH (...) storage parameter list may not be empty")
	}
	params := p.ddlParams[:0]
	for {
		paramPos := p.tok.pos
		rawName, err := p.parseAliasName("a storage parameter name")
		if err != nil {
			return nil, err
		}
		paramName := p.internLowerASCII(rawName)
		paramValue := "on"
		if p.tok.kind == tokEq {
			p.advance()
			switch p.tok.kind {
			case tokNumber:
				paramValue = p.internString(p.tok.text)
				p.advance()
			case tokString:
				paramValue = p.internToken(p.tok)
				p.advance()
			case tokIdent:
				paramValue = p.internString(p.tok.text)
				p.advance()
			default:
				return nil, p.errHere("expected a storage parameter value after '='")
			}
		}
		params = append(params, IndexStorageParam{
			Name:  paramName,
			Value: paramValue,
			Pos:   paramPos,
		})
		if len(params) > maxClauseItems {
			return nil, p.errfAt(paramPos, "WITH clause may declare at most %d parameters", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after WITH (...)"); err != nil {
		return nil, err
	}
	p.ddlParams = params
	return params, nil
}

// parseIndexMethod reads the access method after USING. USING btree is accepted
// as an alias for the default exact scalar posting index (Method == ""); tin,
// hnsw, gin, and gist preserve their canonical lowercase method names.
func (p *Parser) parseIndexMethod() (string, error) {
	name, err := p.parseAliasName("an index method after USING")
	if err != nil {
		return "", err
	}
	switch {
	case equalFoldASCII(name, "btree"):
		return "", nil
	case equalFoldASCII(name, "tin"):
		return "tin", nil
	case equalFoldASCII(name, "hnsw"):
		return "hnsw", nil
	case equalFoldASCII(name, "gin"):
		return "gin", nil
	case equalFoldASCII(name, "gist"):
		return "gist", nil
	case equalFoldASCII(name, "sparse"):
		return "sparse", nil
	case equalFoldASCII(name, "ivfflat"):
		return "ivfflat", nil
	default:
		return "", p.errHere("INDEX ... USING names an unknown method: supported methods are btree, tin, hnsw, gin, gist, sparse, and ivfflat")
	}
}

// parseIndexPath reads one indexed path or scalar expression, accepting
// optional PostgreSQL operator classes (e.g. vector_cosine_ops, gin_trgm_ops)
// and per-key ASC/DESC and NULLS FIRST/LAST modifiers.
func (p *Parser) parseIndexPath() (*PathExpr, string, error) {
	var path *PathExpr
	if p.startsComputedGroupKey() {
		pos := p.tok.pos
		expr, err := p.parseScalarExpression(scalarSelect)
		if err != nil {
			return nil, "", err
		}
		if expr.Kind != ScalarPath {
			p.indexExpr(pos)
		}
		path = firstScalarPath(expr)
		if path == nil {
			return nil, "", p.errAt(expr.Pos, "expression index must reference at least one document path")
		}
	} else {
		var err error
		path, err = p.parsePath(false)
		if err != nil {
			return nil, "", err
		}
		if scalarContinues(p.tok) {
			p.indexExpr(path.Pos)
			left := p.scalarFromColumn(ResultColumn{Path: path, Pos: path.Pos})
			if _, err := p.continueScalarExpression(left, scalarSelect); err != nil {
				return nil, "", err
			}
		}
	}
	if len(path.Segments) == 0 {
		return nil, "", p.errAt(path.Pos, "an index names a path inside the document; \"$doc\" denotes the whole replacement document")
	}
	if p.atKeyword(kwCollate) {
		return nil, "", p.featureNotSupportedHere("COLLATE is not supported: strings compare by decoded content")
	}
	opClass := p.parseOptionalOpClass()
	if p.atKeyword(kwAsc) || p.atKeyword(kwDesc) {
		p.advance()
	}
	if p.atKeyword(kwNulls) {
		p.advance()
		if tokenTextEqual(p.tok, "FIRST") || tokenTextEqual(p.tok, "LAST") {
			p.advance()
		} else {
			return nil, "", p.errHere("expected FIRST or LAST after NULLS")
		}
	}
	return path, opClass, nil
}

func (p *Parser) parseOptionalOpClass() string {
	if p.tok.kind != tokIdent || p.tok.kw != kwNone {
		return ""
	}
	if isPublicSchemaToken(p.tok) {
		peek := p.lx
		if peek.next().kind == tokDot {
			p.advance() // public
			p.advance() // '.'
		}
	}
	if p.tok.kind != tokIdent || p.tok.kw != kwNone {
		return ""
	}
	opClass := p.internString(p.tok.text)
	p.advance()
	return opClass
}

func (p *Parser) indexExpr(pos int) {
	if !p.idx.HasExpr {
		p.idx.HasExpr, p.idx.ExprPos = true, pos
	}
}

func firstScalarPath(expr *ScalarExpr) *PathExpr {
	if expr == nil {
		return nil
	}
	if expr.Kind == ScalarPath && expr.Path != nil {
		return expr.Path
	}
	if p := firstScalarPath(expr.Left); p != nil {
		return p
	}
	if p := firstScalarPath(expr.Right); p != nil {
		return p
	}
	for i := range expr.Whens {
		if p := firstScalarPath(expr.Whens[i].Match); p != nil {
			return p
		}
		if p := firstScalarPath(expr.Whens[i].Result); p != nil {
			return p
		}
	}
	return firstScalarPath(expr.Else)
}
