package sql

// --- FROM and JOIN ---------------------------------------------------------

func (p *Parser) parseFrom() error {
	ref, err := p.parseTableRef(JoinNone)
	if err != nil {
		return err
	}
	if err := p.appendFromRef(ref); err != nil {
		return err
	}
	// PostgreSQL's grammar gives explicit JOIN tighter binding than the comma
	// in a from_list. The flat public AST can represent a comma after a complete
	// joined table exactly, and a comma-only tail exactly, because both lower to
	// the existing condition-free CROSS product. It cannot yet represent the
	// right-hand join tree in `a, b JOIN c ON ...` without changing ON scope (or
	// RIGHT/FULL unmatched-row multiplicity), so retain that boundary and refuse
	// the mixed tail below rather than silently building `(a CROSS b) JOIN c`.
	afterCommaItem := false
	for {
		if p.tok.kind == tokComma {
			p.advance()
			ref, err = p.parseTableRef(JoinCross)
			if err != nil {
				return err
			}
			if p.correlation != nil {
				if err := p.rejectLateralForwardAlias(ref.Alias, len(p.from)); err != nil {
					return err
				}
			}
			if err := p.appendFromRef(ref); err != nil {
				return err
			}
			afterCommaItem = true
			continue
		}
		if afterCommaItem && p.startsExplicitJoin() {
			return newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"an explicit JOIN after a comma-separated FROM item requires PostgreSQL's right-hand join grouping, which is not supported yet; put the joined tables in a derived SELECT or write an equivalent explicit join tree",
			)
		}
		done, err := p.parseJoin()
		if err != nil {
			return err
		}
		if done {
			p.out.From = p.from
			return nil
		}
	}
}

func (p *Parser) startsExplicitJoin() bool {
	return p.atKeyword(kwJoin) || p.atKeyword(kwInner) ||
		p.atKeyword(kwLeft) || p.atKeyword(kwRight) ||
		p.atKeyword(kwFull) || p.atKeyword(kwCross)
}

func (p *Parser) appendFromRef(ref TableRef) error {
	p.from = append(p.from, ref)
	p.out.From = p.from
	if len(p.from) > maxClauseItems {
		return p.errfAt(ref.Pos, "a statement may join at most %d tables", maxClauseItems)
	}
	return nil
}

// parseJoin parses one JOIN clause, reporting true when the next token does not
// open one.
func (p *Parser) parseJoin() (bool, error) {
	join := JoinInner
	switch {
	case p.acceptKeyword(kwLeft):
		join = JoinLeft
		p.acceptKeyword(kwOuter)
	case p.acceptKeyword(kwRight):
		join = JoinRight
		p.acceptKeyword(kwOuter)
	case p.acceptKeyword(kwFull):
		join = JoinFull
		p.acceptKeyword(kwOuter)
	case p.acceptKeyword(kwCross):
		join = JoinCross
	case p.atKeyword(kwOuter):
		return false, p.errHere("OUTER must follow LEFT, RIGHT, or FULL")
	case p.atKeyword(kwNatural):
		return false, newFeatureNotSupportedError(
			p.lx.src, p.tok.pos,
			"NATURAL JOIN is not supported: schemaless documents have no declared columns to infer faithfully; write USING explicitly or write ON explicitly",
		)
	}
	if join == JoinInner {
		p.acceptKeyword(kwInner)
	}
	if !p.acceptKeyword(kwJoin) {
		if join != JoinInner {
			return false, p.errHere("expected JOIN after join type")
		}
		return true, nil
	}
	ref, err := p.parseTableRef(join)
	if err != nil {
		return false, err
	}
	if p.correlation != nil {
		if err := p.rejectLateralForwardAlias(ref.Alias, len(p.from)); err != nil {
			return false, err
		}
	}
	var cond *JoinCond
	if join != JoinCross {
		if ref.Lateral != nil && p.atKeyword(kwUsing) {
			return false, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"JOIN LATERAL ... USING is not supported yet; write the equivalent ON predicate explicitly",
			)
		}
		if p.acceptKeyword(kwUsing) {
			cond, err = p.parseUsingCond(len(p.from))
		} else {
			if err := p.expectKeyword(kwOn, "ON or USING after a JOIN"); err != nil {
				return false, err
			}
			cond, err = p.parseJoinCondWithCurrent(ref)
		}
	} else if p.atKeyword(kwOn) || p.atKeyword(kwUsing) {
		return false, p.errHere("CROSS JOIN has no ON or USING condition")
	}
	if err != nil {
		return false, err
	}
	ref.On = cond
	return false, p.appendFromRef(ref)
}

// parseJoinCondWithCurrent exposes the relation currently being joined while
// validating ON syntax. Ordinary ON paths are resolved after the complete FROM
// list is parsed, but a nested predicate subquery resolves immediately in its
// child parser and must see both the accumulated left side and this relation.
func (p *Parser) parseJoinCondWithCurrent(ref TableRef) (*JoinCond, error) {
	base := len(p.from)
	p.from = append(p.from, ref)
	p.out.From = p.from
	condition, err := p.parseJoinCond()
	p.from = p.from[:base]
	p.out.From = p.from
	return condition, err
}

// parseUsingCond lowers every simple name to one explicitly bound equality.
func (p *Parser) parseUsingCond(joinSource int) (*JoinCond, error) {
	pos := p.tok.pos
	if err := p.expect(tokLParen, "'(' after USING"); err != nil {
		return nil, err
	}
	baseKeys := len(p.joinKeyScratch)
	baseNames := len(p.joinNameScratch)
	cond, err := p.parseUsingColumns(joinSource, pos, baseKeys, baseNames)
	p.joinKeyScratch = p.joinKeyScratch[:baseKeys]
	p.joinNameScratch = p.joinNameScratch[:baseNames]
	return cond, err
}

func (p *Parser) parseUsingColumns(joinSource, pos, baseKeys, baseNames int) (*JoinCond, error) {
	for {
		path, err := p.parsePath(false)
		if err != nil {
			return nil, err
		}
		// USING has supplied both bindings, so remove parsePath's unresolved
		// registration and clone it into the two explicit operands.
		if n := len(p.pending); n != 0 && p.pending[n-1].path == path {
			p.pending = p.pending[:n-1]
		}
		if len(path.Segments) != 1 || path.Segments[0].IsIndex {
			return nil, p.errAt(path.Pos, "USING accepts simple field names")
		}
		name := path.Segments[0].Key
		for _, previous := range p.joinNameScratch[baseNames:] {
			if previous == name {
				return nil, p.errfAt(path.Pos, "USING column %q is listed twice", name)
			}
		}
		left := p.boundPath(path, joinSource-1)
		if merged := p.priorUsingMerge(name, joinSource); merged != 0 {
			left.MergedUsing = int32(merged)
		} else if joinSource > 1 {
			return nil, p.errfAt(path.Pos,
				"USING column %q is ambiguous on the accumulated left relation; qualify an ON condition, or merge that name in an earlier USING clause",
				name)
		}
		right := p.boundPath(path, joinSource)
		p.joinKeyScratch = append(p.joinKeyScratch, JoinKeyCond{
			Left: left, Right: right, Pos: path.Pos,
		})
		p.joinNameScratch = append(p.joinNameScratch, name)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after USING"); err != nil {
		return nil, err
	}
	keys := p.joinKeyScratch[baseKeys:]
	keyRun := p.keys.allocDirty(len(keys))
	copy(keyRun, keys)
	names := p.joinNameScratch[baseNames:]
	nameRun := p.names.allocDirty(len(names))
	copy(nameRun, names)
	cond := p.conds.one()
	*cond = JoinCond{
		Left: keyRun[0].Left, Right: keyRun[0].Right, Keys: keyRun,
		Using: true, UsingColumns: nameRun, Pos: pos,
	}
	return cond, nil
}

func (p *Parser) priorUsingMerge(name string, before int) int {
	for i := before - 1; i >= 1; i-- {
		cond := p.from[i].On
		if cond == nil || !cond.Using {
			continue
		}
		for _, column := range cond.UsingColumns {
			if column == name {
				return i
			}
		}
	}
	return 0
}

// boundPath clones a parser-owned path without registering it for deferred
// name resolution. This is used only by USING, whose unqualified name is
// intentionally bound to both sides of the join.
func (p *Parser) boundPath(path *PathExpr, source int) *PathExpr {
	clone := p.paths.one()
	segments := p.segs.allocDirty(len(path.Segments))
	copy(segments, path.Segments)
	*clone = PathExpr{Source: source, JSONStep: path.JSONStep, Segments: segments, Pos: path.Pos}
	return clone
}

func (p *Parser) parseTableRef(join JoinKind) (TableRef, error) {
	ref := TableRef{Join: join, Pos: p.tok.pos}
	if p.atKeyword(kwLateral) {
		lateralPos := p.tok.pos
		if join == JoinNone {
			return ref, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"a leading LATERAL item has no preceding explicit FROM source in this dialect; write CROSS JOIN LATERAL after the source it may reference",
			)
		}
		p.advance()
		if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "UNNEST") {
			head := p.tok
			p.advance()
			if p.tok.kind != tokLParen {
				return ref, p.errHere("expected '(' after LATERAL UNNEST")
			}
			ref.Pos = head.pos
			return p.parseUnnestTableRef(ref, head.pos)
		}
		if p.tok.kind != tokLParen {
			return ref, p.errHere(
				"LATERAL must be followed by a parenthesized SELECT derived table or a function call",
			)
		}
		ref.Pos = p.tok.pos
		return p.parseDerivedTableRef(ref, p.beginLateralCapture(lateralPos))
	}
	switch p.tok.kind {
	case tokIdent:
		if out, ok, err := p.tryParseTableFuncRef(ref, p.tok); ok || err != nil {
			return out, err
		}
		if tokenTextEqual(p.tok, "UNNEST") || tokenTextEqual(p.tok, "GENERATE_SERIES") {
			head := p.tok
			p.advance()
			return p.finishPlainTableName(ref, head)
		}
		if err := p.checkNameable("a table name"); err != nil {
			return ref, err
		}
	case tokQuotedIdent:
	case tokLParen:
		return p.parseDerivedTableRef(ref, nil)
	default:
		return ref, p.errHere("expected a table name")
	}
	if p.tok.text == "" {
		return ref, p.errHere("a table name may not be empty")
	}
	headTok := p.tok
	rawName := p.internToken(headTok)
	ref.Name = rawName
	p.advance()
	defaultAlias := rawName
	qualified := p.tok.kind == tokDot
	if qualified {
		var schemaPrefix string
		isPublic := false
		switch {
		case equalFoldASCII(ref.Name, "pg_catalog"):
			schemaPrefix = "pg_catalog"
		case equalFoldASCII(ref.Name, "information_schema"):
			schemaPrefix = "information_schema"
		case equalFoldASCII(ref.Name, "pg_temp"):
			schemaPrefix = "pg_temp"
		case isPublicSchemaToken(headTok):
			isPublic = true
		default:
			return ref, p.errHere("qualified table names (schema.table) are not supported: a dotted name here would be indistinguishable from a range variable and a field")
		}
		p.advance() // '.'
		switch p.tok.kind {
		case tokIdent:
			if err := p.checkNameable("a catalog table name"); err != nil {
				return ref, err
			}
		case tokQuotedIdent:
		default:
			if isPublic {
				return ref, p.errHere("expected a table name after public.")
			}
			return ref, p.errHere("expected a catalog table name after " + schemaPrefix + ".")
		}
		if schemaPrefix == "pg_catalog" && p.tok.kind == tokIdent {
			if out, ok, err := p.tryParseTableFuncRef(ref, p.tok); ok || err != nil {
				return out, err
			}
		}
		if p.tok.text == "" {
			return ref, p.errHere("a catalog table name may not be empty")
		}
		tableTok := p.tok
		tableName := p.internToken(tableTok)
		p.advance()
		if isPublic {
			ref.Name = p.internTableToken(tableTok)
		} else {
			ref.Name = p.qualifiedName(schemaPrefix, tableName, tableTok.kind == tokIdent)
		}
		defaultAlias = tableName
	} else if headTok.kind == tokIdent && p.activeCTEs.lookup(rawName) == nil {
		ref.Name = p.internTableToken(headTok)
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	// The alias defaults to the table name, so resolution compares
	// against one field rather than two and can never disagree about which of
	// them a qualified path meant.
	ref.Alias, ref.HasAlias = defaultAlias, alias != ""
	if ref.HasAlias {
		ref.Alias = alias
	}
	// As in PostgreSQL, a name with its schema never means a WITH name.
	if definition := p.activeCTEs.lookup(ref.Name); definition != nil && !qualified {
		ref.Kind = RelationCTE
		ref.Query = definition.Query
	}
	if err := p.parseTableColumnAliases(&ref); err != nil {
		return ref, err
	}
	return ref, p.rejectDuplicateRangeAlias(ref)
}

func (p *Parser) tryParseTableFuncRef(ref TableRef, head token) (TableRef, bool, error) {
	if !tokenTextEqual(head, "UNNEST") && !tokenTextEqual(head, "GENERATE_SERIES") && !tokenTextEqual(head, "PARSE_IDENT") {
		return ref, false, nil
	}
	peek := p.lx
	if peek.next().kind != tokLParen {
		if peek.cancelErr != nil {
			p.lx.cancelErr = peek.cancelErr
			return ref, true, peek.cancelErr
		}
		return ref, false, nil
	}
	ref.Name = ""
	switch {
	case tokenTextEqual(head, "UNNEST"):
		p.advance()
		out, err := p.parseUnnestTableRef(ref, ref.Pos)
		return out, true, err
	case tokenTextEqual(head, "GENERATE_SERIES"):
		p.advance()
		out, err := p.parseGenerateSeriesTableRef(ref, ref.Pos)
		return out, true, err
	case tokenTextEqual(head, "PARSE_IDENT"):
		out, err := p.parseScalarFuncTableRef("parse_ident", ref, ref.Pos)
		return out, true, err
	}
	return ref, false, nil
}

func (p *Parser) finishPlainTableName(ref TableRef, head token) (TableRef, error) {
	defaultAlias := p.internToken(head)
	ref.Name = p.internTableToken(head)
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	ref.Alias, ref.HasAlias = defaultAlias, alias != ""
	if alias != "" {
		ref.Alias = alias
	}
	return ref, nil
}

func (p *Parser) rejectDuplicateRangeAlias(ref TableRef) error {
	for i := range p.from {
		if p.from[i].Alias == ref.Alias {
			return p.errfAt(ref.Pos, "range variable %q is declared twice; give one of them a distinct AS alias", ref.Alias)
		}
	}
	return nil
}

// parseTableAlias parses an optional table alias, with or without AS. Unlike a
// column alias the bare form is accepted, because `FROM users u` is the shape
// every join is written in and there is no adjacent path for it to be confused
// with. A bare alias may not be a keyword, so the clause keyword that follows a
// table reference is never eaten as its name.
func (p *Parser) parseTableAlias() (string, error) {
	if p.atKeyword(kwAs) {
		savedLx, savedTok := p.lx, p.tok
		p.advance()
		if tokenTextEqual(p.tok, "OF") {
			p.lx, p.tok = savedLx, savedTok
			return "", nil
		}
		return p.parseAliasName("an alias after AS")
	}
	if p.tok.kind == tokQuotedIdent || (p.tok.kind == tokIdent && !reserved(p.tok.kw) && !tokenTextEqual(p.tok, "FOR")) {
		return p.parseAliasName("an alias")
	}
	return "", nil
}

// parseAsOfSystemTime parses an optional `AS OF SYSTEM TIME <expr>` clause
// immediately following the FROM clause. Supported expressions:
//   - string literal (e.g. '-5s', '-500ms', '2026-05-01T12:00:00Z')
//   - numeric literal (optional leading '-' plus integer/decimal)
//   - follower_read_timestamp()
func (p *Parser) parseAsOfSystemTime() error {
	if !p.atKeyword(kwAs) {
		return nil
	}
	startPos := p.tok.pos
	savedLx, savedTok := p.lx, p.tok
	p.advance()
	if !tokenTextEqual(p.tok, "OF") {
		p.lx, p.tok = savedLx, savedTok
		return nil
	}
	p.advance()
	if !tokenTextEqual(p.tok, "SYSTEM") {
		return p.errHere("expected SYSTEM after AS OF")
	}
	p.advance()
	if !tokenTextEqual(p.tok, "TIME") {
		return p.errHere("expected TIME after AS OF SYSTEM")
	}
	p.advance()
	clause := AsOfSystemTime{Pos: startPos}
	switch p.tok.kind {
	case tokString:
		clause.Raw = p.internToken(p.tok)
		p.advance()
	case tokMinus:
		p.advance()
		if p.tok.kind != tokNumber {
			return p.errHere("expected number after '-' in AS OF SYSTEM TIME")
		}
		clause.Raw = "-" + p.internToken(p.tok)
		p.advance()
	case tokNumber:
		clause.Raw = p.internToken(p.tok)
		p.advance()
	case tokIdent:
		if !tokenTextEqual(p.tok, "FOLLOWER_READ_TIMESTAMP") {
			return p.errHere("AS OF SYSTEM TIME expects a timestamp/duration literal or follower_read_timestamp()")
		}
		p.advance()
		if p.tok.kind != tokLParen {
			return p.errHere("expected '(' after follower_read_timestamp")
		}
		p.advance()
		if p.tok.kind != tokRParen {
			return p.errHere("expected ')' after follower_read_timestamp(")
		}
		p.advance()
		clause.FollowerRead = true
	default:
		return p.errHere("AS OF SYSTEM TIME expects a timestamp/duration literal or follower_read_timestamp()")
	}
	clause.EndPos = p.tok.pos
	if p.tok.kind == tokEOF {
		clause.EndPos = len(p.lx.src)
	}
	p.extensions().AsOf = &clause
	return nil
}

// parseJoinCond parses the complete ON predicate. Resolution later extracts
// every top-level cross-input equality as a composite hash key; the remaining
// expression is evaluated as a residual during pair formation.
func (p *Parser) parseJoinCond() (*JoinCond, error) {
	pos := p.tok.pos
	expr, err := p.parseExpr(ctxJoin)
	if err != nil {
		return nil, err
	}
	cond := p.conds.one()
	*cond = JoinCond{Expr: expr, Pos: pos}
	return cond, nil
}
