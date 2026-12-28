package sql

// Parsing and lexical binding for SELECT CTEs.

func (p *Parser) parseWithClause() error {
	withPos := p.tok.pos
	p.advance() // WITH
	recursive := false
	if p.atKeyword(kwRecursive) {
		recursive = true
		p.advance()
	}

	for {
		name, namePos, err := p.parseCTEName()
		if err != nil {
			return err
		}
		for i := range p.cteScratch {
			if p.cteScratch[i].Name == name {
				return newDuplicateCTEError(
					p.lx.src, namePos, name, p.cteScratch[i].Pos,
				)
			}
		}

		columns, aliasPos, err := p.parseCTEColumnAliases()
		if err != nil {
			return err
		}
		if err := p.expectKeyword(kwAs, "AS after a common table expression name"); err != nil {
			return err
		}

		materialization := CTEMaterializationDefault
		hintPos := -1
		switch {
		case p.atKeyword(kwMaterialized):
			hintPos = p.tok.pos
			materialization = CTEMaterialized
			p.advance()
		case p.atKeyword(kwNot):
			hintPos = p.tok.pos
			p.advance()
			if !p.atKeyword(kwMaterialized) {
				return p.errHere("expected MATERIALIZED after NOT in a common table expression")
			}
			materialization = CTENotMaterialized
			p.advance()
		}

		if err := p.expect(tokLParen, "'(' before a common table expression query"); err != nil {
			return err
		}
		switch {
		case p.atKeyword(kwMerge):
			return newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"MERGE in a common table expression body is not supported",
			)
		case p.atKeyword(kwInsert), p.atKeyword(kwUpdate), p.atKeyword(kwDelete):
			bodyStart := p.tok.pos
			bodyEnd, err := p.skipBalancedParenBody()
			if err != nil {
				return err
			}
			bodySQL := p.lx.src[bodyStart:bodyEnd]
			var sub Parser
			var dml Statement
			if err := sub.ParseStatement(&dml, bodySQL); err != nil {
				return err
			}
			var retStmt *SelectStmt
			switch dml.Kind {
			case KindInsert:
				retStmt = dml.Insert.Returning
			case KindUpdate:
				retStmt = dml.Update.Returning
			case KindDelete:
				retStmt = dml.Delete.Returning
			}
			stub := &SelectStmt{}
			if retStmt != nil {
				stub.Columns = append([]ResultColumn(nil), retStmt.Columns...)
			}
			columnPositions := p.ints.allocDirty(len(aliasPos))
			copy(columnPositions, aliasPos)
			p.cteScratch = append(p.cteScratch, CommonTableExpr{
				Name: name, Columns: columns, ColumnPos: columnPositions,
				Query:           stub,
				MutationSQL:     bodySQL,
				MutationStart:   bodyStart,
				MutationEnd:     bodyEnd,
				Materialization: materialization,
				Pos:             namePos, HintPos: hintPos,
			})
			if len(p.cteScratch) > maxClauseItems {
				return p.errfAt(namePos,
					"a WITH clause may hold at most %d common table expressions", maxClauseItems)
			}
			p.activeCTEs.defs = p.cteScratch
			if p.tok.kind != tokComma {
				goto withDone
			}
			p.advance()
			continue
		case !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) && p.tok.kind != tokLParen:
			return p.errHere("expected SELECT, WITH ... SELECT, or a parenthesized query expression in a common table expression body")
		}

		// activeCTEs contains only earlier siblings at this point. The current
		// definition is appended after its body parses, which is precisely the
		// non-recursive visibility rule.
		var query *SelectStmt
		if p.correlation != nil && p.correlation.capture != nil {
			// A CTE body is a nested lexical query but remains inside the
			// containing LATERAL/predicate correlation context. Its own FROM
			// aliases resolve first; only actual misses reach the outer scopes.
			query, err = p.parseSubqueryScoped(
				false, p.correlation.outerRanges, p.correlation.capture,
			)
		} else {
			query, err = p.parseSubquery(false)
		}
		if err != nil {
			return err
		}
		if recursive {
			if extension := recursiveCTEClauseExtension(p.tok); extension != "" {
				return newFeatureNotSupportedError(
					p.lx.src, p.tok.pos,
					extension+" on a recursive common table expression is not supported yet",
				)
			}
		}
		arityKnown := query.cteOutputArityKnown()
		if arityKnown && len(columns) > len(query.Columns) {
			return newCTEColumnAliasArityError(
				p.lx.src, aliasPos[len(query.Columns)], name,
				len(columns), len(query.Columns),
			)
		}
		columnPositions := p.ints.allocDirty(len(aliasPos))
		copy(columnPositions, aliasPos)
		p.cteScratch = append(p.cteScratch, CommonTableExpr{
			Name: name, Columns: columns, ColumnPos: columnPositions,
			ColumnArityDeferred: len(columns) != 0 && !arityKnown,
			Query:               query,
			Materialization:     materialization,
			Pos:                 namePos, HintPos: hintPos,
		})
		if len(p.cteScratch) > maxClauseItems {
			return p.errfAt(namePos,
				"a WITH clause may hold at most %d common table expressions", maxClauseItems)
		}
		p.activeCTEs.defs = p.cteScratch

		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
withDone:

	definitions := p.ctes.allocDirty(len(p.cteScratch))
	copy(definitions, p.cteScratch)
	p.with = WithClause{CTEs: definitions, Recursive: recursive, Pos: withPos}
	p.out.With = &p.with
	p.activeCTEs.defs = definitions

	// A self/later spelling remains a physical relation candidate. Annotate
	// it only after all sibling names are known; catalog-aware binding can then
	// prefer a real table and report self/forward use only when absent.
	for i := range definitions {
		definitions[i].Query.markDeferredCTEReferences(definitions[i:])
	}
	if recursive {
		if err := validateRecursiveCTEDefinitions(p.lx.src, definitions); err != nil {
			return err
		}
	}
	return nil
}

// cteOutputArityKnown reports whether the SELECT-list cardinality is also the
// result-schema cardinality. A whole-document wildcard is expanded by the
// relation materializer, so the number of expressions alone does not determine it.
// COUNT(*) has a nil path but is one scalar output and remains statically known.
func (s *SelectStmt) cteOutputArityKnown() bool {
	if s.Set != nil {
		return !s.Set.ArityDeferred
	}
	return !s.hasStar()
}

// skipBalancedParenBody advances past the tokens of a parenthesized DML CTE
// body until the matching ')' is consumed, returning the byte offset of ')'.
func (p *Parser) skipBalancedParenBody() (int, error) {
	depth := 1
	for {
		switch p.tok.kind {
		case tokEOF:
			return 0, p.errHere("unclosed '(' in common table expression body")
		case tokError:
			return 0, p.errHere(p.tok.text)
		case tokLParen:
			depth++
		case tokRParen:
			depth--
			if depth == 0 {
				endPos := p.tok.pos
				p.advance() // consume ')'
				return endPos, nil
			}
		}
		p.advance()
	}
}

func (p *Parser) parseCTEName() (string, int, error) {
	pos := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if reserved(p.tok.kw) {
			return "", pos, p.errfHere(
				"expected a common table expression name, but found the reserved word %s; quote it to use it as a name",
				p.tok.text,
			)
		}
		fallthrough
	case tokQuotedIdent:
		if p.tok.text == "" {
			return "", pos, p.errHere("a common table expression name may not be empty")
		}
		name := p.internToken(p.tok)
		p.advance()
		return name, pos, nil
	default:
		return "", pos, p.errHere("expected a common table expression name after WITH")
	}
}

// parseCTEColumnAliases parses the optional list immediately after a CTE name.
// Positions are scratch because only the first excess alias needs to survive,
// and only on the error path after the body output count is known.
func (p *Parser) parseCTEColumnAliases() ([]string, []int, error) {
	if p.tok.kind != tokLParen {
		return nil, nil, nil
	}
	listPos := p.tok.pos
	p.advance()
	p.cteNameScratch = p.cteNameScratch[:0]
	p.cteAliasPosScratch = p.cteAliasPosScratch[:0]
	for {
		pos := p.tok.pos
		switch p.tok.kind {
		case tokIdent, tokQuotedIdent:
			if p.tok.text == "" {
				return nil, nil, p.errHere("a common table expression column alias may not be empty")
			}
		default:
			return nil, nil, p.errHere("expected a column name in the common table expression alias list")
		}
		p.cteNameScratch = append(p.cteNameScratch, p.internToken(p.tok))
		p.cteAliasPosScratch = append(p.cteAliasPosScratch, pos)
		if len(p.cteNameScratch) > maxClauseItems {
			return nil, nil, p.errfAt(listPos,
				"a common table expression alias list may hold at most %d columns", maxClauseItems)
		}
		p.advance()
		switch p.tok.kind {
		case tokRParen:
			p.advance()
			names := p.names.allocDirty(len(p.cteNameScratch))
			copy(names, p.cteNameScratch)
			return names, p.cteAliasPosScratch, nil
		case tokComma:
			p.advance()
		default:
			return nil, nil, p.errHere("expected ',' or ')' after a common table expression column alias")
		}
	}
}

func (scope *cteScope) lookup(name string) *CommonTableExpr {
	for ; scope != nil; scope = scope.outer {
		for i := len(scope.defs) - 1; i >= 0; i-- {
			if scope.defs[i].Name == name {
				return &scope.defs[i]
			}
		}
	}
	return nil
}

func (s *SelectStmt) markDeferredCTEReferences(candidates []CommonTableExpr) {
	if s == nil {
		return
	}
	if s.With != nil {
		for i := range s.With.CTEs {
			s.With.CTEs[i].Query.markDeferredCTEReferences(candidates)
		}
	}
	for i := range s.From {
		ref := &s.From[i]
		switch ref.Kind {
		case RelationTable:
			if ref.UnresolvedCTE.Kind != CTEReferenceNone {
				continue
			}
			for candidate := range candidates {
				if ref.Name != candidates[candidate].Name {
					continue
				}
				kind := CTEReferenceForward
				if candidate == 0 {
					kind = CTEReferenceSelf
				}
				ref.UnresolvedCTE = CTEReferenceMetadata{
					Kind: kind, DefinitionPos: candidates[candidate].Pos,
				}
				break
			}
		case RelationDerived:
			ref.Query.markDeferredCTEReferences(candidates)
		}
	}
	s.Where.markDeferredCTEReferences(candidates)
	s.Having.markDeferredCTEReferences(candidates)
	if s.Set != nil {
		s.Set.Root.markDeferredCTEReferences(s.Set.First, candidates)
	}
}

func (e *SetExpr) markDeferredCTEReferences(
	skip *SelectStmt,
	candidates []CommonTableExpr,
) {
	if e == nil {
		return
	}
	switch e.Kind {
	case SetSelectExpr, SetTableExpr:
		if e.Select != skip {
			e.Select.markDeferredCTEReferences(candidates)
		}
	case SetBinaryExpr:
		e.Left.markDeferredCTEReferences(skip, candidates)
		e.Right.markDeferredCTEReferences(skip, candidates)
	case SetGroupExpr:
		e.Child.markDeferredCTEReferences(skip, candidates)
	}
}

func (e *Expr) markDeferredCTEReferences(candidates []CommonTableExpr) {
	if e == nil {
		return
	}
	if e.Subquery != nil {
		e.Subquery.markDeferredCTEReferences(candidates)
	}
	for _, child := range e.Kids {
		child.markDeferredCTEReferences(candidates)
	}
}
