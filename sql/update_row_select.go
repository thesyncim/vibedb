package sql

// A SELECT without a FROM clause projects exactly one row per target
// unless WHERE filters it out. Keep the projections in the simultaneous
// assignment program, so each expression reads the same pre-update row.
func (p *Parser) parseUpdateRowSelect(start int) error {
	pos := p.tok.pos
	p.advance()
	p.acceptKeyword(kwAll)
	for i := start; i < len(p.updateAssignments); i++ {
		if i != start {
			if p.tok.kind != tokComma {
				return p.errHere("number of columns does not match number of values")
			}
			p.advance()
		}
		if p.atKeyword(kwDefault) {
			return p.errHere("DEFAULT is not allowed in a SELECT projection")
		}
		expr, err := p.parseScalarExpression(scalarUpdate)
		if err != nil {
			return p.normalizeUpdateScalarError(err)
		}
		if err := p.validateUpdateScalarExpression(expr); err != nil {
			return err
		}
		if _, err := p.parseColumnAlias(true); err != nil {
			return err
		}
		p.updateAssignments[i].Expr = expr
	}
	if p.tok.kind == tokComma {
		return p.errHere("number of columns does not match number of values")
	}
	if p.atKeyword(kwFrom) {
		return newFeatureNotSupportedError(p.lx.src, p.tok.pos, "UPDATE row assignment cannot yet read a FROM source")
	}
	var predicate *Expr
	if p.acceptKeyword(kwWhere) {
		st := p.scalarState()
		st.caseTruth++
		var err error
		predicate, err = p.parseCasePredicate(scalarUpdate)
		st.caseTruth--
		if err != nil {
			return err
		}
		if err := p.validateUpdatePredicateExpression(predicate); err != nil {
			return err
		}
		// Each output has its own branch. Only duplicate a predicate
		// made of ordinary comparisons, paths, parameters and constants.
		if !repeatableRowPredicate(predicate) {
			return newFeatureNotSupportedError(p.lx.src, pos, "UPDATE row SELECT requires a simple WHERE predicate")
		}
	}
	if err := p.expect(tokRParen, "')' after UPDATE row SELECT"); err != nil {
		return err
	}
	for i := start; i < len(p.updateAssignments); i++ {
		assignment := &p.updateAssignments[i]
		expr := assignment.Expr
		assignment.Expr = nil
		if predicate != nil {
			st := p.scalarState()
			st.caseItems++
			if st.caseItems > maxClauseItems {
				return p.errfAt(pos, "a statement may hold at most %d CASE WHEN arms", maxClauseItems)
			}
			branch := p.newScalar(ScalarCase, pos)
			branch.Whens = st.whenRuns.allocDirty(1)
			branch.Whens[0] = ScalarWhen{Predicate: predicate, Result: expr, Pos: pos}
			expr = branch
		}
		setUpdateValue(assignment, expr)
	}
	return nil
}

func repeatableRowPredicate(e *Expr) bool {
	if e == nil || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
		return false
	}
	for _, k := range e.Kids {
		if !repeatableRowPredicate(k) {
			return false
		}
	}
	return true
}
