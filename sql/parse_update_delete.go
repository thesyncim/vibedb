package sql

// --- UPDATE ------------------------------------------------------------------

func (p *Parser) parseUpdate() error {
	p.upd = UpdateStmt{}
	p.advance() // UPDATE
	name, defaultAlias, pos, err := p.parseTableNameWithAlias()
	if err != nil {
		return err
	}
	p.upd.Table, p.upd.Pos = name, pos
	alias, aliasPos, err := p.parseMutationTargetAlias(true)
	if err != nil {
		return err
	}
	p.upd.Alias, p.upd.AliasPos = alias, aliasPos
	p.setHiddenMutationTarget(name, alias)
	p.beginMutationFilterWithDefault(name, alias, defaultAlias, pos)
	if err := p.expectKeyword(kwSet, "SET"); err != nil {
		return err
	}
	p.upd.SetPos = p.tok.pos
	if p.isDocumentAssignment() {
		p.advance()
		if p.tok.kind != tokEq {
			return p.errfHere("expected '=' after %q", DocumentColumn)
		}
		p.advance()
		p.upd.Doc, err = p.parseDocumentOperand()
		if err != nil {
			return err
		}
		if p.tok.kind == tokComma {
			return p.errHere("a whole-document UPDATE cannot be combined with column assignments")
		}
	} else {
		for {
			if err := p.parseUpdateSetItem(); err != nil {
				return err
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		p.upd.Assignments = p.updateAssignments
	}
	if p.acceptKeyword(kwFrom) {
		if err := p.parseDMLJoinTables(); err != nil {
			return err
		}
	}
	if err := p.parseDMLWhere("UPDATE", name, alias); err != nil {
		return err
	}
	// PostgreSQL binds WHERE and every SET expression before the targets.
	if err := p.checkAssignmentTargets(name, p.upd.Assignments); err != nil {
		return err
	}
	p.upd.OrderBy = p.mutationOrderBy
	p.upd.Limit = p.mutationLimit
	p.upd.Filter = p.out
	if p.acceptKeyword(kwReturning) {
		p.saveFilter()
		if err := p.parseMutationReturning(name, alias, pos, &p.upd, nil); err != nil {
			return err
		}
		p.upd.Returning = &p.returning
	}
	p.upd.Params = p.params
	return nil
}

func (p *Parser) isDocumentAssignment() bool {
	return p.tok.kind == tokQuotedIdent && !p.tok.esc && p.tok.text == DocumentColumn
}

// Row constructors share the existing simultaneous-assignment executor. All
// right-hand expressions read the same old row, including across SET items.
func (p *Parser) parseUpdateSetItem() error {
	start := len(p.updateAssignments)
	group := p.tok.kind == tokLParen
	if group {
		p.advance()
	}
	for {
		if p.isDocumentAssignment() {
			return p.errHere("a whole-document UPDATE cannot be combined with column assignments")
		}
		if err := p.parseUpdateTarget(); err != nil {
			return err
		}
		if !group || p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if group {
		if err := p.expect(tokRParen, "')' after UPDATE targets"); err != nil {
			return err
		}
	}
	if err := p.expect(tokEq, "'=' after UPDATE target"); err != nil {
		return err
	}
	if group {
		explicit := p.acceptKeyword(kwRow)
		if err := p.expect(tokLParen, "'(' before UPDATE row values"); err != nil {
			return err
		}
		if !explicit && p.atKeyword(kwSelect) {
			return p.parseUpdateRowSelect(start)
		}
		if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
			return newFeatureNotSupportedError(p.lx.src, p.tok.pos, "expected a parenthesized SELECT without WITH or FROM for UPDATE row assignment")
		}
		if !explicit && len(p.updateAssignments)-start == 1 {
			return p.errHere("use ROW(value) for a single-column row assignment")
		}
	}
	for i := start; i < len(p.updateAssignments); i++ {
		if i > start {
			if p.tok.kind != tokComma {
				return p.errHere("number of columns does not match number of values")
			}
			p.advance()
		}
		if err := p.parseUpdateValue(&p.updateAssignments[i]); err != nil {
			return err
		}
	}
	if group {
		if p.tok.kind == tokComma {
			return p.errHere("number of columns does not match number of values")
		}
		return p.expect(tokRParen, "')' after UPDATE row values")
	}
	return nil
}

func (p *Parser) parseUpdateTarget() error {
	column, path, err := p.parseAssignmentTargetColumn(
		p.upd.Table, p.upd.Alias, false, "SET",
	)
	if err != nil {
		return err
	}
	if len(p.updateAssignments) >= maxClauseItems {
		return p.errfAt(path.Pos, "UPDATE may assign at most %d columns", maxClauseItems)
	}
	for i := range p.updateAssignments {
		if p.updateAssignments[i].Column == column {
			return p.errfAt(path.Pos, "UPDATE assigns column %q more than once", column)
		}
	}
	p.updateAssignments = append(p.updateAssignments, UpdateAssignment{Column: column, Pos: path.Pos})
	return nil
}

func (p *Parser) parseUpdateValue(assignment *UpdateAssignment) error {
	if p.atKeyword(kwDefault) {
		defPos := p.tok.pos
		p.advance()
		assignment.Value = Operand{Kind: OperandDefault, Pos: defPos}
		return nil
	}
	expr, err := p.parseScalarExpression(scalarUpdate)
	if err != nil {
		return p.normalizeUpdateScalarError(err)
	}
	if err := p.validateUpdateScalarExpression(expr); err != nil {
		return err
	}
	assignment.setValue(expr)
	return nil
}

func (assignment *UpdateAssignment) setValue(expr *ScalarExpr) {
	switch expr.Kind {
	case ScalarLiteral:
		assignment.Value = expr.Value
	case ScalarNull:
		assignment.Value = Operand{Kind: OperandNull, Pos: expr.Pos}
	default:
		if value, ok := expr.directTypedConstantOperand(); ok {
			assignment.Value = value
		} else {
			assignment.Value = Operand{Kind: OperandExpression, Pos: expr.Pos}
			assignment.Expr = expr
		}
	}
}

// --- DELETE ------------------------------------------------------------------

func (p *Parser) parseDelete() error {
	p.del = DeleteStmt{}
	p.advance() // DELETE
	if err := p.expectKeyword(kwFrom, "FROM after DELETE"); err != nil {
		return err
	}
	name, defaultAlias, pos, err := p.parseTableNameWithAlias()
	if err != nil {
		return err
	}
	p.del.Table, p.del.Pos = name, pos
	alias, _, err := p.parseMutationTargetAlias(true)
	if err != nil {
		return err
	}
	p.setHiddenMutationTarget(name, alias)
	p.beginMutationFilterWithDefault(name, alias, defaultAlias, pos)
	if p.acceptKeyword(kwUsing) {
		if err := p.parseDMLJoinTables(); err != nil {
			return err
		}
	}
	if err := p.parseDMLWhere("DELETE", name, alias); err != nil {
		return err
	}
	if p.out.Where == nil {
		// A DELETE with no WHERE is legal SQL and means every row. It is
		// recorded as its own flag rather than as "a filter that happens to be
		// nil", so an executor cannot arrive at "delete everything" by failing
		// to look at one pointer.
		p.del.All = true
	}
	p.del.Filter = p.out
	p.del.OrderBy = p.mutationOrderBy
	p.del.Limit = p.mutationLimit
	if p.acceptKeyword(kwReturning) {
		p.saveFilter()
		if err := p.parseMutationReturning(name, alias, pos, nil, &p.del); err != nil {
			return err
		}
		p.del.Returning = &p.returning
	}
	p.del.Params = p.params
	return nil
}
