package sql

// ON CONFLICT DO UPDATE parsing and EXCLUDED namespace binding.

// parseInsertConflictUpdate parses the deliberately bounded PostgreSQL-style
// conflict action. The conflict target is implicit because the document-derived
// primary key is this SQL surface's only unique key. A conflict action can
// either take the complete candidate document or patch distinct declared
// top-level columns with direct values or deterministic expressions over the
// explicitly qualified current-row and EXCLUDED namespaces.
func (p *Parser) parseInsertConflictUpdate() error {
	updatePos := p.tok.pos
	p.advance() // UPDATE
	if err := p.expectKeyword(kwSet, "SET after ON CONFLICT DO UPDATE"); err != nil {
		return err
	}
	p.conflict = InsertConflictUpdate{Pos: updatePos, SetPos: p.tok.pos}
	doc, wholeDocument, assignment, err := p.parseConflictAssignment()
	if err != nil {
		return err
	}
	if wholeDocument {
		p.conflict.Doc = doc
		if p.tok.kind == tokComma {
			return p.errHere("a whole-document ON CONFLICT update cannot be combined with column assignments")
		}
	} else {
		assignments := append(p.conflictAssignments[:0], assignment)
		for p.tok.kind == tokComma {
			p.advance()
			_, wholeDocument, assignment, err = p.parseConflictAssignment()
			if err != nil {
				return err
			}
			if wholeDocument {
				return p.errHere("a whole-document ON CONFLICT update cannot be combined with column assignments")
			}
			if len(assignments) >= maxClauseItems {
				return p.errfAt(
					assignment.Pos,
					"ON CONFLICT DO UPDATE may assign at most %d columns",
					maxClauseItems,
				)
			}
			for i := range assignments {
				if assignments[i].Column == assignment.Column {
					return p.errfAt(
						assignment.Pos,
						"ON CONFLICT DO UPDATE assigns column %q more than once",
						assignment.Column,
					)
				}
			}
			assignments = append(assignments, assignment)
		}
		p.conflictAssignments = assignments
		p.conflict.Assignments = assignments
		// PostgreSQL transforms every SET expression before it checks the
		// target names, and both before the action's WHERE.
		if err := p.checkAssignmentTargets(p.ins.Table, assignments); err != nil {
			return err
		}
	}
	if p.acceptKeyword(kwWhere) {
		pendingBase := len(p.pending)
		predicate, err := p.parseExpr(ctxWhere)
		if err != nil {
			return err
		}
		if err = p.validateUpdatePredicateExpression(predicate); err != nil {
			return err
		}
		if err = p.resolveConflictScalarPaths(pendingBase, p.ins.Table, p.ins.Alias, true); err != nil {
			return err
		}
		p.pending = p.pending[:pendingBase]
		p.conflict.Where = predicate
	}
	p.ins.OnConflictUpdate = &p.conflict
	return nil
}

// parseConflictAssignment parses one SET target and its bounded value. The
// bool distinguishes the special complete-document form without making a zero
// Operand look present.
func (p *Parser) parseConflictAssignment() (
	doc Operand,
	wholeDocument bool,
	assignment UpdateAssignment,
	err error,
) {
	if p.isDocumentAssignment() {
		p.advance()
		if p.tok.kind != tokEq {
			return Operand{}, false, UpdateAssignment{},
				p.errfHere("expected '=' after %q", DocumentColumn)
		}
		p.advance()
		if !p.atExcludedRelation() {
			return Operand{}, false, UpdateAssignment{},
				newFeatureNotSupportedError(
					p.lx.src, p.tok.pos,
					"a whole-document conflict update must be written as SET \"$doc\" = EXCLUDED.\"$doc\"",
				)
		}
		if p.conflictReferenceCollidesWithTarget(p.tok) {
			return Operand{}, false, UpdateAssignment{},
				newAmbiguousAliasError(p.lx.src, p.tok.pos, p.tok.text)
		}
		value, valueErr := p.parseExcludedOperand(true)
		if valueErr != nil {
			return Operand{}, false, UpdateAssignment{}, valueErr
		}
		return value, true, UpdateAssignment{}, nil
	}

	column, path, err := p.parseAssignmentTargetColumn(
		p.ins.Table, p.ins.Alias, true, "ON CONFLICT SET",
	)
	if err != nil {
		return Operand{}, false, UpdateAssignment{}, err
	}
	if p.tok.kind != tokEq {
		return Operand{}, false, UpdateAssignment{},
			p.errfHere("expected '=' after %s", path.Spec())
	}
	p.advance()
	if p.atKeyword(kwDefault) {
		defPos := p.tok.pos
		p.advance()
		return Operand{}, false, UpdateAssignment{
			Column: column,
			Pos:    path.Pos,
			Value:  Operand{Kind: OperandDefault, Pos: defPos},
		}, nil
	}

	pendingBase := len(p.pending)
	expr, err := p.parseScalarExpression(scalarUpdate)
	if err != nil {
		return Operand{}, false, UpdateAssignment{}, p.normalizeUpdateScalarError(err)
	}
	if err := p.validateUpdateScalarExpression(expr); err != nil {
		return Operand{}, false, UpdateAssignment{}, err
	}
	if err := p.resolveConflictScalarPaths(
		pendingBase, p.ins.Table, p.ins.Alias, false,
	); err != nil {
		return Operand{}, false, UpdateAssignment{}, err
	}
	p.pending = p.pending[:pendingBase]

	assignment = UpdateAssignment{Column: column, Pos: path.Pos}
	if expr.Kind == ScalarPath && expr.Path != nil &&
		expr.Path.Source == 1 && len(expr.Path.Segments) == 1 &&
		!expr.Path.Segments[0].IsIndex {
		assignment.Value = Operand{
			Kind: OperandExcluded,
			Text: expr.Path.Segments[0].Key,
			// A qualified ColumnRef diagnostic points at the start of the
			// authored reference, not only at its trailing field token.
			Pos: expr.Pos,
		}
		return Operand{}, false, assignment, nil
	}
	assignment.setValue(expr)
	return Operand{}, false, assignment, nil
}

// resolveConflictScalarPaths binds the two row namespaces visible to a
// conflict action. A bare RHS name is retained as
// [ConflictUnresolvedSource]: only catalog binding can know whether that name
// is present in both row namespaces (ambiguous) or absent from both
// (undefined). Explicit current values use virtual Source 0 and EXCLUDED uses
// Source 1 until query lowers them into its private two-row envelope.
func (p *Parser) resolveConflictScalarPaths(base int, table, alias string, allowNested bool) error {
	target := table
	if alias != "" {
		target = alias
	}
	for i := base; i < len(p.pending); i++ {
		entry := &p.pending[i]
		path := entry.path
		if path == nil || len(path.Segments) == 0 {
			if entry.documentRoot {
				return newFeatureNotSupportedError(
					p.lx.src, path.Pos,
					"ON CONFLICT assignment expressions cannot read the reserved whole-document value",
				)
			}
			return p.errHere("ON CONFLICT assignment contains an empty path")
		}
		qualifierIsExcluded := (!entry.quoted &&
			equalFoldASCII(entry.qualifier, "excluded")) ||
			(entry.quoted && entry.qualifier == "excluded")
		if alias != "" && alias != table && entry.qualifier == table &&
			!qualifierIsExcluded {
			return newInvalidTableReferenceError(
				p.lx.src, path.Pos, table, alias,
			)
		}
		if entry.documentRoot {
			return newFeatureNotSupportedError(
				p.lx.src, qualifiedFieldErrorPos(entry),
				"ON CONFLICT assignment expressions cannot read the reserved whole-document value",
			)
		}
		if !entry.eligible {
			if len(path.Segments) != 1 || path.Segments[0].IsIndex {
				return newFeatureNotSupportedError(
					p.lx.src, path.Pos,
					"ON CONFLICT assignment expressions must read one declared top-level column; nested paths are not supported",
				)
			}
			if path.Segments[0].Key == "$key" ||
				path.Segments[0].Key == DocumentColumn {
				return newFeatureNotSupportedError(
					p.lx.src, path.Pos,
					"ON CONFLICT assignment expressions cannot read reserved \"$doc\" or \"$key\" values",
				)
			}
			path.Source = ConflictUnresolvedSource
			ref := TableRef{Kind: RelationTable, Name: table}
			declaration, err := p.lookupDeclared(&ref, path.Segments[0].Key)
			if err != nil {
				return err
			}
			switch declaration {
			case ColumnUndeclared:
				return newUndefinedColumnError(p.lx.src, path.Pos, "", path.Segments[0].Key)
			case ColumnDeclared:
				// The target row and EXCLUDED both have every declared column.
				return newAmbiguousColumnReferenceError(p.lx.src, path.Pos, path.Segments[0].Key)
			}
			continue
		}

		head := path.Segments[0].Key
		excluded := (!entry.quoted && equalFoldASCII(head, "excluded")) ||
			(entry.quoted && head == "excluded")
		if excluded && p.conflictTargetCollidesWithExcluded() {
			return newAmbiguousAliasError(p.lx.src, path.Pos, head)
		}
		switch {
		case excluded:
			path.Source = 1
		case head == target:
			path.Source = 0
		default:
			if equalFoldASCII(head, "excluded") {
				return newFeatureNotSupportedError(
					p.lx.src, path.Pos,
					"the EXCLUDED pseudo-relation is lowercase when quoted; use EXCLUDED.column or \"excluded\".column",
				)
			}
			return newFeatureNotSupportedError(
				p.lx.src, path.Pos,
				"ON CONFLICT assignment expressions may read only the explicitly qualified INSERT target row or EXCLUDED",
			)
		}
		if len(path.Segments) < 2 || path.Segments[1].IsIndex || (!allowNested && len(path.Segments) != 2) {
			pos := path.Pos
			if entry.nestedPos != 0 {
				pos = entry.nestedPos - 1
			}
			return newFeatureNotSupportedError(
				p.lx.src, pos,
				"ON CONFLICT assignment expressions must read one declared top-level column from the target row or EXCLUDED; nested paths are not supported",
			)
		}
		column := path.Segments[1].Key
		if column == DocumentColumn || column == "$key" {
			return newFeatureNotSupportedError(
				p.lx.src, qualifiedFieldErrorPos(entry),
				"ON CONFLICT assignment expressions cannot read reserved \"$doc\" or \"$key\" values",
			)
		}
		path.Segments = path.Segments[1:]
		qualifier := entry.qualifier
		if qualifierIsExcluded {
			qualifier = "excluded"
		}
		if err := p.checkTargetColumnRef(table, qualifier, column, path.Pos); err != nil {
			return err
		}
	}
	return nil
}

func qualifiedFieldErrorPos(entry *pendingPath) int {
	if entry.qualifiedFieldPos != 0 {
		return entry.qualifiedFieldPos - 1
	}
	return entry.path.Pos
}

func (p *Parser) atExcludedRelation() bool {
	return p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "excluded") ||
		p.tok.kind == tokQuotedIdent && !p.tok.esc && p.tok.text == "excluded"
}

func (p *Parser) conflictReferenceCollidesWithTarget(tok token) bool {
	if !p.atExcludedRelation() {
		return false
	}
	return !tok.esc && p.conflictTargetCollidesWithExcluded()
}

func (p *Parser) conflictTargetCollidesWithExcluded() bool {
	target, pos := p.ins.Table, p.ins.Pos
	if p.ins.Alias != "" {
		target, pos = p.ins.Alias, p.ins.AliasPos
	}
	quoted := pos >= 0 && pos < len(p.lx.src) && p.lx.src[pos] == '"'
	if quoted {
		return target == "excluded"
	}
	return equalFoldASCII(target, "excluded")
}

// parseExcludedOperand reads EXCLUDED.<column>. EXCLUDED is contextual and
// case-insensitive, while the JSON column remains case-sensitive. Nested paths
// are refused here so execution never has to guess whether it should construct
// or traverse JSON.
func (p *Parser) parseExcludedOperand(allowDocument bool) (Operand, error) {
	p.advance() // EXCLUDED
	if p.tok.kind != tokDot {
		return Operand{}, p.errHere("expected '.' after EXCLUDED")
	}
	p.advance()
	if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
		return Operand{}, p.errHere("expected a top-level column after EXCLUDED.")
	}
	if p.tok.kind == tokIdent {
		if err := p.checkNameable("a field name after EXCLUDED."); err != nil {
			return Operand{}, err
		}
	}
	columnPos := p.tok.pos
	column := p.internToken(p.tok)
	p.advance()
	if p.tok.kind == tokDot || p.tok.kind == tokJSONArrow ||
		p.tok.kind == tokLBracket {
		return Operand{}, newFeatureNotSupportedError(
			p.lx.src, p.tok.pos,
			"EXCLUDED values must name one top-level column; nested paths are not supported",
		)
	}
	if allowDocument {
		if column != DocumentColumn {
			return Operand{}, newFeatureNotSupportedError(
				p.lx.src, columnPos,
				"a whole-document conflict update must read EXCLUDED.\"$doc\"",
			)
		}
	} else if column == DocumentColumn || column == "$key" {
		return Operand{}, newFeatureNotSupportedError(
			p.lx.src, columnPos,
			"EXCLUDED.<column> must name an ordinary declared top-level column; \"$doc\" and \"$key\" are reserved",
		)
	}
	return Operand{Kind: OperandExcluded, Text: column, Pos: columnPos}, nil
}
