package sql

// Parsing INSERT, UPDATE, and DELETE.
//
// The whole file rests on one structural choice, stated once here: an UPDATE's
// or a DELETE's row selection is parsed into a real [SelectStmt], with a
// synthetic COUNT(*) select list, the statement's table as its single
// range variable, and the statement's WHERE as its filter. Nothing here parses
// a predicate; parseExpr does, exactly as it does for SELECT, and resolvePaths
// and validate then run over the result unchanged.
//
// The payoff is not code reuse — the predicate grammar is a few hundred lines
// and duplicating it would have been cheap. It is that "DELETE removes exactly
// the documents SELECT returns" stops being a property somebody has to test for
// and becomes a property of the representation: there is one predicate parser,
// one path resolver, and downstream one lowering, so the two cannot disagree
// about a null, a missing path, or a NOT over either.

// ParseStatement parses one statement of any supported kind into dst, reusing
// p's storage. See [Parser] for the lifetime dst and everything reachable from
// it inherit.
func (p *Parser) ParseStatement(dst *Statement, src string) error {
	*dst = Statement{}
	if err := validateStatementText(src, p.cancel); err != nil {
		return err
	}
	p.outerCTEs = nil
	p.nesting = 0
	p.existsProjection = false
	p.hiddenMutationTable = ""
	p.hiddenMutationAlias = ""
	p.allowTrailingWithData = false
	p.trailingWithDataPos = -1
	p.reset(src)
	if err := p.parseAnyStatement(dst); err != nil {
		// As in Parse, the half-parsed statement is thrown away rather than
		// returned beside the error: a caller that ignores the error and lowers
		// dst anyway must get nothing rather than whichever clauses parsed.
		*dst = Statement{}
		if p.lx.cancelErr != nil {
			return p.lx.cancelErr
		}
		return err
	}
	if p.lx.cancelErr != nil {
		*dst = Statement{}
		return p.lx.cancelErr
	}
	return nil
}

// ParseStatement parses one statement of any supported kind. The returned
// statement owns its storage outright; a caller parsing in a loop holds a
// [Parser] instead.
func ParseStatement(src string) (*Statement, error) {
	var p Parser
	dst := new(Statement)
	if err := p.ParseStatement(dst, src); err != nil {
		return nil, err
	}
	return dst, nil
}

// WriteTarget returns the table an INSERT, UPDATE or DELETE writes to. It
// reads no further than the name, so it needs no catalog: a statement whose
// VALUES follow the declared column order parses only with one.
func WriteTarget(src string) (string, error) {
	var p Parser
	if err := validateStatementText(src, nil); err != nil {
		return "", err
	}
	p.reset(src)
	if p.atKeyword(kwWith) {
		// The write follows the common table expressions, outside every
		// parenthesis.
	scan:
		for depth := 0; ; p.advance() {
			switch p.tok.kind {
			case tokLParen:
				depth++
			case tokRParen:
				depth--
			case tokEOF:
				return "", p.errHere("expected INSERT, UPDATE or DELETE")
			}
			if depth == 0 && (p.atKeyword(kwInsert) || p.atKeyword(kwUpdate) || p.atKeyword(kwDelete)) {
				break scan
			}
		}
	}
	var err error
	switch {
	case p.atKeyword(kwInsert):
		p.advance()
		err = p.expectKeyword(kwInto, "INTO after INSERT")
	case p.atKeyword(kwUpdate):
		p.advance()
	case p.atKeyword(kwDelete):
		p.advance()
		err = p.expectKeyword(kwFrom, "FROM after DELETE")
	default:
		return "", p.errHere("expected INSERT, UPDATE or DELETE")
	}
	if err != nil {
		return "", err
	}
	name, _, err := p.parseTableName()
	return name, err
}

// KindOf reports which sort of statement src begins with, without parsing it.
//
// It lexes exactly one token and allocates nothing, which is what makes it
// usable as a routing decision on a driver's prepare path: database/sql needs
// to know whether a statement returns rows before it decides which of its own
// two entry points to build. An unrecognized leading word answers KindSelect,
// so a malformed statement is reported by the parser with a position rather
// than by a classifier that has no message worth giving.
func KindOf(src string) Kind {
	lx := lexer{src: src}
	switch tok := lx.next(); {
	case tok.kind != tokIdent:
		return KindSelect
	case tokenTextEqual(tok, "CALL"):
		return KindCall
	case tok.kw == kwInsert:
		return KindInsert
	case tok.kw == kwUpdate:
		return KindUpdate
	case tok.kw == kwDelete:
		return KindDelete
	case tok.kw == kwDo:
		return KindDo
	case tokenTextEqual(tok, "MERGE"):
		return KindMerge
	case tok.kw == kwCreate:
		if next := lx.next(); next.kind == tokIdent {
			if tokenTextEqual(next, "SEQUENCE") {
				return KindCreateSequence
			}
			if tokenTextEqual(next, "ROLE") || tokenTextEqual(next, "USER") {
				return KindCreateRole
			}
			if tokenTextEqual(next, "EXTENSION") {
				return KindCreateExtension
			}
			if tokenTextEqual(next, "TRIGGER") {
				return KindCreateTrigger
			}
			if tokenTextEqual(next, "FUNCTION") {
				return KindCreateFunction
			} else if tokenTextEqual(next, "PROCEDURE") {
				return KindCreateProcedure
			}
			if tokenTextEqual(next, "LOCAL") || tokenTextEqual(next, "GLOBAL") {
				next = lx.next()
			}
			if tokenTextEqual(next, "TEMP") || tokenTextEqual(next, "TEMPORARY") {
				next = lx.next()
			}
			if tokenTextEqual(next, "PROPERTY") {
				return KindCreatePropertyGraph
			}
			if next.kw == kwOr {
				if rep := lx.next(); tokenTextEqual(rep, "REPLACE") {
					if obj := lx.next(); tokenTextEqual(obj, "FUNCTION") {
						return KindCreateFunction
					} else if tokenTextEqual(obj, "PROCEDURE") {
						return KindCreateProcedure
					} else if tokenTextEqual(obj, "TRIGGER") {
						return KindCreateTrigger
					}
				}
			}
		}
		return KindCreateTable
	case tokenTextEqual(tok, "ALTER"):
		if next := lx.next(); next.kind == tokIdent {
			if tokenTextEqual(next, "SEQUENCE") {
				return KindAlterSequence
			}
			if tokenTextEqual(next, "ROLE") || tokenTextEqual(next, "USER") {
				return KindAlterRole
			}
			if tokenTextEqual(next, "FUNCTION") || next.kw == kwView || next.kw == kwMaterialized {
				return KindAlterOwner
			}
		}
		return KindAlterTable
	case tok.kw == kwDrop:
		if next := lx.next(); next.kind == tokIdent {
			if next.kw == kwIndex {
				return KindDropIndex
			}
			if tokenTextEqual(next, "SEQUENCE") {
				return KindDropSequence
			}
			if tokenTextEqual(next, "ROLE") || tokenTextEqual(next, "USER") {
				return KindDropRole
			}
			if tokenTextEqual(next, "EXTENSION") {
				return KindDropExtension
			}
			if tokenTextEqual(next, "TRIGGER") {
				return KindDropTrigger
			}
			if tokenTextEqual(next, "FUNCTION") {
				return KindDropFunction
			} else if tokenTextEqual(next, "PROCEDURE") {
				return KindDropProcedure
			}
			if tokenTextEqual(next, "PROPERTY") {
				return KindDropPropertyGraph
			}
		}
		return KindDropTable
	case tok.kw == kwTruncate:
		return KindTruncate
	case tok.kw == kwSavepoint:
		return KindSavepoint
	case tok.kw == kwRelease:
		return KindReleaseSavepoint
	case tok.kw == kwRollback:
		return KindRollbackToSavepoint
	case tokenTextEqual(tok, "REFRESH"):
		return KindRefreshMaterializedView
	case tok.kw == kwAnalyze || tokenTextEqual(tok, "ANALYSE"):
		return KindAnalyze
	case tokenTextEqual(tok, "GRANT"):
		return KindGrant
	case tokenTextEqual(tok, "REVOKE"):
		return KindRevoke
	case tok.kw == kwSet:
		next := lx.next()
		if tokenTextEqual(next, "LOCAL") || tokenTextEqual(next, "SESSION") {
			next = lx.next()
		}
		if next.kind == tokIdent && (isSupportedConfigNamespace(next.text) || isSupportedSessionGUC(next.text)) {
			return KindSetConfig
		}
		return KindSetRole
	case tokenTextEqual(tok, "RESET"):
		if next := lx.next(); next.kind == tokIdent && (isSupportedConfigNamespace(next.text) || isSupportedSessionGUC(next.text) || tokenTextEqual(next, "ALL")) {
			return KindSetConfig
		}
		return KindResetRole
	case tokenTextEqual(tok, "COMMENT"):
		return KindComment
	}
	return KindSelect
}

// parseAnyStatement dispatches on supported leading keywords, then consults
// the shared typed unsupported taxonomy before falling through to SELECT's
// syntax parser.
func (p *Parser) parseAnyStatement(dst *Statement) error {
	switch {
	case p.atKeyword(kwSelect), p.atKeyword(kwWith), p.atKeyword(kwValues), p.atKeyword(kwTable), p.tok.kind == tokLParen:
		dst.Kind, dst.Select = KindSelect, &p.sel
		p.out = &p.sel
		*p.out = SelectStmt{}
		return p.parseStatement()
	case p.atKeyword(kwExplain):
		p.advance()
		analyze := p.atKeyword(kwAnalyze)
		if analyze {
			p.advance()
		}
		if tokenTextEqual(p.tok, "MERGE") {
			dst.Kind, dst.Explain, dst.Analyze, dst.Merge = KindMerge, true, analyze, &p.merge
			return p.parseMerge()
		}
		if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) &&
			!p.atKeyword(kwValues) && !p.atKeyword(kwTable) &&
			p.tok.kind != tokLParen {
			return p.errHere("EXPLAIN accepts SELECT, VALUES, TABLE, WITH query expressions, parenthesized query expressions, MERGE, or their ANALYZE forms only")
		}
		dst.Kind, dst.Explain, dst.Analyze, dst.Select = KindSelect, true, analyze, &p.sel
		p.out = &p.sel
		*p.out = SelectStmt{}
		return p.parseStatement()
	case tokenTextEqual(p.tok, "CALL"):
		return p.parseCall(dst)
	case p.atKeyword(kwInsert):
		dst.Kind, dst.Insert = KindInsert, &p.ins
		return p.parseInsert()
	case p.atKeyword(kwUpdate):
		dst.Kind, dst.Update = KindUpdate, &p.upd
		return p.parseUpdate()
	case p.atKeyword(kwDelete):
		dst.Kind, dst.Delete = KindDelete, &p.del
		return p.parseDelete()
	case tokenTextEqual(p.tok, "MERGE"):
		dst.Kind, dst.Merge = KindMerge, &p.merge
		return p.parseMerge()
	case p.atKeyword(kwCreate):
		p.initCommand()
		return p.parseCreate(dst)
	case tokenTextEqual(p.tok, "ALTER"):
		p.initCommand()
		return p.parseAlter(dst)
	case p.atKeyword(kwDrop):
		p.initCommand()
		return p.parseDrop(dst)
	case p.atKeyword(kwTruncate):
		p.initCommand()
		dst.Kind, dst.Truncate = KindTruncate, &p.truncate
		return p.parseTruncate()
	case p.atKeyword(kwSavepoint):
		p.initCommand()
		dst.Kind, dst.Savepoint = KindSavepoint, &p.savepoint
		return p.parseSavepoint()
	case p.atKeyword(kwDo):
		p.initCommand()
		return p.parseDo(dst)
	case p.atKeyword(kwRelease):
		p.initCommand()
		dst.Kind, dst.ReleaseSavepoint = KindReleaseSavepoint, &p.releaseSavepoint
		return p.parseReleaseSavepoint()
	case p.atKeyword(kwRollback):
		p.initCommand()
		dst.Kind, dst.RollbackToSavepoint = KindRollbackToSavepoint, &p.rollbackTo
		return p.parseRollbackToSavepoint()
	case tokenTextEqual(p.tok, "REFRESH"):
		p.initCommand()
		dst.Kind, dst.RefreshMaterializedView = KindRefreshMaterializedView, &p.refreshMatView
		return p.parseRefreshMaterializedView()
	case p.atKeyword(kwAnalyze) || tokenTextEqual(p.tok, "ANALYSE"):
		p.initCommand()
		dst.Kind, dst.AnalyzeStmt = KindAnalyze, &p.analyze
		return p.parseAnalyze()
	case tokenTextEqual(p.tok, "GRANT"):
		p.initCommand()
		dst.Kind, dst.Grant = KindGrant, &p.grant
		return p.parseGrant()
	case tokenTextEqual(p.tok, "REVOKE"):
		p.initCommand()
		dst.Kind, dst.Revoke = KindRevoke, &p.revoke
		return p.parseRevoke()
	case p.atKeyword(kwSet):
		p.initCommand()
		return p.parseSet(dst)
	case tokenTextEqual(p.tok, "RESET"):
		p.initCommand()
		return p.parseReset(dst)
	case tokenTextEqual(p.tok, "COMMENT"):
		p.initCommand()
		return p.parseComment(dst)
	}
	if reason, unsupported := unsupportedStatementReason(p.tok); unsupported {
		return p.featureNotSupportedHere(reason)
	}
	dst.Kind, dst.Select = KindSelect, &p.sel
	p.out = &p.sel
	*p.out = SelectStmt{}
	return p.parseStatement()
}

// --- SAVEPOINT control -------------------------------------------------------

func (p *Parser) parseSavepoint() error {
	p.savepoint = SavepointStmt{}
	p.advance() // SAVEPOINT
	name, namePos, err := p.parseSavepointName()
	if err != nil {
		return err
	}
	p.savepoint.Name, p.savepoint.Pos = name, namePos
	return p.expectEnd()
}

func (p *Parser) parseReleaseSavepoint() error {
	p.releaseSavepoint = SavepointStmt{}
	p.advance() // RELEASE
	p.acceptKeyword(kwSavepoint)
	name, pos, err := p.parseSavepointName()
	if err != nil {
		return err
	}
	p.releaseSavepoint.Name, p.releaseSavepoint.Pos = name, pos
	return p.expectEnd()
}

func (p *Parser) parseRollbackToSavepoint() error {
	p.rollbackTo = SavepointStmt{}
	p.advance() // ROLLBACK
	if err := p.expectKeyword(kwTo, "TO after ROLLBACK"); err != nil {
		return err
	}
	p.acceptKeyword(kwSavepoint)
	name, pos, err := p.parseSavepointName()
	if err != nil {
		return err
	}
	p.rollbackTo.Name, p.rollbackTo.Pos = name, pos
	return p.expectEnd()
}

func (p *Parser) parseSavepointName() (string, int, error) {
	if err := p.checkNameable("a savepoint name"); err != nil {
		return "", 0, err
	}
	pos := p.tok.pos
	name := p.internToken(p.tok)
	p.advance()
	return name, pos, nil
}

// --- INSERT ------------------------------------------------------------------

func (p *Parser) parseInsert() error {
	p.ins = InsertStmt{}
	p.out = &p.sel
	*p.out = SelectStmt{}
	p.advance() // INSERT
	if err := p.expectKeyword(kwInto, "INTO after INSERT"); err != nil {
		return err
	}
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.ins.Table, p.ins.Pos = name, pos
	alias, aliasPos, err := p.parseMutationTargetAlias(false)
	if err != nil {
		return err
	}
	p.ins.Alias, p.ins.AliasPos = alias, aliasPos
	p.setHiddenMutationTarget(name, alias)
	parenthesizedSource := p.tok.kind == tokLParen &&
		p.insertParenthesizedSource()
	if p.tok.kind == tokLParen && !parenthesizedSource {
		if err := p.parseInsertColumns(); err != nil {
			return err
		}
		if err := p.checkInsertColumns(); err != nil {
			return err
		}
	}
	if tokenTextEqual(p.tok, "OVERRIDING") {
		p.advance()
		switch {
		case tokenTextEqual(p.tok, "SYSTEM"):
			p.advance()
			p.ins.Overriding = InsertOverridingSystemValue
		case tokenTextEqual(p.tok, "USER"):
			p.advance()
			p.ins.Overriding = InsertOverridingUserValue
		default:
			return p.errHere("expected SYSTEM or USER after OVERRIDING")
		}
		if !tokenTextEqual(p.tok, "VALUE") {
			return p.errHere("expected VALUE after OVERRIDING SYSTEM/USER")
		}
		p.advance()
	}
	switch {
	case p.atKeyword(kwSelect), p.atKeyword(kwWith),
		p.atKeyword(kwTable), parenthesizedSource:
		if err := p.parseInsertSource(); err != nil {
			return err
		}
		// A single projected value can be an entire document. Multiple
		// projections follow the same declared order as positional VALUES.
		if len(p.ins.Columns) == 0 && p.binding.catalog != nil && len(p.ins.Source.Columns) > 1 {
			if err := p.bindDeclaredInsertColumns(); err != nil {
				return err
			}
		}
	case p.atKeyword(kwDefault):
		defPos := p.tok.pos
		p.advance() // DEFAULT
		if err := p.expectKeyword(kwValues, "VALUES after DEFAULT"); err != nil {
			return err
		}
		val := p.ops.allocDirty(1)
		val[0] = Operand{Kind: OperandJSON, Text: "{}", Pos: defPos}
		rows := p.rows[:0]
		rows = append(rows, InsertRow{Values: val, Pos: defPos})
		p.rows = rows
		p.ins.Rows = rows
	default:
		if err := p.expectKeyword(kwValues, "VALUES or SELECT"); err != nil {
			return err
		}
		rows := p.rows[:0]
		for {
			row, err := p.parseInsertRow(len(rows) == 0)
			if err != nil {
				return err
			}
			rows = append(rows, row)
			if len(rows) > maxInsertRows {
				return p.errfAt(row.Pos, "an INSERT may hold at most %d rows", maxInsertRows)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		p.rows = rows
		p.ins.Rows = rows
	}
	if p.atKeyword(kwOn) {
		p.ins.OnConflictPos = p.tok.pos
		p.advance()
		if err := p.expectKeyword(kwConflict, "CONFLICT after ON"); err != nil {
			return err
		}
		if p.tok.kind == tokLParen {
			p.advance()
			path, err := p.parsePath(false)
			if err != nil {
				return err
			}
			if len(path.Segments) != 1 || path.Segments[0].IsIndex {
				return p.featureNotSupportedHere("ON CONFLICT targets must name one unqualified primary-key column")
			}
			targets := []*PathExpr{path}
			for p.tok.kind == tokComma {
				p.advance()
				nextPath, err := p.parsePath(false)
				if err != nil {
					return err
				}
				targets = append(targets, nextPath)
			}
			if err := p.expect(tokRParen, "')' after ON CONFLICT target"); err != nil {
				return err
			}
			p.ins.ConflictTarget = path
			p.ins.ConflictTargets = targets
			for _, target := range targets {
				if len(target.Segments) == 0 || target.Segments[0].IsIndex {
					continue
				}
				if err := p.checkTargetColumnRef(p.ins.Table, "", target.Segments[0].Key, target.Pos); err != nil {
					return err
				}
			}
		}
		if p.atKeyword(kwOn) {
			return p.featureNotSupportedHere("ON CONFLICT ON CONSTRAINT is not supported; the document-derived primary key is the only conflict target")
		}
		if err := p.expectKeyword(kwDo, "DO after ON CONFLICT"); err != nil {
			return err
		}
		switch {
		case p.acceptKeyword(kwNothing):
			p.ins.OnConflictDoNothing = true
		case p.atKeyword(kwUpdate):
			if err := p.parseInsertConflictUpdate(); err != nil {
				return err
			}
		default:
			return p.errHere("expected NOTHING or UPDATE after ON CONFLICT DO")
		}
	}
	if p.acceptKeyword(kwReturning) {
		if err := p.parseInsertReturning(name, alias, pos); err != nil {
			return err
		}
		p.ins.Params = p.params
		return nil
	}
	if err := p.rejectTail(); err != nil {
		return err
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	p.ins.Params = p.params
	return nil
}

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
		if err = p.resolveConflictScalarPaths(pendingBase, p.ins.Table, p.ins.Alias); err != nil {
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
	if p.tok.kind == tokQuotedIdent && !p.tok.esc &&
		p.tok.text == DocumentColumn {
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

	lhsPendingBase := len(p.pending)
	path, pathErr := p.parsePath(false)
	if pathErr != nil {
		return Operand{}, false, UpdateAssignment{}, pathErr
	}
	if err := p.rejectQualifiedAssignmentTarget(
		lhsPendingBase, path, p.ins.Table, p.ins.Alias, true,
	); err != nil {
		return Operand{}, false, UpdateAssignment{}, err
	}
	if p.assignmentTargetHasDocumentRootAccessor(lhsPendingBase, path) ||
		len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return Operand{}, false, UpdateAssignment{}, p.errfAt(
			path.Pos,
			"ON CONFLICT SET %s = ... must name one declared top-level column",
			path.Spec(),
		)
	}
	column := path.Segments[0].Key
	p.pending = p.pending[:lhsPendingBase]
	if column == DocumentColumn || column == "$key" {
		return Operand{}, false, UpdateAssignment{}, p.errfAt(
			path.Pos, "ON CONFLICT SET %s = ... names a reserved column", path.Spec(),
		)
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
		pendingBase, p.ins.Table, p.ins.Alias,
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
	switch expr.Kind {
	case ScalarLiteral:
		assignment.Value = expr.Value
	case ScalarNull:
		assignment.Value = Operand{Kind: OperandNull, Pos: expr.Pos}
	default:
		if value, ok := directTypedConstantOperand(expr); ok {
			assignment.Value = value
		} else {
			assignment.Value = Operand{Kind: OperandExpression, Pos: expr.Pos}
			assignment.Expr = expr
		}
	}
	return Operand{}, false, assignment, nil
}

// resolveConflictScalarPaths binds the two row namespaces visible to a
// conflict action. A bare RHS name is retained as
// [ConflictUnresolvedSource]: only catalog binding can know whether that name
// is present in both row namespaces (ambiguous) or absent from both
// (undefined). Explicit current values use virtual Source 0 and EXCLUDED uses
// Source 1 until query lowers them into its private two-row envelope.
func (p *Parser) resolveConflictScalarPaths(base int, table, alias string) error {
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
			pos := path.Pos
			if entry.qualifiedFieldPos != 0 {
				pos = entry.qualifiedFieldPos - 1
			}
			return newFeatureNotSupportedError(
				p.lx.src, pos,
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
		if len(path.Segments) != 2 || path.Segments[1].IsIndex {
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
			pos := path.Pos
			if entry.qualifiedFieldPos != 0 {
				pos = entry.qualifiedFieldPos - 1
			}
			return newFeatureNotSupportedError(
				p.lx.src, pos,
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

// checkTargetColumnRef rejects a read of a column the mutation target does
// not declare. EXCLUDED has exactly the target's columns.
func (p *Parser) checkTargetColumnRef(table, qualifier, column string, pos int) error {
	ref := TableRef{Kind: RelationTable, Name: table}
	declaration, err := p.lookupDeclared(&ref, column)
	if err != nil || declaration != ColumnUndeclared {
		return err
	}
	return newUndefinedColumnError(p.lx.src, pos, qualifier, column)
}

// checkAssignmentTargets rejects a SET target the table does not declare.
func (p *Parser) checkAssignmentTargets(table string, assignments []UpdateAssignment) error {
	ref := TableRef{Kind: RelationTable, Name: table}
	for i := range assignments {
		declaration, err := p.lookupDeclared(&ref, assignments[i].Column)
		if err != nil {
			return err
		}
		if declaration == ColumnUndeclared {
			return newUndefinedTargetColumnError(p.lx.src, assignments[i].Pos, table, assignments[i].Column)
		}
	}
	return nil
}

// checkInsertColumns binds the INSERT column list to the target's declared
// columns.
func (p *Parser) checkInsertColumns() error {
	if p.binding.catalog == nil {
		return nil
	}
	ref := TableRef{Kind: RelationTable, Name: p.ins.Table}
	for _, column := range p.ins.Columns {
		if column == nil || len(column.Segments) == 0 || column.Segments[0].IsIndex {
			continue
		}
		declaration, err := p.lookupDeclared(&ref, column.Segments[0].Key)
		if err != nil {
			return err
		}
		if declaration == ColumnUndeclared {
			return newUndefinedTargetColumnError(p.lx.src, column.Pos, p.ins.Table, column.Segments[0].Key)
		}
	}
	return nil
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

func (p *Parser) insertParenthesizedSource() bool {
	probe := p.lx
	next := probe.next()
	return next.kind == tokLParen || next.kind == tokIdent &&
		(next.kw == kwSelect || next.kw == kwWith ||
			next.kw == kwTable || next.kw == kwValues)
}

// parseInsertSource parses one query expression without letting its trailing
// INSERT clauses become part of that expression. It first parses the complete
// remainder as a query. A successful full parse wins, which preserves
// unquoted, non-reserved names such as RETURNING wherever the query grammar
// accepts them.
//
// On failure, the parser's exact error position bounds a constant-size search
// for the last top-level RETURNING or ON CONFLICT boundary. Two candidates are
// sufficient because an unreserved RETURNING may be consumed as a bare table
// alias, moving the full parse error to the following RETURNING projection.
// A fixed stack array retains those candidates and at most two prefixes are
// reparsed. The work is therefore linear in statement size (one full parse,
// one scan, and at most two prefix parses), rather than one near-full reparse
// per keyword-shaped identifier.
func (p *Parser) parseInsertSource() error {
	start := p.tok.pos
	child := p.nextSetLeafParser()
	child.cancel = p.cancel
	child.binding = p.binding
	child.funcResolver = p.funcResolver
	// The target range is not visible inside INSERT's independent source
	// query. It becomes lexical context only for conflict/RETURNING expressions.
	child.hiddenMutationTable = ""
	child.hiddenMutationAlias = ""
	parseAt := func(end int) error {
		query := &child.sel
		if err := child.parseSelectText(
			query, p.lx.src[start:end], nil, nil, nil,
			p.nesting, false,
		); err != nil {
			return p.rebaseSubqueryError(err, start)
		}
		shiftSelectPositions(query, start)
		p.ins.Source = query
		p.ins.SourcePos = start
		p.params = query.Params
		for p.tok.kind != tokEOF && p.tok.pos < end {
			p.advance()
		}
		return nil
	}
	fullErr := parseAt(len(p.lx.src))
	if fullErr == nil {
		return nil
	}
	parseErr, ok := fullErr.(*ParseError)
	if !ok || parseErr.Pos <= start {
		return fullErr
	}
	boundaries, boundaryCount, err := p.insertTailsAt(start, parseErr.Pos)
	if err != nil {
		return err
	}
	for i := boundaryCount - 1; i >= 0; i-- {
		err := parseAt(boundaries[i])
		switch err.(type) {
		case nil:
			return nil
		case *UndefinedColumnError, *MissingFromEntryError, *AmbiguousColumnError:
			// The prefix is a complete query whose names do not bind, so
			// this boundary is the source's end and the binding error is
			// the statement's diagnostic.
			return err
		}
	}
	// The keyword-shaped tokens were part of a malformed source rather than a
	// valid INSERT tail. Preserve the complete query's better diagnostic.
	return fullErr
}

const maxInsertTailBoundaryProbes = 2

// insertTailsAt reports the final bounded set of top-level INSERT-tail
// boundaries at or before the complete query parse's error position.
func (p *Parser) insertTailsAt(
	start, errorPos int,
) ([maxInsertTailBoundaryProbes]int, int, error) {
	var candidates [maxInsertTailBoundaryProbes]int
	candidateCount := 0
	appendCandidate := func(pos int) {
		if candidateCount != 0 && candidates[candidateCount-1] == pos {
			return
		}
		if candidateCount < len(candidates) {
			candidates[candidateCount] = pos
			candidateCount++
			return
		}
		copy(candidates[:], candidates[1:])
		candidates[len(candidates)-1] = pos
	}
	lx := lexer{
		src: p.lx.src, pos: start, cancel: p.cancel,
		nextCancelByte: start + parserCancelByteInterval,
	}
	depth := 0
	previousTop := token{pos: -1}
	consecutiveReturningAtError := false
	afterError := token{kind: tokEOF, pos: errorPos}
	for {
		tok := lx.next()
		if tok.kind == tokError {
			if lx.cancelErr != nil {
				return candidates, 0, lx.cancelErr
			}
			return candidates, 0, p.errAt(tok.pos, tok.text)
		}
		if depth == 0 {
			if tok.kind == tokSemicolon {
				break
			}
			if tok.pos > errorPos && afterError.pos == errorPos {
				afterError = tok
			}
			if tok.pos == errorPos {
				if previousTop.kind == tokIdent &&
					previousTop.kw == kwReturning {
					appendCandidate(previousTop.pos)
					consecutiveReturningAtError = tok.kind == tokIdent &&
						tok.kw == kwReturning
				}
				if tok.kind == tokIdent && tok.kw == kwReturning {
					appendCandidate(tok.pos)
				}
			}
			if tok.kind == tokIdent && tok.kw == kwConflict &&
				previousTop.kind == tokIdent && previousTop.kw == kwOn &&
				(previousTop.pos == errorPos || tok.pos == errorPos) {
				appendCandidate(previousTop.pos)
			}
		}
		if tok.kind == tokEOF {
			break
		}
		switch tok.kind {
		case tokLParen:
			depth++
		case tokRParen:
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 {
			previousTop = tok
		}
		if tok.pos > errorPos &&
			!(previousTop.kind == tokIdent && previousTop.kw == kwOn &&
				previousTop.pos == errorPos) {
			break
		}
	}
	if lx.cancelErr != nil {
		return candidates, 0, lx.cancelErr
	}
	if consecutiveReturningAtError && candidateCount == 2 &&
		!insertReturningProjectionStarts(afterError) {
		// "... RETURNING returning" is the clause followed by a field, not a
		// source alias followed by an empty RETURNING clause. Reverse the probe
		// order so parseInsertSource tries the earlier boundary first. When a
		// projection follows the second keyword, the later boundary wins and
		// preserves "FROM t returning RETURNING id" instead.
		candidates[0], candidates[1] = candidates[1], candidates[0]
	}
	return candidates, candidateCount, nil
}

func insertReturningProjectionStarts(tok token) bool {
	return tok.kind == tokIdent || tok.kind == tokQuotedIdent ||
		tok.kind == tokStar || scalarStarts(tok)
}

// parseInsertReturning parses the projection over the documents already
// materialized by INSERT. Keeping it inside a SelectStmt makes RETURNING a
// reuse of the query engine's projection lane rather than a second JSON path
// evaluator in the write adapter.
func (p *Parser) parseInsertReturning(name, alias string, pos int) error {
	p.out = &p.sel
	*p.out = SelectStmt{}
	// INSERT's optional field list is parsed as paths but is not part of a
	// range-variable expression. Do not let RETURNING's resolver bind those
	// retained field names to its synthetic FROM entry.
	p.pending = p.pending[:0]
	p.from = append(p.from[:0], mutationTargetRef(name, alias, pos))
	p.out.From = p.from
	parameterBase, projectionPos := p.params, p.tok.pos
	if err := p.parseResultColumns(); err != nil {
		return err
	}
	if p.params != parameterBase {
		return newFeatureNotSupportedError(
			p.lx.src, firstParameterPosition(p.lx.src, projectionPos),
			"parameters in RETURNING require a distinct bind frame for its independently prepared projection; that frame is not available yet",
		)
	}
	for i := range p.out.Columns {
		if p.out.Columns[i].Agg != AggNone {
			return p.errAt(
				p.out.Columns[i].Pos,
				"RETURNING projects each inserted document; aggregate functions are not allowed",
			)
		}
	}
	if err := p.rejectTail(); err != nil {
		return err
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	// RETURNING is prepared and executed independently from the mutation. The
	// positioned guard above keeps its bind frame empty while still allowing
	// parameter-free scalar expressions such as CASE and CAST.
	p.out.Params = 0
	if err := p.validate(); err != nil {
		return err
	}
	p.ins.Returning = p.out
	return nil
}

// parseInsertColumns parses the flat document fields synthesized by VALUES.
// A complete document uses no column list.
func (p *Parser) parseInsertColumns() error {
	p.advance() // '('
	paths := p.idxPaths[:0]
	for {
		if p.tok.kind == tokQuotedIdent && !p.tok.esc && p.tok.text == DocumentColumn {
			return p.errHere("INSERT one complete document with VALUES (document); a column list names ordinary document fields, not the whole-document pseudo-column")
		}
		path, err := p.parsePath(false)
		if err != nil {
			return err
		}
		if len(path.Segments) != 1 || path.Segments[0].IsIndex {
			return p.errAt(path.Pos, "an INSERT column list builds a flat JSON object, so each column must be one top-level field")
		}
		for _, prior := range paths {
			if sameSpec(prior, path) {
				return p.errfAt(path.Pos, "INSERT column %q is named twice", path.Spec())
			}
		}
		paths = append(paths, path)
		if len(paths) > maxClauseItems {
			return p.errfAt(path.Pos, "an INSERT may name at most %d columns", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	p.idxPaths = paths
	p.ins.Columns = paths
	return p.expect(tokRParen, "')'")
}

// Single strings, parameters and JSON literals already denote a complete
// document. For a positional row, bind the declaration once and let the
// explicit-column parser validate all rows, expressions and placeholders.
func (p *Parser) bindInsertColumns() error {
	switch p.tok.kind {
	case tokLBracket, tokLBrace:
		return nil
	case tokParam, tokString:
		peek := p.lx
		if peek.next().kind == tokRParen {
			return nil
		}
	}
	return p.bindDeclaredInsertColumns()
}

func (p *Parser) bindDeclaredInsertColumns() error {
	names, err := p.declaredColumns(p.ins.Table, p.ins.Pos)
	if err != nil {
		return err
	}
	for _, name := range names {
		p.idxPaths = append(p.idxPaths, p.declaredPath(name, p.ins.Pos))
	}
	p.ins.Columns = p.idxPaths
	return nil
}

func (p *Parser) parseInsertRow(first bool) (InsertRow, error) {
	row := InsertRow{Pos: p.tok.pos}
	if p.tok.kind != tokLParen {
		return row, p.errHere("expected '(' to open a VALUES row")
	}
	p.advance()
	inferred := false
	if first && len(p.ins.Columns) == 0 && p.binding.catalog != nil {
		if err := p.bindInsertColumns(); err != nil {
			return row, err
		}
		inferred = len(p.ins.Columns) != 0
	}
	if len(p.ins.Columns) != 0 {
		// Values are retained by the parsed row, so they must come from the
		// Parser's stable arena rather than a per-row heap allocation. The
		// arena also keeps warmed ParseStatement allocation-free.
		values := p.ops.allocDirty(len(p.ins.Columns))
		for i := range p.ins.Columns {
			if i != 0 {
				if inferred && p.tok.kind == tokRParen {
					// Without a column list the first row may stop early. The
					// remaining columns take their defaults, and every later
					// row must have the same length.
					p.ins.Columns = p.ins.Columns[:i]
					values = values[:i:i]
					if row.Exprs != nil {
						row.Exprs = row.Exprs[:i:i]
					}
					break
				}
				if p.tok.kind != tokComma {
					return row, p.errfHere("the VALUES row has %d value(s), but the column list has %d", i, len(p.ins.Columns))
				}
				p.advance()
			}
			if p.atKeyword(kwNull) {
				values[i] = Operand{Kind: OperandNull, Pos: p.tok.pos}
				p.advance()
				continue
			}
			if p.atKeyword(kwDefault) {
				values[i] = Operand{Kind: OperandDefault, Pos: p.tok.pos}
				p.advance()
				continue
			}
			if p.tok.kind == tokString || p.tok.kind == tokNumber || p.tok.kind == tokParam ||
				p.atKeyword(kwTrue) || p.atKeyword(kwFalse) {
				value, err := p.parseOperand()
				if err != nil {
					return row, err
				}
				if scalarContinues(p.tok) {
					pendingBase := len(p.pending)
					lit := p.newScalar(ScalarLiteral, value.Pos)
					lit.Value = value
					expr, err := p.continueScalarExpression(lit, scalarSelect)
					p.pending = p.pending[:pendingBase]
					if err != nil {
						return row, err
					}
					if err := p.validateInsertValueScalarExpression(expr); err != nil {
						return row, err
					}
					if row.Exprs == nil {
						row.Exprs = make([]*ScalarExpr, len(p.ins.Columns))
					}
					row.Exprs[i] = expr
					values[i] = Operand{Kind: OperandExpression, Pos: value.Pos}
				} else {
					values[i] = value
				}
				continue
			}
			pendingBase := len(p.pending)
			expr, err := p.parseScalarExpression(scalarSelect)
			p.pending = p.pending[:pendingBase]
			if err != nil {
				return row, err
			}
			if err := p.validateInsertValueScalarExpression(expr); err != nil {
				return row, err
			}
			switch expr.Kind {
			case ScalarLiteral:
				values[i] = expr.Value
			case ScalarNull:
				values[i] = Operand{Kind: OperandNull, Pos: expr.Pos}
			default:
				if value, ok := directTypedConstantOperand(expr); ok {
					values[i] = value
					continue
				}
				if row.Exprs == nil {
					row.Exprs = make([]*ScalarExpr, len(p.ins.Columns))
				}
				row.Exprs[i] = expr
				values[i] = Operand{Kind: OperandExpression, Pos: expr.Pos}
			}
		}
		if p.tok.kind == tokComma {
			return row, p.errfHere("the VALUES row has more values than its %d-column list", len(p.ins.Columns))
		}
		if err := p.expect(tokRParen, "')'"); err != nil {
			return row, err
		}
		row.Values = values
		return row, nil
	}
	// Without explicit or inferred columns, the row is one complete JSON
	// document. Its storage identity is derived later from the table's declared
	// scalar JSON PRIMARY KEY.
	document, err := p.parseDocumentOperand()
	if err != nil {
		return row, err
	}
	if p.tok.kind == tokComma {
		return row, p.errHere(
			"an INSERT row without a column list holds one complete JSON document; " +
				"put the declared primary-key field inside that document, or use a flat declared-field list")
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return row, err
	}
	values := p.ops.allocDirty(1)
	values[0] = document
	row.Values = values
	return row, nil
}

// validateInsertValueScalarExpression ensures an INSERT ... VALUES (...) item
// is source-independent: no column/path references, aggregates, SCORE(), or
// subqueries may appear because a VALUES row has no input relation.
func (p *Parser) validateInsertValueScalarExpression(expr *ScalarExpr) error {
	if expr == nil {
		return nil
	}
	switch expr.Kind {
	case ScalarPath:
		return p.errAt(expr.Pos, "column references are not allowed in INSERT VALUES")
	case ScalarAggregate:
		return p.errAt(expr.Pos, "aggregate functions are not allowed in INSERT VALUES")
	case ScalarScore:
		return p.errAt(expr.Pos, "SCORE() is not allowed in INSERT VALUES")
	}
	if err := p.validateInsertValueScalarExpression(expr.Left); err != nil {
		return err
	}
	if err := p.validateInsertValueScalarExpression(expr.Right); err != nil {
		return err
	}
	for i := range expr.Whens {
		if err := p.validateInsertValuePredicateExpression(expr.Whens[i].Predicate); err != nil {
			return err
		}
		if err := p.validateInsertValueScalarExpression(expr.Whens[i].Match); err != nil {
			return err
		}
		if err := p.validateInsertValueScalarExpression(expr.Whens[i].Result); err != nil {
			return err
		}
	}
	return p.validateInsertValueScalarExpression(expr.Else)
}

func (p *Parser) validateInsertValuePredicateExpression(expr *Expr) error {
	if expr == nil {
		return nil
	}
	if expr.Subquery != nil {
		return newFeatureNotSupportedError(
			p.lx.src, expr.Pos,
			"subqueries are not supported in INSERT VALUES; compute the value before the mutation",
		)
	}
	if expr.Agg != AggNone {
		return p.errAt(expr.Pos, "aggregate functions are not allowed in INSERT VALUES")
	}
	if expr.Path != nil || expr.RightPath != nil {
		return p.errAt(expr.Pos, "column references are not allowed in INSERT VALUES")
	}
	if err := p.validateInsertValueScalarExpression(expr.ScalarLeft); err != nil {
		return err
	}
	if err := p.validateInsertValueScalarExpression(expr.ScalarRight); err != nil {
		return err
	}
	for _, child := range expr.Kids {
		if err := p.validateInsertValuePredicateExpression(child); err != nil {
			return err
		}
	}
	return nil
}

// parseDocumentOperand reads a whole JSON document.
//
// Three spellings are accepted, and each exists because one of the three ways a
// document reaches a statement needs it: a '?' placeholder for the ordinary
// driver case, where the document is a []byte the application already holds; a
// single-quoted SQL string for a document written inline in SQL text; and a
// bare JSON object or array, delimited structurally out of the source exactly
// as the '@>' needle is, so a hand-written statement does not have to double
// every quote inside its own document.
//
// None of the three is validated here. Validation is the store's, performed by
// the same parser that will index the document, because a second JSON grammar
// in this package would be a second thing to keep in agreement with the first.
func (p *Parser) parseDocumentOperand() (Operand, error) {
	pos := p.tok.pos
	switch {
	case p.tok.kind == tokParam, p.tok.kind == tokString:
		return p.parseOperand()
	case p.tok.kind == tokLBracket, p.tok.kind == tokLBrace:
		text, start, end, err := p.scanJSONDocument(pos)
		if err != nil {
			return Operand{}, err
		}
		p.lx.pos = end
		p.advance()
		return Operand{Kind: OperandJSON, Text: p.internString(text), Pos: start}, nil
	case p.atKeyword(kwDefault):
		return Operand{}, p.errHere("DEFAULT is not a document: a schemaless table has no declared columns and therefore no defaults")
	case p.atKeyword(kwNull):
		return Operand{}, p.errHere("NULL is not a document: a stored document is JSON text, and the JSON document 'null' is written as the literal null inside a placeholder or a quoted string")
	}
	return Operand{}, p.errHere("expected a document: '?', a single-quoted JSON string, or a bare JSON object or array")
}

// scanJSONDocument delimits one bare JSON document out of the statement text.
// It is scanJSONValue with the diagnostics reworded, since "after '@>'" is
// wrong here and a wrong position hint is worse than none.
func (p *Parser) scanJSONDocument(from int) (text string, start, end int, err error) {
	src := p.lx.src
	i := from
	if err := p.checkCancellation(); err != nil {
		return "", i, 0, err
	}
	nextCheck := i + parserCancelByteInterval
	for i < len(src) && isJSONSpace(src[i]) {
		if i >= nextCheck {
			if err := p.checkCancellation(); err != nil {
				return "", i, 0, err
			}
			nextCheck = i + parserCancelByteInterval
		}
		i++
	}
	if i >= len(src) {
		return "", i, 0, p.errAt(i, "expected a JSON document")
	}
	start = i
	switch src[i] {
	case '{', '[':
		end, err = p.scanJSONContainer(i)
	default:
		return "", start, 0, p.errAt(start, "expected a JSON object or array")
	}
	if err != nil {
		return "", start, 0, err
	}
	return src[start:end], start, end, nil
}

// --- UPDATE ------------------------------------------------------------------

func (p *Parser) parseUpdate() error {
	p.upd = UpdateStmt{}
	p.advance() // UPDATE
	name, pos, err := p.parseTableName()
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
	p.beginMutationFilter(name, alias, pos)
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
		if err := p.parseMutationReturning(name, alias, pos, &p.upd); err != nil {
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
	lhsPendingBase := len(p.pending)
	path, err := p.parsePath(false)
	if err != nil {
		return err
	}
	if err := p.rejectQualifiedAssignmentTarget(
		lhsPendingBase, path, p.upd.Table, p.upd.Alias, false,
	); err != nil {
		return err
	}
	if p.assignmentTargetHasDocumentRootAccessor(lhsPendingBase, path) ||
		len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return p.errfAt(path.Pos, "SET %s = ... must name one declared top-level column", path.Spec())
	}
	column := path.Segments[0].Key
	p.pending = p.pending[:lhsPendingBase]
	if column == DocumentColumn || column == "$key" {
		return p.errfAt(path.Pos, "SET %s = ... names a reserved column", path.Spec())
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
	setUpdateValue(assignment, expr)
	return nil
}

func setUpdateValue(assignment *UpdateAssignment, expr *ScalarExpr) {
	switch expr.Kind {
	case ScalarLiteral:
		assignment.Value = expr.Value
	case ScalarNull:
		assignment.Value = Operand{Kind: OperandNull, Pos: expr.Pos}
	default:
		if value, ok := directTypedConstantOperand(expr); ok {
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
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.del.Table, p.del.Pos = name, pos
	alias, _, err := p.parseMutationTargetAlias(true)
	if err != nil {
		return err
	}
	p.setHiddenMutationTarget(name, alias)
	p.beginMutationFilter(name, alias, pos)
	if p.acceptKeyword(kwUsing) {
		if err := p.parseDMLJoinTables(); err != nil {
			return err
		}
	}
	whereAt := p.tok.pos
	if err := p.parseDMLWhere("DELETE", name, alias); err != nil {
		return err
	}
	switch {
	case p.out.Where == nil:
		// A DELETE with no WHERE is legal SQL and means every row. It is
		// recorded as its own flag rather than as "a filter that happens to be
		// nil", so an executor cannot arrive at "delete everything" by failing
		// to look at one pointer.
		p.del.All = true
		p.del.Filter = p.out
		_ = whereAt
	default:
		p.del.Filter = p.out
	}
	p.del.OrderBy = p.mutationOrderBy
	p.del.Limit = p.mutationLimit
	if p.acceptKeyword(kwReturning) {
		p.saveFilter()
		if err := p.parseMutationReturning(name, alias, pos, nil); err != nil {
			return err
		}
		p.del.Returning = &p.returning
	}
	p.del.Params = p.params
	return nil
}

// detachMutationWindow removes ORDER BY/LIMIT from the synthetic SELECT used
// as a mutation predicate. query.Filter intentionally evaluates a predicate
// batch by batch; retaining these clauses there would make a LIMIT reset at
// every batch and would make ORDER BY local to a batch. The driver applies the
// captured window once, over the complete matching-key stream.
func (p *Parser) detachMutationWindow() {
	p.mutationOrderBy = append(p.mutationOrderBy[:0], p.out.OrderBy...)
	p.mutationLimit = p.out.Limit
	p.out.OrderBy = nil
	p.out.Limit = nil
	p.out.Offset = nil
}

// saveFilter copies the synthetic SELECT's clause slices before RETURNING
// reuses the parser's clause buffers for its own projection. The paths and
// expressions themselves live in parser arenas and do not need cloning.
func (p *Parser) saveFilter() {
	p.filterColumns = append(p.filterColumns[:0], p.out.Columns...)
	p.filterFrom = append(p.filterFrom[:0], p.out.From...)
	p.filterGroupBy = append(p.filterGroupBy[:0], p.out.GroupBy...)
	p.filterOrderBy = append(p.filterOrderBy[:0], p.out.OrderBy...)
	p.out.Columns = p.filterColumns
	p.out.From = p.filterFrom
	p.out.GroupBy = p.filterGroupBy
	p.out.OrderBy = p.filterOrderBy
}

// parseDMLJoinTables parses the comma-separated relation list after UPDATE ... FROM
// or DELETE ... USING, attaching each additional relation as a CROSS JOIN on the
// synthetic mutation filter SELECT so path resolution and join execution are shared.
func (p *Parser) parseDMLJoinTables() error {
	for {
		ref, err := p.parseTableRef(JoinCross)
		if err != nil {
			return err
		}
		for i := range p.from {
			if p.from[i].Alias == ref.Alias {
				return p.errfAt(ref.Pos, "table name %q specified more than once", ref.Alias)
			}
		}
		p.from = append(p.from, ref)
		p.out.From = p.from
		if p.tok.kind != tokComma {
			return nil
		}
		p.advance()
	}
}

// parseMutationReturning parses the projection over documents selected by an
// UPDATE or DELETE. It is deliberately a projection-only SELECT: mutation
// RETURNING has no row source visible to SQL and therefore cannot group or
// aggregate.
func (p *Parser) parseMutationReturning(name, alias string, pos int, update *UpdateStmt) error {
	p.out = &p.returning
	*p.out = SelectStmt{}
	p.pending = p.pending[:0]
	p.columns = p.columns[:0]
	p.from = p.from[:0]
	p.groupBy = p.groupBy[:0]
	p.orderBy = p.orderBy[:0]
	p.from = append(p.from, mutationTargetRef(name, alias, pos))
	p.out.From = p.from
	parameterBase, projectionPos := p.params, p.tok.pos
	if err := p.parseResultColumns(); err != nil {
		return err
	}
	if p.params != parameterBase {
		return newFeatureNotSupportedError(
			p.lx.src, firstParameterPosition(p.lx.src, projectionPos),
			"parameters in RETURNING require a distinct bind frame for its independently prepared projection; that frame is not available yet",
		)
	}
	for i := range p.out.Columns {
		if p.out.Columns[i].Agg != AggNone {
			return p.errAt(p.out.Columns[i].Pos,
				"RETURNING projects each affected document; aggregate functions are not allowed")
		}
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	// PostgreSQL includes FROM/USING columns in an unqualified star.
	// Preserve target-only star expansion. A joined star needs the full
	// relation schema, including when there are no matches.
	joined := false
	if len(p.filterFrom) > 1 {
		for i := range p.pending {
			path := &p.pending[i]
			if path.star && !path.eligible && !path.document {
				return newFeatureNotSupportedError(p.lx.src, path.path.Pos,
					"RETURNING * includes joined source columns; use target_alias.* or explicit target columns")
			}
			if path.eligible {
				for _, source := range p.filterFrom[1:] {
					if path.path.Segments[0].Key == source.Alias {
						if update == nil || len(update.Assignments) == 0 || path.star {
							return newFeatureNotSupportedError(p.lx.src, path.path.Pos,
								"RETURNING cannot project these joined source columns")
						}
						joined = true
						path.joinedSource = true
						if len(path.path.Segments) > 1 && !path.path.Segments[1].IsIndex {
							declaration, err := p.lookupDeclared(&source, path.path.Segments[1].Key)
							if err != nil {
								return err
							}
							if declaration == ColumnUndeclared {
								return newUndefinedColumnError(p.lx.src, path.path.Pos, source.Alias, path.path.Segments[1].Key)
							}
						}
					}
				}
			}
		}
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	if joined {
		p.bindUpdateReturning(update)
	}
	p.out.Params = 0
	return p.validate()
}

// Preserve target-only binding for bare columns. Explicit FROM paths still
// include the qualifier after resolvePaths, since the projection's only
// physical input is the target. Rewrite them to slots after the postimage.
func (p *Parser) bindUpdateReturning(update *UpdateStmt) {
	for i := range p.out.Columns {
		col := &p.out.Columns[i]
		if col.Path == nil || col.Alias != "" {
			continue
		}
		path := *col.Path
		for _, ref := range p.filterFrom[1:] {
			if len(path.Segments) > 1 && path.Segments[0].Key == ref.Alias {
				path.Segments = path.Segments[1:]
				break
			}
		}
		if len(path.Segments) == 1 && !path.Segments[0].IsIndex {
			col.Alias = path.Segments[0].Key
		} else {
			col.Alias = path.Spec()
		}
	}
	for _, entry := range p.pending {
		path := entry.path
		slot := 0
		if entry.eligible {
			for i, ref := range p.filterFrom[1:] {
				if ref.Alias != entry.qualifier {
					continue
				}
				src := PathExpr{Source: i + 1, JSONStep: path.JSONStep, Segments: path.Segments[1:], Pos: path.Pos}
				for j := range update.ReturningSources {
					if sameSpec(&src, &update.ReturningSources[j]) {
						slot = j + 1
						break
					}
				}
				if slot == 0 {
					update.ReturningSources = append(update.ReturningSources, src)
					slot = len(update.ReturningSources)
				}
				path.Segments = nil
				break
			}
		}
		segs := p.segs.allocDirty(1 + len(path.Segments))
		segs[0] = Segment{IsIndex: true, Index: slot}
		copy(segs[1:], path.Segments)
		path.Segments = segs
	}
}

// --- shared ------------------------------------------------------------------

// parseTableName reads the table an INSERT, UPDATE, or DELETE names.
func (p *Parser) parseTableName() (string, int, error) {
	pos := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if err := p.checkNameable("a table name"); err != nil {
			return "", pos, err
		}
	case tokQuotedIdent:
	case tokLParen:
		return "", pos, p.errHere("subqueries are not supported: a statement writes to one declared table")
	default:
		return "", pos, p.errHere("expected a table name")
	}
	if p.tok.text == "" {
		return "", pos, p.errHere("a table name may not be empty")
	}
	headTok := p.tok
	name := p.internToken(p.tok)
	p.advance()
	if p.tok.kind == tokDot {
		isTemp := equalFoldASCII(name, "pg_temp")
		isPublic := isPublicSchemaToken(headTok)
		if !isTemp && !isPublic {
			return "", pos, p.errHere("qualified table names (schema.table) are not supported")
		}
		p.advance() // '.'
		switch p.tok.kind {
		case tokIdent:
			if err := p.checkNameable("a table name"); err != nil {
				return "", pos, err
			}
		case tokQuotedIdent:
		default:
			if isPublic {
				return "", pos, p.errHere("expected a table name after public.")
			}
			return "", pos, p.errHere("expected a table name after pg_temp.")
		}
		if p.tok.text == "" {
			return "", pos, p.errHere("a table name may not be empty")
		}
		tbl := p.internToken(p.tok)
		p.advance()
		if p.tok.kind == tokDot {
			return "", pos, p.errHere("qualified table names (schema.table) are not supported")
		}
		if isPublic {
			return tbl, pos, nil
		}
		return "pg_temp." + tbl, pos, nil
	}
	return name, pos, nil
}

// parseMutationTargetAlias parses a target range name. PostgreSQL accepts the
// bare form on UPDATE, while INSERT requires AS so a following source or column
// name can never be consumed as an alias.
func (p *Parser) parseMutationTargetAlias(allowBare bool) (string, int, error) {
	if p.acceptKeyword(kwAs) {
		pos := p.tok.pos
		alias, err := p.parseAliasName("an INSERT or UPDATE target alias after AS")
		if err == nil && alias == DocumentColumn {
			return "", 0, newFeatureNotSupportedError(
				p.lx.src, pos,
				`the reserved whole-document name "$doc" cannot be a mutation target alias`,
			)
		}
		return alias, pos, err
	}
	if allowBare && (p.tok.kind == tokQuotedIdent ||
		(p.tok.kind == tokIdent && !reserved(p.tok.kw) && !p.atKeyword(kwReturning) && !p.atKeyword(kwUsing))) {
		pos := p.tok.pos
		alias, err := p.parseAliasName("an UPDATE target alias")
		if err == nil && alias == DocumentColumn {
			return "", 0, newFeatureNotSupportedError(
				p.lx.src, pos,
				`the reserved whole-document name "$doc" cannot be a mutation target alias`,
			)
		}
		return alias, pos, err
	}
	return "", 0, nil
}

// rejectAlias refuses a range variable after a single-table statement's
// table.
//
// It is refused rather than accepted and ignored. `UPDATE users u SET ...`
// reads as if u were usable to qualify paths, and a single-table statement
// has nothing for a range variable to disambiguate, so accepting the alias
// would only create a name whose only effect is to be silently unnecessary.
//
// A word that resolved to any keyword is not a candidate alias, reserved or
// not. The clause keywords that can follow a table name here — RETURNING,
// ON, PRIMARY — are deliberately unreserved so they stay usable as field names,
// and treating one as an alias would answer "a table alias has nothing to
// qualify" to an author who wrote no alias at all. It is also why this is a
// separate step: CREATE TABLE ... AS has its own answer, and reaching this one
// first would give it the wrong message.
func (p *Parser) rejectAlias() error {
	// kwScore counts as a nameable word here for the same reason it does in
	// predicate comparison operands: a bare score is a field or alias name,
	// SCORE() only with '('.
	if p.tok.kind == tokQuotedIdent || (p.tok.kind == tokIdent && (p.tok.kw == kwNone || p.tok.kw == kwScore)) || p.atKeyword(kwAs) {
		return p.errHere("a table alias has nothing to qualify in a single-table statement; write the paths unqualified")
	}
	return nil
}

// beginFilter prepares p.out as the SELECT this statement's row selection is
// defined to be: one COUNT(*) column, the named table as the only range
// variable, and, once parsed, the statement's own WHERE.
//
// The COUNT(*) is not decoration. The plan compiler requires at least one
// output column, and COUNT(*) is the only column that reads no path at all, so
// the filter plan extracts exactly the columns WHERE names and nothing else —
// which is what makes the DML scan cost the predicate's cost rather than the
// predicate's plus a projection nobody reads.
func (p *Parser) beginFilter(name string, pos int) {
	p.beginMutationFilter(name, "", pos)
}

func (p *Parser) beginMutationFilter(name, alias string, pos int) {
	p.out = &p.sel
	*p.out = SelectStmt{}
	p.columns = append(p.columns[:0], ResultColumn{Agg: AggCount, Pos: pos})
	p.out.Columns = p.columns
	p.from = append(p.from[:0], mutationTargetRef(name, alias, pos))
	p.out.From = p.from
}

func mutationTargetRef(name, alias string, pos int) TableRef {
	ref := TableRef{Name: name, Alias: name, Join: JoinNone, Pos: pos}
	if alias != "" {
		ref.Alias, ref.HasAlias = alias, true
	}
	return ref
}

func (p *Parser) setHiddenMutationTarget(table, alias string) {
	p.hiddenMutationTable = ""
	p.hiddenMutationAlias = ""
	if alias != "" && alias != table {
		p.hiddenMutationTable = table
		p.hiddenMutationAlias = alias
	}
}

func (p *Parser) rejectQualifiedAssignmentTarget(
	pendingBase int, path *PathExpr, table, alias string, conflict bool,
) error {
	for i := pendingBase; i < len(p.pending); i++ {
		entry := &p.pending[i]
		if entry.path != path || !entry.eligible {
			continue
		}
		qualifier := entry.qualifier
		if qualifier == "" && path != nil && len(path.Segments) != 0 {
			qualifier = path.Segments[0].Key
		}
		recognized := qualifier == table || alias != "" && qualifier == alias
		if conflict && ((!entry.quoted && equalFoldASCII(qualifier, "excluded")) ||
			(entry.quoted && qualifier == "excluded")) {
			recognized = true
		}
		if !recognized {
			return nil
		}
		return newQualifiedAssignmentTargetError(
			p.lx.src, path.Pos, table, qualifier,
		)
	}
	return nil
}

func (p *Parser) assignmentTargetHasDocumentRootAccessor(
	pendingBase int, path *PathExpr,
) bool {
	for i := pendingBase; i < len(p.pending); i++ {
		entry := &p.pending[i]
		if entry.path == path && entry.documentRoot && entry.qualifier != "" {
			return true
		}
	}
	return false
}

// parseDMLWhere parses the optional WHERE of an UPDATE or a DELETE and
// finishes the equivalent SELECT filter.
func (p *Parser) parseDMLWhere(clause, table, alias string) error {
	if p.acceptKeyword(kwWhere) {
		where, err := p.parseExpr(ctxWhere)
		if err != nil {
			return err
		}
		p.out.Where = where
	}
	if err := p.parseOrderBy(false); err != nil {
		return err
	}
	if err := p.parseLimitOffset(); err != nil {
		return err
	}
	switch {
	case p.atKeyword(kwGroup), p.atKeyword(kwHaving):
		return p.errfHere("%s has no GROUP BY or HAVING: it acts on documents, not on groups of them", clause)
	case p.atKeyword(kwOrder):
		return p.errfHere("%s has an invalid ORDER BY clause", clause)
	case p.atKeyword(kwLimit), p.atKeyword(kwOffset):
		return p.errfHere("%s has an invalid LIMIT/OFFSET clause", clause)
	case p.out.Offset != nil:
		return p.errfHere("%s does not support OFFSET; use LIMIT with an optional primary-key ORDER BY", clause)
	case len(p.out.OrderBy) != 0 && p.out.Limit == nil:
		return p.errfHere("%s ORDER BY requires LIMIT so the mutation remains within one bounded write batch", clause)
	}
	if p.atKeyword(kwReturning) {
		if err := p.resolvePaths(); err != nil {
			return err
		}
		p.detachMutationWindow()
		p.out.Params = p.params
		return p.validate()
	}
	if err := p.rejectTail(); err != nil {
		return err
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	p.detachMutationWindow()
	p.out.Params = p.params
	return p.validate()
}

// rejectTail names the clauses a DML statement can be written with in other
// dialects and this one has no execution for.
func (p *Parser) rejectTail() error {
	if p.atKeyword(kwReturning) {
		return p.errHere("RETURNING is supported on INSERT, UPDATE, and DELETE")
	}
	if p.atKeyword(kwOn) {
		return p.errHere("ON CONFLICT follows INSERT; supported actions are DO NOTHING and bounded DO UPDATE SET")
	}
	return nil
}
