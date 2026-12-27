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
	var msg string
	switch {
	case p.acceptKeyword(kwAs):
		msg = "an INSERT or UPDATE target alias after AS"
	case allowBare && (p.tok.kind == tokQuotedIdent ||
		(p.tok.kind == tokIdent && !reserved(p.tok.kw) && !p.atKeyword(kwReturning) && !p.atKeyword(kwUsing))):
		msg = "an UPDATE target alias"
	default:
		return "", 0, nil
	}
	pos := p.tok.pos
	alias, err := p.parseAliasName(msg)
	if err == nil && alias == DocumentColumn {
		return "", 0, newFeatureNotSupportedError(
			p.lx.src, pos,
			`the reserved whole-document name "$doc" cannot be a mutation target alias`,
		)
	}
	return alias, pos, err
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

func (p *Parser) parseAssignmentTargetColumn(
	table, alias string, conflict bool, errPrefix string,
) (string, *PathExpr, error) {
	lhsPendingBase := len(p.pending)
	path, err := p.parsePath(false)
	if err != nil {
		return "", nil, err
	}
	if err := p.rejectQualifiedAssignmentTarget(
		lhsPendingBase, path, table, alias, conflict,
	); err != nil {
		return "", nil, err
	}
	if p.assignmentTargetHasDocumentRootAccessor(lhsPendingBase, path) ||
		len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return "", nil, p.errfAt(
			path.Pos,
			"%s %s = ... must name one declared top-level column",
			errPrefix, path.Spec(),
		)
	}
	column := path.Segments[0].Key
	p.pending = p.pending[:lhsPendingBase]
	if column == DocumentColumn || column == "$key" {
		return "", nil, p.errfAt(
			path.Pos, "%s %s = ... names a reserved column", errPrefix, path.Spec(),
		)
	}
	return column, path, nil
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
	if !p.atKeyword(kwReturning) {
		if err := p.rejectTail(); err != nil {
			return err
		}
		if err := p.expectEnd(); err != nil {
			return err
		}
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
