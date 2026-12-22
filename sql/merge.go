package sql

import "strings"

// MergeActionKind identifies the action performed by a MERGE WHEN clause.
type MergeActionKind uint8

const (
	MergeActionUpdate MergeActionKind = iota
	MergeActionDelete
	MergeActionInsert
	MergeActionDoNothing
)

// MergeAssignment is one SET col = expr (or SET col = DEFAULT) assignment
// inside a MERGE WHEN MATCHED THEN UPDATE clause.
type MergeAssignment struct {
	Column    string
	Expr      *ScalarExpr
	ExprSQL   string
	IsDefault bool
	Pos       int
}

// MergeWhenClause represents one WHEN [NOT] MATCHED [AND cond] THEN ... branch
// of a MERGE INTO statement.
type MergeWhenClause struct {
	Matched          bool
	Condition        *Expr
	ConditionSQL     string
	CondParamBase    int
	CondParamCount   int
	Action           MergeActionKind
	Assignments      []MergeAssignment
	Columns          []string
	ValueExprs       []*ScalarExpr
	ValueSQLs        []string
	ValueIsDefault   []bool
	DefaultValues    bool
	ActionParamBase  int
	ActionParamCount int
	Pos              int
}

// MergeStmt is one parsed SQL:2003 / PostgreSQL 15+ MERGE INTO statement.
type MergeStmt struct {
	TargetTable         string
	TargetAlias         string
	SourceTable         string
	SourceQuery         *SelectStmt
	SourceSQL           string
	SourceParamBase     int
	SourceParamCount    int
	SourceAlias         string
	SourceColumns       []string
	OnCond              *Expr
	OnCondSQL           string
	OnParamBase         int
	OnParamCount        int
	Clauses             []MergeWhenClause
	Returning           *SelectStmt
	ReturningSQL        string
	ReturningParamBase  int
	ReturningParamCount int
	Params              int
	Pos                 int
}

// Events visits the actions the WHEN clauses name, in INSERT, UPDATE, DELETE
// order. DO NOTHING names none.
func (m *MergeStmt) Events(visit func(TriggerEvent)) {
	for _, e := range [...]struct {
		action MergeActionKind
		event  TriggerEvent
	}{{MergeActionInsert, TriggerInsert}, {MergeActionUpdate, TriggerUpdate}, {MergeActionDelete, TriggerDelete}} {
		for i := range m.Clauses {
			if m.Clauses[i].Action == e.action {
				visit(e.event)
				break
			}
		}
	}
}

func (p *Parser) parseMerge() error {
	p.merge = MergeStmt{Pos: p.tok.pos}
	p.advance() // MERGE
	if err := p.expectKeyword(kwInto, "INTO after MERGE"); err != nil {
		return err
	}
	targetName, _, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.merge.TargetTable = targetName

	// Optional target alias: [[AS] alias]
	if p.atKeyword(kwAs) {
		p.advance()
		alias, err := p.parseAliasName("a MERGE target alias")
		if err != nil {
			return err
		}
		p.merge.TargetAlias = alias
	} else if !p.atKeyword(kwUsing) && (p.tok.kind == tokIdent || p.tok.kind == tokQuotedIdent) {
		alias, err := p.parseAliasName("a MERGE target alias")
		if err != nil {
			return err
		}
		p.merge.TargetAlias = alias
	}

	if err := p.expectKeyword(kwUsing, "USING after MERGE INTO target"); err != nil {
		return err
	}

	// Source: either (subquery) or table_name
	if p.tok.kind == tokLParen {
		p.advance() // '('
		srcStart := p.tok.pos
		if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) && !p.atKeyword(kwValues) && p.tok.kind != tokLParen {
			return p.errHere("expected SELECT, VALUES, or WITH inside MERGE USING (...)")
		}
		srcParamBase := p.params
		subq, err := p.parseSubqueryAllowValues(false)
		if err != nil {
			return err
		}
		srcEnd := p.tok.pos
		p.merge.SourceQuery = subq
		p.merge.SourceParamBase = srcParamBase
		p.merge.SourceParamCount = p.params - srcParamBase
		if srcStart >= 0 && srcEnd >= srcStart && srcEnd <= len(p.lx.src) {
			p.merge.SourceSQL = trimTrailingCommentsAndRParen(p.lx.src[srcStart:srcEnd])
		}
	} else {
		srcName, _, err := p.parseTableName()
		if err != nil {
			return err
		}
		p.merge.SourceTable = srcName
	}

	// Optional source alias: [[AS] src_alias [(col1, col2, ...)]]
	if p.atKeyword(kwAs) {
		p.advance()
		alias, err := p.parseAliasName("a MERGE source alias")
		if err != nil {
			return err
		}
		p.merge.SourceAlias = alias
	} else if !p.atKeyword(kwOn) && (p.tok.kind == tokIdent || p.tok.kind == tokQuotedIdent) {
		alias, err := p.parseAliasName("a MERGE source alias")
		if err != nil {
			return err
		}
		p.merge.SourceAlias = alias
	}
	if p.merge.SourceAlias != "" && p.tok.kind == tokLParen {
		p.advance()
		for {
			col, err := p.parseAliasName("a column alias in MERGE USING")
			if err != nil {
				return err
			}
			p.merge.SourceColumns = append(p.merge.SourceColumns, col)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')' after MERGE USING column alias list"); err != nil {
			return err
		}
	}

	if p.merge.SourceQuery != nil && p.merge.SourceAlias == "" {
		return p.errHere("subquery in MERGE USING must have an alias")
	}

	if err := p.expectKeyword(kwOn, "ON after MERGE USING source"); err != nil {
		return err
	}
	onStart := p.tok.pos
	onParamBase := p.params
	onCond, err := p.parseExpr(ctxJoin)
	if err != nil {
		return err
	}
	onEnd := p.tok.pos
	p.merge.OnCond = onCond
	p.merge.OnParamBase = onParamBase
	p.merge.OnParamCount = p.params - onParamBase
	if onStart >= 0 && onEnd >= onStart && onEnd <= len(p.lx.src) {
		p.merge.OnCondSQL = strings.TrimSpace(p.lx.src[onStart:onEnd])
	}

	// One or more WHEN clauses.
	for p.atKeyword(kwWhen) {
		clause, err := p.parseMergeWhenClause()
		if err != nil {
			return err
		}
		p.merge.Clauses = append(p.merge.Clauses, clause)
	}
	if len(p.merge.Clauses) == 0 {
		return p.errHere("MERGE requires at least one WHEN clause")
	}

	// Optional RETURNING clause (PG 17+).
	if p.atKeyword(kwReturning) {
		retPos := p.tok.pos
		p.advance()
		retStart := p.tok.pos
		retParamBase := p.params
		retStmt, err := p.parseMergeReturning(retPos)
		if err != nil {
			return err
		}
		retEnd := p.tok.pos
		p.merge.Returning = retStmt
		p.merge.ReturningParamBase = retParamBase
		p.merge.ReturningParamCount = p.params - retParamBase
		if retStart >= 0 && retEnd >= retStart && retEnd <= len(p.lx.src) {
			p.merge.ReturningSQL = strings.TrimSpace(p.lx.src[retStart:retEnd])
		}
	}

	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.checkMergeTargets(); err != nil {
		return err
	}
	p.merge.Params = p.params
	return nil
}

// checkMergeExpressionPaths binds the column references of the ON condition
// and the WHEN clauses to the declared target and source tables. A derived
// source binds any name.
func (p *Parser) checkMergeExpressionPaths() error {
	targetAlias := p.merge.TargetAlias
	if targetAlias == "" {
		targetAlias = p.merge.TargetTable
	}
	from := [2]TableRef{{Kind: RelationTable, Name: p.merge.TargetTable, Alias: targetAlias}}
	if p.merge.SourceTable != "" {
		sourceAlias := p.merge.SourceAlias
		if sourceAlias == "" {
			sourceAlias = p.merge.SourceTable
		}
		if len(p.merge.SourceColumns) != 0 {
			from[1] = TableRef{Kind: RelationDerived, Alias: sourceAlias}
		} else {
			from[1] = TableRef{Kind: RelationTable, Name: p.merge.SourceTable, Alias: sourceAlias}
		}
	} else {
		from[1] = TableRef{Kind: RelationDerived, Alias: p.merge.SourceAlias}
	}
	for i := range p.pending {
		entry := &p.pending[i]
		path := entry.path
		if path == nil || entry.documentRoot || len(path.Segments) == 0 || path.Segments[0].IsIndex {
			continue
		}
		if entry.eligible && len(path.Segments) > 1 && !path.Segments[1].IsIndex {
			qualified := false
			for j := range from {
				if from[j].Alias != entry.qualifier {
					continue
				}
				qualified = true
				col := path.Segments[1].Key
				var declaration ColumnDeclaration
				var err error
				if j == 1 && len(p.merge.SourceColumns) != 0 && col != DocumentColumn && col != "$key" {
					declaration = ColumnUndeclared
					for _, alias := range p.merge.SourceColumns {
						if alias == col {
							declaration = ColumnDeclared
							break
						}
					}
				} else {
					declaration, err = p.lookupDeclared(&from[j], col)
				}
				if err != nil {
					return err
				}
				if declaration == ColumnUndeclared {
					return newUndefinedColumnError(p.lx.src, path.Pos, entry.qualifier, col)
				}
			}
			if qualified {
				continue
			}
		}
		name := path.Segments[0].Key
		owner, declared, unchecked, err := p.declaredOwner(from[:], len(from), name)
		if err != nil {
			return err
		}
		switch {
		case owner >= 0, unchecked:
		case declared > 1:
			return newAmbiguousColumnReferenceError(p.lx.src, path.Pos, name)
		case declared == 0 && entry.eligible && len(path.Segments) > 1:
			return newMissingFromEntryError(p.lx.src, path.Pos, entry.qualifier)
		case declared == 0:
			return newUndefinedColumnError(p.lx.src, path.Pos, "", name)
		}
	}
	return nil
}

// checkMergeTargets binds every SET and INSERT target column of the WHEN
// clauses to the target's declared columns.
func (p *Parser) checkMergeTargets() error {
	if p.binding.catalog == nil {
		return nil
	}
	ref := TableRef{Kind: RelationTable, Name: p.merge.TargetTable}
	if err := p.checkMergeExpressionPaths(); err != nil {
		return err
	}
	for i := range p.merge.Clauses {
		clause := &p.merge.Clauses[i]
		for j := range clause.Assignments {
			assignment := &clause.Assignments[j]
			declaration, err := p.lookupDeclared(&ref, assignment.Column)
			if err != nil {
				return err
			}
			if declaration == ColumnUndeclared {
				return newUndefinedTargetColumnError(p.lx.src, assignment.Pos, p.merge.TargetTable, assignment.Column)
			}
		}
		for _, column := range clause.Columns {
			declaration, err := p.lookupDeclared(&ref, column)
			if err != nil {
				return err
			}
			if declaration == ColumnUndeclared {
				return newUndefinedTargetColumnError(p.lx.src, clause.Pos, p.merge.TargetTable, column)
			}
		}
	}
	return nil
}

func (p *Parser) parseMergeWhenClause() (MergeWhenClause, error) {
	clause := MergeWhenClause{Pos: p.tok.pos}
	p.advance() // WHEN

	switch {
	case tokenTextEqual(p.tok, "MATCHED"):
		clause.Matched = true
		p.advance()
	case p.atKeyword(kwNot):
		p.advance()
		if !tokenTextEqual(p.tok, "MATCHED") {
			return clause, p.errHere("expected MATCHED after WHEN NOT")
		}
		p.advance()
		clause.Matched = false
	default:
		return clause, p.errHere("expected MATCHED or NOT MATCHED after WHEN")
	}

	if p.atKeyword(kwAnd) {
		p.advance()
		condStart := p.tok.pos
		condParamBase := p.params
		cond, err := p.parseExpr(ctxWhere)
		if err != nil {
			return clause, err
		}
		condEnd := p.tok.pos
		clause.Condition = cond
		clause.CondParamBase = condParamBase
		clause.CondParamCount = p.params - condParamBase
		if condStart >= 0 && condEnd >= condStart && condEnd <= len(p.lx.src) {
			clause.ConditionSQL = strings.TrimSpace(p.lx.src[condStart:condEnd])
		}
	}

	if err := p.expectKeyword(kwThen, "THEN after MERGE WHEN condition"); err != nil {
		return clause, err
	}

	if clause.Matched {
		switch {
		case p.atKeyword(kwUpdate):
			p.advance()
			if err := p.expectKeyword(kwSet, "SET after UPDATE in MERGE"); err != nil {
				return clause, err
			}
			clause.Action = MergeActionUpdate
			actionParamBase := p.params
			for {
				assign, err := p.parseMergeAssignment()
				if err != nil {
					return clause, err
				}
				clause.Assignments = append(clause.Assignments, assign)
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
			clause.ActionParamBase = actionParamBase
			clause.ActionParamCount = p.params - actionParamBase
		case p.atKeyword(kwDelete):
			p.advance()
			clause.Action = MergeActionDelete
		case p.atKeyword(kwDo):
			p.advance()
			if !tokenTextEqual(p.tok, "NOTHING") {
				return clause, p.errHere("expected NOTHING after DO in MERGE")
			}
			p.advance()
			clause.Action = MergeActionDoNothing
		default:
			return clause, p.errHere("expected UPDATE, DELETE, or DO NOTHING after WHEN MATCHED THEN")
		}
		return clause, nil
	}

	// WHEN NOT MATCHED
	switch {
	case p.atKeyword(kwInsert):
		p.advance()
		clause.Action = MergeActionInsert
		if p.tok.kind == tokLParen {
			p.advance()
			for {
				col, err := p.parseAliasName("a column name in MERGE INSERT")
				if err != nil {
					return clause, err
				}
				clause.Columns = append(clause.Columns, col)
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
			if err := p.expect(tokRParen, "')' after MERGE INSERT column list"); err != nil {
				return clause, err
			}
		}
		if p.atKeyword(kwDefault) {
			if len(clause.Columns) > 0 {
				return clause, p.errHere("MERGE INSERT DEFAULT VALUES cannot specify a column list")
			}
			p.advance()
			if err := p.expectKeyword(kwValues, "VALUES after DEFAULT in MERGE INSERT"); err != nil {
				return clause, err
			}
			clause.DefaultValues = true
			return clause, nil
		}
		if err := p.expectKeyword(kwValues, "VALUES or DEFAULT VALUES after MERGE INSERT"); err != nil {
			return clause, err
		}
		if err := p.expect(tokLParen, "'(' after MERGE INSERT VALUES"); err != nil {
			return clause, err
		}
		actionParamBase := p.params
		for {
			if p.atKeyword(kwDefault) {
				p.advance()
				clause.ValueExprs = append(clause.ValueExprs, nil)
				clause.ValueSQLs = append(clause.ValueSQLs, "")
				clause.ValueIsDefault = append(clause.ValueIsDefault, true)
			} else {
				valStart := p.tok.pos
				expr, err := p.parseScalarExpression(scalarSelect)
				if err != nil {
					return clause, err
				}
				valEnd := p.tok.pos
				valSQL := ""
				if valStart >= 0 && valEnd >= valStart && valEnd <= len(p.lx.src) {
					valSQL = strings.TrimSpace(p.lx.src[valStart:valEnd])
				}
				clause.ValueExprs = append(clause.ValueExprs, expr)
				clause.ValueSQLs = append(clause.ValueSQLs, valSQL)
				clause.ValueIsDefault = append(clause.ValueIsDefault, false)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		clause.ActionParamBase = actionParamBase
		clause.ActionParamCount = p.params - actionParamBase
		if err := p.expect(tokRParen, "')' after MERGE INSERT VALUES"); err != nil {
			return clause, err
		}
		if len(clause.Columns) > 0 && len(clause.Columns) != len(clause.ValueSQLs) {
			return clause, p.errfHere("MERGE INSERT has %d columns but %d values", len(clause.Columns), len(clause.ValueSQLs))
		}
	case p.atKeyword(kwDo):
		p.advance()
		if !tokenTextEqual(p.tok, "NOTHING") {
			return clause, p.errHere("expected NOTHING after DO in MERGE")
		}
		p.advance()
		clause.Action = MergeActionDoNothing
	default:
		return clause, p.errHere("expected INSERT or DO NOTHING after WHEN NOT MATCHED THEN")
	}
	return clause, nil
}

func (p *Parser) parseMergeAssignment() (MergeAssignment, error) {
	pos := p.tok.pos
	col, err := p.parseAliasName("a column name in MERGE UPDATE SET")
	if err != nil {
		return MergeAssignment{}, err
	}
	if p.tok.kind != tokEq {
		return MergeAssignment{}, p.errfHere("expected '=' after %s in MERGE UPDATE SET", col)
	}
	p.advance()
	if p.atKeyword(kwDefault) {
		p.advance()
		return MergeAssignment{
			Column:    col,
			IsDefault: true,
			Pos:       pos,
		}, nil
	}
	exprStart := p.tok.pos
	expr, err := p.parseScalarExpression(scalarSelect)
	if err != nil {
		return MergeAssignment{}, err
	}
	exprEnd := p.tok.pos
	exprSQL := ""
	if exprStart >= 0 && exprEnd >= exprStart && exprEnd <= len(p.lx.src) {
		exprSQL = strings.TrimSpace(p.lx.src[exprStart:exprEnd])
	}
	return MergeAssignment{
		Column:  col,
		Expr:    expr,
		ExprSQL: exprSQL,
		Pos:     pos,
	}, nil
}

func (p *Parser) parseMergeReturning(retPos int) (*SelectStmt, error) {
	ret := &SelectStmt{
		From: []TableRef{{Name: p.merge.TargetTable, Pos: retPos}},
	}
	for {
		if p.tok.kind == tokStar {
			starPos := p.tok.pos
			p.advance()
			ret.Columns = append(ret.Columns, ResultColumn{
				Path: &PathExpr{Pos: starPos},
				Pos:  starPos,
			})
		} else {
			expr, err := p.parseScalarExpression(scalarSelect)
			if err != nil {
				return nil, err
			}
			alias := ""
			if p.atKeyword(kwAs) {
				p.advance()
				alias, err = p.parseAliasName("a RETURNING column alias")
				if err != nil {
					return nil, err
				}
			} else if p.tok.kind == tokIdent && !p.atKeyword(kwFrom) && !p.atKeyword(kwWhere) {
				alias, err = p.parseAliasName("a RETURNING column alias")
				if err != nil {
					return nil, err
				}
			}
			ret.Columns = append(ret.Columns, ResultColumn{
				Scalar: expr,
				Alias:  alias,
				Pos:    expr.Pos,
			})
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	return ret, nil
}

// trimTrailingCommentsAndRParen strips trailing SQL whitespace and comments
// (-- ... or /* ... */) after the closing ')' of a MERGE USING (...) subquery,
// then removes that single closing ')'.
func trimTrailingCommentsAndRParen(raw string) string {
	// Walk forward respecting string literals, quoted identifiers, and comments
	// to locate the last ')' outside quotes/comments.
	lastRParen := -1
	for i := 0; i < len(raw); {
		c := raw[i]
		if c == '\'' {
			i++
			for i < len(raw) {
				if raw[i] == '\'' {
					i++
					if i < len(raw) && raw[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		if c == '"' {
			i++
			for i < len(raw) {
				if raw[i] == '"' {
					i++
					if i < len(raw) && raw[i] == '"' {
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		if c == '-' && i+1 < len(raw) && raw[i+1] == '-' {
			i += 2
			for i < len(raw) && raw[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < len(raw) && raw[i+1] == '*' {
			i += 2
			for i+1 < len(raw) && !(raw[i] == '*' && raw[i+1] == '/') {
				i++
			}
			if i+1 < len(raw) {
				i += 2
			}
			continue
		}
		if c == ')' {
			lastRParen = i
		}
		i++
	}
	if lastRParen >= 0 {
		return strings.TrimSpace(raw[:lastRParen])
	}
	return strings.TrimSpace(raw)
}
