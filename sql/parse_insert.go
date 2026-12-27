package sql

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
