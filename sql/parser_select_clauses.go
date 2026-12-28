package sql

import "strconv"

type distinctOnResume struct {
	lx  lexer
	tok token
}

// skipDistinctOnKeys advances past the balanced DISTINCT ON key list and its
// closing ')'. A placeholder there is refused: placeholders are numbered by
// occurrence, and the keys are parsed after the SELECT list.
func (p *Parser) skipDistinctOnKeys() error {
	depth := 0
	for {
		switch p.tok.kind {
		case tokEOF:
			return p.errHere("expected ')' after DISTINCT ON expressions")
		case tokParam:
			return newFeatureNotSupportedError(p.lx.src, p.tok.pos,
				"placeholders in DISTINCT ON expressions are not supported")
		case tokLParen:
			depth++
		case tokRParen:
			if depth == 0 {
				p.advance()
				return nil
			}
			depth--
		}
		p.advance()
	}
}

// parseDistinctOnKeys parses the deferred DISTINCT ON keys. Like ORDER BY, a
// bare name that is a SELECT output alias, or an integer ordinal, denotes that
// output column; anything else is an expression over the FROM items.
func (p *Parser) parseDistinctOnKeys() error {
	if !p.distinctOnActive {
		return nil
	}
	at := p.distinctOnAt
	resumeLexer, resumeTok := p.lx, p.tok
	p.lx, p.tok = at.lx, at.tok
	*at = distinctOnResume{}
	p.distinctOnActive = false
	var keyBuf [8]*ScalarExpr
	keys := keyBuf[:0]
	for {
		key, err := p.parseDistinctOnKey()
		if err != nil {
			return err
		}
		keys = append(keys, key)
		if len(keys) > maxClauseItems {
			return p.errfAt(key.Pos, "DISTINCT ON accepts at most %d expressions", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after DISTINCT ON expressions"); err != nil {
		return err
	}
	p.lx, p.tok = resumeLexer, resumeTok
	p.extensions().DistinctOn = append(p.extensions().DistinctOn[:0], keys...)
	return nil
}

func (p *Parser) parseDistinctOnKey() (*ScalarExpr, error) {
	peek := p.lx
	next := peek.next()
	ends := next.kind == tokComma || next.kind == tokRParen
	if ends && p.tok.kind == tokNumber {
		ordinal, err := strconv.Atoi(p.tok.text)
		if err != nil || ordinal < 1 || ordinal > len(p.columns) {
			return nil, p.errfHere("DISTINCT ON position %s is not in select list", p.tok.text)
		}
		pos := p.tok.pos
		p.advance()
		return p.outputColumnKey(ordinal-1, pos)
	}
	if ends && (p.tok.kind == tokIdent || p.tok.kind == tokQuotedIdent) {
		for i := range p.columns {
			alias := p.columns[i].Alias
			if alias != "" && (alias == p.tok.text ||
				p.tok.kind == tokIdent && equalFoldASCII(alias, p.tok.text)) {
				pos := p.tok.pos
				p.advance()
				return p.outputColumnKey(i, pos)
			}
		}
	}
	return p.parseScalarExpression(scalarSelect)
}

// outputColumnKey is the DISTINCT ON key for SELECT output i.
func (p *Parser) outputColumnKey(i int, pos int) (*ScalarExpr, error) {
	column := &p.columns[i]
	switch {
	case column.Scalar != nil:
		return column.Scalar, nil
	case column.Path != nil && column.Agg == AggNone && column.Window == nil:
		node := p.newScalar(ScalarPath, pos)
		node.Path = column.Path
		return node, nil
	}
	return nil, newFeatureNotSupportedError(p.lx.src, pos,
		"DISTINCT ON an aggregate or window output is not supported")
}

// --- GROUP BY, ORDER BY, LIMIT ---------------------------------------------

func (p *Parser) parseGroupBy() error {
	if !p.acceptKeyword(kwGroup) {
		return nil
	}
	if err := p.expectKeyword(kwBy, "BY after GROUP"); err != nil {
		return err
	}
	if p.atGroupingSetKeyword() || p.tok.kind == tokLParen {
		firstSets, isExt, err := p.parseGroupingElement()
		if err != nil {
			return err
		}
		if isExt {
			return p.parseGroupByWithSets(firstSets)
		}
		// Plain element parsed before noticing a later GROUPING SETS / ROLLUP / CUBE / ().
		if len(firstSets) == 1 && len(firstSets[0].keys) == 1 {
			k := firstSets[0].keys[0]
			if k.scalar != nil && scalarContinues(p.tok) {
				expr, err := p.continueScalarExpression(k.scalar, scalarSelect)
				if err != nil {
					return err
				}
				if _, hasAgg := expr.dependencyKinds(); hasAgg {
					return p.errAt(expr.Pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
				}
				k.scalar = expr
			}
			if k.path != nil {
				p.groupBy = append(p.groupBy, k.path)
			} else if k.scalar != nil {
				ext := p.extensions()
				ext.GroupByScalars = append(ext.GroupByScalars, k.scalar)
			}
			if p.tok.kind != tokComma {
				p.out.GroupBy = p.groupBy
				return nil
			}
			p.advance()
		}
	}
	totalKeys := len(p.groupBy) + len(p.out.GroupByScalarExprs())
	for {
		if p.atGroupingSetKeyword() || p.tok.kind == tokLParen {
			nextSets, isExt, err := p.parseGroupingElement()
			if err != nil {
				return err
			}
			if isExt {
				var prefix []groupingKey
				for _, path := range p.groupBy {
					prefix = append(prefix, groupingKey{path: path})
				}
				for _, sc := range p.out.GroupByScalarExprs() {
					prefix = append(prefix, groupingKey{scalar: sc})
				}
				combined, err := p.crossGroupingSets([]groupingSet{{keys: prefix}}, nextSets, p.tok.pos)
				if err != nil {
					return err
				}
				return p.parseGroupByWithSets(combined)
			}
			if len(nextSets) == 1 && len(nextSets[0].keys) == 1 {
				k := nextSets[0].keys[0]
				if k.scalar != nil && scalarContinues(p.tok) {
					expr, err := p.continueScalarExpression(k.scalar, scalarSelect)
					if err != nil {
						return err
					}
					if _, hasAgg := expr.dependencyKinds(); hasAgg {
						return p.errAt(expr.Pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
					}
					k.scalar = expr
				}
				if k.path != nil {
					p.groupBy = append(p.groupBy, k.path)
				} else if k.scalar != nil {
					ext := p.extensions()
					ext.GroupByScalars = append(ext.GroupByScalars, k.scalar)
				}
				totalKeys++
				if totalKeys > maxClauseItems {
					return p.errfAt(p.tok.pos, "GROUP BY may hold at most %d keys", maxClauseItems)
				}
				if p.tok.kind != tokComma {
					p.out.GroupBy = p.groupBy
					return nil
				}
				p.advance()
				continue
			}
		}
		pos := p.tok.pos
		switch {
		case p.tok.kind == tokNumber:
			text := p.tok.text
			position, err := strconv.ParseUint(text, 10, 63)
			if err != nil || position == 0 || int(position) > len(p.columns) {
				return p.errfAt(pos, "GROUP BY position %s is not in select list", text)
			}
			col := &p.columns[position-1]
			if col.Agg != AggNone || col.Window != nil {
				return p.errAt(pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
			}
			p.advance()
			if col.Scalar != nil {
				if _, hasAgg := col.Scalar.dependencyKinds(); hasAgg {
					return p.errAt(pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
				}
				ext := p.extensions()
				ext.GroupByScalars = append(ext.GroupByScalars, col.Scalar)
			} else if col.Path != nil {
				p.groupBy = append(p.groupBy, col.Path)
			}
			totalKeys++
		case p.startsComputedGroupKey():
			expr, err := p.parseScalarExpression(scalarSelect)
			if err != nil {
				return err
			}
			if _, hasAgg := expr.dependencyKinds(); hasAgg {
				return p.errAt(pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
			}
			if expr.Kind == ScalarPath && expr.Path != nil {
				p.groupBy = append(p.groupBy, expr.Path)
			} else {
				ext := p.extensions()
				ext.GroupByScalars = append(ext.GroupByScalars, expr)
			}
			totalKeys++
		default:
			path, err := p.parseKeyPath(
				"GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
			if err != nil {
				return err
			}
			if scalarContinues(p.tok) {
				left := p.scalarFromColumn(ResultColumn{Path: path, Pos: pos})
				expr, err := p.continueScalarExpression(left, scalarSelect)
				if err != nil {
					return err
				}
				if _, hasAgg := expr.dependencyKinds(); hasAgg {
					return p.errAt(pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
				}
				ext := p.extensions()
				ext.GroupByScalars = append(ext.GroupByScalars, expr)
			} else if len(path.Segments) == 1 && path.Segments[0].Key != "" {
				// If a single unqualified name matches a SELECT alias for a
				// computed scalar or path, resolve it without backtracking.
				matched := false
				name := path.Segments[0].Key
				for i := range p.columns {
					col := &p.columns[i]
					if col.Alias != "" && col.Alias == name && col.Agg == AggNone && col.Window == nil {
						if col.Scalar != nil {
							if _, hasAgg := col.Scalar.dependencyKinds(); hasAgg {
								return p.errAt(pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
							}
							ext := p.extensions()
							ext.GroupByScalars = append(ext.GroupByScalars, col.Scalar)
							matched = true
							break
						}
						if col.Path != nil {
							p.groupBy = append(p.groupBy, col.Path)
							matched = true
							break
						}
					}
				}
				if !matched {
					p.groupBy = append(p.groupBy, path)
				} else if n := len(p.pending); n > 0 && p.pending[n-1].path == path {
					// The name was an output alias, not a column reference.
					p.pending = p.pending[:n-1]
				}
			} else {
				p.groupBy = append(p.groupBy, path)
			}
			totalKeys++
		}
		if totalKeys > maxClauseItems {
			return p.errfAt(pos, "GROUP BY may hold at most %d keys", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			p.out.GroupBy = p.groupBy
			return nil
		}
		p.advance()
	}
}

func (p *Parser) startsComputedGroupKey() bool {
	switch p.tok.kind {
	case tokLParen, tokString, tokParam, tokPlus, tokMinus:
		return true
	case tokIdent:
		if p.atKeyword(kwCase) || p.atKeyword(kwCast) || p.atKeyword(kwTrue) || p.atKeyword(kwFalse) || p.atKeyword(kwNull) {
			return true
		}
		if _, ok := conditionalScalarOp(p.tok); ok {
			return true
		}
		if _, ok := p.resolveScalarFuncName(p.tok); ok {
			return true
		}
		if p.atPGCatalogScalarFunc() {
			return true
		}
	}
	return false
}

func (p *Parser) parseOrderBy(allowOutputPosition bool) error {
	if !p.acceptKeyword(kwOrder) {
		return nil
	}
	if err := p.expectKeyword(kwBy, "BY after ORDER"); err != nil {
		return err
	}
	deferredKnown := false
	deferredOutputArity := false
	for {
		if allowOutputPosition && p.tok.kind == tokNumber && !deferredKnown {
			var err error
			deferredOutputArity, err = p.selectOutputArityDeferred()
			if err != nil {
				return err
			}
			deferredKnown = true
		}
		term, err := p.parseOrderTerm(allowOutputPosition, deferredOutputArity)
		if err != nil {
			return err
		}
		p.orderBy = append(p.orderBy, term)
		if len(p.orderBy) > maxClauseItems {
			return p.errfAt(term.Pos, "ORDER BY may hold at most %d keys", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			p.out.OrderBy = p.orderBy
			return nil
		}
		p.advance()
	}
}

func (p *Parser) parseOrderTerm(
	allowOutputPosition bool,
	deferredOutputArity bool,
) (OrderTerm, error) {
	term := OrderTerm{Pos: p.tok.pos}
	var expression *ScalarExpr
	if p.tok.kind == tokNumber && !p.numberContinues() {
		if !allowOutputPosition {
			return term, p.errHere("ORDER BY does not accept an output position in a mutation; name the input path")
		}
		position, err := orderPosition(p.lx.src, term.Pos, p.tok.text, len(p.columns), deferredOutputArity)
		if err != nil {
			return term, err
		}
		term.Output = position
		p.advance()
	} else {
		_, conditional := conditionalScalarOp(p.tok)
		if conditional || p.atBuiltinScalarFuncCall() || p.atPGCatalogScalarFunc() || p.tok.kind == tokPlus || p.tok.kind == tokMinus || p.tok.kind == tokNumber || p.tok.kind == tokLParen || p.tok.kind == tokParam || p.tok.kind == tokString || p.atKeyword(kwNull) || p.atKeyword(kwTrue) || p.atKeyword(kwFalse) || p.atKeyword(kwCase) || p.atKeyword(kwCast) || p.atKeyword(kwScore) {
			var err error
			expression, err = p.parseScalarExpression(scalarOrder)
			if err != nil {
				return term, err
			}
			if p.booleanContinues() {
				if expression.Kind == ScalarPath && expression.Path != nil {
					expression, err = p.continueSelectPredicate(ResultColumn{Path: expression.Path, Pos: expression.Pos}, nil)
				} else {
					expression, err = p.continueSelectPredicate(ResultColumn{Pos: term.Pos}, expression)
				}
				if err != nil {
					return term, err
				}
			}
		} else {
			var path *PathExpr
			var err error
			switch kind, head, state := p.tryAggregate(); state {
			case aggCall:
				var (
					arg         *ScalarExpr
					distinctPos int
					sep         string
					order       []WindowOrderTerm
					filter      *Expr
				)
				path, arg, distinctPos, sep, order, err = p.parseAggregateArgsAllowDistinct(kind)
				if err == nil {
					filter, err = p.parseAggregateFilter()
				}
				if err == nil {
					expression = p.newAggregateCall(kind, term.Pos, path, arg, distinctPos >= 0, sep, order, filter)
				}
			case aggHeadOnly:
				path, err = p.continuePath(head, false)
			default:
				path, err = p.parsePath(false)
			}
			if err != nil {
				return term, err
			}
			if scalarContinues(p.tok) {
				if expression == nil {
					expression = p.scalarFromColumn(ResultColumn{Path: path, Pos: term.Pos})
				}
				expression, err = p.continueScalarExpression(expression, scalarOrder)
				if err != nil {
					return term, err
				}
			}
			if p.booleanContinues() {
				if expression == nil {
					expression, err = p.continueSelectPredicate(ResultColumn{Path: path, Pos: path.Pos}, nil)
				} else {
					expression, err = p.continueSelectPredicate(ResultColumn{Pos: term.Pos}, expression)
				}
				if err != nil {
					return term, err
				}
			}
			if expression == nil {
				term.Path, term.Output, err = p.resolveOrderAlias(path)
				if err != nil {
					return term, err
				}
			}
		}
	}
	if expression != nil {
		if text, constant := expression.orderConstant(); constant && allowOutputPosition {
			// Parentheses and a sign don't make a number an expression.
			var err error
			term.Output, err = orderPosition(p.lx.src, term.Pos, text, len(p.columns), deferredOutputArity)
			if err != nil {
				return term, err
			}
		} else if expression.Kind == ScalarPath {
			var err error
			term.Path, term.Output, err = p.resolveOrderAlias(expression.Path)
			if err != nil {
				return term, err
			}
		} else {
			if !allowOutputPosition {
				return term, newFeatureNotSupportedError(p.lx.src, term.Pos, "computed mutation ORDER BY requires an input scalar stage")
			}
			term.Scalar = expression
		}
	}
	switch {
	case p.acceptKeyword(kwAsc):
	case p.acceptKeyword(kwDesc):
		term.Desc = true
	}
	switch {
	case p.acceptKeyword(kwNulls):
		switch {
		case p.acceptKeyword(kwFirst):
			term.Nulls = WindowNullsFirst
		case p.acceptKeyword(kwLast):
			term.Nulls = WindowNullsLast
		default:
			return term, p.errHere("expected FIRST or LAST after NULLS")
		}
	case p.atKeyword(kwCollate):
		return term, p.errHere("COLLATE is not supported: strings compare by decoded content")
	}
	return term, nil
}

func (p *Parser) selectOutputArityDeferred() (bool, error) {
	for i := range p.columns {
		if err := p.checkCancellation(); err != nil {
			return false, err
		}
		if p.orderOutputArityDeferred(&p.columns[i]) {
			return true, nil
		}
	}
	return false, nil
}

func (p *Parser) orderOutputArityDeferred(column *ResultColumn) bool {
	if column == nil || column.Path == nil || column.Agg != AggNone {
		return false
	}
	if len(column.Path.Segments) == 0 {
		return true
	}
	for i := range p.pending {
		if p.pending[i].path == column.Path {
			return p.pending[i].star
		}
	}
	return false
}

// resolveOrderAlias replaces a sort key that names an output alias with the
// path that alias projects.
//
// SQL resolves an ORDER BY name against the select list before the table, and
// this follows that rule so `SELECT team AS t ... ORDER BY t` works. The
// replacement shares the projection's own *PathExpr rather than copying it, so
// the two resolve as one and can never disagree about which range variable they
// belong to. The path just parsed is dropped from the pending list — it is the
// last entry, since nothing else has been parsed since — so resolution does not
// later try to bind an identifier that turned out to be an alias.
func (p *Parser) resolveOrderAlias(path *PathExpr) (*PathExpr, int, error) {
	last := len(p.pending) - 1
	if last < 0 || p.pending[last].path != path {
		return path, 0, nil
	}
	if p.pending[last].eligible || len(path.Segments) != 1 {
		return path, 0, nil
	}
	name := path.Segments[0].Key
	match := -1
	for i := range p.columns {
		if p.columns[i].Alias != name {
			continue
		}
		if match >= 0 {
			return nil, 0, newAmbiguousOutputError(p.lx.src, path.Pos, name)
		}
		match = i
	}
	if match < 0 {
		return path, 0, nil
	}
	p.pending = p.pending[:last]
	column := &p.columns[match]
	if column.Window != nil || column.Scalar != nil || column.Agg != AggNone {
		return nil, match + 1, nil
	}
	if column.Path != nil {
		return column.Path, 0, nil
	}
	return path, 0, nil
}

func (p *Parser) parseLockingClause() error {
	if !tokenTextEqual(p.tok, "FOR") {
		return nil
	}
	p.lockPos = p.tok.pos
	p.advance() // FOR
	switch {
	case p.atKeyword(kwUpdate):
		p.advance()
		p.out.LockMode = RowLockUpdate
	case tokenTextEqual(p.tok, "NO"):
		p.advance()
		if !p.acceptKeyword(kwKey) {
			return p.errHere("expected KEY after FOR NO")
		}
		if !p.acceptKeyword(kwUpdate) {
			return p.errHere("expected UPDATE after FOR NO KEY")
		}
		p.out.LockMode = RowLockNoKeyUpdate
	case tokenTextEqual(p.tok, "KEY"):
		p.advance()
		if !tokenTextEqual(p.tok, "SHARE") {
			return p.errHere("expected SHARE after FOR KEY")
		}
		p.advance()
		p.out.LockMode = RowLockKeyShare
	case tokenTextEqual(p.tok, "SHARE"):
		p.advance()
		p.out.LockMode = RowLockShare
	default:
		return p.errHere("expected UPDATE, NO KEY UPDATE, SHARE, or KEY SHARE after FOR")
	}
	if tokenTextEqual(p.tok, "OF") {
		p.advance()
		ext := p.extensions()
		for {
			name, _, err := p.parseTableName()
			if err != nil {
				return err
			}
			ext.LockTables = append(ext.LockTables, name)
			if len(ext.LockTables) > maxClauseItems {
				return p.errfAt(p.lockPos, "FOR ... OF may name at most %d tables", maxClauseItems)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if tokenTextEqual(p.tok, "NOWAIT") {
		p.out.NoWait = true
		p.advance()
	} else if tokenTextEqual(p.tok, "SKIP") {
		p.advance()
		if !tokenTextEqual(p.tok, "LOCKED") {
			return p.errHere("expected LOCKED after SKIP")
		}
		p.out.SkipLocked = true
		p.advance()
	}
	return nil
}

func (p *Parser) parseLimitOffset() error {
	seenLimit := p.out.Limit != nil
	for i := 0; i < 2; i++ {
		switch {
		case p.atKeyword(kwLimit):
			if seenLimit {
				return p.errHere("LIMIT is given twice")
			}
			seenLimit = true
			p.advance()
			if p.acceptKeyword(kwAll) {
				// PostgreSQL LIMIT ALL means unbounded.
				continue
			}
			op, err := p.parseRowCount("LIMIT")
			if err != nil {
				return err
			}
			p.out.Limit = op
		case p.atKeyword(kwOffset):
			if p.out.Offset != nil {
				return p.errHere("OFFSET is given twice")
			}
			p.advance()
			op, err := p.parseRowCount("OFFSET")
			if err != nil {
				return err
			}
			p.out.Offset = op
			if tokenTextEqual(p.tok, "ROW") || tokenTextEqual(p.tok, "ROWS") {
				p.advance()
			}
		case p.atKeyword(kwFetch):
			if seenLimit {
				return p.errHere("LIMIT/FETCH is given twice")
			}
			seenLimit = true
			op, err := p.parseFetch(&p.tok, p.advance, p.parseRowCount)
			if err != nil {
				return err
			}
			p.out.Limit = op
		default:
			return nil
		}
	}
	return nil
}

// parseFetch shares the FETCH grammar between ordinary SELECT and set
// expressions. The active cursor owns parameter numbering and lexer state.
func (p *Parser) parseFetch(tok *token, advance func(), count func(string) (*Operand, error)) (*Operand, error) {
	advance()
	if !tokenTextEqual(*tok, "FIRST") && !tokenTextEqual(*tok, "NEXT") {
		return nil, p.errfAt(tok.pos, "expected FIRST or NEXT after FETCH")
	}
	advance()
	var op *Operand
	if tokenTextEqual(*tok, "ROW") || tokenTextEqual(*tok, "ROWS") {
		op = p.ops.one()
		*op = Operand{Kind: OperandNumber, Text: "1", Pos: tok.pos}
	} else {
		var err error
		op, err = count("FETCH")
		if err != nil {
			return nil, err
		}
		if !tokenTextEqual(*tok, "ROW") && !tokenTextEqual(*tok, "ROWS") {
			return nil, p.errfAt(tok.pos, "expected ROW or ROWS in FETCH clause")
		}
	}
	advance()
	if !tokenTextEqual(*tok, "ONLY") {
		return nil, p.errfAt(tok.pos, "expected ONLY after FETCH ... ROWS (WITH TIES is not supported)")
	}
	advance()
	return op, nil
}

// parseRowCount parses a LIMIT or OFFSET count: a non-negative integer literal
// or a placeholder.
func (p *Parser) parseRowCount(clause string) (*Operand, error) {
	if p.tok.kind == tokParam {
		return p.parseOperandInto()
	}
	if p.tok.kind != tokNumber {
		return nil, p.errfHere("expected a non-negative integer or '?' after %s", clause)
	}
	text := p.tok.text
	if _, err := strconv.ParseInt(text, 10, 64); err != nil {
		return nil, p.errfHere("%s must be a non-negative whole number that fits in 64 bits", clause)
	}
	if text[0] == '-' {
		return nil, p.errfHere("%s must not be negative", clause)
	}
	op := p.ops.one()
	*op = Operand{Kind: OperandNumber, Text: p.internString(text), Pos: p.tok.pos}
	p.advance()
	return op, nil
}

// parseOperandInto reads one operand into arena storage, for the clauses that
// hold a single operand by pointer.
func (p *Parser) parseOperandInto() (*Operand, error) {
	value, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	op := p.ops.one()
	*op = value
	return op, nil
}
