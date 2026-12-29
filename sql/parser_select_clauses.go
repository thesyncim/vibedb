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

func (p *Parser) appendPlainGroupKey(k groupingKey) error {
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
	return nil
}

func (p *Parser) parseGroupBy() error {
	if !p.acceptKeyword(kwGroup) {
		return nil
	}
	if err := p.expectKeyword(kwBy, "BY after GROUP"); err != nil {
		return err
	}
	totalKeys := len(p.groupBy) + len(p.out.GroupByScalarExprs())
	for {
		if p.atGroupingSetKeyword() || p.tok.kind == tokLParen {
			nextSets, isExt, err := p.parseGroupingElement()
			if err != nil {
				return err
			}
			if isExt {
				if totalKeys == 0 {
					return p.parseGroupByWithSets(nextSets)
				}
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
				if err := p.appendPlainGroupKey(nextSets[0].keys[0]); err != nil {
					return err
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
		k, err := p.parseSingleGroupKey(false)
		if err != nil {
			return err
		}
		if err := p.appendPlainGroupKey(k); err != nil {
			return err
		}
		totalKeys++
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
	desc, nulls, err := p.parseOrderDirection(&p.tok, p.advance)
	if err != nil {
		return term, err
	}
	term.Desc, term.Nulls = desc, nulls
	return term, nil
}

func (p *Parser) parseOrderDirection(tok *token, advance func()) (desc bool, nulls WindowNullOrder, err error) {
	if tok.kind == tokIdent && tok.kw == kwAsc {
		advance()
	} else if tok.kind == tokIdent && tok.kw == kwDesc {
		desc = true
		advance()
	} else if tok.kind == tokIdent && tok.kw == kwUsing {
		advance()
		switch tok.kind {
		case tokLt:
			advance()
		case tokGt:
			desc = true
			advance()
		default:
			return false, 0, p.errfAt(tok.pos, "expected '<' or '>' after USING in ORDER BY")
		}
	}
	if tok.kind == tokIdent && tok.kw == kwNulls {
		advance()
		if tok.kind == tokIdent && tok.kw == kwFirst {
			nulls = WindowNullsFirst
		} else if tok.kind == tokIdent && tok.kw == kwLast {
			nulls = WindowNullsLast
		} else {
			return false, 0, p.errfAt(tok.pos, "expected FIRST or LAST after NULLS")
		}
		advance()
	}
	if tok.kind == tokIdent && tok.kw == kwCollate {
		return false, 0, p.errfAt(tok.pos, "COLLATE is not supported: strings compare by decoded content")
	}
	return desc, nulls, nil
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
	limit, offset, withTies, err := p.parseLimitOffsetTail(&p.tok, p.advance, p.parseRowCount, p.out.Limit, p.out.Offset, len(p.out.OrderBy) > 0, 2)
	if err != nil {
		return err
	}
	p.out.Limit, p.out.Offset = limit, offset
	if withTies {
		if p.out.Extensions == nil {
			p.out.Extensions = &SelectExtensions{}
		}
		p.out.Extensions.FetchWithTies = true
	}
	return nil
}

func (p *Parser) parseLimitOffsetTail(
	tok *token, advance func(), count func(string) (*Operand, error),
	limit, offset *Operand, hasOrderBy bool, maxIter int,
) (*Operand, *Operand, bool, error) {
	seenLimit := limit != nil
	withTies := false
	for i := 0; maxIter <= 0 || i < maxIter; i++ {
		if tok.kind != tokIdent {
			break
		}
		switch tok.kw {
		case kwLimit:
			if seenLimit {
				return nil, nil, false, p.errfAt(tok.pos, "LIMIT is given twice")
			}
			seenLimit = true
			advance()
			if tok.kind == tokIdent && tok.kw == kwAll {
				advance()
				continue
			}
			op, err := count("LIMIT")
			if err != nil {
				return nil, nil, false, err
			}
			limit = op
		case kwOffset:
			if offset != nil {
				return nil, nil, false, p.errfAt(tok.pos, "OFFSET is given twice")
			}
			advance()
			op, err := count("OFFSET")
			if err != nil {
				return nil, nil, false, err
			}
			offset = op
			if tokenTextEqual(*tok, "ROW") || tokenTextEqual(*tok, "ROWS") {
				advance()
			}
		case kwFetch:
			if seenLimit {
				return nil, nil, false, p.errfAt(tok.pos, "LIMIT/FETCH is given twice")
			}
			seenLimit = true
			op, ties, err := p.parseFetch(tok, advance, count)
			if err != nil {
				return nil, nil, false, err
			}
			if ties {
				if !hasOrderBy {
					return nil, nil, false, p.errAt(op.Pos, "FETCH ... WITH TIES requires an ORDER BY clause")
				}
				withTies = true
			}
			limit = op
		default:
			return limit, offset, withTies, nil
		}
	}
	return limit, offset, withTies, nil
}

// parseFetch shares the FETCH grammar between ordinary SELECT and set
// expressions. The active cursor owns parameter numbering and lexer state.
func (p *Parser) parseFetch(tok *token, advance func(), count func(string) (*Operand, error)) (*Operand, bool, error) {
	advance()
	if !tokenTextEqual(*tok, "FIRST") && !tokenTextEqual(*tok, "NEXT") {
		return nil, false, p.errfAt(tok.pos, "expected FIRST or NEXT after FETCH")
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
			return nil, false, err
		}
		if !tokenTextEqual(*tok, "ROW") && !tokenTextEqual(*tok, "ROWS") {
			return nil, false, p.errfAt(tok.pos, "expected ROW or ROWS in FETCH clause")
		}
	}
	advance()
	withTies := false
	switch {
	case tokenTextEqual(*tok, "ONLY"):
		advance()
	case tokenTextEqual(*tok, "WITH"):
		advance()
		if !tokenTextEqual(*tok, "TIES") {
			return nil, false, p.errfAt(tok.pos, "expected TIES after WITH in FETCH clause")
		}
		withTies = true
		advance()
	default:
		return nil, false, p.errfAt(tok.pos, "expected ONLY or WITH TIES after FETCH ... ROWS")
	}
	return op, withTies, nil
}

// parseRowCount parses a LIMIT or OFFSET count: a non-negative integer literal
// or a placeholder.
func (p *Parser) parseRowCount(clause string) (*Operand, error) {
	return p.parseRowCountAt(&p.tok, p.advance, nil, clause)
}

func (p *Parser) parseRowCountAt(tok *token, advance func(), params *int, clause string) (*Operand, error) {
	pos := tok.pos
	if tok.kind == tokParam {
		if params == nil {
			return p.parseOperandInto()
		}
		if *params >= maxParams {
			return nil, p.errfAt(pos, "a statement may hold at most %d placeholders", maxParams)
		}
		op := p.ops.one()
		*op = Operand{Kind: OperandParam, Ordinal: *params, Pos: pos}
		*params++
		advance()
		return op, nil
	}
	if tok.kind != tokNumber {
		return nil, p.errfAt(pos, "expected a non-negative integer or '?' after %s", clause)
	}
	text := tok.text
	if _, err := strconv.ParseInt(text, 10, 64); err != nil {
		return nil, p.errfAt(pos, "%s must be a non-negative whole number that fits in 64 bits", clause)
	}
	if text[0] == '-' {
		return nil, p.errfAt(pos, "%s must not be negative", clause)
	}
	op := p.ops.one()
	*op = Operand{Kind: OperandNumber, Text: p.internString(text), Pos: pos}
	advance()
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
