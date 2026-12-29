package sql

import "strconv"

func (s *setExpressionParser) parseTableLeaf(scope *cteScope) (*SetExpr, error) {
	start, base := s.tok.pos, s.params
	s.advance() // TABLE
	if s.tok.kind != tokIdent && s.tok.kind != tokQuotedIdent {
		return nil, s.errHere("expected a table or common-table-expression name after TABLE")
	}
	if s.tok.kind == tokIdent && reserved(s.tok.kw) {
		return nil, s.owner.errfAt(
			s.tok.pos,
			"expected a table name, but found the reserved word %s; write %q to use it as a name",
			s.tok.text, s.tok.text,
		)
	}
	namePos := s.tok.pos
	name := s.owner.internToken(s.tok)
	if name == "" {
		return nil, s.owner.errAt(namePos, "a table name may not be empty")
	}
	s.advance()
	if s.tok.kind == tokDot {
		return nil, newFeatureNotSupportedError(
			s.owner.lx.src, s.tok.pos,
			"qualified TABLE names are not supported; quote a dotted table name as one identifier",
		)
	}
	if s.tok.kind == tokIdent && s.tok.kw == kwAs {
		return nil, newFeatureNotSupportedError(
			s.owner.lx.src, s.tok.pos,
			"TABLE operands do not carry a range alias; wrap TABLE in a SELECT operand when an alias is needed",
		)
	}
	ref := TableRef{Name: name, Alias: name, Pos: namePos}
	if definition := scope.lookup(name); definition != nil {
		ref.Kind = RelationCTE
		ref.Query = definition.Query
	}
	table := s.state.tables.one()
	*table = SetTableOperand{Ref: ref, Pos: start}
	path := s.state.paths.one()
	*path = PathExpr{Source: 0, Pos: start}
	columns := s.state.columns.allocDirty(1)
	columns[0] = ResultColumn{Path: path, Pos: start}
	refs := s.state.refs.allocDirty(1)
	refs[0] = ref
	first := s.state.firsts.one()
	*first = SelectStmt{Columns: columns, From: refs, ParamBase: base}
	node, err := s.node(start)
	if err != nil {
		return nil, err
	}
	*node = SetExpr{
		Kind: SetTableExpr, Select: first, Table: table, First: first,
		Columns: 1, ArityDeferred: true, ParamBase: base, Pos: start, End: -1,
	}
	return node, nil
}

func (s *setExpressionParser) parseLeaf(scope *cteScope) (*SetExpr, error) {
	start := s.tok.pos
	depth := 0
	for {
		if depth == 0 {
			switch {
			case isSetOperatorToken(s.tok),
				s.tok.kind == tokRParen,
				s.tok.kind == tokSemicolon,
				s.tok.kind == tokEOF,
				s.tok.kind == tokIdent &&
					(s.tok.kw == kwOrder || s.tok.kw == kwLimit ||
						s.tok.kw == kwOffset || s.tok.kw == kwFetch ||
						(s.owner.allowTrailingWithData && s.tok.pos > start && tokenTextEqual(s.tok, "WITH"))):
				goto scanned
			}
		}
		switch s.tok.kind {
		case tokError:
			return nil, s.errHere(s.tok.text)
		case tokLParen:
			depth++
		case tokRParen:
			depth--
		case tokEOF:
			goto scanned
		}
		s.advance()
	}

scanned:
	end := s.tok.pos
	if end <= start {
		return nil, s.errHere("expected a complete SELECT set operand")
	}
	child := s.owner.nextSetLeafParser()
	child.cancel = s.owner.cancel
	child.binding = s.owner.binding
	if s.owner.deferResolve {
		// A set operation authored in a SELECT list is parsed again once the
		// outer FROM is known; only that pass can bind outer references.
		child.binding = columnBinding{}
	}
	child.funcResolver = s.owner.funcResolver
	child.hiddenMutationTable = s.owner.hiddenMutationTable
	child.hiddenMutationAlias = s.owner.hiddenMutationAlias
	var outerRanges *correlationRangeScope
	var capture *correlationCapture
	if s.owner.correlation != nil {
		outerRanges = s.owner.correlation.outerRanges
		capture = s.owner.correlation.capture
	}
	query := &child.sel
	if err := child.parseSelectText(
		query, s.owner.lx.src[start:end], scope, outerRanges, capture,
		s.owner.nesting, false,
	); err != nil {
		return nil, s.owner.rebaseSubqueryError(err, start)
	}
	if query.Set != nil {
		return nil, s.owner.errAt(start,
			"an unparenthesized set operand must be one SELECT")
	}
	if query.LockMode != RowLockNone {
		return nil, newFeatureNotSupportedError(
			s.owner.lx.src, start,
			"FOR UPDATE/SHARE is not allowed with UNION/INTERSECT/EXCEPT",
		)
	}
	if s.params > maxParams-query.Params {
		return nil, s.owner.errfAt(
			start, "a statement may hold at most %d placeholders", maxParams,
		)
	}
	base := s.params
	query.ParamBase = base
	s.params += query.Params
	query.shiftPositions(start)
	columns, deferred := query.setArity()
	node, err := s.node(start)
	if err != nil {
		return nil, err
	}
	*node = SetExpr{
		Kind: SetSelectExpr, Select: query, First: query,
		Columns: columns, ArityDeferred: deferred,
		ParamBase: base, Params: query.Params, Pos: start, End: -1,
	}
	return node, nil
}

func (p *Parser) nextSetLeafParser() *Parser {
	if p.nested == nil {
		p.nested = new(nestedParsers)
	}
	if p.nested.used == len(p.nested.parsers) {
		p.nested.parsers = append(p.nested.parsers, new(Parser))
	}
	child := p.nested.parsers[p.nested.used]
	p.nested.used++
	return child
}

func (s *setExpressionParser) parseOperation() (SetOperation, int, error) {
	keyword, pos := s.tok.kw, s.tok.pos
	s.advance()
	all := false
	switch {
	case s.tok.kind == tokIdent && s.tok.kw == kwAll:
		all = true
		s.advance()
	case s.tok.kind == tokIdent && s.tok.kw == kwDistinct:
		s.advance()
	}
	if s.tok.kind == tokIdent && (s.tok.kw == kwAll || s.tok.kw == kwDistinct) {
		return 0, pos, s.errHere("a set operator accepts exactly one of ALL or DISTINCT")
	}
	switch keyword {
	case kwUnion:
		if all {
			return SetUnionAll, pos, nil
		}
		return SetUnionDistinct, pos, nil
	case kwIntersect:
		if all {
			return SetIntersectAll, pos, nil
		}
		return SetIntersectDistinct, pos, nil
	default:
		if all {
			return SetExceptAll, pos, nil
		}
		return SetExceptDistinct, pos, nil
	}
}

func (s *setExpressionParser) binary(
	operation SetOperation,
	pos int,
	left, right *SetExpr,
) (*SetExpr, error) {
	if !left.ArityDeferred && !right.ArityDeferred && left.Columns != right.Columns {
		return nil, s.owner.errfAt(
			pos,
			"set-operation operands have %d and %d output columns; set compatibility is ordinal",
			left.Columns, right.Columns,
		)
	}
	node, err := s.node(pos)
	if err != nil {
		return nil, err
	}
	columns := left.Columns
	if left.ArityDeferred {
		columns = right.Columns
	}
	*node = SetExpr{
		Kind: SetBinaryExpr, Operation: operation, Left: left, Right: right,
		First: left.First, Columns: columns,
		ArityDeferred: left.ArityDeferred || right.ArityDeferred,
		ParamBase:     left.ParamBase,
		Params:        s.params - left.ParamBase,
		Pos:           pos,
		End:           -1,
	}
	return node, nil
}

func (s *setExpressionParser) node(pos int) (*SetExpr, error) {
	s.nodes++
	if s.nodes > maxClauseItems*2-1 {
		return nil, s.owner.errfAt(
			pos, "a set expression may hold at most %d nodes", maxClauseItems*2-1,
		)
	}
	return s.state.nodes.one(), nil
}

func (s *setExpressionParser) parseTail(first *SelectStmt) (*SetTail, error) {
	if !s.atTail() {
		return nil, nil
	}
	tail := s.state.tails.one()
	tail.Pos = s.tok.pos
	tail.ParamBase = s.params
	if s.tok.kind == tokIdent && s.tok.kw == kwOrder {
		if err := s.parseOrderBy(tail, first); err != nil {
			return nil, err
		}
	}
	seenLimit := false
	for s.tok.kind == tokIdent {
		switch s.tok.kw {
		case kwLimit:
			if seenLimit {
				return nil, s.errHere("LIMIT is given twice")
			}
			seenLimit = true
			s.advance()
			if s.tok.kind == tokIdent && s.tok.kw == kwAll {
				s.advance()
				continue
			}
			operand, err := s.parseRowCount("LIMIT")
			if err != nil {
				return nil, err
			}
			tail.Limit = operand
		case kwOffset:
			if tail.Offset != nil {
				return nil, s.errHere("OFFSET is given twice")
			}
			s.advance()
			operand, err := s.parseRowCount("OFFSET")
			if err != nil {
				return nil, err
			}
			tail.Offset = operand
			if tokenTextEqual(s.tok, "ROW") || tokenTextEqual(s.tok, "ROWS") {
				s.advance()
			}
		case kwFetch:
			if seenLimit {
				return nil, s.errHere("LIMIT/FETCH is given twice")
			}
			seenLimit = true
			operand, withTies, err := s.owner.parseFetch(&s.tok, s.advance, s.parseRowCount)
			if err != nil {
				return nil, err
			}
			if withTies {
				if len(tail.OrderBy) == 0 {
					return nil, s.owner.errAt(operand.Pos, "FETCH ... WITH TIES requires an ORDER BY clause")
				}
				tail.FetchWithTies = true
			}
			tail.Limit = operand
		default:
			tail.Params = s.params - tail.ParamBase
			return tail, nil
		}
	}
	tail.Params = s.params - tail.ParamBase
	return tail, nil
}

func (s *setExpressionParser) atTail() bool {
	return s.tok.kind == tokIdent &&
		(s.tok.kw == kwOrder || s.tok.kw == kwLimit ||
			s.tok.kw == kwOffset || s.tok.kw == kwFetch)
}

func (s *setExpressionParser) parseOrderBy(
	tail *SetTail,
	first *SelectStmt,
) error {
	s.advance() // ORDER
	if s.tok.kind != tokIdent || s.tok.kw != kwBy {
		return s.errHere("expected BY after ORDER")
	}
	s.advance()
	base := len(s.state.orderScratch)
	for {
		term, err := s.parseOrderTerm(first)
		if err != nil {
			s.state.orderScratch = s.state.orderScratch[:base]
			return err
		}
		s.state.orderScratch = append(s.state.orderScratch, term)
		if len(s.state.orderScratch)-base > maxClauseItems {
			return s.owner.errfAt(term.Pos,
				"ORDER BY may hold at most %d keys", maxClauseItems)
		}
		if s.tok.kind != tokComma {
			break
		}
		s.advance()
	}
	run := s.state.orders.allocDirty(len(s.state.orderScratch) - base)
	copy(run, s.state.orderScratch[base:])
	s.state.orderScratch = s.state.orderScratch[:base]
	tail.OrderBy = run
	return nil
}

func (s *setExpressionParser) parseOrderTerm(
	first *SelectStmt,
) (SetOrderTerm, error) {
	term := SetOrderTerm{Pos: s.tok.pos}
	if err := s.parseOrderKey(first, &term); err != nil {
		return term, err
	}
	if s.tok.kind == tokIdent && s.tok.kw == kwAsc {
		s.advance()
	} else if s.tok.kind == tokIdent && s.tok.kw == kwDesc {
		term.Desc = true
		s.advance()
	}
	if s.tok.kind == tokIdent && s.tok.kw == kwNulls {
		s.advance()
		if s.tok.kind == tokIdent && s.tok.kw == kwFirst {
			term.Nulls = WindowNullsFirst
		} else if s.tok.kind == tokIdent && s.tok.kw == kwLast {
			term.Nulls = WindowNullsLast
		} else {
			return term, s.errHere("expected FIRST or LAST after NULLS")
		}
		s.advance()
	}
	if s.tok.kind == tokIdent && s.tok.kw == kwCollate {
		return term, s.errHere("COLLATE is not supported: strings compare by decoded content")
	}
	return term, nil
}

// parseOrderKey accepts an output position or an output name, also in
// parentheses. As in PostgreSQL, a set operation can't sort by an expression.
func (s *setExpressionParser) parseOrderKey(first *SelectStmt, term *SetOrderTerm) error {
	src, tok := s.owner.lx.src, s.tok
	expression := func() error {
		return newFeatureNotSupportedError(src, term.Pos,
			"invalid UNION/INTERSECT/EXCEPT ORDER BY clause: only result column names can be used, not expressions or functions")
	}
	switch {
	case tok.kind == tokLParen:
		s.advance()
		if err := s.parseOrderKey(first, term); err != nil {
			return err
		}
		if s.tok.kind != tokRParen {
			return expression()
		}
		s.advance()
		if s.orderKeyContinues() {
			return expression()
		}
		return nil
	case tok.kind == tokMinus:
		s.advance()
		if s.tok.kind != tokNumber {
			return expression()
		}
		number := s.tok.text
		s.advance()
		if s.orderKeyContinues() {
			return expression()
		}
		return newInvalidOrderPositionError(src, term.Pos, "-"+number, len(first.Columns))
	case tok.kind == tokPlus, tok.kind == tokIdent && (tok.kw == kwCase || tok.kw == kwCast || tok.kw == kwNot):
		return expression()
	case tok.kind == tokNumber, tok.kind == tokString,
		tok.kind == tokIdent && (tok.kw == kwNull || tok.kw == kwTrue || tok.kw == kwFalse):
		s.advance()
		if s.orderKeyContinues() {
			return expression()
		}
		text := ""
		if tok.kind == tokNumber {
			text = tok.text
		}
		deferred := false
		for i := range first.Columns {
			_, wildcard := s.outputName(first, &first.Columns[i])
			deferred = deferred || wildcard
		}
		var err error
		term.Output, err = orderPosition(src, term.Pos, text, len(first.Columns), deferred)
		return err
	case tok.kind != tokIdent && tok.kind != tokQuotedIdent:
		return s.errHere("expected a first-operand output name in set ORDER BY")
	case tok.kind == tokIdent && reserved(tok.kw):
		return s.errHere("expected an output name; quote a reserved word")
	}
	name := s.owner.internToken(tok)
	s.advance()
	if s.tok.kind == tokDot {
		return newMissingFromEntryError(src, tok.pos, name)
	}
	if s.orderKeyContinues() {
		return expression()
	}
	match := -1
	deferredOutput := false
	for column := range first.Columns {
		candidate, deferred := s.outputName(first, &first.Columns[column])
		if deferred {
			deferredOutput = true
			continue
		}
		if candidate != name {
			continue
		}
		if match >= 0 {
			return newAmbiguousOutputError(src, tok.pos, name)
		}
		match = column
	}
	if match < 0 && !deferredOutput {
		return newUndefinedColumnError(src, tok.pos, "", name)
	}
	term.Name = name
	if !deferredOutput {
		term.Output = match + 1
	}
	return nil
}

// orderKeyContinues reports whether the token after a key makes it the first
// operand of an expression.
func (s *setExpressionParser) orderKeyContinues() bool {
	switch s.tok.kind {
	case tokEq, tokNe, tokLt, tokLe, tokGt, tokGe, tokLParen:
		return true
	case tokIdent:
		switch s.tok.kw {
		case kwIs, kwIn, kwBetween, kwLike, kwNot, kwAnd, kwOr:
			return true
		}
		return false
	}
	return scalarContinues(s.tok)
}

func (s *setExpressionParser) parseRowCount(clause string) (*Operand, error) {
	pos := s.tok.pos
	if s.tok.kind == tokParam {
		if s.params >= maxParams {
			return nil, s.owner.errfAt(pos,
				"a statement may hold at most %d placeholders", maxParams)
		}
		operand := s.owner.ops.one()
		*operand = Operand{Kind: OperandParam, Ordinal: s.params, Pos: pos}
		s.params++
		s.advance()
		return operand, nil
	}
	if s.tok.kind != tokNumber {
		return nil, s.owner.errfAt(pos,
			"expected a non-negative integer or '?' after %s", clause)
	}
	text := s.tok.text
	if _, err := strconv.ParseInt(text, 10, 64); err != nil {
		return nil, s.owner.errfAt(pos,
			"%s must be a non-negative whole number that fits in 64 bits", clause)
	}
	if text[0] == '-' {
		return nil, s.owner.errfAt(pos, "%s must not be negative", clause)
	}
	operand := s.owner.ops.one()
	*operand = Operand{
		Kind: OperandNumber, Text: s.owner.internString(text), Pos: pos,
	}
	s.advance()
	return operand, nil
}

func (s *setExpressionParser) buildOutputs(
	first *SelectStmt,
) []SetOutputColumn {
	outputs := s.state.outputs.allocDirty(len(first.Columns))
	for column := range first.Columns {
		name, dynamic := s.outputName(first, &first.Columns[column])
		outputs[column] = SetOutputColumn{
			Name: name, Pos: first.Columns[column].Pos, Deferred: dynamic,
		}
	}
	return outputs
}

func (s *setExpressionParser) outputName(
	statement *SelectStmt,
	column *ResultColumn,
) (string, bool) {
	if column.Alias != "" {
		return column.Alias, false
	}
	if column.Window != nil {
		return "", true
	}
	if column.isStar() {
		return "*", true
	}
	buffer := s.owner.tmp[:0]
	if column.Agg != AggNone {
		buffer = append(buffer, column.Agg.OutputName()...)
		buffer = append(buffer, '(')
	}
	if column.Path == nil {
		buffer = append(buffer, '*')
	} else {
		if len(statement.From) > 1 && column.Path.Source > 0 &&
			column.Path.MergedUsing == 0 && column.Path.Source < len(statement.From) {
			buffer = append(buffer, statement.From[column.Path.Source].Alias...)
			buffer = append(buffer, '.')
		}
		buffer = column.Path.AppendSpec(buffer)
	}
	if column.Agg != AggNone {
		buffer = append(buffer, ')')
	}
	name := s.owner.intern(buffer)
	s.owner.tmp = buffer[:0]
	return name, false
}

func (s *SelectStmt) setArity() (columns int, deferred bool) {
	return len(s.Columns), s.hasStar()
}

// shiftPositions rebases every retained source offset while
// avoiding the one shallow-mirrored first SelectStmt. The outward SelectStmt
// has already shifted the slices it shares with that leaf.
func (e *SetExpression) shiftPositions(delta int) {
	if e == nil {
		return
	}
	e.Pos += delta
	for i := range e.Outputs {
		e.Outputs[i].Pos += delta
	}
	e.Tail.shiftPositions(delta)
	e.Root.shiftPositions(delta, e.First)
}

func (e *SetExpr) shiftPositions(delta int, mirroredFirst *SelectStmt) {
	if e == nil {
		return
	}
	e.Pos += delta
	if e.End >= 0 {
		e.End += delta
	}
	switch e.Kind {
	case SetSelectExpr:
		if e.Select != mirroredFirst {
			e.Select.shiftPositions(delta)
		}
	case SetValuesExpr:
		if e.Values != nil {
			e.Values.Pos += delta
			for row := range e.Values.Rows {
				e.Values.Rows[row].Pos += delta
				for value := range e.Values.Rows[row].Values {
					item := &e.Values.Rows[row].Values[value]
					item.Pos += delta
					item.Operand.Pos += delta
				}
			}
		}
		if e.First != mirroredFirst {
			e.First.shiftPositions(delta)
		}
	case SetTableExpr:
		if e.Table != nil {
			e.Table.Pos += delta
			e.Table.Ref.Pos += delta
		}
		if e.Select != mirroredFirst {
			e.Select.shiftPositions(delta)
		}
	case SetBinaryExpr:
		e.Left.shiftPositions(delta, mirroredFirst)
		e.Right.shiftPositions(delta, mirroredFirst)
	case SetGroupExpr:
		e.Tail.shiftPositions(delta)
		e.Child.shiftPositions(delta, mirroredFirst)
	}
}

func (tail *SetTail) shiftPositions(delta int) {
	if tail == nil {
		return
	}
	tail.Pos += delta
	for i := range tail.OrderBy {
		tail.OrderBy[i].Pos += delta
	}
	if tail.Limit != nil {
		tail.Limit.Pos += delta
	}
	if tail.Offset != nil {
		tail.Offset.Pos += delta
	}
}

func (s *setExpressionParser) expectEnd() error {
	if s.tok.kind == tokSemicolon {
		s.advance()
		if s.tok.kind != tokEOF {
			return s.errHere("only one statement may be parsed at a time")
		}
	}
	if s.tok.kind != tokEOF {
		if s.tok.kind == tokRParen {
			return s.errHere("unexpected ')' without a matching set-expression '('")
		}
		return s.errHere("unexpected trailing input after set expression")
	}
	return nil
}
