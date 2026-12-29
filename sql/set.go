package sql

import "strconv"

// SetOperation is one SQL binary set-operation mode. The values are explicit
// rather than arithmetic aliases of another package's private enum: lowering
// must map them exhaustively, so enum reordering cannot silently change SQL.
type SetOperation uint8

const (
	SetUnionAll SetOperation = iota
	SetUnionDistinct
	SetIntersectAll
	SetIntersectDistinct
	SetExceptAll
	SetExceptDistinct
)

// SetExprKind discriminates leaves, binary operations, and authored groups.
type SetExprKind uint8

const (
	SetSelectExpr SetExprKind = iota
	SetValuesExpr
	SetTableExpr
	SetBinaryExpr
	SetGroupExpr
)

// SetValue is one scalar in a VALUES row. Null is separate because Operand's
// zero kind is a string literal and comparison operands deliberately exclude
// NULL. Placeholder ordinals are absolute within the complete set expression.
type SetValue struct {
	Operand       Operand
	Null          bool
	TypedConstant bool
	Cast          ScalarCastTarget
	CastHint      ScalarCastHint
	Pos           int
}

// SetValuesRow retains one authored VALUES tuple in row-major order.
type SetValuesRow struct {
	Values []SetValue
	Pos    int
}

// SetValuesOperand is the lossless scalar VALUES payload of a set leaf.
type SetValuesOperand struct {
	Rows []SetValuesRow
	Pos  int
}

// SetTableOperand retains TABLE's exact relation identity. Select is the
// equivalent parser-owned SELECT * relation used only by ordinary relation
// lowering; keeping both makes TABLE unmissable to AST consumers.
type SetTableOperand struct {
	Ref TableRef
	Pos int
}

// SetExpr is one node in a lossless set-expression tree.
type SetExpr struct {
	Kind      SetExprKind
	Operation SetOperation
	Select    *SelectStmt
	Values    *SetValuesOperand
	Table     *SetTableOperand
	Left      *SetExpr
	Right     *SetExpr
	Child     *SetExpr
	Tail      *SetTail
	First     *SelectStmt

	// Columns is the statically known ordinal width. ArityDeferred is true
	// when a relation wildcard requires catalog expansion before the width is
	// known. Binary nodes reject unequal known widths while preserving deferred
	// checks for lowering/runtime.
	Columns       int
	ArityDeferred bool

	// ParamBase and Params are the exact contiguous range occupied by this
	// subtree in the containing set expression. A leaf's own Operand ordinals
	// remain local to that leaf; lowering binds its runner to this range.
	ParamBase int
	Params    int

	// Pos is SELECT/WITH, the binary operator, or the opening parenthesis by
	// Kind. End is the closing-parenthesis byte offset for SetGroupExpr and -1
	// otherwise.
	Pos int
	End int
}

// SetOrderTerm orders a completed set result by the syntactic first operand's
// output namespace. Output is one-based; Name retains the authored identifier.
type SetOrderTerm struct {
	Name   string
	Output int
	Desc   bool
	Nulls  WindowNullOrder
	Pos    int
}

// SetTail is ORDER BY/LIMIT/OFFSET scoped to one complete query expression.
type SetTail struct {
	OrderBy       []SetOrderTerm
	Limit         *Operand
	Offset        *Operand
	FetchWithTies bool
	Pos           int

	ParamBase int
	Params    int
}

// SetOutputColumn is first-operand output naming metadata. Deferred marks an
// output whose final name/cardinality depends on wildcard expansion or a
// runtime-described expression; Name is empty when no stable parser-level name
// exists and an explicit alias is required for a final ORDER BY reference.
type SetOutputColumn struct {
	Name     string
	Pos      int
	Deferred bool
}

// SetExpression is the cold sidecar attached to a compound or explicitly
// parenthesized SelectStmt. First is stable syntactic identity, independent of
// optimizer tree shape. Tail belongs to the completed root expression.
type SetExpression struct {
	Root    *SetExpr
	First   *SelectStmt
	Outputs []SetOutputColumn
	Tail    *SetTail
	Pos     int

	ArityDeferred bool
	Params        int
}

type setParserState struct {
	nodes    chunkArena[SetExpr]
	values   chunkArena[SetValue]
	rows     chunkArena[SetValuesRow]
	operands chunkArena[SetValuesOperand]
	tables   chunkArena[SetTableOperand]
	firsts   chunkArena[SelectStmt]
	columns  chunkArena[ResultColumn]
	paths    chunkArena[PathExpr]
	refs     chunkArena[TableRef]
	tails    chunkArena[SetTail]
	orders   chunkArena[SetOrderTerm]
	outputs  chunkArena[SetOutputColumn]
	contexts chunkArena[setParseContext]
	setExprs chunkArena[SetExpression]

	orderScratch []SetOrderTerm
	valueScratch []SetValue
	rowScratch   []SetValuesRow
	expression   SetExpression
	parser       setExpressionParser
	sized        bool
}

func (s *setParserState) reset() {
	if !s.sized {
		s.nodes.first = 8
		s.values.first = 16
		s.rows.first = 4
		s.operands.first = 2
		s.tables.first = 2
		s.firsts.first = 2
		s.columns.first = 4
		s.paths.first = 2
		s.refs.first = 2
		s.tails.first = 2
		s.orders.first = 4
		s.outputs.first = 4
		s.contexts.first = 4
		s.setExprs.first = 2
		s.sized = true
	}
	s.nodes.rewind()
	s.values.rewind()
	s.rows.rewind()
	s.operands.rewind()
	s.tables.rewind()
	s.firsts.rewind()
	s.columns.rewind()
	s.paths.rewind()
	s.refs.rewind()
	s.tails.rewind()
	s.orders.rewind()
	s.outputs.rewind()
	s.contexts.rewind()
	s.setExprs.rewind()
	s.orderScratch = s.orderScratch[:0]
	s.valueScratch = s.valueScratch[:0]
	s.rowScratch = s.rowScratch[:0]
	s.expression = SetExpression{}
	s.parser = setExpressionParser{}
}

func (p *Parser) setState() *setParserState {
	if p.set == nil {
		p.set = new(setParserState)
		p.set.reset()
	}
	return p.set
}

type setParseContext struct {
	scope *cteScope
	local cteScope
	first bool
}

type setExpressionParser struct {
	owner *Parser
	state *setParserState
	lx    lexer
	tok   token

	params int
	depth  int
	nodes  int
}

func isSetOperatorToken(tok token) bool {
	return tok.kind == tokIdent &&
		(tok.kw == kwUnion || tok.kw == kwIntersect || tok.kw == kwExcept)
}

func (p *Parser) parseSetStatement(start int) error {
	dst := p.out
	if dst == nil {
		return p.errAt(start, "set expression has no SELECT destination")
	}
	// The ordinary parser reached a top-level operator without resolving its
	// partial first SELECT. Discard that probe and reuse its child parsers for
	// the lossless expression parse. Captures produced by nested subqueries in
	// the probe are rolled back to the owning correlation's exact entry marks.
	p.rollbackSetProbeCorrelation()
	if p.nested != nil {
		p.nested.used = 0
	}
	*dst = SelectStmt{}
	p.params = 0
	state := p.setState()
	sp := &state.parser
	sp.owner, sp.state = p, state
	sp.lx = lexer{
		src: p.lx.src, pos: start, cancel: p.cancel,
		nextCancelByte: start + parserCancelByteInterval,
	}
	sp.advance()
	context := state.contexts.one()
	*context = setParseContext{scope: p.outerCTEs, first: true}
	root, tail, err := sp.parseQuery(context)
	if err != nil {
		return err
	}
	if p.allowTrailingWithData && tokenTextEqual(sp.tok, "WITH") {
		if err := sp.parseTrailingWithData(); err != nil {
			return err
		}
	}
	if err := sp.expectEnd(); err != nil {
		return err
	}
	if sp.lx.cancelErr != nil {
		return sp.lx.cancelErr
	}
	first := root.First
	if first == nil {
		return p.errAt(start, "set expression has no syntactic first operand")
	}
	*dst = *first
	outputs := sp.buildOutputs(first)
	state.expression = SetExpression{
		Root: root, First: first, Outputs: outputs, Tail: tail,
		Pos: start, ArityDeferred: root.ArityDeferred, Params: sp.params,
	}
	dst.Set = &state.expression
	dst.Params = sp.params
	dst.ParamBase = 0
	p.params = sp.params
	return nil
}

func (p *Parser) rollbackSetProbeCorrelation() {
	if p.correlation == nil || p.correlation.capture == nil {
		return
	}
	capture := p.correlation.capture
	if capture.owner == nil || capture.owner.correlation == nil {
		return
	}
	state := capture.owner.correlation
	state.bindingScratch = state.bindingScratch[:capture.bindingBase]
	state.referenceScratch = state.referenceScratch[:capture.referenceBase]
	if capture.forwardBase <= len(state.forward) {
		state.forward = state.forward[:capture.forwardBase]
	}
}

func (s *setExpressionParser) advance() { s.tok = s.lx.next() }

func (s *setExpressionParser) errHere(message string) error {
	if s.lx.cancelErr != nil {
		return s.lx.cancelErr
	}
	if s.tok.kind == tokError {
		message = s.tok.text
	}
	return s.owner.errAt(s.tok.pos, message)
}

func (s *setExpressionParser) parseQuery(context *setParseContext) (*SetExpr, *SetTail, error) {
	root, err := s.parseUnionExcept(context)
	if err != nil {
		return nil, nil, err
	}
	tail, err := s.parseTail(root.First)
	if err != nil {
		return nil, nil, err
	}
	if tail != nil && isSetOperatorToken(s.tok) {
		return nil, nil, s.owner.errfAt(
			tail.Pos,
			"ORDER BY/LIMIT/OFFSET before %s is operand-local only inside parentheses; parenthesize that operand or move the clause after the complete set expression",
			s.tok.text,
		)
	}
	if tokenTextEqual(s.tok, "FOR") {
		return nil, nil, newFeatureNotSupportedError(
			s.owner.lx.src, s.tok.pos,
			"FOR UPDATE/SHARE is not allowed with UNION/INTERSECT/EXCEPT",
		)
	}
	return root, tail, nil
}

func (s *setExpressionParser) parseUnionExcept(context *setParseContext) (*SetExpr, error) {
	left, err := s.parseIntersect(context)
	if err != nil {
		return nil, err
	}
	for s.tok.kind == tokIdent &&
		(s.tok.kw == kwUnion || s.tok.kw == kwExcept) {
		operation, pos, err := s.parseOperation()
		if err != nil {
			return nil, err
		}
		right, err := s.parseIntersect(context)
		if err != nil {
			return nil, err
		}
		left, err = s.binary(operation, pos, left, right)
		if err != nil {
			return nil, err
		}
	}
	return left, nil
}

func (s *setExpressionParser) parseIntersect(context *setParseContext) (*SetExpr, error) {
	left, err := s.parsePrimary(context)
	if err != nil {
		return nil, err
	}
	for s.tok.kind == tokIdent && s.tok.kw == kwIntersect {
		operation, pos, err := s.parseOperation()
		if err != nil {
			return nil, err
		}
		right, err := s.parsePrimary(context)
		if err != nil {
			return nil, err
		}
		left, err = s.binary(operation, pos, left, right)
		if err != nil {
			return nil, err
		}
	}
	return left, nil
}

func (s *setExpressionParser) parsePrimary(context *setParseContext) (*SetExpr, error) {
	if s.depth >= maxSetExpressionDepth {
		return nil, s.owner.errfAt(
			s.tok.pos, "set-expression nesting exceeds %d levels", maxSetExpressionDepth,
		)
	}
	if s.tok.kind == tokLParen {
		base, open := s.params, s.tok.pos
		s.depth++
		s.advance()
		innerContext := s.state.contexts.one()
		*innerContext = setParseContext{scope: context.scope, first: true}
		child, tail, err := s.parseQuery(innerContext)
		s.depth--
		if err != nil {
			return nil, err
		}
		if s.tok.kind != tokRParen {
			return nil, s.errHere("expected ')' after parenthesized set expression")
		}
		close := s.tok.pos
		s.advance()
		context.first = false
		node, err := s.node(open)
		if err != nil {
			return nil, err
		}
		*node = SetExpr{
			Kind: SetGroupExpr, Child: child, Tail: tail, First: child.First,
			Columns: child.Columns, ArityDeferred: child.ArityDeferred,
			ParamBase: base, Params: s.params - base, Pos: open, End: close,
		}
		return node, nil
	}
	if s.tok.kind == tokIdent && s.tok.kw == kwValues {
		leaf, err := s.parseValuesLeaf()
		if err != nil {
			return nil, err
		}
		context.first = false
		return leaf, nil
	}
	if s.tok.kind == tokIdent && s.tok.kw == kwTable {
		leaf, err := s.parseTableLeaf(context.scope)
		if err != nil {
			return nil, err
		}
		context.first = false
		return leaf, nil
	}
	if s.tok.kind != tokIdent ||
		(s.tok.kw != kwSelect && s.tok.kw != kwWith) {
		return nil, s.errHere("expected SELECT, VALUES, TABLE, or a parenthesized set expression")
	}
	if s.tok.kw == kwWith && !context.first {
		return nil, s.owner.errAt(
			s.tok.pos,
			"a WITH clause after a set operator must be parenthesized so its scope is explicit",
		)
	}
	leaf, err := s.parseLeaf(context.scope)
	if err != nil {
		return nil, err
	}
	if context.first && leaf.Select.With != nil {
		context.local = cteScope{
			defs: leaf.Select.With.CTEs, outer: context.scope,
		}
		context.scope = &context.local
	}
	context.first = false
	return leaf, nil
}

func (s *setExpressionParser) parseValuesLeaf() (*SetExpr, error) {
	start, base := s.tok.pos, s.params
	s.advance() // VALUES
	rowsBase := len(s.state.rowScratch)
	valuesBase := len(s.state.valueScratch)
	defer func() {
		s.state.rowScratch = s.state.rowScratch[:rowsBase]
		s.state.valueScratch = s.state.valueScratch[:valuesBase]
	}()
	width := -1
	for {
		rowPos := s.tok.pos
		if s.tok.kind != tokLParen {
			return nil, s.errHere("expected '(' to begin a VALUES row")
		}
		s.advance()
		valueBase := len(s.state.valueScratch)
		for {
			if s.tok.kind == tokRParen {
				return nil, s.errHere("a VALUES row must contain at least one scalar")
			}
			if s.tok.kind == tokError {
				return nil, s.errHere(s.tok.text)
			}
			value, err := s.parseSetValue()
			if err != nil {
				return nil, err
			}
			s.state.valueScratch = append(s.state.valueScratch, value)
			if len(s.state.valueScratch)-valueBase > maxClauseItems {
				return nil, s.owner.errfAt(
					value.Pos, "a VALUES row may hold at most %d columns", maxClauseItems,
				)
			}
			if s.tok.kind != tokComma {
				break
			}
			s.advance()
			if s.tok.kind == tokRParen {
				return nil, s.errHere("expected a scalar after ',' in a VALUES row")
			}
		}
		if s.tok.kind != tokRParen {
			return nil, s.errHere("expected ',' or ')' after a VALUES scalar")
		}
		s.advance()
		values := s.state.values.allocDirty(len(s.state.valueScratch) - valueBase)
		copy(values, s.state.valueScratch[valueBase:])
		s.state.valueScratch = s.state.valueScratch[:valueBase]
		if width < 0 {
			width = len(values)
		} else if len(values) != width {
			return nil, s.owner.errfAt(
				rowPos, "VALUES rows have %d and %d columns; row arity must be uniform",
				width, len(values),
			)
		}
		s.state.rowScratch = append(s.state.rowScratch, SetValuesRow{
			Values: values, Pos: rowPos,
		})
		if len(s.state.rowScratch)-rowsBase > maxClauseItems {
			return nil, s.owner.errfAt(
				rowPos, "a VALUES operand may hold at most %d rows", maxClauseItems,
			)
		}
		if s.tok.kind != tokComma {
			break
		}
		s.advance()
		if s.tok.kind != tokLParen {
			return nil, s.errHere("expected '(' after ',' between VALUES rows")
		}
	}

	rows := s.state.rows.allocDirty(len(s.state.rowScratch) - rowsBase)
	copy(rows, s.state.rowScratch[rowsBase:])
	operand := s.state.operands.one()
	*operand = SetValuesOperand{Rows: rows, Pos: start}
	first := s.valuesFirst(start, base, s.params-base, width)
	node, err := s.node(start)
	if err != nil {
		return nil, err
	}
	*node = SetExpr{
		Kind: SetValuesExpr, Values: operand, First: first,
		Columns: width, ParamBase: base, Params: s.params - base,
		Pos: start, End: -1,
	}
	return node, nil
}

func (s *setExpressionParser) parseSetValue() (SetValue, error) {
	pos := s.tok.pos
	value := SetValue{Pos: pos}
	if target, supported, known := scalarTypedStringHead(s.tok); known {
		head := s.tok
		s.advance()
		if head.kind == tokIdent && equalFoldASCII(head.text, "timestamp") &&
			s.tok.kind == tokIdent && (equalFoldASCII(s.tok.text, "with") || equalFoldASCII(s.tok.text, "without")) {
			withTZ := equalFoldASCII(s.tok.text, "with")
			peek := s.lx
			t := peek.next()
			z := peek.next()
			if t.kind == tokIdent && equalFoldASCII(t.text, "time") &&
				z.kind == tokIdent && equalFoldASCII(z.text, "zone") &&
				peek.next().kind == tokString {
				s.advance()
				s.advance()
				s.advance()
				if withTZ {
					head.text = "timestamptz"
				}
			}
		}
		if s.tok.kind != tokString {
			return SetValue{}, newFeatureNotSupportedError(
				s.owner.lx.src, pos,
				"VALUES set operands accept scalar literals, NULL, and placeholders; use a SELECT operand for expressions",
			)
		}
		operand, err := s.owner.typedStringOperand(head, s.tok, target, supported)
		if err != nil {
			return SetValue{}, err
		}
		value.Operand = operand
		// Integer input already has the native numeric VALUES representation;
		// float typed-string operands remain strings until cast/evaluation.
		value.TypedConstant = target != ScalarCastNumeric || operand.Kind == OperandString
		value.Cast = target
		value.CastHint = castTargetHint(target, head.text)
		s.advance()
		return value, nil
	}
	paren := false
	if s.tok.kind == tokLParen {
		paren = true
		s.advance()
	}
	parsed := true
	switch s.tok.kind {
	case tokMinus, tokPlus:
		neg := s.tok.kind == tokMinus
		s.advance()
		if s.tok.kind != tokNumber {
			parsed = false
			break
		}
		text := s.tok.text
		if neg {
			text = "-" + text
		}
		value.Operand = Operand{Kind: OperandNumber, Text: s.owner.internString(text), Pos: pos}
	case tokNumber:
		value.Operand = Operand{Kind: OperandNumber, Text: s.owner.internString(s.tok.text), Pos: pos}
	case tokString:
		value.Operand = Operand{Kind: OperandString, Text: s.owner.internToken(s.tok), Pos: pos}
	case tokParam:
		if s.params >= maxParams {
			return SetValue{}, s.owner.errfAt(pos, "a statement may hold at most %d placeholders", maxParams)
		}
		value.Operand = Operand{Kind: OperandParam, Ordinal: s.params, Pos: pos}
		s.params++
	case tokIdent:
		switch s.tok.kw {
		case kwTrue, kwFalse:
			value.Operand = Operand{Kind: OperandBool, Bool: s.tok.kw == kwTrue, Pos: pos}
		case kwNull:
			value.Null = true
		case kwDefault:
			return SetValue{}, newFeatureNotSupportedError(
				s.owner.lx.src, pos,
				"DEFAULT is not defined for a schemaless VALUES operand; write an explicit scalar or NULL",
			)
		default:
			parsed = false
		}
	default:
		parsed = false
	}
	if !parsed {
		return SetValue{}, newFeatureNotSupportedError(
			s.owner.lx.src, pos,
			"VALUES set operands accept scalar literals, NULL, and placeholders; use a SELECT operand for expressions",
		)
	}
	s.advance()
	if paren {
		if s.tok.kind != tokRParen {
			return SetValue{}, s.errHere("expected ')' after parenthesized VALUES scalar")
		}
		s.advance()
	}
	if s.tok.kind == tokDoubleColon {
		s.advance()
		if s.tok.kind == tokIdent && equalFoldASCII(s.tok.text, "pg_catalog") {
			peek := s.lx
			if peek.next().kind == tokDot {
				s.advance()
				s.advance()
			}
		}
		if s.tok.kind != tokIdent && !(s.tok.kind == tokQuotedIdent && s.tok.text == "char") {
			return SetValue{}, newFeatureNotSupportedError(
				s.owner.lx.src, s.tok.pos,
				"unsupported cast target in VALUES operand",
			)
		}
		typeName := s.tok.text
		quotedChar := s.tok.kind == tokQuotedIdent
		target, ok := scalarCastTargetOf(typeName)
		if !ok {
			return SetValue{}, newFeatureNotSupportedError(
				s.owner.lx.src, s.tok.pos,
				"unsupported cast target "+typeName+" in VALUES operand",
			)
		}
		hint := castTargetHint(target, typeName)
		if quotedChar {
			hint = ScalarCastHintQChar
		}
		s.advance()
		value.Operand.Type = CastType(target, hint)
	}
	return value, nil
}

func (s *setExpressionParser) valuesFirst(pos, base, params, columns int) *SelectStmt {
	first := s.state.firsts.one()
	columnRun := s.state.columns.allocDirty(columns)
	for column := 0; column < columns; column++ {
		buffer := s.owner.tmp[:0]
		buffer = append(buffer, "column"...)
		buffer = strconv.AppendInt(buffer, int64(column+1), 10)
		name := s.owner.intern(buffer)
		s.owner.tmp = buffer[:0]
		columnRun[column] = ResultColumn{Alias: name, Pos: pos}
	}
	*first = SelectStmt{
		Columns: columnRun, Params: params, ParamBase: base,
	}
	return first
}
