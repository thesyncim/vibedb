package sql

import (
	"strings"

	"github.com/thesyncim/vibedb/internal/pginput"
)

// scalarExprContext records where a computed value is authored. Aggregates
// are legal in SELECT, HAVING, and ORDER BY after grouping, but not in WHERE,
// ON, or UPDATE SET, whose expressions run over one input row at a time.
type scalarExprContext uint8

const (
	scalarSelect scalarExprContext = iota
	scalarWhere
	scalarHaving
	scalarJoin
	scalarOrder
	scalarUpdate
)

func (c scalarExprContext) clause() string {
	switch c {
	case scalarWhere:
		return "WHERE"
	case scalarHaving:
		return "HAVING"
	case scalarJoin:
		return "ON"
	case scalarOrder:
		return "ORDER BY"
	case scalarUpdate:
		return "UPDATE SET"
	default:
		return "SELECT"
	}
}

type scalarParserState struct {
	nodes       chunkArena[ScalarExpr]
	whenRuns    chunkArena[ScalarWhen]
	whenScratch []ScalarWhen
	depth       int
	caseItems   int
	caseTruth   int
	selectTruth int
	arguments   []*ScalarExpr
	sized       bool
}

func (s *scalarParserState) reset() {
	if !s.sized {
		s.nodes.first = 16
		s.whenRuns.first = 8
		s.sized = true
	}
	s.nodes.rewind()
	s.whenRuns.rewind()
	s.whenScratch = s.whenScratch[:0]
	s.depth = 0
	s.caseItems = 0
	s.caseTruth = 0
	s.selectTruth = 0
	clear(s.arguments)
	s.arguments = s.arguments[:0]
}

func (p *Parser) scalarState() *scalarParserState {
	if p.scalar == nil {
		p.scalar = new(scalarParserState)
		p.scalar.reset()
	}
	return p.scalar
}

func (p *Parser) newScalar(kind ScalarExprKind, pos int) *ScalarExpr {
	node := p.scalarState().nodes.one()
	*node = ScalarExpr{Kind: kind, Pos: pos}
	return node
}

func (p *Parser) newScalarPredicate(pred *Expr, pos int) *ScalarExpr {
	node := p.newScalar(ScalarPredicate, pos)
	arms := p.scalarState().whenRuns.allocDirty(1)
	arms[0] = ScalarWhen{Predicate: pred, Pos: pos}
	node.Whens = arms
	return node
}

// parseScalarExists parses EXISTS (subquery) as a boolean scalar: TRUE when
// the subquery yields a row, otherwise FALSE (never NULL). It is a
// ScalarSubquery whose holder is the ExprExists predicate.
func (p *Parser) parseScalarExists(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	p.advance() // EXISTS
	openPos := p.tok.pos
	p.advance() // '('
	if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) {
		return nil, p.errHere("expected SELECT after EXISTS (")
	}
	if ctx == scalarUpdate || ctx == scalarJoin {
		return nil, newFeatureNotSupportedError(p.lx.src, pos,
			"EXISTS (SELECT ...) is not supported in "+ctx.clause())
	}
	var sub *SelectStmt
	var err error
	if ctx == scalarSelect || p.inSelectList {
		sub, err = p.parseDeferredSelectScalarSubquery(openPos, true)
	} else {
		sub, err = p.parsePredicateSubquery(true)
	}
	if err != nil {
		return nil, err
	}
	node := p.newScalarSubquery(sub, pos)
	node.Whens[0].Predicate.Kind = ExprExists
	return node, nil
}

// IsExists reports whether a ScalarSubquery node is EXISTS (subquery).
func (e *ScalarExpr) IsExists() bool {
	return e != nil && e.Kind == ScalarSubquery && len(e.Whens) != 0 &&
		e.Whens[0].Predicate != nil && e.Whens[0].Predicate.Kind == ExprExists
}

func (p *Parser) newScalarSubquery(sub *SelectStmt, pos int) *ScalarExpr {
	node := p.newScalar(ScalarSubquery, pos)
	holder := p.exprs.one()
	*holder = Expr{Kind: ExprConstant, Column: -1, Subquery: sub, Pos: pos}
	arms := p.scalarState().whenRuns.allocDirty(1)
	arms[0] = ScalarWhen{Predicate: holder, Pos: pos}
	node.Whens = arms
	return node
}

func (p *Parser) inSelectTruth() bool {
	return p.scalar != nil && p.scalar.selectTruth != 0
}

func (p *Parser) atBooleanTruthTerminator() bool {
	return (p.inCaseTruth() && caseTruthTerminator(p.tok)) ||
		(p.inSelectTruth() && selectTruthTerminator(p.tok))
}

func (p *Parser) booleanContinues() bool {
	switch p.tok.kind {
	case tokEq, tokNe, tokLt, tokLe, tokGt, tokGe, tokContains, tokOverlaps, tokTSMatch, tokParam, tokJSONAnyKey, tokJSONAllKeys,
		tokRegexMatch, tokRegexIMatch, tokRegexNotMatch, tokRegexNotIMatch:
		return true
	case tokIdent:
		switch p.tok.kw {
		case kwAnd, kwOr, kwIs, kwIn, kwBetween, kwNot, kwLike, kwIlike, kwSimilar:
			// PostgreSQL allows these keywords as BareColLabel when they end a
			// SELECT item (e.g. `SELECT 1 and`). They continue a boolean
			// expression only when followed by another expression token rather
			// than a SELECT-item or clause boundary.
			peek := p.lx
			next := peek.next()
			return !selectAliasFollows(next)
		}
	}
	return false
}

func selectAliasFollows(tok token) bool {
	switch tok.kind {
	case tokEOF, tokSemicolon, tokComma, tokRParen:
		return true
	case tokIdent:
		switch tok.kw {
		case kwFrom, kwWhere, kwGroup, kwHaving, kwOrder, kwLimit, kwOffset,
			kwUnion, kwIntersect, kwExcept, kwWindow, kwReturning, kwInto:
			return true
		}
	}
	return false
}

func selectTruthTerminator(tok token) bool {
	switch tok.kind {
	case tokEOF, tokSemicolon, tokComma, tokRParen, tokQuotedIdent:
		return true
	case tokIdent:
		switch tok.kw {
		case kwIs, kwNot, kwIn, kwBetween, kwLike, kwIlike, kwSimilar:
			return false
		default:
			return true
		}
	default:
		return false
	}
}

func (p *Parser) parseSelectPredicate() (*ScalarExpr, error) {
	pos := p.tok.pos
	state := p.scalarState()
	state.selectTruth++
	pred, err := p.parseExpr(ctxWhere)
	state.selectTruth--
	if err != nil {
		return nil, err
	}
	return p.newScalarPredicate(pred, pos), nil
}

func (p *Parser) continueSelectPredicate(
	leftCol ResultColumn,
	leftScalar *ScalarExpr,
) (*ScalarExpr, error) {
	pos := leftCol.Pos
	if leftScalar != nil {
		pos = leftScalar.Pos
	}
	state := p.scalarState()
	state.selectTruth++

	var first *Expr
	var err error
	if p.atKeyword(kwAnd) || p.atKeyword(kwOr) {
		if leftScalar != nil && leftScalar.Kind == ScalarPredicate && leftScalar.Predicate() != nil {
			first = leftScalar.Predicate()
		} else if leftScalar != nil && leftScalar.Kind == ScalarLiteral && leftScalar.Value.Kind == OperandBool {
			node := p.exprs.one()
			*node = Expr{Kind: ExprConstant, Column: -1, Value: leftScalar.Value, Pos: pos}
			first = node
		} else {
			if leftScalar == nil {
				leftScalar = p.scalarFromColumn(leftCol)
			}
			node := p.exprs.one()
			*node = Expr{Kind: ExprScalarTruth, Column: -1, ScalarLeft: leftScalar, Pos: pos}
			first = node
		}
	} else if leftScalar == nil {
		first, err = p.parseLeafTail(ctxWhere, leftCol.Agg, leftCol.Path, pos)
	} else {
		first, err = p.parseScalarCondition(ctxWhere, leftScalar, pos)
	}
	if err != nil {
		state.selectTruth--
		return nil, err
	}
	pred, err := p.finishParenBoolExpr(ctxWhere, first)
	state.selectTruth--
	if err != nil {
		return nil, err
	}
	if pred.Kind == ExprScalarTruth && !pred.Negated && pred.ScalarLeft.Kind == ScalarFunc {
		return pred.ScalarLeft, nil // an operator that is spelled as its function
	}
	return p.newScalarPredicate(pred, pos), nil
}

func scalarStarts(tok token) bool {
	switch tok.kind {
	case tokNumber, tokString, tokParam, tokLParen, tokPlus, tokMinus:
		return true
	case tokIdent:
		if _, ok := conditionalScalarOp(tok); ok {
			return true
		}
		if _, ok := builtinScalarFuncName(tok); ok {
			return true
		}
		return tok.kw == kwTrue || tok.kw == kwFalse || tok.kw == kwNull ||
			tok.kw == kwCase || tok.kw == kwCast || tokenTextEqual(tok, "ARRAY")
	default:
		return false
	}
}

// scalarTypedStringHead is deliberately a fixed classifier. PostgreSQL also
// allows catalog-resolved type names, but probing every identifier would tax
// ordinary path parsing and could scan attacker-sized tokens more than once.
// Known unsupported built-ins are consumed only to return an explicit 0A000
// when they actually precede a string.
func scalarTypedStringHead(tok token) (ScalarCastTarget, bool, bool) {
	if tok.kind == tokQuotedIdent && !tok.esc {
		switch tok.text {
		case "int2", "int4", "int8":
			return ScalarCastNumeric, true, true
		case "text":
			return ScalarCastText, true, true
		case "bool":
			return ScalarCastBoolean, true, true
		case "boolean":
			// PostgreSQL's BOOLEAN keyword maps to pg_catalog.bool, but a
			// quoted name is a catalog lookup and no type named boolean exists.
			return 0, false, true
		default:
			return 0, false, false
		}
	}
	if tok.kind != tokIdent {
		return 0, false, false
	}
	switch len(tok.text) {
	case 3:
		if equalFoldASCII(tok.text, "int") {
			return ScalarCastNumeric, true, true
		}
	case 4:
		switch {
		case equalFoldASCII(tok.text, "text"), equalFoldASCII(tok.text, "date"):
			return ScalarCastText, true, true
		case equalFoldASCII(tok.text, "bool"):
			return ScalarCastBoolean, true, true
		case equalFoldASCII(tok.text, "int2"), equalFoldASCII(tok.text, "int4"), equalFoldASCII(tok.text, "int8"):
			return ScalarCastNumeric, true, true
		case equalFoldASCII(tok.text, "json"), equalFoldASCII(tok.text, "char"):
			return 0, false, true
		}
	case 5:
		if equalFoldASCII(tok.text, "jsonb") {
			return 0, false, true
		}
	case 6:
		if equalFoldASCII(tok.text, "bigint") {
			return ScalarCastNumeric, true, true
		}
	case 7:
		switch {
		case equalFoldASCII(tok.text, "boolean"):
			return ScalarCastBoolean, true, true
		case equalFoldASCII(tok.text, "integer"):
			return ScalarCastNumeric, true, true
		case equalFoldASCII(tok.text, "numeric"), equalFoldASCII(tok.text, "decimal"), equalFoldASCII(tok.text, "varchar"):
			return 0, false, true
		}
	case 8:
		switch {
		case equalFoldASCII(tok.text, "interval"):
			return ScalarCastText, true, true
		case equalFoldASCII(tok.text, "smallint"):
			return ScalarCastNumeric, true, true
		}
	case 9:
		switch {
		case equalFoldASCII(tok.text, "timestamp"):
			return ScalarCastText, true, true
		case equalFoldASCII(tok.text, "character"):
			return 0, false, true
		}
	case 10:
		if equalFoldASCII(tok.text, "pg_catalog") {
			return 0, false, true
		}
	case 11:
		if equalFoldASCII(tok.text, "timestamptz") {
			return ScalarCastText, true, true
		}
	}
	return 0, false, false
}

// rejectUnsupportedTypedStringSuffix catches PostgreSQL typed-constant forms
// that begin with one of the fixed heads above but are outside the bounded
// grammar. The checks inspect a fixed-size suffix and run only after such a
// head, so an ordinary identifier/path never pays for speculative tokenization.
func (p *Parser) rejectUnsupportedTypedStringSuffix(head token) error {
	switch p.tok.kind {
	case tokLParen:
		return newFeatureNotSupportedError(
			p.lx.src, head.pos,
			"PostgreSQL typed-string constants with type modifiers are not supported; use unmodified BOOL, BOOLEAN, or TEXT",
		)
	case tokLBracket:
		// A field named bool may legitimately be subscripted. Refuse only the
		// fixed empty [] type suffix when a string literal follows it; otherwise
		// the ordinary path parser retains ownership.
		end := p.lx.pos
		if end >= len(p.lx.src) || p.lx.src[end] != ']' {
			return nil
		}
		end++
		limit := len(p.lx.src)
		if limit-end > 64 {
			limit = end + 64
		}
		for end < limit {
			switch p.lx.src[end] {
			case ' ', '\t', '\n', '\r', '\v', '\f':
				end++
			default:
				goto arraySuffix
			}
		}
	arraySuffix:
		if end == limit && end < len(p.lx.src) {
			return nil
		}
		if end < len(p.lx.src) && (p.lx.src[end] == '\'' ||
			(end+1 < len(p.lx.src) && (p.lx.src[end] == 'e' || p.lx.src[end] == 'E') &&
				p.lx.src[end+1] == '\'')) {
			return newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"PostgreSQL array typed-string constants are not supported; use scalar BOOL, BOOLEAN, or TEXT",
			)
		}
		return nil
	case tokIdent:
		end := p.lx.pos
		if equalFoldASCII(p.tok.text, "e") && end < len(p.lx.src) && p.lx.src[end] == '\'' {
			return newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"escape-string typed constants are not supported; use a standard quoted BOOL, BOOLEAN, or TEXT constant",
			)
		}
		if equalFoldASCII(p.tok.text, "u") && end+1 < len(p.lx.src) &&
			p.lx.src[end] == '&' && p.lx.src[end+1] == '\'' {
			return newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"Unicode-escape typed constants are not supported; use a standard quoted BOOL, BOOLEAN, or TEXT constant",
			)
		}
	}
	return nil
}

func isPGCatalogTypedStringPath(head token, path *PathExpr) bool {
	if head.kind != tokIdent || !equalFoldASCII(head.text, "pg_catalog") ||
		path == nil || len(path.Segments) != 2 {
		return false
	}
	target := path.Segments[1]
	if target.IsIndex {
		return false
	}
	return equalFoldASCII(target.Key, "bool") ||
		equalFoldASCII(target.Key, "boolean") ||
		equalFoldASCII(target.Key, "text")
}

func (p *Parser) rejectQualifiedTypedStringPath(head token, path *PathExpr) error {
	if !isPGCatalogTypedStringPath(head, path) {
		return nil
	}
	if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
		return err
	}
	if p.tok.kind != tokString {
		return nil
	}
	return newFeatureNotSupportedError(
		p.lx.src, head.pos,
		"qualified PostgreSQL typed-string constants are not supported; use unqualified BOOL, BOOLEAN, or TEXT",
	)
}

// consumeTypedHeadTimestampQualifier consumes an optional "WITH TIME ZONE" or
// "WITHOUT TIME ZONE" qualifier between a TIMESTAMP typed-constant head and its
// string literal, updating head.text to "timestamptz" when WITH TIME ZONE was
// specified so typedStringOperand and newTypedStringCast record
// ScalarCastHintTimestamptz.
func (p *Parser) consumeTypedHeadTimestampQualifier(head *token) {
	if head == nil || head.kind != tokIdent || !equalFoldASCII(head.text, "timestamp") {
		return
	}
	if p.tok.kind != tokIdent || !(equalFoldASCII(p.tok.text, "with") || equalFoldASCII(p.tok.text, "without")) {
		return
	}
	withTZ := equalFoldASCII(p.tok.text, "with")
	peek := p.lx
	t := peek.next()
	if t.kind != tokIdent || !equalFoldASCII(t.text, "time") {
		return
	}
	z := peek.next()
	if z.kind != tokIdent || !equalFoldASCII(z.text, "zone") {
		return
	}
	if peek.next().kind != tokString {
		return
	}
	p.advance()
	p.advance()
	p.advance()
	if withTZ {
		head.text = "timestamptz"
	}
}

// parseTypedStringAfterHead consumes the string token after an already
// consumed type head. Each token is lexed once, so large literals retain the
// parser's bounded cancellation behavior.
func (p *Parser) parseTypedStringAfterHead(
	head token, target ScalarCastTarget, supported bool,
) (
	Operand, error,
) {
	if p.tok.kind != tokString {
		if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
			return Operand{}, err
		}
		return Operand{}, p.errHere("expected a string after the PostgreSQL type name")
	}
	value, err := p.typedStringOperand(head, p.tok, target, supported)
	if err != nil {
		return Operand{}, err
	}
	p.advance()
	return value, nil
}

func (p *Parser) typedStringOperand(
	head, literal token, target ScalarCastTarget, supported bool,
) (Operand, error) {
	if !supported {
		return Operand{}, newFeatureNotSupportedError(
			p.lx.src, head.pos,
			"this PostgreSQL typed-string constant is not supported",
		)
	}
	if target == ScalarCastNumeric {
		return p.integerConstant(head, literal)
	}
	literalPos := literal.pos
	text := p.internToken(literal)
	if target == ScalarCastText {
		switch scalarCastHintOf(head.text) {
		case ScalarCastHintTimestamptz:
			if canonical, ok := CanonicalizeTimestamptzUTC(text); ok {
				text = canonical
			}
		case ScalarCastHintTimestamp:
			if canonical, ok := CanonicalizeTimestampNoTZ(text); ok {
				text = canonical
			}
		}
		return Operand{Kind: OperandString, Text: text, Pos: literalPos}, nil
	}
	value, ok := pginput.Boolean(text)
	if !ok {
		return Operand{}, newInvalidTextRepresentationError(
			p.lx.src, literalPos, "boolean",
			"invalid input syntax for type boolean",
		)
	}
	return Operand{Kind: OperandBool, Bool: value, Pos: literalPos}, nil
}

func scalarContinues(tok token) bool {
	switch tok.kind {
	case tokPlus, tokMinus, tokStar, tokSlash, tokPercent, tokConcat, tokDoubleColon, tokJSONText,
		tokVecCosineDist, tokVecL2Dist, tokVecInnerProduct, tokLBracket:
		return true
	case tokNumber:
		// The legacy lexer keeps a directly adjacent negative sign in a JSON
		// number token. After a completed left operand, "a-1" is therefore
		// subtraction; the parser peels the sign without changing literal
		// handling in the many non-expression clauses that accept -1.
		return len(tok.text) > 1 && tok.text[0] == '-'
	default:
		return false
	}
}

func (p *Parser) scalarFromColumn(col ResultColumn) *ScalarExpr {
	if col.Agg != AggNone {
		return p.newAggregateCall(col.Agg, col.Pos, col.Path, nil, col.AggDistinct, col.AggSeparator, col.AggOrder, col.AggFilter)
	}
	node := p.newScalar(ScalarPath, col.Pos)
	node.Path = col.Path
	return node
}

// newAggregateCall builds the scalar form of one aggregate call, the shape
// PostgreSQL plans as an Agg over a projection of its inputs. A plain-path
// argument stays in Path; any other argument expression is Left and is
// evaluated per input row before the reduction. FILTER is Right, wrapped as a
// predicate node. Walkers that descend Left and Right therefore see every
// input reference of the call.
func (p *Parser) newAggregateCall(
	agg AggKind,
	pos int,
	path *PathExpr,
	arg *ScalarExpr,
	distinct bool,
	sep string,
	order []WindowOrderTerm,
	filter *Expr,
) *ScalarExpr {
	node := p.newScalar(ScalarAggregate, pos)
	node.Agg, node.Path, node.Left = agg, path, arg
	node.TypedConstant = distinct
	if sep != "" {
		node.Value = Operand{Kind: OperandString, Text: sep, Pos: pos}
	}
	if len(order) > 0 {
		node.Whens = p.encodeAggOrderWhens(order)
	}
	if filter != nil {
		node.Right = p.newScalarPredicate(filter, filter.Pos)
	}
	return node
}

// parseAggregateFilter parses an optional FILTER (WHERE ...) clause after an
// aggregate call's argument list.
func (p *Parser) parseAggregateFilter() (*Expr, error) {
	if !tokenTextEqual(p.tok, "FILTER") {
		return nil, nil
	}
	p.advance() // FILTER
	if err := p.expect(tokLParen, "'(' after FILTER"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwWhere, "WHERE inside FILTER (...)"); err != nil {
		return nil, err
	}
	filter, err := p.parseExpr(ctxWhere)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after FILTER (WHERE ...)"); err != nil {
		return nil, err
	}
	return filter, nil
}

func (p *Parser) encodeAggOrderWhens(order []WindowOrderTerm) []ScalarWhen {
	if len(order) == 0 {
		return nil
	}
	whens := p.scalarState().whenRuns.allocDirty(len(order))
	for i, term := range order {
		matchExpr := term.Scalar
		if matchExpr == nil && term.Path != nil {
			matchExpr = p.newScalar(ScalarPath, term.Path.Pos)
			matchExpr.Path = term.Path
		}
		var dirTag string
		switch {
		case term.Desc && term.Nulls == WindowNullsFirst:
			dirTag = "DF"
		case term.Desc && term.Nulls == WindowNullsLast:
			dirTag = "DL"
		case term.Desc:
			dirTag = "D"
		case term.Nulls == WindowNullsFirst:
			dirTag = "AF"
		case term.Nulls == WindowNullsLast:
			dirTag = "AL"
		}
		var resExpr *ScalarExpr
		if dirTag != "" {
			resExpr = p.newScalar(ScalarLiteral, term.Pos)
			resExpr.Value = Operand{Kind: OperandString, Text: dirTag, Pos: term.Pos}
		}
		whens[i] = ScalarWhen{Match: matchExpr, Result: resExpr, Pos: term.Pos}
	}
	return whens
}

func (p *Parser) parseScalarExpression(ctx scalarExprContext) (*ScalarExpr, error) {
	return p.parseScalarBinary(nil, 1, ctx)
}

func (p *Parser) continueScalarExpression(
	left *ScalarExpr,
	ctx scalarExprContext,
) (*ScalarExpr, error) {
	return p.parseScalarBinary(left, 1, ctx)
}

// parseScalarBinary is precedence climbing over the fixed SQL scalar ladder:
// concatenation, addition/subtraction, multiplication/division/modulo.
func (p *Parser) parseScalarBinary(
	left *ScalarExpr,
	minimum int,
	ctx scalarExprContext,
) (*ScalarExpr, error) {
	var err error
	if left == nil {
		left, err = p.parseScalarUnary(ctx)
	} else {
		left, err = p.parseScalarTypecasts(left, ctx)
	}
	if err != nil {
		return nil, err
	}
	for {
		if p.tok.kind == tokJSONText {
			if left.Kind != ScalarPath || left.Path == nil {
				return nil, newFeatureNotSupportedError(p.lx.src, p.tok.pos,
					"JSON ->> requires a stored JSON path; text extraction must end the accessor chain")
			}
			pos := p.tok.pos
			p.advance()
			seg, err := p.parseJSONAccessor()
			if err != nil {
				return nil, err
			}
			path := left.Path
			if len(path.Segments) >= 2 {
				for i := len(p.pending) - 1; i >= 0; i-- {
					entry := &p.pending[i]
					if entry.path == path {
						if entry.nestedPos == 0 {
							entry.nestedPos = pos + 1
						}
						break
					}
				}
			}
			segments := p.segs.allocDirty(len(path.Segments) + 1)
			copy(segments, path.Segments)
			segments[len(path.Segments)] = seg
			path.Segments, path.JSONStep = segments, false
			node := p.newScalar(ScalarCast, pos)
			node.Cast, node.Left, node.TargetPos = ScalarCastText, left, pos
			left = node
			continue
		}
		op, precedence, pos, embedded := scalarBinaryToken(p.tok)
		if precedence < minimum {
			return left, nil
		}
		if embedded {
			// Re-expose the positive numeric body as the right primary. It still
			// aliases the source only until parseOperand interns it below.
			p.tok.text = p.tok.text[1:]
			p.tok.pos++
		} else {
			p.advance()
		}
		right, parseErr := p.parseScalarBinary(nil, precedence+1, ctx)
		if parseErr != nil {
			return nil, parseErr
		}
		node := p.newScalar(ScalarBinary, pos)
		node.Op, node.Left, node.Right = op, left, right
		left = node
	}
}

func scalarBinaryToken(tok token) (ScalarOp, int, int, bool) {
	switch tok.kind {
	case tokConcat:
		return ScalarConcat, 1, tok.pos, false
	case tokVecCosineDist:
		return ScalarVecCosineDist, 1, tok.pos, false
	case tokVecL2Dist:
		return ScalarVecL2Dist, 1, tok.pos, false
	case tokVecInnerProduct:
		return ScalarVecInnerProduct, 1, tok.pos, false
	case tokPlus:
		return ScalarAdd, 2, tok.pos, false
	case tokMinus:
		return ScalarSubtract, 2, tok.pos, false
	case tokStar:
		return ScalarMultiply, 3, tok.pos, false
	case tokSlash:
		return ScalarDivide, 3, tok.pos, false
	case tokPercent:
		return ScalarModulo, 3, tok.pos, false
	case tokNumber:
		if len(tok.text) > 1 && tok.text[0] == '-' {
			return ScalarSubtract, 2, tok.pos, true
		}
	}
	return 0, 0, tok.pos, false
}

func (p *Parser) parseScalarUnary(ctx scalarExprContext) (*ScalarExpr, error) {
	state := p.scalarState()
	if state.depth >= maxExprDepth {
		return nil, p.errHere("a scalar expression may nest at most 64 levels")
	}
	state.depth++
	defer func() { state.depth-- }()
	if p.tok.kind != tokPlus && p.tok.kind != tokMinus {
		left, err := p.parseScalarPrimary(ctx)
		if err != nil {
			return nil, err
		}
		return p.parseScalarTypecasts(left, ctx)
	}
	pos, op := p.tok.pos, ScalarPositive
	if p.tok.kind == tokMinus {
		op = ScalarNegative
	}
	p.advance()
	child, err := p.parseScalarUnary(ctx)
	if err != nil {
		return nil, err
	}
	node := p.newScalar(ScalarUnary, pos)
	node.Op, node.Left = op, child
	return node, nil
}

// parseScalarTypecasts implements PostgreSQL's highest-precedence TYPECAST
// production. PostgreSQL 18.6 gram.y places TYPECAST above UMINUS and defines
// it as `a_expr TYPECAST Typename`, so casts chain left-to-right and bind before
// unary signs and every arithmetic operator. Keeping the wrappers in the
// parser-owned scalar arena adds no per-parse or execution allocation.
func (p *Parser) parseScalarTypecasts(left *ScalarExpr, ctx scalarExprContext) (*ScalarExpr, error) {
	for depth := 0; p.tok.kind == tokDoubleColon || p.tok.kind == tokLBracket; depth++ {
		if depth >= maxExprDepth {
			return nil, p.errHere("a scalar expression may nest at most 64 levels")
		}
		if p.tok.kind == tokLBracket {
			bracketPos := p.tok.pos
			p.advance() // '['
			idxExpr, err := p.parseScalarExpression(ctx)
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRBracket, "']' after array subscript"); err != nil {
				return nil, err
			}
			node := p.newScalar(ScalarBinary, bracketPos)
			node.Op, node.Left, node.Right = ScalarSubscript, left, idxExpr
			left = node
			continue
		}
		pos := p.tok.pos
		p.advance()
		targetPos := p.tok.pos
		// "char" is PostgreSQL's one-byte internal type; pg_dump always quotes
		// it (setweight(..., 'A'::"char")). It is the only quoted target.
		if p.tok.kind != tokIdent && !(p.tok.kind == tokQuotedIdent && p.tok.text == "char") {
			return nil, newFeatureNotSupportedError(
				p.lx.src, targetPos,
				":: requires one supported unquoted target: TEXT, BOOLEAN, NUMERIC, DECIMAL, or JSON",
			)
		}
		if equalFoldASCII(p.tok.text, "pg_catalog") {
			peek := p.lx
			if peek.next().kind == tokDot {
				p.advance() // pg_catalog
				p.advance() // '.'
				targetPos = p.tok.pos
				if p.tok.kind != tokIdent {
					return nil, newFeatureNotSupportedError(
						p.lx.src, targetPos,
						"::pg_catalog. requires one supported unquoted target: TEXT, BOOLEAN, NUMERIC, DECIMAL, JSON, REGCLASS, OID, or NAME",
					)
				}
			}
		} else if equalFoldASCII(p.tok.text, "public") {
			peek := p.lx
			if peek.next().kind == tokDot {
				afterDot := peek.next()
				if afterDot.kind == tokIdent && (equalFoldASCII(afterDot.text, "vector") || equalFoldASCII(afterDot.text, "sparsevec")) {
					p.advance() // public
					p.advance() // '.'
					targetPos = p.tok.pos
				}
			}
		}
		castTypeText := p.tok.text
		target, ok := scalarCastTargetOf(castTypeText)
		if !ok {
			return nil, newFeatureNotSupportedError(
				p.lx.src, targetPos,
				"cast target "+p.tok.text+" is not supported; use TEXT, BOOLEAN, NUMERIC, DECIMAL, or JSON",
			)
		}
		castHint := scalarCastHintOf(castTypeText)
		if p.advanceCastTargetName() && castHint == ScalarCastHintTimestamp {
			castHint = ScalarCastHintTimestamptz
		}
		if target == ScalarCastVector && p.tok.kind == tokLParen {
			p.advance() // '('
			if p.tok.kind != tokNumber {
				return nil, p.errHere("expected positive integer vector dimension in cast")
			}
			if _, ok := parsePositiveSparseOrVectorDim(p.tok.text); !ok {
				return nil, p.errHere("VECTOR/SPARSEVEC dimension must be a positive integer between 1 and 1000000")
			}
			p.advance()
			if err := p.expect(tokRParen, "')' after VECTOR dimension"); err != nil {
				return nil, err
			}
		}
		if p.tok.kind == tokLBracket {
			bracketPos := p.tok.pos
			p.advance() // '['
			if p.tok.kind != tokRBracket {
				return nil, newFeatureNotSupportedError(
					p.lx.src, bracketPos,
					"cast array bounds and modifiers are not supported; use [] for array casts",
				)
			}
			p.advance() // ']'
			target = ScalarCastArray
		}
		if p.tok.kind == tokLParen || p.tok.kind == tokLBracket || p.tok.kind == tokDot {
			return nil, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"cast type modifiers, multi-dimensional arrays, collations, and qualified targets are not supported",
			)
		}
		if err := p.validateTypedConstantCast(left, target, targetPos); err != nil {
			return nil, err
		}
		node := p.newScalar(ScalarCast, pos)
		node.Cast, node.Left, node.TargetPos = target, left, targetPos
		if target == ScalarCastText {
			node.CastHint = castHint
		} else if target == ScalarCastNumeric {
			node.CastHint = numericCastHintOf(castTypeText)
		}
		left = node
	}
	return left, nil
}

// validateTypedConstantCast mirrors PostgreSQL's explicit-cast graph for the
// bounded BOOL/TEXT/NUMERIC/JSON domains. CoerceViaIO admits an edge when the
// source or target is TEXT; identity edges are always valid. Every other edge
// lacks a pg_cast entry and is rejected during analysis, including inside a
// dead CASE arm. Crucially, this checks only the type graph: valid conversions
// such as TEXT 'bad'::BOOL remain lazy and are not evaluated here.
func (p *Parser) validateTypedConstantCast(
	left *ScalarExpr, target ScalarCastTarget, targetPos int,
) error {
	source, known := typedConstantCastType(left)
	if !known || source == target || source == ScalarCastText || target == ScalarCastText {
		return nil
	}
	return newCannotCoerceError(
		p.lx.src, targetPos, scalarCastTypeName(source), scalarCastTypeName(target),
	)
}

// typedConstantCastType follows a cast chain or a resolved CASE rooted in
// PostgreSQL's type 'string' production. A nested CASE is its own analysis
// scope, but its selected BOOL/TEXT domain is concrete to the expression that
// contains it. Ordinary expressions retain their existing lazy runtime
// behavior; the parser does not speculate about row values or types.
func typedConstantCastType(expr *ScalarExpr) (ScalarCastTarget, bool) {
	target, known, typed := scalarCaseExpressionResolution(expr)
	return target, known && typed
}

func scalarCastTypeName(target ScalarCastTarget) string {
	switch target {
	case ScalarCastText:
		return "text"
	case ScalarCastBoolean:
		return "boolean"
	case ScalarCastNumeric:
		return "numeric"
	case ScalarCastJSON:
		return "json"
	case ScalarCastArray:
		return "array"
	case ScalarCastVector:
		return "vector"
	default:
		return "unknown"
	}
}

func (p *Parser) parseScalarPrimary(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	if op, ok := conditionalScalarOp(p.tok); ok {
		return p.parseConditionalScalar(op, ctx)
	}
	if fnName, ok := p.resolveScalarFuncName(p.tok); ok {
		return p.parseBuiltinScalarFunc(fnName, ctx)
	}
	if p.atPGCatalogScalarFunc() {
		head := p.tok
		p.advance()
		if node, matched, err := p.tryPGCatalogScalarFunc(head, ctx); matched {
			return node, err
		}
	}
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "ARRAY") {
		head := p.tok
		p.advance()
		if p.tok.kind == tokLBracket {
			p.advance() // '['
			state := p.scalarState()
			base := len(state.whenScratch)
			if p.tok.kind != tokRBracket {
				for {
					elem, err := p.parseScalarExpression(ctx)
					if err != nil {
						state.whenScratch = state.whenScratch[:base]
						return nil, err
					}
					state.whenScratch = append(state.whenScratch, ScalarWhen{Result: elem, Pos: elem.Pos})
					if len(state.whenScratch)-base > maxClauseItems {
						state.whenScratch = state.whenScratch[:base]
						return nil, p.errfHere("an ARRAY[...] literal may hold at most %d items", maxClauseItems)
					}
					if p.tok.kind != tokComma {
						break
					}
					p.advance()
				}
			}
			if err := p.expect(tokRBracket, "']' after ARRAY[...] elements"); err != nil {
				state.whenScratch = state.whenScratch[:base]
				return nil, err
			}
			node := p.newScalar(ScalarFunc, head.pos)
			node.Value = Operand{Kind: OperandString, Text: "jsonb_build_array", Pos: head.pos}
			if n := len(state.whenScratch) - base; n > 0 {
				args := state.whenRuns.allocDirty(n)
				copy(args, state.whenScratch[base:])
				node.Whens = args
			}
			state.whenScratch = state.whenScratch[:base]
			return node, nil
		}
		path, err := p.continuePath(head, ctx == scalarSelect)
		if err != nil {
			return nil, p.normalizeUpdateScalarPrimaryError(ctx, pos, err)
		}
		node := p.newScalar(ScalarPath, path.Pos)
		node.Path = path
		return node, nil
	}
	if target, supported, known := scalarTypedStringHead(p.tok); known {
		head := p.tok
		p.advance()
		if node, matched, err := p.tryPGCatalogScalarFunc(head, ctx); matched {
			return node, err
		}
		p.consumeTypedHeadTimestampQualifier(&head)
		if p.tok.kind == tokString {
			value, err := p.parseTypedStringAfterHead(head, target, supported)
			if err != nil {
				return nil, err
			}
			return p.newTypedStringCast(head, target, value), nil
		}
		if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
			return nil, err
		}
		path, err := p.continuePath(head, ctx == scalarSelect)
		if err != nil {
			return nil, p.normalizeUpdateScalarPrimaryError(ctx, pos, err)
		}
		if err := p.rejectQualifiedTypedStringPath(head, path); err != nil {
			return nil, err
		}
		node := p.newScalar(ScalarPath, path.Pos)
		node.Path = path
		return node, nil
	}
	if p.atKeyword(kwExists) {
		if peek := p.lx; peek.next().kind == tokLParen {
			return p.parseScalarExists(ctx)
		}
	}
	switch {
	case p.tok.kind == tokLParen:
		openPos := p.tok.pos
		p.advance()
		if p.atKeyword(kwSelect) || p.atKeyword(kwWith) {
			if ctx == scalarUpdate {
				if _, err := p.parsePredicateSubquery(false); err != nil {
					return nil, err
				}
				return nil, newFeatureNotSupportedError(
					p.lx.src, openPos,
					"scalar subqueries are not supported in UPDATE SET; compute the value before the mutation",
				)
			}
			if ctx == scalarSelect || p.inSelectList {
				sub, err := p.parseDeferredSelectScalarSubquery(openPos, false)
				if err != nil {
					return nil, err
				}
				return p.newScalarSubquery(sub, openPos), nil
			}
			sub, err := p.parsePredicateSubquery(false)
			if err != nil {
				return nil, err
			}
			if err := p.validateScalarSubqueryColumns(sub, openPos); err != nil {
				return nil, err
			}
			return p.newScalarSubquery(sub, openPos), nil
		}
		if ctx == scalarUpdate && scalarQueryExpressionStarts(p.tok) {
			return nil, newFeatureNotSupportedError(
				p.lx.src, openPos,
				"scalar subqueries are not supported in UPDATE SET; compute the value before the mutation",
			)
		}
		if (ctx == scalarSelect || ctx == scalarOrder) && p.atKeyword(kwNot) {
			expr, err := p.parseSelectPredicate()
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRParen, "')' after scalar expression"); err != nil {
				return nil, err
			}
			return expr, nil
		}
		expr, err := p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
		if (ctx == scalarSelect || ctx == scalarOrder) && p.booleanContinues() {
			if expr.Kind == ScalarPath && expr.Path != nil {
				expr, err = p.continueSelectPredicate(ResultColumn{Path: expr.Path, Pos: expr.Pos}, nil)
			} else {
				expr, err = p.continueSelectPredicate(ResultColumn{Pos: expr.Pos}, expr)
			}
			if err != nil {
				return nil, err
			}
		}
		if err := p.expect(tokRParen, "')' after scalar expression"); err != nil {
			return nil, err
		}
		return expr, nil
	case p.atKeyword(kwNull):
		p.advance()
		return p.newScalar(ScalarNull, pos), nil
	case p.atKeyword(kwCase):
		return p.parseScalarCase(ctx)
	case p.atKeyword(kwCast):
		return p.parseScalarCast(ctx)
	case p.tok.kind == tokNumber, p.tok.kind == tokString,
		p.tok.kind == tokParam, p.atKeyword(kwTrue), p.atKeyword(kwFalse):
		value, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		node := p.newScalar(ScalarLiteral, pos)
		node.Value = value
		return node, nil
	}

	if node, head, state, err := p.tryScore(ctx); err != nil || state != scoreNothing {
		if err != nil {
			return nil, err
		}
		if state == scoreCall {
			return node, nil
		}
		path, err := p.continuePath(head, false)
		if err != nil {
			return nil, p.normalizeUpdateScalarPrimaryError(ctx, pos, err)
		}
		node := p.newScalar(ScalarPath, path.Pos)
		node.Path = path
		return node, nil
	}
	switch agg, head, state := p.tryAggregate(); state {
	case aggCall:
		if ctx == scalarWhere || ctx == scalarJoin || ctx == scalarUpdate {
			return nil, newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"an aggregate is not allowed in "+ctx.clause()+" because the expression is evaluated once per input row",
			)
		}
		path, argScalar, distinctPos, aggSep, aggOrder, err := p.parseAggregateArgsAllowDistinct(agg)
		if err != nil {
			return nil, err
		}
		filter, err := p.parseAggregateFilter()
		if err != nil {
			return nil, err
		}
		node := p.newAggregateCall(agg, head.pos, path, argScalar, distinctPos >= 0, aggSep, aggOrder, filter)
		return node, nil
	case aggHeadOnly:
		path, err := p.continuePath(head, false)
		if err != nil {
			return nil, p.normalizeUpdateScalarPrimaryError(ctx, pos, err)
		}
		node := p.newScalar(ScalarPath, path.Pos)
		node.Path = path
		return node, nil
	default:
		path, err := p.parsePath(false)
		if err != nil {
			return nil, p.normalizeUpdateScalarPrimaryError(ctx, pos, err)
		}
		node := p.newScalar(ScalarPath, path.Pos)
		node.Path = path
		return node, nil
	}
}

func scalarQueryExpressionStarts(tok token) bool {
	return tok.kind == tokIdent && (tok.kw == kwSelect || tok.kw == kwWith ||
		tok.kw == kwValues || tok.kw == kwTable)
}

func (p *Parser) normalizeUpdateScalarPrimaryError(
	ctx scalarExprContext,
	pos int,
	err error,
) error {
	if ctx != scalarUpdate {
		return err
	}
	parse, ok := err.(*ParseError)
	if !ok || !strings.Contains(parse.Msg, "is not a supported function") {
		return err
	}
	return newFeatureNotSupportedError(p.lx.src, pos, parse.Msg)
}

// normalizeUpdateScalarError preserves ordinary syntax failures while turning
// a syntactically valid scalar-function call into the typed unsupported class
// used by protocol adapters. Function calls are diagnosed by parsePath after
// consuming their complete name, including calls nested inside CASE truth
// predicates where the scalar context is intentionally translated to WHERE.
func (p *Parser) normalizeUpdateScalarError(err error) error {
	parse, ok := err.(*ParseError)
	if !ok || !strings.Contains(parse.Msg, "is not a supported function") {
		return err
	}
	return newFeatureNotSupportedError(p.lx.src, parse.Pos, parse.Msg)
}

// validateUpdateScalarExpression enforces the bounded per-row UPDATE stage
// after parsing. Direct aggregate nodes are rejected while parsing; this walk
// also catches predicate subqueries retained inside searched CASE expressions.
func (p *Parser) validateUpdateScalarExpression(expr *ScalarExpr) error {
	if expr == nil {
		return nil
	}
	if expr.Kind == ScalarAggregate {
		return newFeatureNotSupportedError(
			p.lx.src, expr.Pos,
			"an aggregate is not allowed in UPDATE SET because the expression is evaluated once per input row",
		)
	}
	if err := p.validateUpdateScalarExpression(expr.Left); err != nil {
		return err
	}
	if err := p.validateUpdateScalarExpression(expr.Right); err != nil {
		return err
	}
	for i := range expr.Whens {
		if err := p.validateUpdatePredicateExpression(expr.Whens[i].Predicate); err != nil {
			return err
		}
		if err := p.validateUpdateScalarExpression(expr.Whens[i].Match); err != nil {
			return err
		}
		if err := p.validateUpdateScalarExpression(expr.Whens[i].Result); err != nil {
			return err
		}
	}
	return p.validateUpdateScalarExpression(expr.Else)
}

func (p *Parser) validateUpdatePredicateExpression(expr *Expr) error {
	if expr == nil {
		return nil
	}
	if expr.Subquery != nil {
		return newFeatureNotSupportedError(
			p.lx.src, expr.Pos,
			"subqueries are not supported in UPDATE SET expressions; compute the value before the mutation",
		)
	}
	if expr.Agg != AggNone {
		return newFeatureNotSupportedError(
			p.lx.src, expr.Pos,
			"an aggregate is not allowed in UPDATE SET because the expression is evaluated once per input row",
		)
	}
	if err := p.validateUpdateScalarExpression(expr.ScalarLeft); err != nil {
		return err
	}
	if err := p.validateUpdateScalarExpression(expr.ScalarRight); err != nil {
		return err
	}
	for _, child := range expr.Kids {
		if err := p.validateUpdatePredicateExpression(child); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) parseScalarCast(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	p.advance() // CAST
	if err := p.expect(tokLParen, "'(' after CAST"); err != nil {
		return nil, err
	}
	child, err := p.parseScalarExpression(ctx)
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwAs, "AS in CAST"); err != nil {
		return nil, err
	}
	targetPos := p.tok.pos
	if p.tok.kind != tokIdent {
		return nil, newFeatureNotSupportedError(
			p.lx.src, targetPos,
			"CAST requires one supported unquoted target: TEXT, BOOLEAN, NUMERIC, DECIMAL, or JSON",
		)
	}
	if equalFoldASCII(p.tok.text, "pg_catalog") {
		peek := p.lx
		if peek.next().kind == tokDot {
			p.advance() // pg_catalog
			p.advance() // '.'
			targetPos = p.tok.pos
			if p.tok.kind != tokIdent {
				return nil, newFeatureNotSupportedError(
					p.lx.src, targetPos,
					"CAST requires one supported unquoted target after pg_catalog.",
				)
			}
		}
	}
	castTypeText := p.tok.text
	target, ok := scalarCastTargetOf(castTypeText)
	if !ok {
		return nil, newFeatureNotSupportedError(
			p.lx.src, targetPos,
			"CAST target "+p.tok.text+" is not supported; use TEXT, BOOLEAN, NUMERIC, DECIMAL, or JSON",
		)
	}
	castHint := scalarCastHintOf(castTypeText)
	if p.advanceCastTargetName() && castHint == ScalarCastHintTimestamp {
		castHint = ScalarCastHintTimestamptz
	}
	if target == ScalarCastVector && p.tok.kind == tokLParen {
		p.advance()
		if p.tok.kind != tokNumber {
			return nil, p.errHere("expected positive integer vector dimension in CAST")
		}
		if _, ok := parsePositiveSparseOrVectorDim(p.tok.text); !ok {
			return nil, p.errHere("VECTOR/SPARSEVEC dimension must be a positive integer between 1 and 1000000")
		}
		p.advance()
		if err := p.expect(tokRParen, "')' after VECTOR dimension"); err != nil {
			return nil, err
		}
	}
	if p.tok.kind == tokLBracket {
		bracketPos := p.tok.pos
		p.advance()
		if p.tok.kind != tokRBracket {
			return nil, newFeatureNotSupportedError(
				p.lx.src, bracketPos,
				"CAST array bounds and modifiers are not supported; use [] for array casts",
			)
		}
		p.advance()
		target = ScalarCastArray
	}
	if p.tok.kind != tokRParen {
		return nil, newFeatureNotSupportedError(
			p.lx.src, p.tok.pos,
			"CAST type modifiers, multi-dimensional arrays, collations, and multi-word targets are not supported",
		)
	}
	p.advance()
	if err := p.validateTypedConstantCast(child, target, targetPos); err != nil {
		return nil, err
	}
	node := p.newScalar(ScalarCast, pos)
	node.Cast, node.Left, node.TargetPos = target, child, targetPos
	if target == ScalarCastText {
		node.CastHint = castHint
	} else if target == ScalarCastNumeric {
		node.CastHint = numericCastHintOf(castTypeText)
	}
	return node, nil
}

// advanceCastTargetName consumes a recognized cast target name, including the
// SQL-standard multi-word spellings pg_dump emits: DOUBLE PRECISION,
// CHARACTER VARYING, and TIME/TIMESTAMP WITH[OUT] TIME ZONE. It reports true
// when "WITH TIME ZONE" was consumed so TIMESTAMP WITH TIME ZONE acquires
// ScalarCastHintTimestamptz.
func (p *Parser) advanceCastTargetName() bool {
	first := p.tok.text
	p.advance()
	next := func(word string) bool {
		if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, word) {
			p.advance()
			return true
		}
		return false
	}
	switch {
	case equalFoldASCII(first, "double"):
		next("precision")
	case equalFoldASCII(first, "character"):
		next("varying")
	case equalFoldASCII(first, "time"), equalFoldASCII(first, "timestamp"):
		if p.tok.kind != tokIdent || !(equalFoldASCII(p.tok.text, "with") || equalFoldASCII(p.tok.text, "without")) {
			return false
		}
		withTZ := equalFoldASCII(p.tok.text, "with")
		// Commit only when the full "WITH[OUT] TIME ZONE" tail is present, so
		// a following WITH that belongs to the statement is left alone.
		peek := p.lx
		if t := peek.next(); t.kind != tokIdent || !equalFoldASCII(t.text, "time") {
			return false
		}
		if z := peek.next(); z.kind != tokIdent || !equalFoldASCII(z.text, "zone") {
			return false
		}
		p.advance()
		p.advance()
		p.advance()
		return withTZ
	}
	return false
}

func scalarCastTargetOf(text string) (ScalarCastTarget, bool) {
	switch {
	case equalFoldASCII(text, "text"),
		equalFoldASCII(text, "varchar"),
		equalFoldASCII(text, "char"),
		equalFoldASCII(text, "character"),
		equalFoldASCII(text, "bpchar"),
		equalFoldASCII(text, "name"),
		equalFoldASCII(text, "regclass"),
		equalFoldASCII(text, "uuid"),
		equalFoldASCII(text, "date"),
		equalFoldASCII(text, "time"),
		equalFoldASCII(text, "timestamp"),
		equalFoldASCII(text, "timestamptz"),
		equalFoldASCII(text, "interval"),
		equalFoldASCII(text, "daterange"),
		equalFoldASCII(text, "tsvector"),
		equalFoldASCII(text, "tsquery"),
		equalFoldASCII(text, "regconfig"):
		return ScalarCastText, true
	case equalFoldASCII(text, "boolean"), equalFoldASCII(text, "bool"):
		return ScalarCastBoolean, true
	case equalFoldASCII(text, "numeric"),
		equalFoldASCII(text, "decimal"),
		equalFoldASCII(text, "oid"),
		equalFoldASCII(text, "int"),
		equalFoldASCII(text, "int2"),
		equalFoldASCII(text, "int4"),
		equalFoldASCII(text, "int8"),
		equalFoldASCII(text, "integer"),
		equalFoldASCII(text, "bigint"),
		equalFoldASCII(text, "smallint"),
		equalFoldASCII(text, "float"),
		equalFoldASCII(text, "float4"),
		equalFoldASCII(text, "float8"),
		equalFoldASCII(text, "real"),
		equalFoldASCII(text, "double"):
		return ScalarCastNumeric, true
	case equalFoldASCII(text, "json"), equalFoldASCII(text, "jsonb"):
		return ScalarCastJSON, true
	case equalFoldASCII(text, "vector"), equalFoldASCII(text, "sparsevec"):
		return ScalarCastVector, true
	default:
		return 0, false
	}
}

func (p *Parser) newTypedStringCast(head token, target ScalarCastTarget, value Operand) *ScalarExpr {
	literal := p.newScalar(ScalarLiteral, value.Pos)
	literal.Value = value
	node := p.newScalar(ScalarCast, value.Pos)
	node.Cast, node.Left, node.TargetPos = target, literal, head.pos
	node.TypedConstant = true
	if target == ScalarCastNumeric {
		node.CastHint = numericCastHintOf(head.text)
	}
	if target == ScalarCastText {
		node.CastHint = scalarCastHintOf(head.text)
	}
	return node
}

// numericCastHintOf names the exact numeric target of a cast spelled text:
// an integer width, a float width, or none for NUMERIC/DECIMAL. OID is an
// unsigned 32-bit type in PostgreSQL; it has no arithmetic of its own here and
// is left as NUMERIC.
func numericCastHintOf(text string) ScalarCastHint {
	switch {
	case equalFoldASCII(text, "int2"), equalFoldASCII(text, "smallint"):
		return ScalarCastHintInt2
	case equalFoldASCII(text, "int"), equalFoldASCII(text, "int4"), equalFoldASCII(text, "integer"):
		return ScalarCastHintInt4
	case equalFoldASCII(text, "int8"), equalFoldASCII(text, "bigint"):
		return ScalarCastHintInt8
	case equalFoldASCII(text, "float4"), equalFoldASCII(text, "real"):
		return ScalarCastHintFloat4
	case equalFoldASCII(text, "float"), equalFoldASCII(text, "float8"), equalFoldASCII(text, "double"):
		return ScalarCastHintFloat8
	default:
		return ScalarCastHintNone
	}
}

func scalarCastHintOf(text string) ScalarCastHint {
	switch {
	case equalFoldASCII(text, "interval"):
		return ScalarCastHintInterval
	case equalFoldASCII(text, "timestamp"):
		return ScalarCastHintTimestamp
	case equalFoldASCII(text, "timestamptz"):
		return ScalarCastHintTimestamptz
	case equalFoldASCII(text, "date"), equalFoldASCII(text, "time"), equalFoldASCII(text, "uuid"),
		equalFoldASCII(text, "regclass"), equalFoldASCII(text, "daterange"), equalFoldASCII(text, "tsvector"),
		equalFoldASCII(text, "tsquery"), equalFoldASCII(text, "regconfig"):
		return ScalarCastHintOther
	default:
		return ScalarCastHintNone
	}
}

func equalFoldASCII(left, right string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range len(left) {
		a, b := left[i], right[i]
		if a == b {
			continue
		}
		al := a | 0x20
		if al != b|0x20 || al < 'a' || al > 'z' {
			return false
		}
	}
	return true
}

func shiftScalarPositions(expr *ScalarExpr, delta int) {
	if expr == nil {
		return
	}
	expr.Pos += delta
	shiftPathPosition(expr.Path, delta)
	if expr.Kind == ScalarLiteral {
		expr.Value.Pos += delta
	}
	if expr.Kind == ScalarCast {
		expr.TargetPos += delta
	}
	shiftScalarPositions(expr.Left, delta)
	shiftScalarPositions(expr.Right, delta)
	shiftScalarPositions(expr.Else, delta)
	for i := range expr.Whens {
		expr.Whens[i].Pos += delta
		shiftExprPositions(expr.Whens[i].Predicate, delta)
		shiftScalarPositions(expr.Whens[i].Match, delta)
		shiftScalarPositions(expr.Whens[i].Result, delta)
	}
}
