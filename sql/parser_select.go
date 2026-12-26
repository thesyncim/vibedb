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

// --- SELECT list -----------------------------------------------------------

func (p *Parser) parseResultColumns() error {
	p.inSelectList = true
	err := p.parseResultColumnList()
	p.inSelectList = false
	return err
}

func (p *Parser) parseResultColumnList() error {
	for {
		col, err := p.parseResultColumn()
		if err != nil {
			return err
		}
		p.columns = append(p.columns, col)
		if len(p.columns) > maxClauseItems {
			return p.errfAt(col.Pos, "a SELECT list may hold at most %d columns", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			p.out.Columns = p.columns
			return nil
		}
		p.advance()
	}
}

// aggState reports what tryAggregate consumed; see there.
type aggState uint8

const (
	aggNothing  aggState = iota // nothing consumed
	aggHeadOnly                 // an aggregate-spelled identifier was consumed and is a path head
	aggCall                     // an aggregate call; the current token is '('
)

// tryAggregate decides whether the current token opens an aggregate call.
//
// The decision needs one token of lookahead the parser does not otherwise
// keep, so the identifier is consumed and handed back when it turns out not to
// be a call. The lookahead is what lets a document field named "count" or "sum"
// still be projected: the keyword is an aggregate only when a '(' follows it,
// and a schemaless store has no schema to forbid such a field.
func (p *Parser) tryAggregate() (AggKind, token, aggState) {
	if p.tok.kind != tokIdent {
		return AggNone, token{}, aggNothing
	}
	agg, ok := aggregateOf(p.tok.kw)
	if !ok {
		switch {
		case tokenTextEqual(p.tok, "STRING_AGG"):
			agg, ok = AggStringAgg, true
		case tokenTextEqual(p.tok, "ARRAY_AGG"):
			agg, ok = AggArrayAgg, true
		case tokenTextEqual(p.tok, "JSON_AGG"), tokenTextEqual(p.tok, "JSONB_AGG"):
			agg, ok = AggJsonAgg, true
		case tokenTextEqual(p.tok, "BOOL_AND"), tokenTextEqual(p.tok, "EVERY"):
			agg, ok = AggBoolAnd, true
		case tokenTextEqual(p.tok, "BOOL_OR"):
			agg, ok = AggBoolOr, true
		}
	}
	if !ok {
		return AggNone, token{}, aggNothing
	}
	head := p.tok
	p.advance()
	if p.tok.kind == tokLParen {
		return agg, head, aggCall
	}
	return AggNone, head, aggHeadOnly
}

const (
	scoreNothing  scoreState = iota // not a SCORE token; caller falls through
	scoreHeadOnly                   // SCORE without '(' is a path head, like count
	scoreCall                       // SCORE() full-text relevance call
)

type scoreState uint8

// tryScore decides whether the current token opens a SCORE() call, mirroring
// tryAggregate's lookahead: SCORE is a relevance function only when a '('
// follows it, so a document field named "score" still projects. The call
// itself takes no arguments; anything inside the parentheses is a positioned
// error, not a silent ignore.
func (p *Parser) tryScore(ctx scalarExprContext) (*ScalarExpr, token, scoreState, error) {
	if p.tok.kind != tokIdent || p.tok.kw != kwScore {
		return nil, token{}, scoreNothing, nil
	}
	head := p.tok
	p.advance()
	if p.tok.kind != tokLParen {
		return nil, head, scoreHeadOnly, nil
	}
	if ctx == scalarJoin || ctx == scalarUpdate {
		return nil, head, scoreCall, newFeatureNotSupportedError(
			p.lx.src, head.pos,
			"SCORE() is not allowed in "+ctx.clause()+" because it scores the driving row's ==> match",
		)
	}
	p.advance()
	if p.tok.kind != tokRParen {
		return nil, head, scoreCall, p.errfHere(
			"SCORE() takes no arguments; score one ==> query per statement and order by its relevance",
		)
	}
	p.advance()
	return p.newScalar(ScalarScore, head.pos), head, scoreCall, nil
}

func (p *Parser) parseResultColumn() (ResultColumn, error) {
	col := ResultColumn{Pos: p.tok.pos}
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "UNNEST") {
		peek := p.lx
		if peek.next().kind == tokLParen {
			return p.parseSelectUnnestColumn(col)
		}
	}
	standaloneStar := false
	if p.atKeyword(kwNot) {
		expr, err := p.parseSelectPredicate()
		if err != nil {
			return col, err
		}
		col.Scalar = expr
		alias, err := p.parseColumnAlias(true)
		if err != nil {
			return col, err
		}
		col.Alias = alias
		return col, nil
	}
	if _, _, known := scalarTypedStringHead(p.tok); known {
		return p.parseTypedHeadResultColumn(col)
	}
	if p.scalarStarts(p.tok) || p.atKeyword(kwExists) {
		expr, err := p.parseScalarExpression(scalarSelect)
		if err != nil {
			return col, err
		}
		if p.booleanContinues() {
			if expr.Kind == ScalarPath && expr.Path != nil {
				expr, err = p.continueSelectPredicate(ResultColumn{Path: expr.Path, Pos: expr.Pos}, nil)
			} else {
				expr, err = p.continueSelectPredicate(col, expr)
			}
			if err != nil {
				return col, err
			}
		}
		col.Scalar = expr
		alias, err := p.parseColumnAlias(true)
		if err != nil {
			return col, err
		}
		col.Alias = alias
		if col.Alias == "" {
			col.Alias = typedConstantOutputName(expr)
		}
		if expr.Kind == ScalarPath {
			// A BOOL/TEXT type head without a following string is an ordinary
			// path. Restore the native projection shape so fields with those
			// names pay no scalar execution sidecar.
			col.Path, col.Scalar = expr.Path, nil
		}
		return col, nil
	}
	if kind, ok := windowOnlyFunctionOf(p.tok.kw); ok {
		head := p.tok
		p.advance()
		if p.tok.kind == tokLParen {
			window, err := p.parseWindowOnlyCall(kind, head.pos)
			if err != nil {
				return col, err
			}
			col.Window = window
		} else {
			path, err := p.continuePath(head, true)
			if err != nil {
				return col, err
			}
			col.Path = path
		}
	} else {
		standaloneStar = p.tok.kind == tokStar
		// SCORE() is a scalar call, not an aggregate: a bare score stays a
		// path head (fields can be named score) while score() parses into
		// the scalar program. tryScore consumes the head either way.
		scoreNode, scoreHead, scoreState, scoreErr := p.tryScore(scalarSelect)
		if scoreErr != nil {
			return col, scoreErr
		}
		switch scoreState {
		case scoreCall:
			col.Scalar = scoreNode
		case scoreHeadOnly:
			path, err := p.continuePath(scoreHead, true)
			if err != nil {
				return col, err
			}
			col.Path = path
		default:
			switch agg, head, state := p.tryAggregate(); state {
			case aggCall:
				path, argScalar, distinctPos, aggSep, aggOrder, err := p.parseAggregateArgsAllowDistinct(agg)
				if err != nil {
					return col, err
				}
				aggFilter, err := p.parseAggregateFilter()
				if err != nil {
					return col, err
				}
				if p.atKeyword(kwOver) {
					if aggFilter != nil {
						return col, newFeatureNotSupportedError(
							p.lx.src, aggFilter.Pos,
							"FILTER on a window aggregate is not supported",
						)
					}
					if agg > AggMax || len(aggOrder) != 0 {
						return col, newFeatureNotSupportedError(
							p.lx.src, col.Pos,
							"only COUNT, SUM, AVG, MIN, and MAX without ORDER BY are supported as window aggregates",
						)
					}
					window, err := p.parseWindowOver(windowAggregateKind(agg), path, argScalar, col.Pos)
					if err != nil {
						return col, err
					}
					window.Distinct = distinctPos >= 0
					col.Window = window
				} else {
					if argScalar != nil {
						col.Scalar = p.newAggregateCall(agg, col.Pos, nil, argScalar, distinctPos >= 0, aggSep, aggOrder, aggFilter)
						break
					}
					col.Agg, col.Path = agg, path
					col.AggDistinct = distinctPos >= 0
					col.AggFilter = aggFilter
					col.AggSeparator = aggSep
					col.AggOrder = aggOrder
				}
			case aggHeadOnly:
				path, err := p.continuePath(head, true)
				if err != nil {
					return col, err
				}
				col.Path = path
			default:
				path, err := p.parseSelectPath()
				if err != nil {
					return col, err
				}
				col.Path = path
			}
		}
	}
	if scalarContinues(p.tok) {
		if col.Window != nil {
			return col, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"arithmetic over a window result is not supported by the scalar execution slice yet",
			)
		}
		// A SCORE() call arrives with its scalar node already built;
		// every other column derives its scalar from the path/aggregate.
		left := col.Scalar
		if left == nil {
			left = p.scalarFromColumn(col)
		}
		expr, err := p.continueScalarExpression(left, scalarSelect)
		if err != nil {
			return col, err
		}
		// The aggregate call now lives in the scalar node, FILTER and
		// DISTINCT included; the column keeps no second copy.
		col.Agg, col.Path, col.Scalar = AggNone, nil, expr
		col.AggDistinct, col.AggFilter, col.AggSeparator, col.AggOrder = false, nil, "", nil
	}
	if p.booleanContinues() {
		if col.Window != nil {
			return col, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"boolean operations over a window result are not supported by the scalar execution slice yet",
			)
		}
		if col.AggDistinct || col.AggFilter != nil || col.AggSeparator != "" {
			return col, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"boolean operations over DISTINCT, FILTER, or STRING_AGG aggregates are not supported by the scalar execution slice yet",
			)
		}
		if len(col.AggOrder) != 0 {
			col.Scalar, col.AggOrder = p.scalarFromColumn(col), nil
		}
		expr, err := p.continueSelectPredicate(col, col.Scalar)
		if err != nil {
			return col, err
		}
		col.Agg, col.Path, col.Scalar = AggNone, nil, expr
	}
	alias, err := p.parseColumnAlias(!standaloneStar)
	if err != nil {
		return col, err
	}
	col.Alias = alias
	if alias == "" {
		col.Alias = p.defaultDocumentAlias(col.Path)
	}
	if col.Alias == "" {
		// SCORE() names its output after the function; every other
		// scalar column reaching this branch has no Scalar to name.
		col.Alias = typedConstantOutputName(col.Scalar)
	}
	return col, nil
}

func (p *Parser) defaultDocumentAlias(path *PathExpr) string {
	if path != nil && len(p.pending) > 0 {
		last := p.pending[len(p.pending)-1]
		if last.path == path && last.document {
			return DocumentColumn
		}
	}
	return ""
}

func (p *Parser) parseTypedHeadResultColumn(col ResultColumn) (ResultColumn, error) {
	target, supported, _ := scalarTypedStringHead(p.tok)
	head := p.tok
	p.advance()
	if fnNode, matched, err := p.tryPGCatalogScalarFunc(head, scalarSelect); matched {
		if err != nil {
			return col, err
		}
		expr, err := p.continueScalarExpression(fnNode, scalarSelect)
		if err != nil {
			return col, err
		}
		if p.booleanContinues() {
			expr, err = p.continueSelectPredicate(col, expr)
			if err != nil {
				return col, err
			}
		}
		col.Scalar = expr
		alias, err := p.parseColumnAlias(true)
		if err != nil {
			return col, err
		}
		col.Alias = alias
		if col.Alias == "" {
			col.Alias = typedConstantOutputName(expr)
		}
		return col, nil
	}
	p.consumeTypedHeadTimestampQualifier(&head)
	if p.tok.kind != tokString {
		if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
			return col, err
		}
		path, err := p.continuePath(head, true)
		if err != nil {
			return col, err
		}
		if err := p.rejectQualifiedTypedStringPath(head, path); err != nil {
			return col, err
		}
		col.Path = path
		if scalarContinues(p.tok) {
			expr, err := p.continueScalarExpression(p.scalarFromColumn(col), scalarSelect)
			if err != nil {
				return col, err
			}
			col.Path, col.Scalar = nil, expr
		}
		if p.booleanContinues() {
			expr, err := p.continueSelectPredicate(col, col.Scalar)
			if err != nil {
				return col, err
			}
			col.Path, col.Scalar = nil, expr
		}
		alias, err := p.parseColumnAlias(true)
		if err != nil {
			return col, err
		}
		col.Alias = alias
		if alias == "" {
			col.Alias = p.defaultDocumentAlias(col.Path)
		}
		return col, nil
	}

	value, err := p.parseTypedStringAfterHead(head, target, supported)
	if err != nil {
		return col, err
	}
	cast := p.newTypedStringCast(head, target, value)
	expr, err := p.continueScalarExpression(cast, scalarSelect)
	if err != nil {
		return col, err
	}
	if p.booleanContinues() {
		expr, err = p.continueSelectPredicate(col, expr)
		if err != nil {
			return col, err
		}
	}
	col.Scalar = expr
	alias, err := p.parseColumnAlias(true)
	if err != nil {
		return col, err
	}
	col.Alias = alias
	if col.Alias == "" {
		col.Alias = typedConstantOutputName(expr)
	}
	return col, nil
}

// typedConstantOutputName mirrors PostgreSQL FigureColname for the supported
// typed-string slice. Parentheses disappear from the AST and an outer cast
// replaces the weaker inner type name; any arithmetic or concatenation root
// deliberately falls back to ?column?.
func typedConstantOutputName(expr *ScalarExpr) string {
	// SCORE() names its output like PostgreSQL names a function call: the
	// function name, so SELECT SCORE() needs no alias to be addressable.
	if expr != nil && expr.Kind == ScalarScore {
		return "score"
	}
	if expr != nil && expr.Kind == ScalarFunc && expr.Value.Text != "" {
		return expr.Value.Text
	}
	if expr != nil && expr.Kind == ScalarBinary && expr.Op.Conditional() {
		switch expr.Op {
		case ScalarCoalesce:
			return "coalesce"
		case ScalarGreatest:
			return "greatest"
		case ScalarLeast:
			return "least"
		case ScalarNullIf:
			return "nullif"
		}
	}
	if expr == nil || expr.Kind != ScalarCast {
		return ""
	}
	found := false
	for node := expr; node != nil && node.Kind == ScalarCast; node = node.Left {
		found = found || node.TypedConstant
	}
	if !found {
		return ""
	}
	return expr.CastTypeName()
}

// CastTypeName is the PostgreSQL name of a cast's target type, which names a
// result column whose operand has no name of its own.
func (expr *ScalarExpr) CastTypeName() string {
	switch expr.Cast {
	case ScalarCastText:
		return "text"
	case ScalarCastBoolean:
		return "bool"
	case ScalarCastNumeric:
		switch expr.CastHint {
		case ScalarCastHintInt2:
			return "int2"
		case ScalarCastHintInt4:
			return "int4"
		case ScalarCastHintInt8:
			return "int8"
		case ScalarCastHintFloat4:
			return "float4"
		case ScalarCastHintFloat8:
			return "float8"
		}
		return "numeric"
	case ScalarCastJSON:
		return "json"
	default:
		return ""
	}
}

// discardExistsLiteralProjection retains the existing cheap whole-row plan
// when an EXISTS body has a physical FROM source. A FROM-less body must keep
// its scalar literal so Statement can evaluate it over the synthetic unit row.
func (p *Parser) discardExistsLiteralProjection() {
	// A bare whole-row path names one relation; a joined body keeps its
	// literal projection.
	if !p.existsProjection || len(p.out.From) != 1 {
		return
	}
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		if column.Scalar == nil ||
			(column.Scalar.Kind != ScalarLiteral && column.Scalar.Kind != ScalarNull) {
			continue
		}
		column.Scalar = nil
		column.Path = p.newPath(column.Pos, nil, false, true)
	}
}

// parseSelectPath parses a SELECT-list path, including the bare '*' that names
// the whole document.
func (p *Parser) parseSelectPath() (*PathExpr, error) {
	if p.tok.kind == tokStar {
		pos := p.tok.pos
		p.advance()
		return p.newPath(pos, nil, false, true), nil
	}
	return p.parsePath(true)
}

func (p *Parser) parseAggregateArgsAllowDistinct(agg AggKind) (*PathExpr, *ScalarExpr, int, string, []WindowOrderTerm, error) {
	p.advance() // '('
	distinctPos := -1
	if p.atKeyword(kwDistinct) {
		distinctPos = p.tok.pos
		p.advance()
	}
	if agg == AggCount && p.tok.kind == tokStar {
		if distinctPos >= 0 {
			return nil, nil, -1, "", nil, p.errfAt(distinctPos, "COUNT(DISTINCT *) is not valid SQL")
		}
		p.advance()
		if err := p.expect(tokRParen, "')'"); err != nil {
			return nil, nil, -1, "", nil, err
		}
		return nil, nil, -1, "", nil, nil // COUNT(*) reads no path
	}
	path, argScalar, err := p.parseWindowScalarOrPath("aggregate argument cannot contain an aggregate or window function")
	if err != nil {
		return nil, nil, -1, "", nil, err
	}
	var sep string
	if agg == AggStringAgg {
		if err := p.expect(tokComma, "',' before STRING_AGG separator"); err != nil {
			return nil, nil, -1, "", nil, err
		}
		if p.tok.kind != tokString {
			return nil, nil, -1, "", nil, p.errHere("STRING_AGG separator must be a string literal")
		}
		sep = p.internToken(p.tok)
		p.advance()
	} else if p.tok.kind == tokComma {
		return nil, nil, -1, "", nil, p.errfHere("%s takes exactly one path", agg)
	}
	var orderBy []WindowOrderTerm
	if p.acceptKeyword(kwOrder) {
		if err := p.expectKeyword(kwBy, "BY after ORDER inside aggregate"); err != nil {
			return nil, nil, -1, "", nil, err
		}
		for {
			term, err := p.parseWindowOrderTerm()
			if err != nil {
				return nil, nil, -1, "", nil, err
			}
			orderBy = append(orderBy, term)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return nil, nil, -1, "", nil, err
	}
	return path, argScalar, distinctPos, sep, orderBy, nil
}

// parseColumnAlias follows PostgreSQL's target_el grammar: AS accepts any
// identifier, while a bare alias accepts IDENT and BareColLabel. The latter is
// an independent keyword category; it is deliberately not this dialect's
// reserved() classification. A standalone '*' is target_el's one separate
// production and cannot carry either spelling of alias, while alias.* remains
// an ordinary expression and can.
func (p *Parser) parseColumnAlias(aliasable bool) (string, error) {
	if !aliasable {
		if p.atKeyword(kwAs) || p.tok.kind == tokQuotedIdent ||
			(p.tok.kind == tokIdent && !postgresAliasRequiresAS(p.tok.text)) {
			return "", p.errHere("a standalone '*' cannot have an output alias; qualify it as range_variable.* to name the projected document")
		}
		return "", nil
	}
	if p.acceptKeyword(kwAs) {
		return p.parseAliasName("an output name after AS")
	}
	if p.tok.kind == tokQuotedIdent ||
		(p.tok.kind == tokIdent && !postgresAliasRequiresAS(p.tok.text)) {
		return p.parseAliasName("an output name")
	}
	return "", nil
}

// parseSelectUnnestColumn parses a SELECT item unnest(array_expr) [[AS] name].
// The item becomes a path to the single column of a FROM item appended by
// appendSelectSRF once FROM has been read.
func (p *Parser) parseSelectUnnestColumn(col ResultColumn) (ResultColumn, error) {
	pos := p.tok.pos
	if p.selectSRF != nil {
		return col, newFeatureNotSupportedError(
			p.lx.src, pos,
			"only one set-returning unnest(...) item per SELECT list is supported",
		)
	}
	p.advance() // UNNEST
	p.advance() // '('
	fn := &TableFunction{Kind: TableFunctionUnnest}
	scope := funcArgScope{start: len(p.pending)}
	arg, err := p.parseScalarExpression(scalarJoin)
	if err != nil {
		return col, err
	}
	if p.tok.kind == tokComma {
		return col, newFeatureNotSupportedError(
			p.lx.src, p.tok.pos,
			"multi-argument unnest(...) in the SELECT list is not supported; write it as a FROM item",
		)
	}
	if err := p.expect(tokRParen, "')' after unnest(...)"); err != nil {
		return col, err
	}
	scope.end = len(p.pending)
	fn.Args = []*ScalarExpr{arg}
	if !selectItemEnds(p.tok) {
		return col, newFeatureNotSupportedError(
			p.lx.src, pos,
			"a set-returning unnest(...) must be a whole SELECT item, not part of a larger expression",
		)
	}
	alias, err := p.parseColumnAlias(true)
	if err != nil {
		return col, err
	}
	name := alias
	if name == "" {
		name = "unnest"
	}
	// The hidden FROM item and its column carry a name no identifier can
	// spell, so only this SELECT item reaches them: WHERE, GROUP BY, JOIN ON
	// and other items resolve names against the authored FROM items, and
	// ORDER BY / GROUP BY see the output only through its alias or ordinal.
	fn.Columns = p.names.allocDirty(1)
	fn.Columns[0] = selectSRFName
	path := p.paths.one()
	segments := p.segs.allocDirty(1)
	segments[0] = Segment{Key: selectSRFName}
	*path = PathExpr{Segments: segments, Pos: pos}
	p.selectSRF = &selectSRF{
		fn: fn, path: path, column: len(p.columns), scope: scope, pos: pos,
	}
	col.Path = path
	col.Alias = name
	return col, nil
}

// selectSRFName names the hidden FROM item of a SELECT-list unnest(...) and
// its column. The NUL byte cannot appear in an identifier.
const selectSRFName = "\x00unnest"

func selectItemEnds(tok token) bool {
	switch tok.kind {
	case tokComma, tokEOF, tokSemicolon, tokRParen, tokIdent, tokQuotedIdent:
		return true
	}
	return false
}

// appendSelectSRF appends the pending SELECT-list unnest(...) as a CROSS
// JOIN FROM item after every authored item, so its argument may read all of
// them, and binds the SELECT item's path to it.
func (p *Parser) appendSelectSRF() error {
	srf := p.selectSRF
	if srf == nil {
		return nil
	}
	join := JoinCross
	if len(p.from) == 0 {
		join = JoinNone
	}
	limit := len(p.from)
	ref := TableRef{
		Kind: RelationFunction, Function: srf.fn, Alias: selectSRFName,
		Join: join, Pos: srf.pos,
	}
	if err := p.appendFromRef(ref); err != nil {
		return err
	}
	srf.path.Source = len(p.from) - 1
	if srf.scope.end > srf.scope.start {
		srf.scope.limit = limit
		p.funcArgScopes = append(p.funcArgScopes, srf.scope)
	}
	return nil
}

// validateSelectSRF keeps the FROM-item rewrite exact. A grouped or
// aggregated SELECT evaluates its set-returning item after aggregation unless
// the item is itself a grouping key, so only that shape is accepted.
func (p *Parser) validateSelectSRF() error {
	srf := p.selectSRF
	if srf == nil {
		return nil
	}
	for i := range p.out.Columns {
		if p.out.Columns[i].Window != nil {
			return newFeatureNotSupportedError(
				p.lx.src, srf.pos,
				"a set-returning unnest(...) cannot be combined with window functions",
			)
		}
	}
	aggregated := len(p.out.GroupBy) > 0 || len(p.out.GroupByScalarExprs()) > 0 ||
		p.out.Having != nil
	if !aggregated {
		for i := range p.out.Columns {
			column := &p.out.Columns[i]
			if column.Agg != AggNone {
				aggregated = true
				break
			}
			if column.Scalar != nil {
				if _, hasAggregate := scalarDependencyKinds(column.Scalar); hasAggregate {
					aggregated = true
					break
				}
			}
		}
	}
	if !aggregated {
		return nil
	}
	for _, key := range p.out.GroupBy {
		if key == srf.path || (key.Source == srf.path.Source && sameSegments(key.Segments, srf.path.Segments)) {
			return nil
		}
	}
	return newFeatureNotSupportedError(
		p.lx.src, srf.pos,
		"a set-returning unnest(...) in an aggregated SELECT must also be a GROUP BY key",
	)
}

// postgresAliasRequiresAS mirrors every AS_LABEL entry in PostgreSQL 18.6's
// src/include/parser/kwlist.h. Several spellings are intentionally not lexer
// keywords here because reserving them would break same-named JSON fields, so
// classification uses the original token text. The fixed stack buffer and
// switch retain the parser's zero steady-state allocation contract.
func postgresAliasRequiresAS(name string) bool {
	const maxASLabelLen = 9 // CHARACTER, INTERSECT, PRECISION, RETURNING
	if len(name) == 0 || len(name) > maxASLabelLen {
		return false
	}
	var folded [maxASLabelLen]byte
	for i := range name {
		c := name[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		folded[i] = c
	}
	switch string(folded[:len(name)]) {
	case "ARRAY", "AS", "CHAR", "CHARACTER", "CREATE", "DAY", "EXCEPT",
		"FETCH", "FILTER", "FOR", "FROM", "GRANT", "GROUP", "HAVING",
		"HOUR", "INTERSECT", "INTO", "ISNULL", "LIMIT", "MINUTE", "MONTH",
		"NOTNULL", "OFFSET", "ON", "ORDER", "OVER", "OVERLAPS", "PRECISION",
		"RETURNING", "SECOND", "TO", "UNION", "VARYING", "WHERE", "WINDOW",
		"WITH", "WITHIN", "WITHOUT", "YEAR":
		return true
	default:
		return false
	}
}

// parseAliasName reads an alias identifier, quoted or not. A keyword is
// accepted here because AS leaves no doubt about what follows it, so `AS
// "order"` and `AS order` may both name the output column "order".
func (p *Parser) parseAliasName(what string) (string, error) {
	switch p.tok.kind {
	case tokIdent, tokQuotedIdent:
		if p.tok.text == "" {
			return "", p.errHere("an alias may not be empty")
		}
		name := p.internToken(p.tok)
		p.advance()
		return name, nil
	}
	return "", p.errfHere("expected %s", what)
}

// --- GROUP BY, ORDER BY, LIMIT ---------------------------------------------

func (p *Parser) parseGroupBy() error {
	if !p.acceptKeyword(kwGroup) {
		return nil
	}
	if err := p.expectKeyword(kwBy, "BY after GROUP"); err != nil {
		return err
	}
	totalKeys := 0
	for {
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
				if _, hasAgg := scalarDependencyKinds(col.Scalar); hasAgg {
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
			if _, hasAgg := scalarDependencyKinds(expr); hasAgg {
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
				if _, hasAgg := scalarDependencyKinds(expr); hasAgg {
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
							if _, hasAgg := scalarDependencyKinds(col.Scalar); hasAgg {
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
		if text, constant := orderConstant(expression); constant && allowOutputPosition {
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
