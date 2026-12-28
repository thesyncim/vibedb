package sql

import "unicode/utf8"

// maxExprDepth bounds predicate nesting.
//
// It exists for one reason: the predicate grammar is parsed by recursive
// descent, so "((((((..." in the input is recursion in the parser, and an
// unbounded input is an unbounded stack. A stack overflow is not a recoverable
// Go panic — it kills the process — so a driver that parsed attacker-supplied
// SQL without this bound would have a remote crash, and the package's fuzz
// target would find it in seconds. Sixty-four is far past any hand-written
// predicate and far short of the goroutine stack limit.
const maxExprDepth = 64

// maxSubqueryDepth bounds recursive child Parser calls. Predicate parentheses
// stay in one parser and use maxExprDepth; each nested SELECT owns a child
// arena, so it needs a separate call-stack bound.
const maxSubqueryDepth = 32

// maxSetExpressionDepth bounds authored parenthesized query expressions.
// Unlike predicate parentheses, every level owns semantic scope and must be
// retained as a group node, so this has its own recursion bound.
const maxSetExpressionDepth = 64

// maxParams bounds the placeholders in one statement, so a pathological input
// cannot make the parser mint ordinals until the arena exhausts memory. It is
// well past any statement a driver would prepare.
const maxParams = 1 << 16

// maxClauseItems bounds the entries in a comma-separated clause: the select
// list, the range variables, the grouping keys, and the sort keys.
//
// The bound exists because the checks that follow parsing compare those lists
// against each other — every projection against every grouping key, every sort
// key against every projection — and those comparisons are quadratic. The
// quadratic is the right implementation for a list of a handful of entries,
// where a hash would cost more to build than it saves, but it means a
// multi-megabyte select list would spend minutes in validation. One bound turns
// that into a constant ceiling of about a million comparisons, and a thousand
// entries in any one clause is already far past a statement anybody writes.
const maxClauseItems = 1024

// maxInsertRows bounds the number of row tuples in a single INSERT ... VALUES
// statement. Unlike select/group/order lists, VALUES rows are validated
// linearly and already bounded by maxStatementBytes (16 MiB).
const maxInsertRows = 65536

// maxStatementBytes is the parser's total input bound. Structural limits cap
// tree shape, but without a byte bound one identifier, quoted string, comment,
// or containment literal could still force an unbounded copy and make context
// cancellation wait on attacker-selected input. Sixteen MiB matches pgwire's
// maximum frontend-message body and is well above ordinary prepared SQL.
const maxStatementBytes = 16 << 20

// A Parser parses SQL statements with reusable storage. Its zero value is ready
// to use. It is single-consumer and not safe for concurrent use.
//
// A statement parsed into dst borrows the Parser's storage and is valid only
// until that Parser's next Parse. This is the same borrowed-lifetime rule
// query's prepared-statement compiler, Result, and Workspace already carry,
// for the same reason:
// the storage that makes the steady state allocation-free is the storage the
// previous answer is still pointing at. A caller that keeps several statements
// alive at once gives each its own Parser, or uses the package-level [Parse],
// which owns everything it returns.
//
// A parsed statement never points into the source text. Every identifier, key,
// literal, and containment needle is copied into the Parser's own storage, so
// the caller may reuse or free src as soon as Parse returns. The copy is also
// what stops one three-byte field name from pinning a ten-kilobyte statement
// for the life of a prepared plan.
//
// A first parse cannot be literally allocation-free — the tree has to come from
// somewhere. The contract is zero steady-state allocation: after one warm-up
// parse of comparable shape, every later parse refills the same chunks.
type Parser struct {
	lx    lexer
	tok   token
	depth int
	out   *SelectStmt
	// cancel is an optional cold-path hook. A nil hook leaves the warmed parser
	// allocation profile unchanged; a non-nil hook is observed at bounded byte
	// and token intervals while attacker-sized input is scanned.
	cancel func() error
	params int

	parserContext
	parserScratch
	parserArenas
	parserClauses
	parserBodies
	parserOptional
}

func (p *Parser) initCommand() {
	if p.commandParserState == nil {
		p.commandParserState = new(commandParserState)
	}
}

// A cteScope is parse-time-only lexical state. Relation nodes retain the
// matched definition query pointer, so no AST borrows this chain after parsing
// completes. Values live in Parser fields to keep nested warmed parses free of
// scope-object allocations.
type cteScope struct {
	defs  []CommonTableExpr
	outer *cteScope
}

// selectSRF records a SELECT-list unnest(...) item. PostgreSQL evaluates a
// set-returning function in the select list once per input row, emitting one
// output row per element after WHERE and before DISTINCT, ORDER BY, and
// LIMIT; that is exactly an implicitly LATERAL FROM item appended after every
// authored FROM item, which is how it is represented.
type selectSRF struct {
	fn     *TableFunction
	path   *PathExpr
	column int
	scope  funcArgScope
	pos    int
}

// funcArgScope is the pending-path range [start, end) of one FROM table
// function's arguments and the number of FROM items declared before it.
type funcArgScope struct {
	start, end, limit int
}

// correlationRangeScope is parse-time-only lexical visibility. limit freezes
// the visible FROM prefix: at the LATERAL token for a derived relation, or the
// complete outer FROM for a predicate subquery.
type correlationRangeScope struct {
	parser *Parser
	limit  int
	outer  *correlationRangeScope
}

type correlationCapture struct {
	owner         *Parser
	bindingBase   int
	referenceBase int
	forwardBase   int
	source        int
	pos           int
	scope         correlationRangeScope
}

type correlationForwardCandidate struct {
	path   *PathExpr
	alias  string
	source int
}

type correlationScratchBinding struct {
	binding CorrelationBinding
	path    *PathExpr
}

type correlationScratchReference struct {
	path    *PathExpr
	binding int
}

type correlationParserState struct {
	captures   chunkArena[correlationCapture]
	bindings   chunkArena[CorrelationBinding]
	specs      chunkArena[CorrelationSpec]
	references chunkArena[CorrelationReference]

	bindingScratch   []correlationScratchBinding
	referenceScratch []correlationScratchReference
	forward          []correlationForwardCandidate
	outerRanges      *correlationRangeScope
	capture          *correlationCapture
	sized            bool
}

func (s *correlationParserState) reset() {
	if !s.sized {
		s.captures.first = 2
		s.bindings.first = 4
		s.specs.first = 2
		s.references.first = 8
		s.sized = true
	}
	s.captures.rewind()
	s.bindings.rewind()
	s.specs.rewind()
	s.references.rewind()
	s.bindingScratch = s.bindingScratch[:0]
	s.referenceScratch = s.referenceScratch[:0]
	s.forward = s.forward[:0]
	s.outerRanges = nil
	s.capture = nil
}

func (p *Parser) correlationState() *correlationParserState {
	if p.correlation == nil {
		p.correlation = new(correlationParserState)
		// This is first-use initialization, not an accessor rewind. Parser.reset
		// owns the one rewind per parse; resetting here would let a later capture
		// overwrite specs already published by an earlier predicate subquery or
		// LATERAL relation in the same statement.
		p.correlation.reset()
	}
	return p.correlation
}

// A pendingPath is a path whose leading identifier has been read but not yet
// decided to be a range variable or a field.
//
// The decision cannot be made where the path is parsed, because the SELECT list
// precedes FROM and a JOIN may declare a range variable later still. Recording
// the two facts resolution needs — whether the head was followed by a '.', and
// whether the path ended in '*' — and settling every path in one pass at the
// end is what keeps the rule uniform: a path in SELECT resolves by exactly the
// same rule as a path in HAVING, rather than by whatever was known at the time.
type pendingPath struct {
	path     *PathExpr
	eligible bool // the head identifier was immediately followed by '.'
	star     bool // the path ended in '*' and names the whole document
	document bool // SELECT "$doc" spelling, preserving its default output name
	// documentRoot records that the path began at "$doc" or
	// range."$doc", even when later accessors make it a field path.
	documentRoot bool
	quoted       bool // the leading identifier was quoted and remains case-sensitive
	// joinedSource marks a RETURNING path qualified by an UPDATE ... FROM
	// source. Its relation is outside the projection's scope; it was bound
	// against that source's declaration before resolution.
	joinedSource bool
	// qualifier retains the syntactic leading identifier after resolution may
	// remove it from path.Segments. It is also retained for the reserved
	// "$doc" root, whose path representation deliberately omits that head.
	qualifier string
	// qualifiedFieldPos is the first field token after a syntactic range
	// qualifier, plus one. Zero means there is no qualified field token.
	qualifiedFieldPos int
	// nestedPos is the first accessor after a possible range-variable and one
	// top-level field, plus one. Zero means the path has no such accessor.
	nestedPos int
}

// Parse parses one SELECT statement into dst, reusing p's storage. See
// [Parser] for the lifetime dst inherits.
func (p *Parser) Parse(dst *SelectStmt, src string) error {
	p.hiddenMutationTable = ""
	p.hiddenMutationAlias = ""
	return p.parseSelectText(dst, src, nil, nil, nil, 0, false)
}

// parseSelectText is Parse with the lexical context a nested SELECT inherits.
// Keeping the context explicit prevents a child Parser retained for warm reuse
// from leaking an old parent's CTE scope into a later parse.
func (p *Parser) parseSelectText(
	dst *SelectStmt,
	src string,
	outerCTEs *cteScope,
	outerRanges *correlationRangeScope,
	capture *correlationCapture,
	nesting int,
	existsProjection bool,
) error {
	*dst = SelectStmt{}
	if err := validateStatementText(src, p.cancel); err != nil {
		return err
	}
	p.outerCTEs = outerCTEs
	p.nesting = nesting
	p.existsProjection = existsProjection
	p.reset(src)
	if outerRanges != nil || capture != nil {
		state := p.correlationState()
		state.outerRanges = outerRanges
		state.capture = capture
	}
	p.out = dst
	if err := p.parseStatement(); err != nil {
		// The half-parsed statement is thrown away rather than returned
		// alongside the error, so a caller that ignores the error and lowers
		// dst anyway gets an empty statement it must reject rather than
		// whichever clauses happened to parse before the failure.
		*dst = SelectStmt{}
		if p.lx.cancelErr != nil {
			return p.lx.cancelErr
		}
		return err
	}
	if p.lx.cancelErr != nil {
		*dst = SelectStmt{}
		return p.lx.cancelErr
	}
	return nil
}

// SetCancellationCheck installs an optional cooperative cancellation hook.
// The parser calls check at bounded byte and token intervals and returns its
// error unchanged. Passing nil restores the allocation-free ordinary path.
// The hook remains installed across Parse calls and is cleared by Release.
func (p *Parser) SetCancellationCheck(check func() error) {
	if p != nil {
		p.cancel = check
		// Parse copies the hook into the lexer. Clear both locations so a
		// prepared parser can safely drop a request-scoped closure after parsing;
		// otherwise the parser would retain its context through lx even though
		// cancel was nil.
		p.lx.cancel = check
		if check == nil {
			p.lx.cancelErr = nil
		}
	}
}

// validateStatementText is the one admission check shared by the SELECT-only
// and all-statement parser entry points. UTF-8 validity belongs here rather
// than in adapters: identifiers and string literals are copied into the AST,
// and a public parser must never manufacture an invalid Go string merely
// because its caller did not come through pgwire or database/sql.
//
// utf8.ValidString is allocation-free and has a fast ASCII path. The second
// walk happens only for rejected input, to put the ParseError on the first
// malformed byte.
func validateStatementText(src string, check func() error) error {
	if check != nil {
		if err := check(); err != nil {
			return err
		}
	}
	if len(src) > maxStatementBytes {
		return newParseError(
			src, maxStatementBytes,
			"statement exceeds the 16 MiB SQL input limit",
		)
	}
	if check == nil {
		if utf8.ValidString(src) {
			return nil
		}
		return newParseError(src, firstInvalidUTF8(src),
			"statement is not valid UTF-8")
	}
	nextCheck := parserCancelByteInterval
	for pos := 0; pos < len(src); {
		if pos >= nextCheck {
			if err := check(); err != nil {
				return err
			}
			nextCheck = pos + parserCancelByteInterval
		}
		if src[pos] < utf8.RuneSelf {
			pos++
			continue
		}
		_, size := utf8.DecodeRuneInString(src[pos:])
		if size == 1 {
			return newParseError(src, pos, "statement is not valid UTF-8")
		}
		pos += size
	}
	return nil
}

func firstInvalidUTF8(src string) int {
	for pos := 0; pos < len(src); {
		_, size := utf8.DecodeRuneInString(src[pos:])
		if size == 1 && src[pos] >= utf8.RuneSelf {
			return pos
		}
		pos += size
	}
	return len(src)
}

// Parse parses one SELECT statement. The returned statement owns its storage
// outright and carries no lifetime caveat; a caller parsing in a loop should
// hold a [Parser] instead, whose arenas a warmed parse refills rather than
// reallocates.
func Parse(src string) (*SelectStmt, error) {
	var p Parser
	dst := new(SelectStmt)
	if err := p.Parse(dst, src); err != nil {
		return nil, err
	}
	return dst, nil
}

func looksLikeInsertPrefix(src string) bool {
	i := 0
	for i < len(src) {
		switch src[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			goto check
		}
	}
check:
	if len(src)-i < 7 {
		return false
	}
	s := src[i : i+7]
	return (s[0]|0x20) == 'i' &&
		(s[1]|0x20) == 'n' &&
		(s[2]|0x20) == 's' &&
		(s[3]|0x20) == 'e' &&
		(s[4]|0x20) == 'r' &&
		(s[5]|0x20) == 't' &&
		(s[6] == ' ' || s[6] == '\t' || s[6] == '\n' || s[6] == '\r')
}

// reset returns every arena and scratch buffer to empty while keeping the
// storage behind it, and loads the first token.
func (p *Parser) reset(src string) {
	if p.start == nil {
		buf := new(parseStorage)
		p.start = buf
		p.text.head = buf.text[:]
		p.paths.head = buf.paths[:]
		p.segs.head = buf.segs[:]
		p.columns = buf.columns[:0]
		p.from = buf.from[:0]
		p.pending = buf.pending[:0]
		p.kidStack = buf.kidStack[:0]
		p.exprs.first = 4
		p.conds.first = 4
		p.ctes.first = 4
	}
	if p.ops.head == nil && len(src) >= 1024 && looksLikeInsertPrefix(src) {
		estOps := len(src) / 14
		if estOps < 64 {
			estOps = 64
		} else if estOps > 4096 {
			estOps = 4096
		}
		p.ops.first = estOps
		estText := len(src) / 2
		if estText < 256 {
			estText = 256
		} else if estText > 32768 {
			estText = 32768
		}
		p.text.first = estText
		estRows := len(src) / 60
		if estRows < 16 {
			estRows = 16
		} else if estRows > 512 {
			estRows = 512
		}
		if cap(p.rows) < estRows {
			p.rows = make([]InsertRow, 0, estRows)
		}
	}
	p.text.rewind()
	p.exprs.rewind()
	p.kids.rewind()
	p.ops.rewind()
	p.paths.rewind()
	p.segs.rewind()
	p.conds.rewind()
	p.keys.rewind()
	p.ctes.rewind()
	p.names.rewind()
	p.ints.rewind()

	p.columns = p.columns[:0]
	p.from = p.from[:0]
	p.groupBy = p.groupBy[:0]
	p.orderBy = p.orderBy[:0]
	p.rows = p.rows[:0]
	p.updateAssignments = p.updateAssignments[:0]
	p.conflictAssignments = p.conflictAssignments[:0]
	p.idxPaths = p.idxPaths[:0]
	p.cteScratch = p.cteScratch[:0]
	p.cteNameScratch = p.cteNameScratch[:0]
	p.cteAliasPosScratch = p.cteAliasPosScratch[:0]
	p.joinKeyScratch = p.joinKeyScratch[:0]
	p.joinNameScratch = p.joinNameScratch[:0]
	p.kidStack = p.kidStack[:0]
	p.opScratch = p.opScratch[:0]
	p.pending = p.pending[:0]
	p.funcArgScopes = p.funcArgScopes[:0]
	p.selectSRF = nil
	p.groupingSets = nil
	if p.distinctOnActive {
		*p.distinctOnAt = distinctOnResume{}
		p.distinctOnActive = false
	}
	p.inSelectList = false
	p.returning = SelectStmt{}
	p.resetSelectExt()
	p.lockPos = 0
	p.conflict = InsertConflictUpdate{}
	p.with = WithClause{}
	p.filterColumns = p.filterColumns[:0]
	p.filterFrom = p.filterFrom[:0]
	p.filterGroupBy = p.filterGroupBy[:0]
	p.filterOrderBy = p.filterOrderBy[:0]
	p.mutationOrderBy = p.mutationOrderBy[:0]
	p.mutationLimit = nil
	if p.nested != nil {
		p.nested.used = 0
		p.nested.deferredSelect = p.nested.deferredSelect[:0]
	}
	if p.window != nil {
		p.window.reset()
	}
	if p.correlation != nil {
		p.correlation.reset()
	}
	if p.set != nil {
		p.set.reset()
	}
	if p.scalar != nil {
		p.scalar.reset()
	}

	p.lx = lexer{
		src: src, cancel: p.cancel,
		nextCancelByte: parserCancelByteInterval,
	}
	p.depth = 0
	p.params = 0
	p.activeCTEs = cteScope{outer: p.outerCTEs}
	p.advance()
}

type deferredSelectSubquery struct {
	child  *Parser
	sub    *SelectStmt
	start  int
	end    int
	openAt int
	// exists marks an EXISTS (...) operand, which may project any columns.
	exists bool
}

type nestedParsers struct {
	parsers        []*Parser
	used           int
	deferredSelect []deferredSelectSubquery
}

// Release drops every chunk p retains, returning it to its zero state and
// invalidating every statement parsed with it. Reusing a warm Parser is the
// point of having one, so Release is for after one unusually large statement
// whose arenas should not stay pinned for the rest of p's lifetime.
func (p *Parser) Release() {
	if p == nil {
		return
	}
	*p = Parser{}
}

func (p *Parser) advance() { p.tok = p.lx.next() }

func (p *Parser) checkCancellation() error {
	if p.lx.cancelErr != nil {
		return p.lx.cancelErr
	}
	if p.cancel == nil {
		return nil
	}
	if err := p.cancel(); err != nil {
		p.lx.cancelErr = err
		return err
	}
	return nil
}

// atKeyword reports whether the current token is the unquoted keyword kw. A
// quoted identifier never matches, which is what makes `"select"` usable as a
// field name.
func (p *Parser) atKeyword(kw keyword) bool {
	return p.tok.kind == tokIdent && p.tok.kw == kw
}

func (p *Parser) acceptKeyword(kw keyword) bool {
	if p.atKeyword(kw) {
		p.advance()
		return true
	}
	return false
}

func (p *Parser) expectKeyword(kw keyword, what string) error {
	if !p.acceptKeyword(kw) {
		return p.errfHere("expected %s", what)
	}
	return nil
}

func (p *Parser) expect(kind tokenKind, what string) error {
	if p.tok.kind != kind {
		return p.errfHere("expected %s", what)
	}
	p.advance()
	return nil
}

// --- statement -------------------------------------------------------------

func (p *Parser) parseStatement() error {
	statementPos := p.tok.pos
	if p.tok.kind == tokLParen || p.atKeyword(kwValues) || p.atKeyword(kwTable) {
		return p.parseSetStatement(statementPos)
	}
	hasWith := p.atKeyword(kwWith)
	if hasWith {
		if err := p.parseWithClause(); err != nil {
			return err
		}
		switch {
		case p.atKeyword(kwInsert), p.atKeyword(kwUpdate), p.atKeyword(kwDelete), p.atKeyword(kwMerge):
			return newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"data-modifying WITH statements are not supported; the primary statement must be SELECT",
			)
		case p.atKeyword(kwValues), p.atKeyword(kwTable):
			return newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"WITH directly before VALUES or TABLE is not supported; make a SELECT the first operand so its common table expressions have one lexical execution owner",
			)
		}
	}
	if err := p.expectSelect(); err != nil {
		return err
	}
	p.out.Distinct = p.acceptKeyword(kwDistinct)
	if p.out.Distinct && p.acceptKeyword(kwOn) {
		if err := p.expect(tokLParen, "'(' after DISTINCT ON"); err != nil {
			return err
		}
		// The keys may name SELECT-list outputs by alias or ordinal, so they
		// are parsed once the list is known; skip them for now.
		distinctOnLexer, distinctOnTok := p.lx, p.tok
		if err := p.skipDistinctOnKeys(); err != nil {
			return err
		}
		if p.distinctOnAt == nil {
			p.distinctOnAt = new(distinctOnResume)
		}
		*p.distinctOnAt = distinctOnResume{lx: distinctOnLexer, tok: distinctOnTok}
		p.distinctOnActive = true
		p.out.Distinct = false
	}
	if p.out.Distinct && p.atKeyword(kwAll) {
		return p.errHere("SELECT DISTINCT and SELECT ALL are mutually exclusive")
	}
	if !p.out.Distinct {
		p.acceptKeyword(kwAll) // SELECT ALL is the default, so it is a no-op
	}
	if err := p.parseResultColumns(); err != nil {
		return err
	}
	if err := p.parseDistinctOnKeys(); err != nil {
		return err
	}
	if p.acceptKeyword(kwFrom) {
		if err := p.parseFrom(); err != nil {
			return err
		}
		p.discardExistsLiteralProjection()
		if err := p.parseAsOfSystemTime(); err != nil {
			return err
		}
		if err := p.appendSelectSRF(); err != nil {
			return err
		}
	} else if p.selectSRF != nil {
		if err := p.appendSelectSRF(); err != nil {
			return err
		}
	} else if err := p.validateSourceIndependentColumns(); err != nil {
		return err
	}
	if p.acceptKeyword(kwWhere) {
		where, err := p.parseExpr(ctxWhere)
		if err != nil {
			return err
		}
		p.out.Where = where
	}
	groupPendingStart := len(p.pending)
	if err := p.parseGroupBy(); err != nil {
		return err
	}
	if p.out.Distinct && len(p.out.GroupBy) == 0 && len(p.out.GroupByScalarExprs()) == 0 {
		hasAggregate, hasScalar := false, false
		for i := range p.out.Columns {
			if p.out.Columns[i].Agg != AggNone {
				hasAggregate = true
				break
			}
			hasScalar = hasScalar || p.out.Columns[i].Scalar != nil
		}
		// DISTINCT over plain paths lowers to grouping by them; a computed
		// output is deduplicated after evaluation instead.
		if !hasAggregate && !hasScalar && !p.hasWindowColumns() {
			p.groupBy = p.groupBy[:0]
			for i := range p.out.Columns {
				if p.out.Columns[i].Path != nil {
					p.groupBy = append(p.groupBy, p.out.Columns[i].Path)
				}
			}
			p.out.GroupBy = p.groupBy
			p.out.DistinctGrouped = true
		}
	}
	if p.acceptKeyword(kwHaving) {
		having, err := p.parseExpr(ctxHaving)
		if err != nil {
			return err
		}
		p.out.Having = having
	}
	if err := p.parseWindowClause(); err != nil {
		return err
	}
	orderPendingStart := len(p.pending)
	if err := p.parseOrderBy(true); err != nil {
		return err
	}
	orderPendingEnd := len(p.pending)
	if orderPendingEnd > orderPendingStart && orderPendingStart > groupPendingStart {
		// Resolve ORDER BY paths before GROUP BY and HAVING, matching
		// PostgreSQL analyze.c so an ambiguous column appearing in both
		// clauses reports the ORDER BY source position.
		reversePending := func(s []pendingPath) {
			for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
				s[i], s[j] = s[j], s[i]
			}
		}
		seg := p.pending[groupPendingStart:orderPendingEnd]
		orderLen := orderPendingEnd - orderPendingStart
		reversePending(seg)
		reversePending(seg[:orderLen])
		reversePending(seg[orderLen:])
	}
	if err := p.parseLimitOffset(); err != nil {
		return err
	}
	if err := p.parseLockingClause(); err != nil {
		return err
	}
	if isSetOperatorToken(p.tok) {
		if p.out.LockMode != RowLockNone {
			return newFeatureNotSupportedError(
				p.lx.src, p.lockPos,
				"FOR UPDATE/SHARE is not allowed with UNION/INTERSECT/EXCEPT",
			)
		}
		return p.parseSetStatement(statementPos)
	}
	if p.allowTrailingWithData && tokenTextEqual(p.tok, "WITH") {
		if err := p.parseTrailingWithData(); err != nil {
			return err
		}
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	p.out.Params = p.params
	if p.deferResolve {
		return nil
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	if err := p.validateSelectSRF(); err != nil {
		return err
	}
	if err := p.validate(); err != nil {
		return err
	}
	return p.lowerGroupingSets()
}

// validateSourceIndependentColumns keeps a FROM-less SELECT deliberately
// narrow: it is a one-row scalar relation, not an implicit document source.
// Literals, parameters, and scalar expressions composed solely from them can
// use the ordinary scalar runtime. Paths, wildcards, aggregates, and windows
// need source or reduction semantics and remain positioned refusals.
func (p *Parser) validateSourceIndependentColumns() error {
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		switch {
		case column.Window != nil:
			return newFeatureNotSupportedError(
				p.lx.src, column.Pos,
				"a window expression requires a FROM relation",
			)
		case column.Agg != AggNone:
			return newFeatureNotSupportedError(
				p.lx.src, column.Pos,
				"an aggregate requires a FROM relation",
			)
		case column.Scalar != nil:
			hasPath, hasAggregate := column.Scalar.dependencyKinds()
			if hasPath {
				return newFeatureNotSupportedError(
					p.lx.src, column.Pos,
					"a FROM-less SELECT cannot read a document path; add FROM to name its relation",
				)
			}
			if hasAggregate {
				return newFeatureNotSupportedError(
					p.lx.src, column.Pos,
					"an aggregate requires a FROM relation",
				)
			}
		case column.Path != nil:
			return newFeatureNotSupportedError(
				p.lx.src, column.Pos,
				"a FROM-less SELECT cannot read a document path or wildcard; add FROM to name its relation",
			)
		default:
			return p.errAt(column.Pos, "a FROM-less SELECT output must be a scalar expression")
		}
	}
	return nil
}

// expectSelect consumes the leading SELECT, naming the specific unsupported
// statement kind when the input begins with one. A driver's user typing an
// UPDATE deserves "only SELECT statements are supported", not "expected
// SELECT" — the second reads as a syntax error in a statement that has none.
func (p *Parser) expectSelect() error {
	switch {
	case p.acceptKeyword(kwSelect):
		return nil
	case p.atKeyword(kwInsert), p.atKeyword(kwUpdate), p.atKeyword(kwDelete),
		p.atKeyword(kwCreate), p.atKeyword(kwDrop), p.atKeyword(kwTruncate):
		// Parse is the SELECT-only entry point, kept because a caller that only
		// wants a query should not have to switch on a kind to find out it got
		// one. The statement is not unsupported, so the message names the entry
		// point that takes it rather than the capability the engine lacks.
		return p.errHere("this entry point parses SELECT; mutations and catalog statements are parsed by ParseStatement")
	}
	if reason, unsupported := unsupportedStatementReason(p.tok); unsupported {
		return p.featureNotSupportedHere(reason)
	}
	return p.errHere("expected SELECT")
}

// expectEnd accepts one optional trailing semicolon and then requires the end
// of input. A second statement is rejected by name because a driver that
// forwards a multi-statement string is a well-known injection shape, and
// silently running only the first half of one would be worse than refusing it.
func (p *Parser) expectEnd() error {
	if p.tok.kind == tokSemicolon {
		p.advance()
		if p.tok.kind != tokEOF {
			return p.errHere("only one statement may be parsed at a time")
		}
	}
	if p.tok.kind != tokEOF {
		return p.errHere("unexpected trailing input")
	}
	return nil
}

func (p *Parser) resetSelectExt() {
	p.selectExt.DistinctOn = p.selectExt.DistinctOn[:0]
	p.selectExt.GroupByScalars = p.selectExt.GroupByScalars[:0]
	p.selectExt.AsOf = nil
	if len(p.selectExt.LockTables) != 0 {
		clear(p.selectExt.LockTables)
		p.selectExt.LockTables = p.selectExt.LockTables[:0]
	}
}

func (p *Parser) extensions() *SelectExtensions {
	if p.out.Extensions == nil {
		p.resetSelectExt()
		p.out.Extensions = &p.selectExt
	}
	return p.out.Extensions
}
