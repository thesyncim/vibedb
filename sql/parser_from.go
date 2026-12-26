package sql

import "strconv"

// --- FROM and JOIN ---------------------------------------------------------

func (p *Parser) parseFrom() error {
	ref, err := p.parseTableRef(JoinNone)
	if err != nil {
		return err
	}
	if err := p.appendFromRef(ref); err != nil {
		return err
	}
	// PostgreSQL's grammar gives explicit JOIN tighter binding than the comma
	// in a from_list. The flat public AST can represent a comma after a complete
	// joined table exactly, and a comma-only tail exactly, because both lower to
	// the existing condition-free CROSS product. It cannot yet represent the
	// right-hand join tree in `a, b JOIN c ON ...` without changing ON scope (or
	// RIGHT/FULL unmatched-row multiplicity), so retain that boundary and refuse
	// the mixed tail below rather than silently building `(a CROSS b) JOIN c`.
	afterCommaItem := false
	for {
		if p.tok.kind == tokComma {
			p.advance()
			ref, err = p.parseTableRef(JoinCross)
			if err != nil {
				return err
			}
			if p.correlation != nil {
				if err := p.rejectLateralForwardAlias(ref.Alias, len(p.from)); err != nil {
					return err
				}
			}
			if err := p.appendFromRef(ref); err != nil {
				return err
			}
			afterCommaItem = true
			continue
		}
		if afterCommaItem && p.startsExplicitJoin() {
			return newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"an explicit JOIN after a comma-separated FROM item requires PostgreSQL's right-hand join grouping, which is not supported yet; put the joined tables in a derived SELECT or write an equivalent explicit join tree",
			)
		}
		done, err := p.parseJoin()
		if err != nil {
			return err
		}
		if done {
			p.out.From = p.from
			return nil
		}
	}
}

func (p *Parser) startsExplicitJoin() bool {
	return p.atKeyword(kwJoin) || p.atKeyword(kwInner) ||
		p.atKeyword(kwLeft) || p.atKeyword(kwRight) ||
		p.atKeyword(kwFull) || p.atKeyword(kwCross)
}

func (p *Parser) appendFromRef(ref TableRef) error {
	p.from = append(p.from, ref)
	p.out.From = p.from
	if len(p.from) > maxClauseItems {
		return p.errfAt(ref.Pos, "a statement may join at most %d tables", maxClauseItems)
	}
	return nil
}

// parseJoin parses one JOIN clause, reporting true when the next token does not
// open one.
func (p *Parser) parseJoin() (bool, error) {
	join := JoinInner
	switch {
	case p.acceptKeyword(kwLeft):
		join = JoinLeft
		p.acceptKeyword(kwOuter)
	case p.acceptKeyword(kwRight):
		join = JoinRight
		p.acceptKeyword(kwOuter)
	case p.acceptKeyword(kwFull):
		join = JoinFull
		p.acceptKeyword(kwOuter)
	case p.acceptKeyword(kwCross):
		join = JoinCross
	case p.atKeyword(kwOuter):
		return false, p.errHere("OUTER must follow LEFT, RIGHT, or FULL")
	case p.atKeyword(kwNatural):
		return false, newFeatureNotSupportedError(
			p.lx.src, p.tok.pos,
			"NATURAL JOIN is not supported: schemaless documents have no declared columns to infer faithfully; write USING explicitly or write ON explicitly",
		)
	}
	if join == JoinInner {
		p.acceptKeyword(kwInner)
	}
	if !p.acceptKeyword(kwJoin) {
		if join != JoinInner {
			return false, p.errHere("expected JOIN after join type")
		}
		return true, nil
	}
	ref, err := p.parseTableRef(join)
	if err != nil {
		return false, err
	}
	if p.correlation != nil {
		if err := p.rejectLateralForwardAlias(ref.Alias, len(p.from)); err != nil {
			return false, err
		}
	}
	var cond *JoinCond
	if join != JoinCross {
		if ref.Lateral != nil && p.atKeyword(kwUsing) {
			return false, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"JOIN LATERAL ... USING is not supported yet; write the equivalent ON predicate explicitly",
			)
		}
		if p.acceptKeyword(kwUsing) {
			cond, err = p.parseUsingCond(len(p.from))
		} else {
			if err := p.expectKeyword(kwOn, "ON or USING after a JOIN"); err != nil {
				return false, err
			}
			cond, err = p.parseJoinCondWithCurrent(ref)
		}
	} else if p.atKeyword(kwOn) || p.atKeyword(kwUsing) {
		return false, p.errHere("CROSS JOIN has no ON or USING condition")
	}
	if err != nil {
		return false, err
	}
	ref.On = cond
	return false, p.appendFromRef(ref)
}

// parseJoinCondWithCurrent exposes the relation currently being joined while
// validating ON syntax. Ordinary ON paths are resolved after the complete FROM
// list is parsed, but a nested predicate subquery resolves immediately in its
// child parser and must see both the accumulated left side and this relation.
// The temporary entry is removed before returning; unsupported subqueries are
// still discarded and no executable ON expression is published for them.
func (p *Parser) parseJoinCondWithCurrent(ref TableRef) (*JoinCond, error) {
	base := len(p.from)
	p.from = append(p.from, ref)
	p.out.From = p.from
	condition, err := p.parseJoinCond()
	p.from = p.from[:base]
	p.out.From = p.from
	return condition, err
}

// parseUsingCond lowers every simple name to one explicitly bound equality.
// The names remain on the condition because SQL exposes one merged,
// unqualified output per item while retaining both qualified inputs.
func (p *Parser) parseUsingCond(joinSource int) (*JoinCond, error) {
	pos := p.tok.pos
	if err := p.expect(tokLParen, "'(' after USING"); err != nil {
		return nil, err
	}
	baseKeys := len(p.joinKeyScratch)
	baseNames := len(p.joinNameScratch)
	cond, err := p.parseUsingColumns(joinSource, pos, baseKeys, baseNames)
	p.joinKeyScratch = p.joinKeyScratch[:baseKeys]
	p.joinNameScratch = p.joinNameScratch[:baseNames]
	return cond, err
}

func (p *Parser) parseUsingColumns(joinSource, pos, baseKeys, baseNames int) (*JoinCond, error) {
	for {
		path, err := p.parsePath(false)
		if err != nil {
			return nil, err
		}
		// USING has supplied both bindings, so remove parsePath's unresolved
		// registration and clone it into the two explicit operands.
		if n := len(p.pending); n != 0 && p.pending[n-1].path == path {
			p.pending = p.pending[:n-1]
		}
		if len(path.Segments) != 1 || path.Segments[0].IsIndex {
			return nil, p.errAt(path.Pos, "USING accepts simple field names")
		}
		name := path.Segments[0].Key
		for _, previous := range p.joinNameScratch[baseNames:] {
			if previous == name {
				return nil, p.errfAt(path.Pos, "USING column %q is listed twice", name)
			}
		}
		left := p.boundPath(path, joinSource-1)
		if merged := p.priorUsingMerge(name, joinSource); merged != 0 {
			left.MergedUsing = int32(merged)
		} else if joinSource > 1 {
			return nil, p.errfAt(path.Pos,
				"USING column %q is ambiguous on the accumulated left relation; qualify an ON condition, or merge that name in an earlier USING clause",
				name)
		}
		right := p.boundPath(path, joinSource)
		p.joinKeyScratch = append(p.joinKeyScratch, JoinKeyCond{
			Left: left, Right: right, Pos: path.Pos,
		})
		p.joinNameScratch = append(p.joinNameScratch, name)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after USING"); err != nil {
		return nil, err
	}
	keys := p.joinKeyScratch[baseKeys:]
	keyRun := p.keys.allocDirty(len(keys))
	copy(keyRun, keys)
	names := p.joinNameScratch[baseNames:]
	nameRun := p.names.allocDirty(len(names))
	copy(nameRun, names)
	cond := p.conds.one()
	*cond = JoinCond{
		Left: keyRun[0].Left, Right: keyRun[0].Right, Keys: keyRun,
		Using: true, UsingColumns: nameRun, Pos: pos,
	}
	return cond, nil
}

func (p *Parser) priorUsingMerge(name string, before int) int {
	for i := before - 1; i >= 1; i-- {
		cond := p.from[i].On
		if cond == nil || !cond.Using {
			continue
		}
		for _, column := range cond.UsingColumns {
			if column == name {
				return i
			}
		}
	}
	return 0
}

// boundPath clones a parser-owned path without registering it for deferred
// name resolution. This is used only by USING, whose unqualified name is
// intentionally bound to both sides of the join.
func (p *Parser) boundPath(path *PathExpr, source int) *PathExpr {
	clone := p.paths.one()
	segments := p.segs.allocDirty(len(path.Segments))
	copy(segments, path.Segments)
	*clone = PathExpr{Source: source, JSONStep: path.JSONStep, Segments: segments, Pos: path.Pos}
	return clone
}

func (p *Parser) parseTableRef(join JoinKind) (TableRef, error) {
	ref := TableRef{Join: join, Pos: p.tok.pos}
	if p.atKeyword(kwLateral) {
		lateralPos := p.tok.pos
		if join == JoinNone {
			return ref, newFeatureNotSupportedError(
				p.lx.src, p.tok.pos,
				"a leading LATERAL item has no preceding explicit FROM source in this dialect; write CROSS JOIN LATERAL after the source it may reference",
			)
		}
		p.advance()
		if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "UNNEST") {
			head := p.tok
			p.advance()
			if p.tok.kind != tokLParen {
				return ref, p.errHere("expected '(' after LATERAL UNNEST")
			}
			ref.Pos = head.pos
			return p.parseUnnestTableRef(ref, head.pos)
		}
		if p.tok.kind != tokLParen {
			return ref, p.errHere(
				"LATERAL must be followed by a parenthesized SELECT derived table or a function call",
			)
		}
		ref.Pos = p.tok.pos
		return p.parseDerivedTableRef(ref, p.beginLateralCapture(lateralPos))
	}
	switch p.tok.kind {
	case tokIdent:
		if tokenTextEqual(p.tok, "UNNEST") {
			head := p.tok
			p.advance()
			if p.tok.kind == tokLParen {
				return p.parseUnnestTableRef(ref, head.pos)
			}
			return p.finishPlainTableName(ref, head)
		}
		if tokenTextEqual(p.tok, "GENERATE_SERIES") {
			head := p.tok
			p.advance()
			if p.tok.kind == tokLParen {
				return p.parseGenerateSeriesTableRef(ref, head.pos)
			}
			return p.finishPlainTableName(ref, head)
		}
		if err := p.checkNameable("a table name"); err != nil {
			return ref, err
		}
	case tokQuotedIdent:
	case tokLParen:
		return p.parseDerivedTableRef(ref, nil)
	default:
		return ref, p.errHere("expected a table name")
	}
	if p.tok.text == "" {
		return ref, p.errHere("a table name may not be empty")
	}
	headTok := p.tok
	ref.Name = p.internToken(p.tok)
	p.advance()
	defaultAlias := ref.Name
	qualified := p.tok.kind == tokDot
	if qualified {
		var schemaPrefix string
		isPublic := false
		switch {
		case equalFoldASCII(ref.Name, "pg_catalog"):
			schemaPrefix = "pg_catalog"
		case equalFoldASCII(ref.Name, "information_schema"):
			schemaPrefix = "information_schema"
		case equalFoldASCII(ref.Name, "pg_temp"):
			schemaPrefix = "pg_temp"
		case isPublicSchemaToken(headTok):
			isPublic = true
		default:
			return ref, p.errHere("qualified table names (schema.table) are not supported: a dotted name here would be indistinguishable from a range variable and a field")
		}
		p.advance() // '.'
		switch p.tok.kind {
		case tokIdent:
			if err := p.checkNameable("a catalog table name"); err != nil {
				return ref, err
			}
		case tokQuotedIdent:
		default:
			if isPublic {
				return ref, p.errHere("expected a table name after public.")
			}
			return ref, p.errHere("expected a catalog table name after " + schemaPrefix + ".")
		}
		if p.tok.text == "" {
			return ref, p.errHere("a catalog table name may not be empty")
		}
		tableName := p.internToken(p.tok)
		p.advance()
		if isPublic {
			ref.Name = tableName
		} else {
			ref.Name = qualifySchemaTable(schemaPrefix, tableName)
		}
		defaultAlias = tableName
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	// The alias defaults to the table name, so resolution compares
	// against one field rather than two and can never disagree about which of
	// them a qualified path meant.
	ref.Alias, ref.HasAlias = defaultAlias, alias != ""
	if ref.HasAlias {
		ref.Alias = alias
	}
	// As in PostgreSQL, a name with its schema never means a WITH name.
	if definition := p.lookupCTE(ref.Name); definition != nil && !qualified {
		ref.Kind = RelationCTE
		ref.Query = definition.Query
	}
	return ref, p.rejectDuplicateRangeAlias(ref)
}

// parseDerivedTableRef parses the parenthesized SELECT of a derived relation.
// The nested statement uses the same child-parser path as predicate subqueries,
// which preserves independent FROM scope, arena ownership, nesting limits,
// cancellation, position rebasing, and placeholder accounting in one place.
// parseUnnestTableRef lowers PostgreSQL FROM unnest(ARRAY[...], ...) [WITH ORDINALITY] [AS alias [(c1, c2, ...)]]
// directly into a native RelationDerived VALUES relation so joins, filters,
// ordering, CTEs, and distributed execution work with zero extra runtime code.
func (p *Parser) parseUnnestTableRef(ref TableRef, pos int) (TableRef, error) {
	p.advance() // '('
	if !p.unnestArgsAreLiteralArrays() {
		return p.parseUnnestFunctionRef(ref, pos)
	}
	var spans [16]struct{ start, n int }
	var flatBuf [32]SetValue
	flat := flatBuf[:0]
	numArrays := 0
	maxLen := 0
	for {
		if numArrays >= len(spans) {
			return ref, p.errHere("UNNEST(...) supports at most 16 array arguments")
		}
		if p.tok.kind != tokIdent || !tokenTextEqual(p.tok, "ARRAY") {
			return ref, p.errHere("UNNEST(...) cannot mix ARRAY[...] literal arguments with array expressions")
		}
		p.advance()
		if err := p.expect(tokLBracket, "'[' after ARRAY inside UNNEST"); err != nil {
			return ref, err
		}
		start := len(flat)
		if p.tok.kind != tokRBracket {
			for {
				valPos := p.tok.pos
				if p.acceptKeyword(kwNull) {
					flat = append(flat, SetValue{Null: true, Pos: valPos})
				} else {
					op, err := p.parseOperand()
					if err != nil {
						return ref, err
					}
					flat = append(flat, SetValue{Operand: op, Pos: valPos})
				}
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
		}
		if err := p.expect(tokRBracket, "']' after ARRAY[...] in UNNEST"); err != nil {
			return ref, err
		}
		n := len(flat) - start
		spans[numArrays] = struct{ start, n int }{start: start, n: n}
		numArrays++
		if n > maxLen {
			maxLen = n
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after UNNEST(...)"); err != nil {
		return ref, err
	}
	withOrdinality := false
	if p.atKeyword(kwWith) {
		peek := p.lx
		if tokenTextEqual(peek.next(), "ORDINALITY") {
			p.advance() // WITH
			p.advance() // ORDINALITY
			withOrdinality = true
		}
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	if alias == "" {
		alias = "unnest"
	}
	numCols := numArrays
	if withOrdinality {
		numCols++
	}
	colNames := p.names.allocDirty(numCols)
	if numCols == 1 {
		colNames[0] = alias
	} else {
		var colBuf [24]byte
		for i := 0; i < numArrays; i++ {
			colBuf = [24]byte{'c', 'o', 'l', 'u', 'm', 'n'}
			colNames[i] = p.intern(strconv.AppendInt(colBuf[:6], int64(i+1), 10))
		}
		if withOrdinality {
			colNames[numCols-1] = "ordinality"
		}
	}
	if p.tok.kind == tokLParen {
		p.advance()
		var parsedBuf [8]string
		parsed := parsedBuf[:0]
		for {
			cn, err := p.parseAliasName("column alias after UNNEST(...) AS alias(")
			if err != nil {
				return ref, err
			}
			parsed = append(parsed, cn)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')' after UNNEST column alias"); err != nil {
			return ref, err
		}
		if len(parsed) > numCols {
			return ref, p.errHere("too many column aliases for UNNEST(...)")
		}
		copy(colNames, parsed)
	}
	rows := make([]SetValuesRow, maxLen)
	allVals := make([]SetValue, maxLen*numCols)
	var ordBuf [24]byte
	for rowIdx := 0; rowIdx < maxLen; rowIdx++ {
		vals := allVals[rowIdx*numCols : (rowIdx+1)*numCols]
		rowPos := pos
		for colIdx := 0; colIdx < numArrays; colIdx++ {
			sp := spans[colIdx]
			if rowIdx < sp.n {
				vals[colIdx] = flat[sp.start+rowIdx]
				if colIdx == 0 {
					rowPos = vals[0].Pos
				}
			} else {
				vals[colIdx] = SetValue{Null: true, Pos: pos}
			}
		}
		if withOrdinality {
			ordText := p.intern(strconv.AppendInt(ordBuf[:0], int64(rowIdx+1), 10))
			vals[numCols-1] = SetValue{
				Operand: Operand{Kind: OperandNumber, Text: ordText, Pos: pos},
				Pos:     pos,
			}
		}
		rows[rowIdx] = SetValuesRow{Values: vals, Pos: rowPos}
	}
	return p.buildDerivedValuesTableRef(ref, alias, colNames, rows, pos), nil
}

// atArrayConstructor reports whether the next tokens are ARRAY '['.
// unnestArgsAreLiteralArrays reports whether every UNNEST argument ahead is an
// ARRAY[...] of literals, NULLs, and placeholders. That form lowers to a
// VALUES relation; anything else is a general array expression.
func (p *Parser) unnestArgsAreLiteralArrays() bool {
	lx := p.lx
	tok := p.tok
	for {
		if tok.kind != tokIdent || !tokenTextEqual(tok, "ARRAY") {
			return false
		}
		if tok = lx.next(); tok.kind != tokLBracket {
			return false
		}
		tok = lx.next()
		for tok.kind != tokRBracket {
			switch {
			case tok.kind == tokString, tok.kind == tokNumber, tok.kind == tokParam,
				tok.kind == tokMinus, tok.kind == tokComma:
			case tok.kind == tokIdent && (tok.kw == kwNull || tok.kw == kwTrue || tok.kw == kwFalse):
			default:
				return false
			}
			tok = lx.next()
		}
		tok = lx.next()
		switch tok.kind {
		case tokRParen:
			return true
		case tokComma:
			tok = lx.next()
		default:
			return false
		}
	}
}

// atFunctionCall reports whether an unquoted identifier followed by '(' is
// next.
func (p *Parser) atFunctionCall() bool {
	if p.tok.kind != tokIdent {
		return false
	}
	peek := p.lx
	return peek.next().kind == tokLParen
}

func (p *Parser) atArrayConstructor() bool {
	if p.tok.kind != tokIdent || !tokenTextEqual(p.tok, "ARRAY") {
		return false
	}
	peek := p.lx
	return peek.next().kind == tokLBracket
}

// parseUnnestFunctionRef parses FROM unnest(expr [, ...]) [WITH ORDINALITY]
// [AS alias [(c1, ...)]] whose arguments are array expressions rather than
// ARRAY[...] literal lists. The call stays a RelationFunction item evaluated
// at execution time; argument paths may name earlier FROM items (implicit
// LATERAL) or, inside a subquery, outer relations.
func (p *Parser) parseUnnestFunctionRef(ref TableRef, pos int) (TableRef, error) {
	fn := &TableFunction{Kind: TableFunctionUnnest}
	scope := funcArgScope{start: len(p.pending), limit: len(p.from)}
	for {
		if len(fn.Args) >= 16 {
			return ref, p.errHere("UNNEST(...) supports at most 16 array arguments")
		}
		arg, err := p.parseScalarExpression(scalarJoin)
		if err != nil {
			return ref, err
		}
		fn.Args = append(fn.Args, arg)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after UNNEST(...)"); err != nil {
		return ref, err
	}
	scope.end = len(p.pending)
	if scope.end > scope.start {
		p.funcArgScopes = append(p.funcArgScopes, scope)
	}
	if p.atKeyword(kwWith) {
		peek := p.lx
		if tokenTextEqual(peek.next(), "ORDINALITY") {
			p.advance() // WITH
			p.advance() // ORDINALITY
			fn.Ordinality = true
		}
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	hasAlias := alias != ""
	if !hasAlias {
		alias = "unnest"
	}
	numCols := len(fn.Args)
	if fn.Ordinality {
		numCols++
	}
	fn.Columns = p.names.allocDirty(numCols)
	for i := range fn.Args {
		// PostgreSQL names a single-column function's output after the table
		// alias, and every unaliased unnest column "unnest".
		fn.Columns[i] = "unnest"
		if len(fn.Args) == 1 {
			fn.Columns[i] = alias
		}
	}
	if fn.Ordinality {
		fn.Columns[numCols-1] = "ordinality"
	}
	if p.tok.kind == tokLParen {
		p.advance()
		n := 0
		for {
			cn, err := p.parseAliasName("column alias after UNNEST(...) AS alias(")
			if err != nil {
				return ref, err
			}
			if n >= numCols {
				return ref, p.errHere("too many column aliases for UNNEST(...)")
			}
			fn.Columns[n] = cn
			n++
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')' after UNNEST column alias"); err != nil {
			return ref, err
		}
	}
	ref.Kind = RelationFunction
	ref.Function = fn
	ref.Name = ""
	ref.Alias = alias
	ref.HasAlias = hasAlias
	ref.Pos = pos
	return ref, p.rejectDuplicateRangeAlias(ref)
}

// parseGenerateSeriesTableRef lowers PostgreSQL FROM generate_series(start, stop [, step]) [AS alias [(col)]]
// into a native RelationDerived VALUES relation.
func (p *Parser) parseGenerateSeriesTableRef(ref TableRef, pos int) (TableRef, error) {
	p.advance() // '('
	parseIntArg := func(label string) (int64, error) {
		neg := false
		if p.tok.kind == tokMinus {
			neg = true
			p.advance()
		} else if p.tok.kind == tokPlus {
			p.advance()
		}
		if p.tok.kind != tokNumber {
			return 0, p.errHere("generate_series " + label + " must be an integer literal")
		}
		v, err := strconv.ParseInt(p.tok.text, 10, 64)
		if err != nil {
			return 0, p.errHere("generate_series " + label + " must be a 64-bit integer")
		}
		if neg {
			v = -v
		}
		p.advance()
		return v, nil
	}
	startVal, err := parseIntArg("start")
	if err != nil {
		return ref, err
	}
	if err := p.expect(tokComma, "',' after generate_series start"); err != nil {
		return ref, err
	}
	stopVal, err := parseIntArg("stop")
	if err != nil {
		return ref, err
	}
	stepVal := int64(1)
	if p.tok.kind == tokComma {
		p.advance()
		stepVal, err = parseIntArg("step")
		if err != nil {
			return ref, err
		}
		if stepVal == 0 {
			return ref, p.errHere("generate_series step size cannot equal zero")
		}
	}
	if err := p.expect(tokRParen, "')' after generate_series(...)"); err != nil {
		return ref, err
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	if alias == "" {
		alias = "generate_series"
	}
	colName := alias
	if p.tok.kind == tokLParen {
		p.advance()
		colName, err = p.parseAliasName("column alias after generate_series(...) AS alias(")
		if err != nil {
			return ref, err
		}
		if err := p.expect(tokRParen, "')' after generate_series column alias"); err != nil {
			return ref, err
		}
	}
	const maxGenerateSeriesRows = 1_000_000
	var ucount uint64
	if stepVal > 0 && startVal <= stopVal {
		ucount = (uint64(stopVal)-uint64(startVal))/uint64(stepVal) + 1
	} else if stepVal < 0 && startVal >= stopVal {
		ucount = (uint64(startVal)-uint64(stopVal))/uint64(-stepVal) + 1
	}
	if ucount > maxGenerateSeriesRows {
		return ref, p.errfHere("generate_series produces %d rows, exceeding maximum %d", ucount, maxGenerateSeriesRows)
	}
	var rows []SetValuesRow
	if ucount > 0 {
		n := int(ucount)
		rows = make([]SetValuesRow, n)
		allVals := make([]SetValue, n)
		var numBuf [24]byte
		v := startVal
		for idx := 0; idx < n; idx++ {
			txt := p.intern(strconv.AppendInt(numBuf[:0], v, 10))
			allVals[idx] = SetValue{Operand: Operand{Kind: OperandNumber, Text: txt, Pos: pos}, Pos: pos}
			rows[idx] = SetValuesRow{
				Values: allVals[idx : idx+1 : idx+1],
				Pos:    pos,
			}
			if idx+1 < n {
				v += stepVal
			}
		}
	}
	colNames := [1]string{colName}
	return p.buildDerivedValuesTableRef(ref, alias, colNames[:], rows, pos), nil
}

func (p *Parser) finishPlainTableName(ref TableRef, head token) (TableRef, error) {
	ref.Name = p.internToken(head)
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	ref.Alias, ref.HasAlias = ref.Name, alias != ""
	if alias != "" {
		ref.Alias = alias
	}
	return ref, nil
}

// derivedValuesPack packs the five wrapper structs of a synthetic VALUES
// derived relation into one heap allocation instead of five.
type derivedValuesPack struct {
	query   SelectStmt
	first   SelectStmt
	setExpr SetExpression
	root    SetExpr
	values  SetValuesOperand
}

func (p *Parser) buildDerivedValuesTableRef(
	ref TableRef,
	alias string,
	colNames []string,
	rows []SetValuesRow,
	pos int,
) TableRef {
	cols := make([]ResultColumn, len(colNames))
	outputs := make([]SetOutputColumn, len(colNames))
	for i, cn := range colNames {
		cols[i] = ResultColumn{Alias: cn, Pos: pos}
		outputs[i] = SetOutputColumn{Name: cn, Pos: pos}
	}
	pack := derivedValuesPack{
		values: SetValuesOperand{Rows: rows, Pos: pos},
		first:  SelectStmt{Columns: cols},
	}
	pack.root = SetExpr{
		Kind:    SetValuesExpr,
		Values:  &pack.values,
		First:   &pack.first,
		Columns: len(colNames),
		Pos:     pos,
		End:     -1,
	}
	pack.setExpr = SetExpression{
		Root:    &pack.root,
		First:   &pack.first,
		Outputs: outputs,
		Pos:     pos,
	}
	pack.query = SelectStmt{
		Columns: cols,
		Set:     &pack.setExpr,
	}
	ref.Kind = RelationDerived
	ref.Query = &pack.query
	ref.Alias = alias
	ref.HasAlias = true
	return ref
}

func (p *Parser) parseDerivedTableRef(
	ref TableRef,
	capture *correlationCapture,
) (TableRef, error) {
	p.advance() // consume '('
	if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) && !p.atKeyword(kwValues) {
		return ref, p.errHere("expected SELECT, WITH or VALUES in a derived table")
	}
	var scope *correlationRangeScope
	if capture != nil {
		scope = &capture.scope
	}
	query, err := p.parseSubqueryScopedInternal(false, scope, capture, true)
	if err != nil {
		return ref, err
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	if alias == "" {
		return ref, p.errHere("a derived table requires a non-empty alias, written AS alias or directly after ')'")
	}
	if p.tok.kind == tokLParen {
		if err := p.parseDerivedColumnAliases(query); err != nil {
			return ref, err
		}
	}
	ref.Kind = RelationDerived
	ref.Query = query
	ref.Alias = alias
	ref.HasAlias = true
	if capture != nil {
		ref.Lateral = p.finishLateralCapture(capture)
		if len(ref.Lateral.Bindings) != 0 &&
			(ref.Join == JoinRight || ref.Join == JoinFull) {
			kind := "RIGHT"
			if ref.Join == JoinFull {
				kind = "FULL"
			}
			return ref, p.errfAt(ref.Lateral.Bindings[0].Pos,
				"%s JOIN LATERAL cannot correlate to its left side; use INNER, CROSS, or LEFT JOIN LATERAL, or remove the outer reference",
				kind,
			)
		}
	}
	return ref, p.rejectDuplicateRangeAlias(ref)
}

func (p *Parser) beginLateralCapture(pos int) *correlationCapture {
	state := p.correlationState()
	capture := state.captures.one()
	capture.owner = p
	capture.bindingBase = len(state.bindingScratch)
	capture.referenceBase = len(state.referenceScratch)
	capture.forwardBase = len(state.forward)
	capture.source = len(p.from)
	capture.pos = pos
	capture.scope = correlationRangeScope{
		parser: p,
		limit:  len(p.from),
		outer:  state.outerRanges,
	}
	return capture
}

func (p *Parser) finishLateralCapture(capture *correlationCapture) *LateralSpec {
	return p.finishCorrelationCapture(capture, true, true)
}

// finishCorrelationCapture freezes one capture into exact first-reference
// order. keepEmpty is reserved for authored LATERAL: predicate subqueries use
// a nil sidecar when no outer path was captured. keepForward preserves the
// candidates a LATERAL body may have named before their outer JOIN is parsed.
func (p *Parser) finishCorrelationCapture(
	capture *correlationCapture,
	keepEmpty, keepForward bool,
) *CorrelationSpec {
	if capture == nil || capture.owner != p || p.correlation == nil {
		return nil
	}
	state := p.correlation
	bindings := state.bindingScratch[capture.bindingBase:]
	if len(bindings) == 0 && !keepEmpty {
		state.bindingScratch = state.bindingScratch[:capture.bindingBase]
		state.referenceScratch = state.referenceScratch[:capture.referenceBase]
		if !keepForward {
			state.forward = state.forward[:capture.forwardBase]
		}
		return nil
	}
	var run []CorrelationBinding
	if len(bindings) != 0 {
		run = state.bindings.allocDirty(len(bindings))
		for i := range bindings {
			run[i] = bindings[i].binding
			run[i].Pos = bindings[i].path.Pos
		}
		// Nested LATERAL bodies are parsed before their containing SELECT's
		// deferred paths are resolved. Sort by the first occurrence's byte
		// position so the public slot order remains lexical rather than an
		// artifact of parser traversal. The insertion sort is allocation-free
		// and correlation lists are bounded by the statement item limits.
		for i := 1; i < len(run); i++ {
			binding := run[i]
			j := i
			for j > 0 && binding.Pos < run[j-1].Pos {
				run[j] = run[j-1]
				j--
			}
			run[j] = binding
		}
	}
	references := state.referenceScratch[capture.referenceBase:]
	var referenceRun []CorrelationReference
	if len(references) != 0 {
		referenceRun = state.references.allocDirty(len(references))
		for i := range references {
			old := &bindings[references[i].binding].binding
			binding := 0
			for j := range run {
				if run[j].Depth == old.Depth && run[j].Source == old.Source &&
					sameSegments(run[j].Segments, old.Segments) {
					binding = j
					break
				}
			}
			referenceRun[i] = CorrelationReference{
				Path: references[i].path, Binding: binding,
			}
		}
	}
	spec := state.specs.one()
	spec.Bindings = run
	spec.References = referenceRun
	spec.Decorrelated = keepEmpty && len(run) == 0
	spec.Pos = capture.pos
	state.bindingScratch = state.bindingScratch[:capture.bindingBase]
	state.referenceScratch = state.referenceScratch[:capture.referenceBase]
	if !keepForward {
		state.forward = state.forward[:capture.forwardBase]
	}
	return spec
}

// A VALUES operand has a fixed width and synthetic names column1, column2,
// etc. Replace the named prefix on this child only. A general SELECT may
// defer its width (for instance until a wildcard is expanded).
func (p *Parser) parseDerivedColumnAliases(query *SelectStmt) error {
	values := query.Set != nil && query.Set.Root.Kind == SetValuesExpr
	pos := p.tok.pos
	p.advance() // consume '('
	items := 0
	for {
		switch p.tok.kind {
		case tokError:
			return p.errHere(p.tok.text)
		case tokIdent, tokQuotedIdent:
			if p.tok.text == "" {
				return p.errHere("a derived-table column alias may not be empty")
			}
		default:
			return p.errHere("expected a column name in the derived-table alias list")
		}
		if values {
			if items >= len(query.Columns) {
				return p.errHere("more column aliases than VALUES columns")
			}
			name := p.internToken(p.tok)
			query.Columns[items].Alias = name
			query.Set.Outputs[items].Name = name
		}
		items++
		if items > maxClauseItems {
			return p.errfAt(pos,
				"a derived-table alias list may hold at most %d columns", maxClauseItems)
		}
		p.advance()
		if p.tok.kind == tokRParen {
			if values {
				p.advance()
				return nil
			}
			return newFeatureNotSupportedError(
				p.lx.src,
				pos,
				"derived-table column alias lists are not supported yet; name each inner SELECT output with AS instead",
			)
		}
		if p.tok.kind != tokComma {
			return p.errHere("expected ',' or ')' after a derived-table column alias")
		}
		p.advance()
	}
}

func (p *Parser) rejectDuplicateRangeAlias(ref TableRef) error {
	for i := range p.from {
		if p.from[i].Alias == ref.Alias {
			return p.errfAt(ref.Pos, "range variable %q is declared twice; give one of them a distinct AS alias", ref.Alias)
		}
	}
	return nil
}

// parseTableAlias parses an optional table alias, with or without AS. Unlike a
// column alias the bare form is accepted, because `FROM users u` is the shape
// every join is written in and there is no adjacent path for it to be confused
// with. A bare alias may not be a keyword, so the clause keyword that follows a
// table reference is never eaten as its name.
func (p *Parser) parseTableAlias() (string, error) {
	if p.atKeyword(kwAs) {
		savedLx, savedTok := p.lx, p.tok
		p.advance()
		if tokenTextEqual(p.tok, "OF") {
			p.lx, p.tok = savedLx, savedTok
			return "", nil
		}
		return p.parseAliasName("an alias after AS")
	}
	if p.tok.kind == tokQuotedIdent || (p.tok.kind == tokIdent && !reserved(p.tok.kw) && !tokenTextEqual(p.tok, "FOR")) {
		return p.parseAliasName("an alias")
	}
	return "", nil
}

// parseAsOfSystemTime parses an optional `AS OF SYSTEM TIME <expr>` clause
// immediately following the FROM clause. Supported expressions:
//   - string literal (e.g. '-5s', '-500ms', '2026-05-01T12:00:00Z')
//   - numeric literal (optional leading '-' plus integer/decimal)
//   - follower_read_timestamp()
func (p *Parser) parseAsOfSystemTime() error {
	if !p.atKeyword(kwAs) {
		return nil
	}
	startPos := p.tok.pos
	savedLx, savedTok := p.lx, p.tok
	p.advance()
	if !tokenTextEqual(p.tok, "OF") {
		p.lx, p.tok = savedLx, savedTok
		return nil
	}
	p.advance()
	if !tokenTextEqual(p.tok, "SYSTEM") {
		return p.errHere("expected SYSTEM after AS OF")
	}
	p.advance()
	if !tokenTextEqual(p.tok, "TIME") {
		return p.errHere("expected TIME after AS OF SYSTEM")
	}
	p.advance()
	clause := AsOfSystemTime{Pos: startPos}
	switch p.tok.kind {
	case tokString:
		clause.Raw = p.internToken(p.tok)
		p.advance()
	case tokMinus:
		p.advance()
		if p.tok.kind != tokNumber {
			return p.errHere("expected number after '-' in AS OF SYSTEM TIME")
		}
		clause.Raw = "-" + p.internToken(p.tok)
		p.advance()
	case tokNumber:
		clause.Raw = p.internToken(p.tok)
		p.advance()
	case tokIdent:
		if !tokenTextEqual(p.tok, "FOLLOWER_READ_TIMESTAMP") {
			return p.errHere("AS OF SYSTEM TIME expects a timestamp/duration literal or follower_read_timestamp()")
		}
		p.advance()
		if p.tok.kind != tokLParen {
			return p.errHere("expected '(' after follower_read_timestamp")
		}
		p.advance()
		if p.tok.kind != tokRParen {
			return p.errHere("expected ')' after follower_read_timestamp(")
		}
		p.advance()
		clause.FollowerRead = true
	default:
		return p.errHere("AS OF SYSTEM TIME expects a timestamp/duration literal or follower_read_timestamp()")
	}
	clause.EndPos = p.tok.pos
	if p.tok.kind == tokEOF {
		clause.EndPos = len(p.lx.src)
	}
	p.extensions().AsOf = &clause
	return nil
}

// parseJoinCond parses the complete ON predicate. Resolution later extracts
// every top-level cross-input equality as a composite hash key; the remaining
// expression is evaluated as a residual during pair formation.
func (p *Parser) parseJoinCond() (*JoinCond, error) {
	pos := p.tok.pos
	expr, err := p.parseExpr(ctxJoin)
	if err != nil {
		return nil, err
	}
	cond := p.conds.one()
	*cond = JoinCond{Expr: expr, Pos: pos}
	return cond, nil
}
