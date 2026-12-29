package sql

import (
	"slices"
	"strconv"

	"github.com/thesyncim/vibeexpr/pginput"
)

func (p *Parser) acceptWithOrdinality() bool {
	if p.atKeyword(kwWith) {
		peek := p.lx
		if tokenTextEqual(peek.next(), "ORDINALITY") {
			p.advance() // WITH
			p.advance() // ORDINALITY
			return true
		}
	}
	return false
}

func (p *Parser) parseUnnestColumnAliases(colNames []string) error {
	if p.tok.kind != tokLParen {
		return nil
	}
	p.advance()
	n := 0
	for {
		cn, err := p.parseAliasName("column alias after UNNEST(...) AS alias(")
		if err != nil {
			return err
		}
		if n >= len(colNames) {
			return p.errHere("too many column aliases for UNNEST(...)")
		}
		colNames[n] = cn
		n++
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	return p.expect(tokRParen, "')' after UNNEST column alias")
}

// parseDerivedTableRef parses the parenthesized SELECT of a derived relation.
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
	withOrdinality := p.acceptWithOrdinality()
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
	if err := p.parseUnnestColumnAliases(colNames); err != nil {
		return ref, err
	}
	state := p.setState()
	rows := state.rows.allocDirty(maxLen)
	allVals := state.values.allocDirty(maxLen * numCols)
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
	fn.Ordinality = p.acceptWithOrdinality()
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
	if err := p.parseUnnestColumnAliases(fn.Columns); err != nil {
		return ref, err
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
		if p.tok.kind == tokString {
			raw := p.internToken(p.tok)
			strPos := p.tok.pos
			p.advance()
			bits := 64
			if p.tok.kind == tokDoubleColon {
				p.advance()
				if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog") {
					p.advance()
					if err := p.expect(tokDot, "'.' after pg_catalog"); err != nil {
						return 0, err
					}
				}
				if p.tok.kind != tokIdent {
					return 0, p.errHere("expected integer type after '::' in generate_series")
				}
				switch {
				case equalFoldASCII(p.tok.text, "int2"), equalFoldASCII(p.tok.text, "smallint"):
					bits = 16
				case equalFoldASCII(p.tok.text, "int4"), equalFoldASCII(p.tok.text, "int"), equalFoldASCII(p.tok.text, "integer"):
					bits = 32
				case equalFoldASCII(p.tok.text, "int8"), equalFoldASCII(p.tok.text, "bigint"):
					bits = 64
				default:
					return 0, p.errHere("generate_series " + label + " must be an integer literal")
				}
				p.advance()
			}
			v, err := pginput.Integer(raw, bits, nil)
			if err != nil {
				return 0, p.errAt(strPos, "generate_series "+label+" must be a 64-bit integer")
			}
			return v, nil
		}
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
		raw := p.tok.text
		if neg {
			raw = "-" + raw
		}
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return 0, p.errHere("generate_series " + label + " must be a 64-bit integer")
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
			return ref, p.errHere("step size cannot equal zero")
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
		state := p.setState()
		rows = state.rows.allocDirty(n)
		allVals := state.values.allocDirty(n)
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

// parseScalarFuncTableRef lowers FROM parse_ident(...) [AS alias] into a
// single-row derived SELECT whose lone output column carries the function result.
func (p *Parser) parseScalarFuncTableRef(fnName string, ref TableRef, pos int) (TableRef, error) {
	expr, err := p.parseBuiltinScalarFunc(fnName, scalarSelect)
	if err != nil {
		return ref, err
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return ref, err
	}
	if alias == "" {
		alias = fnName
	}
	state := p.setState()
	cols := state.columns.allocDirty(1)
	outputs := state.outputs.allocDirty(1)
	cols[0] = ResultColumn{Alias: alias, Scalar: expr, Pos: pos}
	outputs[0] = SetOutputColumn{Name: alias, Pos: pos}
	query := state.firsts.one()
	*query = SelectStmt{Columns: cols}
	ref.Kind = RelationDerived
	ref.Query = query
	ref.Alias = alias
	ref.HasAlias = true
	ref.Pos = pos
	return ref, p.rejectDuplicateRangeAlias(ref)
}

func (p *Parser) buildDerivedValuesTableRef(
	ref TableRef,
	alias string,
	colNames []string,
	rows []SetValuesRow,
	pos int,
) TableRef {
	state := p.setState()
	cols := state.columns.allocDirty(len(colNames))
	outputs := state.outputs.allocDirty(len(colNames))
	for i, cn := range colNames {
		cols[i] = ResultColumn{Alias: cn, Pos: pos}
		outputs[i] = SetOutputColumn{Name: cn, Pos: pos}
	}
	values := state.operands.one()
	*values = SetValuesOperand{Rows: rows, Pos: pos}
	first := state.firsts.one()
	*first = SelectStmt{Columns: cols}
	root := state.nodes.one()
	*root = SetExpr{
		Kind:    SetValuesExpr,
		Values:  values,
		First:   first,
		Columns: len(colNames),
		Pos:     pos,
		End:     -1,
	}
	setExpr := state.setExprs.one()
	*setExpr = SetExpression{
		Root:    root,
		First:   first,
		Outputs: outputs,
		Pos:     pos,
	}
	query := state.firsts.one()
	*query = SelectStmt{
		Columns: cols,
		Set:     setExpr,
	}
	ref.Kind = RelationDerived
	ref.Query = query
	ref.Alias = alias
	ref.HasAlias = true
	return ref
}

func (p *Parser) parseDerivedTableRef(
	ref TableRef,
	capture *correlationCapture,
) (TableRef, error) {
	p.advance() // consume '('
	if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) && !p.atKeyword(kwValues) && !p.atKeyword(kwTable) {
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
		count, err := p.parseDerivedColumnAliases(query)
		if err != nil {
			return ref, err
		}
		ref.ColumnAliasCount = count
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
	defer func() {
		state.bindingScratch = state.bindingScratch[:capture.bindingBase]
		state.referenceScratch = state.referenceScratch[:capture.referenceBase]
		if !keepForward {
			state.forward = state.forward[:capture.forwardBase]
		}
	}()
	bindings := state.bindingScratch[capture.bindingBase:]
	if len(bindings) == 0 && !keepEmpty {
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
					slices.Equal(run[j].Segments, old.Segments) {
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
	return spec
}

// A VALUES operand has a fixed width and synthetic names column1, column2,
// etc. Replace the named prefix on this child only. A general SELECT may
// defer its width (for instance until a wildcard is expanded).
func (p *Parser) parseDerivedColumnAliases(query *SelectStmt) (int, error) {
	values := query.Set != nil && query.Set.Root.Kind == SetValuesExpr
	tableExpr := query.Set != nil && query.Set.Root.Kind == SetTableExpr
	pos := p.tok.pos
	p.advance() // consume '('
	items := 0
	for {
		switch p.tok.kind {
		case tokError:
			return 0, p.errHere(p.tok.text)
		case tokIdent, tokQuotedIdent:
			if p.tok.text == "" {
				return 0, p.errHere("a derived-table column alias may not be empty")
			}
		default:
			return 0, p.errHere("expected a column name in the derived-table alias list")
		}
		if values {
			if items >= len(query.Columns) {
				return 0, p.errHere("more column aliases than VALUES columns")
			}
			name := p.internToken(p.tok)
			query.Columns[items].Alias = name
			query.Set.Outputs[items].Name = name
		}
		items++
		if items > maxClauseItems {
			return 0, p.errfAt(pos,
				"a derived-table alias list may hold at most %d columns", maxClauseItems)
		}
		p.advance()
		if p.tok.kind == tokRParen {
			if values {
				p.advance()
				return 0, nil
			}
			if tableExpr {
				p.advance()
				return items, nil
			}
			return 0, newFeatureNotSupportedError(
				p.lx.src,
				pos,
				"derived-table column alias lists are not supported yet; name each inner SELECT output with AS instead",
			)
		}
		if p.tok.kind != tokComma {
			return 0, p.errHere("expected ',' or ')' after a derived-table column alias")
		}
		p.advance()
	}
}

func (p *Parser) parseTableColumnAliases(ref *TableRef) error {
	if p.tok.kind != tokLParen {
		return nil
	}
	pos := p.tok.pos
	p.advance() // consume '('
	items := 0
	for {
		switch p.tok.kind {
		case tokError:
			return p.errHere(p.tok.text)
		case tokIdent, tokQuotedIdent:
			if p.tok.text == "" {
				return p.errHere("a table column alias may not be empty")
			}
		default:
			return p.errHere("expected a column name in the table alias list")
		}
		items++
		if items > maxClauseItems {
			return p.errfAt(pos,
				"a table alias list may hold at most %d columns", maxClauseItems)
		}
		p.advance()
		if p.tok.kind == tokRParen {
			p.advance()
			ref.ColumnAliasCount = items
			return nil
		}
		if p.tok.kind != tokComma {
			return p.errHere("expected ',' or ')' after a table column alias")
		}
		p.advance()
	}
}
