package sql

import "strconv"

type windowParserState struct {
	exprs            chunkArena[WindowExpr]
	pathRuns         chunkArena[*PathExpr]
	scalarRuns       chunkArena[*ScalarExpr]
	orderRuns        chunkArena[WindowOrderTerm]
	definitionRuns   chunkArena[NamedWindow]
	partitions       []*PathExpr
	partitionScalars []*ScalarExpr
	orders           []WindowOrderTerm
	definitions      []NamedWindow
	sized            bool
}

func (w *windowParserState) reset() {
	if !w.sized {
		w.exprs.first = 4
		w.pathRuns.first = 8
		w.scalarRuns.first = 8
		w.orderRuns.first = 8
		w.definitionRuns.first = 4
		w.sized = true
	}
	w.exprs.rewind()
	w.pathRuns.rewind()
	w.scalarRuns.rewind()
	w.orderRuns.rewind()
	w.definitionRuns.rewind()
	w.partitions = w.partitions[:0]
	w.partitionScalars = w.partitionScalars[:0]
	w.orders = w.orders[:0]
	w.definitions = w.definitions[:0]
}

func (p *Parser) windowState() *windowParserState {
	if p.window == nil {
		p.window = new(windowParserState)
		p.window.reset()
	}
	return p.window
}

func (p *Parser) hasWindowColumns() bool {
	for i := range p.columns {
		if p.columns[i].Window != nil {
			return true
		}
	}
	return false
}

func windowOnlyFunctionOf(kw keyword) (WindowFunctionKind, bool) {
	switch kw {
	case kwRowNumber:
		return WindowRowNumber, true
	case kwRank:
		return WindowRank, true
	case kwDenseRank:
		return WindowDenseRank, true
	case kwNtile:
		return WindowNTile, true
	case kwPercentRank:
		return WindowPercentRank, true
	case kwCumeDist:
		return WindowCumeDist, true
	case kwFirstValue:
		return WindowFirstValue, true
	case kwLastValue:
		return WindowLastValue, true
	case kwNthValue:
		return WindowNthValue, true
	case kwLag:
		return WindowLag, true
	case kwLead:
		return WindowLead, true
	default:
		return 0, false
	}
}

func windowAggregateKind(agg AggKind) WindowFunctionKind {
	switch agg {
	case AggCount:
		return WindowCount
	case AggSum:
		return WindowSum
	case AggAvg:
		return WindowAvg
	case AggMin:
		return WindowMin
	default:
		return WindowMax
	}
}

func (p *Parser) parseWindowOnlyCall(
	kind WindowFunctionKind,
	pos int,
) (*WindowExpr, error) {
	p.advance() // '('
	w := p.windowState().exprs.one()
	*w = WindowExpr{Kind: kind, Pos: pos}
	switch kind {
	case WindowRowNumber, WindowRank, WindowDenseRank,
		WindowPercentRank, WindowCumeDist:
		if p.tok.kind != tokRParen {
			return nil, p.errfHere("%s takes no arguments", kind)
		}
	case WindowNTile:
		buckets, err := p.parsePositiveWindowCount("NTILE bucket count")
		if err != nil {
			return nil, err
		}
		w.Buckets, w.HasBuckets = buckets, true
	case WindowFirstValue, WindowLastValue:
		argument, argScalar, err := p.parseWindowScalarOrPath("window function argument cannot contain an aggregate or window function")
		if err != nil {
			return nil, err
		}
		w.Argument, w.ArgumentScalar = argument, argScalar
	case WindowNthValue:
		argument, argScalar, err := p.parseWindowScalarOrPath("window function argument cannot contain an aggregate or window function")
		if err != nil {
			return nil, err
		}
		w.Argument, w.ArgumentScalar = argument, argScalar
		if err := p.expect(tokComma, "',' between NTH_VALUE arguments"); err != nil {
			return nil, err
		}
		nth, err := p.parsePositiveWindowCount("NTH_VALUE position")
		if err != nil {
			return nil, err
		}
		w.Nth, w.HasNth = nth, true
	case WindowLag, WindowLead:
		argument, argScalar, err := p.parseWindowScalarOrPath("window function argument cannot contain an aggregate or window function")
		if err != nil {
			return nil, err
		}
		w.Argument, w.ArgumentScalar = argument, argScalar
		if p.tok.kind == tokComma {
			p.advance()
			offset, err := p.parseWindowCount(kind.String() + " offset")
			if err != nil {
				return nil, err
			}
			w.Offset, w.HasOffset = offset, true
			if p.tok.kind == tokComma {
				p.advance()
				value, isNull, err := p.parseWindowDefault()
				if err != nil {
					return nil, err
				}
				w.Default, w.DefaultNull, w.HasDefault = value, isNull, true
			}
		}
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return nil, err
	}
	if kind == WindowNthValue && p.atKeyword(kwFrom) {
		p.advance()
		switch {
		case tokenTextEqual(p.tok, "FIRST"):
			p.advance()
		case tokenTextEqual(p.tok, "LAST"):
			w.FromLast = true
			p.advance()
		default:
			return nil, p.errHere("expected FIRST or LAST after FROM in NTH_VALUE")
		}
	}
	switch kind {
	case WindowFirstValue, WindowLastValue, WindowNthValue, WindowLag, WindowLead:
		if tokenTextEqual(p.tok, "IGNORE") {
			p.advance()
			if !tokenTextEqual(p.tok, "NULLS") {
				return nil, p.errHere("expected NULLS after IGNORE")
			}
			w.IgnoreNulls = true
			p.advance()
		} else if tokenTextEqual(p.tok, "RESPECT") {
			p.advance()
			if !tokenTextEqual(p.tok, "NULLS") {
				return nil, p.errHere("expected NULLS after RESPECT")
			}
			p.advance()
		}
	}
	if !p.atKeyword(kwOver) {
		return nil, p.errfHere("%s is a window function and requires OVER (...)", kind)
	}
	if err := p.parseWindowSpec(w); err != nil {
		return nil, err
	}
	return w, nil
}

func (p *Parser) parseWindowOver(
	kind WindowFunctionKind,
	argument *PathExpr,
	argumentScalar *ScalarExpr,
	pos int,
) (*WindowExpr, error) {
	w := p.windowState().exprs.one()
	*w = WindowExpr{Kind: kind, Argument: argument, ArgumentScalar: argumentScalar, Pos: pos}
	if err := p.parseWindowSpec(w); err != nil {
		return nil, err
	}
	return w, nil
}

// parseWindowScalarOrPath parses one path or scalar expression inside a window
// argument, PARTITION BY, or window ORDER BY clause. Plain paths take the
// zero-allocation path fast lane without touching the scalar arena.
func (p *Parser) parseWindowScalarOrPath(reason string) (*PathExpr, *ScalarExpr, error) {
	_, _, isTyped := scalarTypedStringHead(p.tok)
	if p.scalarStarts(p.tok) || isTyped {
		expr, err := p.parseScalarExpression(scalarOrder)
		if err != nil {
			return nil, nil, err
		}
		if p.booleanContinues() {
			if expr.Kind == ScalarPath && expr.Path != nil {
				expr, err = p.continueSelectPredicate(ResultColumn{Path: expr.Path, Pos: expr.Pos}, nil)
			} else {
				expr, err = p.continueSelectPredicate(ResultColumn{Pos: expr.Pos}, expr)
			}
			if err != nil {
				return nil, nil, err
			}
		}
		if expr.Kind == ScalarPath && expr.Path != nil {
			return expr.Path, nil, nil
		}
		return nil, expr, nil
	}
	path, err := p.parseKeyPath(reason)
	if err != nil {
		return nil, nil, err
	}
	var expr *ScalarExpr
	if scalarContinues(p.tok) {
		left := p.scalarFromColumn(ResultColumn{Path: path, Pos: path.Pos})
		expr, err = p.continueScalarExpression(left, scalarOrder)
		if err != nil {
			return nil, nil, err
		}
	}
	if p.booleanContinues() {
		if expr == nil {
			expr, err = p.continueSelectPredicate(ResultColumn{Path: path, Pos: path.Pos}, nil)
		} else {
			expr, err = p.continueSelectPredicate(ResultColumn{Pos: path.Pos}, expr)
		}
		if err != nil {
			return nil, nil, err
		}
	}
	if expr == nil {
		return path, nil, nil
	}
	if expr.Kind == ScalarPath && expr.Path != nil {
		return expr.Path, nil, nil
	}
	return nil, expr, nil
}

func (p *Parser) parseWindowSpec(w *WindowExpr) error {
	w.Spec.Pos = p.tok.pos
	p.advance() // OVER
	if p.tok.kind != tokLParen {
		name, pos, err := p.parseWindowName("after OVER")
		if err != nil {
			return err
		}
		w.Spec.Name, w.Spec.NamePos = name, pos
		w.DirectName = true
		return nil
	}
	p.advance()
	return p.parseWindowDefinition(&w.Spec)
}

// parseWindowClause reads the statement-local named-window catalog and then
// resolves every SELECT-list reference. Window calls precede this clause in
// SQL source order, so deferring the lookup is required; definitions themselves
// resolve eagerly and may inherit only from an earlier definition.
func (p *Parser) parseWindowClause() error {
	if !p.atKeyword(kwWindow) && p.window == nil {
		return nil
	}
	state := p.windowState()
	if p.acceptKeyword(kwWindow) {
		for {
			name, pos, err := p.parseWindowName("after WINDOW")
			if err != nil {
				return err
			}
			for i := range state.definitions {
				if state.definitions[i].Name == name {
					return p.errfAt(pos,
						"window %q is declared twice; its first declaration is at byte %d",
						name, state.definitions[i].Pos,
					)
				}
			}
			if err := p.expectKeyword(kwAs, "AS after a window name"); err != nil {
				return err
			}
			if p.tok.kind != tokLParen {
				return p.errHere("expected '(' after AS in a WINDOW definition")
			}
			spec := WindowSpec{Pos: p.tok.pos}
			p.advance()
			if err := p.parseWindowDefinition(&spec); err != nil {
				return err
			}
			if err := p.resolveWindowSpec(&spec, false, state.definitions); err != nil {
				return err
			}
			state.definitions = append(state.definitions, NamedWindow{
				Name: name, Spec: spec, Pos: pos,
			})
			if len(state.definitions) > maxClauseItems {
				return p.errfAt(pos, "WINDOW may hold at most %d definitions", maxClauseItems)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		definitions := state.definitionRuns.allocDirty(len(state.definitions))
		copy(definitions, state.definitions)
		p.out.Windows = definitions
	}

	for i := range p.out.Columns {
		window := p.out.Columns[i].Window
		if window == nil {
			continue
		}
		if err := p.resolveWindowSpec(
			&window.Spec, window.DirectName, state.definitions,
		); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) parseWindowName(after string) (string, int, error) {
	pos := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if reserved(p.tok.kw) {
			return "", pos, p.errfHere(
				"expected a window name %s, but found the reserved word %s; quote it to use it as a name",
				after, p.tok.text,
			)
		}
		fallthrough
	case tokQuotedIdent:
		if p.tok.text == "" {
			return "", pos, p.errHere("a window name may not be empty")
		}
		name := p.internToken(p.tok)
		p.advance()
		return name, pos, nil
	default:
		return "", pos, p.errfHere("expected a window name %s", after)
	}
}

func (p *Parser) parseWindowDefinition(spec *WindowSpec) error {
	if p.tok.kind == tokQuotedIdent ||
		p.tok.kind == tokIdent && !reserved(p.tok.kw) {
		name, pos, err := p.parseWindowName("at the start of the window specification")
		if err != nil {
			return err
		}
		spec.Name, spec.NamePos = name, pos
	}

	state := p.windowState()
	partitionBase, orderBase := len(state.partitions), len(state.orders)
	partitionScalarBase := len(state.partitionScalars)
	hasPartitionScalar := false
	if p.atKeyword(kwPartition) {
		spec.PartitionPos = p.tok.pos
		p.advance()
		if err := p.expectKeyword(kwBy, "BY after PARTITION"); err != nil {
			return err
		}
		for {
			path, sc, err := p.parseWindowScalarOrPath(
				"PARTITION BY cannot contain an aggregate or window function",
			)
			if err != nil {
				return err
			}
			state.partitions = append(state.partitions, path)
			state.partitionScalars = append(state.partitionScalars, sc)
			if sc != nil {
				hasPartitionScalar = true
			}
			if len(state.partitions)-partitionBase > maxClauseItems {
				pos := 0
				if path != nil {
					pos = path.Pos
				} else if sc != nil {
					pos = sc.Pos
				}
				return p.errfAt(pos, "PARTITION BY may hold at most %d keys", maxClauseItems)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if p.atKeyword(kwOrder) {
		spec.OrderPos = p.tok.pos
		p.advance()
		if err := p.expectKeyword(kwBy, "BY after ORDER"); err != nil {
			return err
		}
		for {
			term, err := p.parseWindowOrderTerm()
			if err != nil {
				return err
			}
			state.orders = append(state.orders, term)
			if len(state.orders)-orderBase > maxClauseItems {
				return p.errfAt(term.Pos, "window ORDER BY may hold at most %d keys", maxClauseItems)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if p.atKeyword(kwRows) || p.atKeyword(kwGroups) || p.atKeyword(kwRange) {
		unit := WindowFrameRows
		switch {
		case p.atKeyword(kwGroups):
			unit = WindowFrameGroups
		case p.atKeyword(kwRange):
			unit = WindowFrameRange
		}
		frame, err := p.parseWindowFrame(unit)
		if err != nil {
			return err
		}
		spec.Frame = frame
	}
	if err := p.expect(tokRParen, "')' after the window specification"); err != nil {
		return err
	}
	partitions := state.partitions[partitionBase:]
	if len(partitions) != 0 {
		run := state.pathRuns.allocDirty(len(partitions))
		copy(run, partitions)
		spec.PartitionBy = run
		if hasPartitionScalar {
			srun := state.scalarRuns.allocDirty(len(partitions))
			copy(srun, state.partitionScalars[partitionScalarBase:])
			spec.PartitionScalars = srun
		}
	}
	orders := state.orders[orderBase:]
	if len(orders) != 0 {
		run := state.orderRuns.allocDirty(len(orders))
		copy(run, orders)
		spec.OrderBy = run
	}
	state.partitions = state.partitions[:partitionBase]
	state.partitionScalars = state.partitionScalars[:partitionScalarBase]
	state.orders = state.orders[:orderBase]
	return nil
}

func (p *Parser) resolveWindowSpec(
	spec *WindowSpec,
	direct bool,
	definitions []NamedWindow,
) error {
	if spec.Name == "" {
		return p.validateWindowSpec(spec)
	}
	var base *WindowSpec
	for i := len(definitions) - 1; i >= 0; i-- {
		if definitions[i].Name == spec.Name {
			base = &definitions[i].Spec
			break
		}
	}
	if base == nil {
		return p.errfAt(spec.NamePos,
			"window %q is not defined in this SELECT", spec.Name)
	}
	if direct {
		spec.PartitionBy = base.PartitionBy
		spec.PartitionScalars = base.PartitionScalars
		spec.PartitionPos = base.PartitionPos
		spec.OrderBy = base.OrderBy
		spec.OrderPos = base.OrderPos
		spec.Frame = base.Frame
		spec.PartitionInherited = len(base.PartitionBy) != 0
		spec.OrderInherited = len(base.OrderBy) != 0
		spec.FrameInherited = base.Frame.Explicit
		return p.validateWindowSpec(spec)
	}
	if base.Frame.Explicit {
		return p.errfAt(spec.NamePos,
			"window %q has a frame clause and cannot be copied with OVER (...)", spec.Name)
	}
	if len(spec.PartitionBy) != 0 {
		return p.errAt(spec.PartitionPos,
			"an inherited window cannot override PARTITION BY")
	}
	if len(base.OrderBy) != 0 && len(spec.OrderBy) != 0 {
		return p.errAt(spec.OrderPos,
			"an inherited window cannot override ORDER BY")
	}
	if len(base.PartitionBy) != 0 {
		spec.PartitionBy = base.PartitionBy
		spec.PartitionScalars = base.PartitionScalars
		spec.PartitionPos = base.PartitionPos
		spec.PartitionInherited = true
	}
	if len(spec.OrderBy) == 0 && len(base.OrderBy) != 0 {
		spec.OrderBy = base.OrderBy
		spec.OrderPos = base.OrderPos
		spec.OrderInherited = true
	}
	return p.validateWindowSpec(spec)
}

func (p *Parser) validateWindowSpec(spec *WindowSpec) error {
	if !spec.Frame.Explicit {
		return nil
	}
	if spec.Frame.Unit == WindowFrameGroups && len(spec.OrderBy) == 0 {
		return p.errAt(spec.Frame.Pos, "a GROUPS window frame requires ORDER BY")
	}
	if spec.Frame.Unit == WindowFrameRange && windowFrameHasRangeOffset(spec.Frame) &&
		len(spec.OrderBy) != 1 {
		pos := spec.Frame.Start.Pos
		if spec.Frame.Start.Kind != WindowPreceding &&
			spec.Frame.Start.Kind != WindowFollowing {
			pos = spec.Frame.End.Pos
		}
		return p.errAt(pos,
			"a RANGE frame with a PRECEDING or FOLLOWING offset requires exactly one ORDER BY key")
	}
	return nil
}

func windowFrameHasRangeOffset(frame WindowFrame) bool {
	return frame.Start.Kind == WindowPreceding || frame.Start.Kind == WindowFollowing ||
		frame.End.Kind == WindowPreceding || frame.End.Kind == WindowFollowing
}

func (p *Parser) parseWindowOrderTerm() (WindowOrderTerm, error) {
	term := WindowOrderTerm{Pos: p.tok.pos}
	if p.tok.kind == tokNumber {
		return term, p.errHere("window ORDER BY does not accept an output position; name the input path")
	}
	path, sc, err := p.parseWindowScalarOrPath(
		"window ORDER BY cannot contain an aggregate or window function",
	)
	if err != nil {
		return term, err
	}
	term.Path, term.Scalar = path, sc
	if p.acceptKeyword(kwAsc) {
	} else if p.acceptKeyword(kwDesc) {
		term.Desc = true
	}
	if p.acceptKeyword(kwNulls) {
		switch {
		case p.acceptKeyword(kwFirst):
			term.Nulls = WindowNullsFirst
		case p.acceptKeyword(kwLast):
			term.Nulls = WindowNullsLast
		default:
			return term, p.errHere("expected FIRST or LAST after NULLS")
		}
	}
	if p.atKeyword(kwCollate) {
		return term, p.errHere("COLLATE is not supported: strings compare by decoded content")
	}
	return term, nil
}

func (p *Parser) parseWindowFrame(unit WindowFrameUnit) (WindowFrame, error) {
	frame := WindowFrame{Unit: unit, Pos: p.tok.pos, Explicit: true}
	unitName := windowFrameUnitName(unit)
	p.advance() // ROWS, GROUPS, or RANGE
	if p.acceptKeyword(kwBetween) {
		start, err := p.parseWindowFrameBound(unit)
		if err != nil {
			return frame, err
		}
		if start.Kind == WindowUnboundedFollowing {
			return frame, p.errfAt(start.Pos, "a %s frame cannot start at UNBOUNDED FOLLOWING", unitName)
		}
		if err := p.expectKeyword(kwAnd, "AND between window frame bounds"); err != nil {
			return frame, err
		}
		end, err := p.parseWindowFrameBound(unit)
		if err != nil {
			return frame, err
		}
		if end.Kind == WindowUnboundedPreceding {
			return frame, p.errfAt(end.Pos, "a %s frame cannot end at UNBOUNDED PRECEDING", unitName)
		}
		frame.Start, frame.End = start, end
		if err := p.parseWindowFrameExclusion(&frame); err != nil {
			return frame, err
		}
		return frame, p.validateStaticWindowFrame(frame)
	}
	start, err := p.parseWindowFrameBound(unit)
	if err != nil {
		return frame, err
	}
	if start.Kind == WindowUnboundedFollowing {
		return frame, p.errfAt(start.Pos, "a %s frame cannot start at UNBOUNDED FOLLOWING", unitName)
	}
	frame.Start = start
	frame.End = WindowFrameBound{Kind: WindowCurrentRow, Pos: start.Pos}
	if err := p.parseWindowFrameExclusion(&frame); err != nil {
		return frame, err
	}
	return frame, p.validateStaticWindowFrame(frame)
}

func windowFrameUnitName(unit WindowFrameUnit) string {
	switch unit {
	case WindowFrameRows:
		return "ROWS"
	case WindowFrameGroups:
		return "GROUPS"
	case WindowFrameRange:
		return "RANGE"
	default:
		return "window"
	}
}

func (p *Parser) parseWindowFrameBound(unit WindowFrameUnit) (WindowFrameBound, error) {
	bound := WindowFrameBound{Pos: p.tok.pos}
	switch {
	case p.acceptKeyword(kwUnbounded):
		switch {
		case p.acceptKeyword(kwPreceding):
			bound.Kind = WindowUnboundedPreceding
		case p.acceptKeyword(kwFollowing):
			bound.Kind = WindowUnboundedFollowing
		default:
			return bound, p.errHere("expected PRECEDING or FOLLOWING after UNBOUNDED")
		}
		return bound, nil
	case p.acceptKeyword(kwCurrent):
		if err := p.expectKeyword(kwRow, "ROW after CURRENT"); err != nil {
			return bound, err
		}
		bound.Kind = WindowCurrentRow
		return bound, nil
	}
	var offset Operand
	var err error
	if unit == WindowFrameRange {
		offset, err = p.parseWindowRangeOffset()
	} else {
		offset, err = p.parseWindowCount("window frame offset")
	}
	if err != nil {
		return bound, err
	}
	bound.Offset = offset
	switch {
	case p.acceptKeyword(kwPreceding):
		bound.Kind = WindowPreceding
	case p.acceptKeyword(kwFollowing):
		bound.Kind = WindowFollowing
	default:
		return bound, p.errHere("expected PRECEDING or FOLLOWING after a window frame offset")
	}
	return bound, nil
}

func (p *Parser) parseWindowRangeOffset() (Operand, error) {
	if p.tok.kind != tokNumber && p.tok.kind != tokParam {
		return Operand{}, p.errHere(
			"expected an exact non-negative number or '?' for a RANGE frame offset",
		)
	}
	if p.tok.kind == tokNumber && p.tok.text[0] == '-' &&
		!sqlNumberTextIsZero(p.tok.text) {
		return Operand{}, p.errHere("a RANGE frame offset must not be negative")
	}
	return p.parseOperand()
}

func (p *Parser) parseWindowFrameExclusion(frame *WindowFrame) error {
	if !p.atKeyword(kwExclude) {
		return nil
	}
	frame.ExclusionPos = p.tok.pos
	frame.ExclusionExplicit = true
	p.advance()
	switch {
	case p.acceptKeyword(kwCurrent):
		if err := p.expectKeyword(kwRow, "ROW after EXCLUDE CURRENT"); err != nil {
			return err
		}
		frame.Exclusion = WindowExcludeCurrentRow
	case p.acceptKeyword(kwGroup):
		frame.Exclusion = WindowExcludeGroup
	case p.acceptKeyword(kwTies):
		frame.Exclusion = WindowExcludeTies
	case p.acceptKeyword(kwNo):
		if err := p.expectKeyword(kwOthers, "OTHERS after EXCLUDE NO"); err != nil {
			return err
		}
		frame.Exclusion = WindowExcludeNoOthers
	default:
		return p.errHere("expected CURRENT ROW, GROUP, TIES, or NO OTHERS after EXCLUDE")
	}
	return nil
}

func (p *Parser) parseWindowCount(clause string) (Operand, error) {
	if p.tok.kind != tokNumber && p.tok.kind != tokParam {
		return Operand{}, p.errfHere("expected a non-negative integer or '?' for %s", clause)
	}
	if p.tok.kind == tokNumber {
		text := p.tok.text
		if _, err := strconv.ParseInt(text, 10, 64); err != nil || text[0] == '-' {
			return Operand{}, p.errfHere("%s must be a non-negative whole number that fits in 64 bits", clause)
		}
	}
	return p.parseOperand()
}

func (p *Parser) parsePositiveWindowCount(clause string) (Operand, error) {
	value, err := p.parseWindowCount(clause)
	if err != nil {
		return Operand{}, err
	}
	if value.Kind == OperandNumber {
		n, _ := strconv.ParseInt(value.Text, 10, 64)
		if n == 0 {
			return Operand{}, p.errfAt(value.Pos, "%s must be greater than zero", clause)
		}
	}
	return value, nil
}

func (p *Parser) parseWindowDefault() (Operand, bool, error) {
	if p.atKeyword(kwNull) {
		pos := p.tok.pos
		p.advance()
		return Operand{Pos: pos}, true, nil
	}
	value, err := p.parseOperand()
	return value, false, err
}

func (p *Parser) validateStaticWindowFrame(frame WindowFrame) error {
	unitName := windowFrameUnitName(frame.Unit)
	startKind, startMayBeCurrent := staticWindowBoundKind(frame.Start)
	endKind, endMayBeCurrent := staticWindowBoundKind(frame.End)
	if startKind > endKind {
		// A parameterized PRECEDING/FOLLOWING offset can be zero, which SQL
		// treats exactly as CURRENT ROW. Defer shape-dependent ordering to the
		// physical validator rather than rejecting a valid zero bind at prepare.
		minimumStart, maximumEnd := startKind, endKind
		if startMayBeCurrent && WindowCurrentRow < minimumStart {
			minimumStart = WindowCurrentRow
		}
		if endMayBeCurrent && WindowCurrentRow > maximumEnd {
			maximumEnd = WindowCurrentRow
		}
		if minimumStart <= maximumEnd {
			return nil
		}
		return p.errfAt(frame.End.Pos, "a %s frame end cannot precede its start", unitName)
	}
	if startKind != endKind ||
		(startKind != WindowPreceding && startKind != WindowFollowing) ||
		frame.Start.Offset.Kind != OperandNumber || frame.End.Offset.Kind != OperandNumber {
		return nil
	}
	if frame.Unit == WindowFrameRange {
		comparison, known := compareNonNegativeSQLNumbers(
			frame.Start.Offset.Text, frame.End.Offset.Text,
		)
		if !known {
			return nil
		}
		if frame.Start.Kind == WindowPreceding {
			comparison = -comparison
		}
		if comparison > 0 {
			return p.errfAt(frame.End.Pos, "a %s frame end cannot precede its start", unitName)
		}
		return nil
	}
	left, _ := strconv.ParseInt(frame.Start.Offset.Text, 10, 64)
	right, _ := strconv.ParseInt(frame.End.Offset.Text, 10, 64)
	if frame.Start.Kind == WindowPreceding {
		if left < right {
			return p.errfAt(frame.End.Pos, "a %s frame end cannot precede its start", unitName)
		}
	} else if left > right {
		return p.errfAt(frame.End.Pos, "a %s frame end cannot precede its start", unitName)
	}
	return nil
}

func staticWindowBoundKind(bound WindowFrameBound) (WindowFrameBoundKind, bool) {
	if bound.Kind != WindowPreceding && bound.Kind != WindowFollowing {
		return bound.Kind, false
	}
	if bound.Offset.Kind == OperandParam {
		return bound.Kind, true
	}
	if bound.Offset.Kind == OperandNumber && sqlNumberTextIsZero(bound.Offset.Text) {
		return WindowCurrentRow, false
	}
	return bound.Kind, false
}

func sqlNumberTextIsZero(text string) bool {
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case 'e', 'E':
			return true
		case '1', '2', '3', '4', '5', '6', '7', '8', '9':
			return false
		}
	}
	return true
}

type sqlNumberView struct {
	mantissa string
	first    int
	digits   int
	weight   int64
	zero     bool
}

// compareNonNegativeSQLNumbers compares two admitted exact SQL/JSON numeric
// spellings without allocating. known is false only when an exponent is too
// wide for the compact comparison metadata; the physical decimal comparator
// remains authoritative for that cold extreme at bind time.
func compareNonNegativeSQLNumbers(left, right string) (comparison int, known bool) {
	a, ok := parseSQLNumberView(left)
	if !ok {
		return 0, false
	}
	b, ok := parseSQLNumberView(right)
	if !ok {
		return 0, false
	}
	if a.zero || b.zero {
		switch {
		case a.zero && b.zero:
			return 0, true
		case a.zero:
			return -1, true
		default:
			return 1, true
		}
	}
	if a.weight != b.weight {
		if a.weight < b.weight {
			return -1, true
		}
		return 1, true
	}
	leftAt, rightAt := a.first, b.first
	for i, n := 0, max(a.digits, b.digits); i < n; i++ {
		ld := nextSQLNumberDigit(a.mantissa, &leftAt)
		rd := nextSQLNumberDigit(b.mantissa, &rightAt)
		if ld < rd {
			return -1, true
		}
		if ld > rd {
			return 1, true
		}
	}
	return 0, true
}

func parseSQLNumberView(text string) (sqlNumberView, bool) {
	start := 0
	if len(text) != 0 && text[0] == '-' {
		if !sqlNumberTextIsZero(text) {
			return sqlNumberView{}, false
		}
		start = 1
	}
	exponentAt := len(text)
	for i := start; i < len(text); i++ {
		if text[i] == 'e' || text[i] == 'E' {
			exponentAt = i
			break
		}
	}
	exponent := int64(0)
	if exponentAt != len(text) {
		parsed, err := strconv.ParseInt(text[exponentAt+1:], 10, 64)
		if err != nil {
			return sqlNumberView{}, false
		}
		exponent = parsed
	}
	mantissa := text[start:exponentAt]
	decimalDigits, logical, firstLogical, firstByte := 0, 0, -1, -1
	seenDot := false
	for i := 0; i < len(mantissa); i++ {
		if mantissa[i] == '.' {
			seenDot = true
			continue
		}
		if !seenDot {
			decimalDigits++
		}
		if firstLogical < 0 && mantissa[i] != '0' {
			firstLogical, firstByte = logical, i
		}
		logical++
	}
	if firstLogical < 0 {
		return sqlNumberView{zero: true}, true
	}
	delta := int64(decimalDigits - firstLogical - 1)
	const maxInt64 = int64((1 << 63) - 1)
	const minInt64 = -maxInt64 - 1
	if delta > 0 && exponent > maxInt64-delta ||
		delta < 0 && exponent < minInt64-delta {
		return sqlNumberView{}, false
	}
	return sqlNumberView{
		mantissa: mantissa,
		first:    firstByte,
		digits:   logical - firstLogical,
		weight:   exponent + delta,
	}, true
}

func nextSQLNumberDigit(mantissa string, at *int) byte {
	for *at < len(mantissa) {
		digit := mantissa[*at]
		(*at)++
		if digit != '.' {
			return digit
		}
	}
	return '0'
}
