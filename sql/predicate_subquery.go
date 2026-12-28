package sql

import "errors"

// parsePredicateSubquery parses a nested predicate query with the complete
// current FROM scope visible for qualified outer references. Local range
// aliases are still resolved first by the child parser, so aliases and CTE
// references shadow outer names lexically. Only a proven capture is frozen
// into the AST; uncorrelated predicate subqueries retain a nil sidecar.
func (p *Parser) parsePredicateSubquery(exists bool) (*SelectStmt, error) {
	capture := p.beginPredicateCorrelation()
	sub, err := p.parseSubqueryScoped(exists, &capture.scope, capture)
	if err != nil {
		return nil, err
	}
	sub.Correlation = p.finishCorrelationCapture(capture, false, false)
	return sub, nil
}

func (p *Parser) beginPredicateCorrelation() *correlationCapture {
	state := p.correlationState()
	capture := state.captures.one()
	capture.owner = p
	capture.bindingBase = len(state.bindingScratch)
	capture.referenceBase = len(state.referenceScratch)
	capture.forwardBase = len(state.forward)
	capture.source = len(p.from)
	// parseSubqueryScoped rebases the child before this capture is frozen, so
	// use the query's position in the current parser source. An enclosing parse
	// will rebase the complete SelectStmt, including this sidecar, once more.
	capture.pos = p.tok.pos
	capture.scope = correlationRangeScope{
		parser: p,
		limit:  len(p.from),
		outer:  state.outerRanges,
	}
	return capture
}

// parseSubquery parses an independently scoped SELECT beginning at the current
// token and consumes the ')' belonging to its caller.
//
// A child Parser is intentional. A nested statement has its own FROM scope and
// its tree must remain live beside the outer tree; sharing the outer clause
// scratch would either overwrite the outer SELECT list or require copying the
// whole tree. Child parsers retain and refill their arenas, so after a warm-up
// the shape remains allocation-free.
func (p *Parser) parseSubquery(exists bool) (*SelectStmt, error) {
	return p.parseSubqueryScopedInternal(exists, nil, nil, false)
}

func (p *Parser) parseSubqueryAllowValues(exists bool) (*SelectStmt, error) {
	return p.parseSubqueryScopedInternal(exists, nil, nil, true)
}

// parseSubqueryScoped is the correlation-aware form shared by LATERAL derived
// relations and predicate subqueries. Ordinary derived tables pass nil scope.
func (p *Parser) parseSubqueryScoped(
	exists bool,
	outerRanges *correlationRangeScope,
	capture *correlationCapture,
) (*SelectStmt, error) {
	return p.parseSubqueryScopedInternal(exists, outerRanges, capture, false)
}

func (p *Parser) scanSubqueryEnd(start int) (int, error) {
	if p.nesting >= maxSubqueryDepth {
		return 0, p.errfAt(start,
			"subqueries nest deeper than %d levels", maxSubqueryDepth)
	}
	depth := 0
	for {
		switch p.tok.kind {
		case tokEOF:
			return 0, p.errHere("unterminated subquery: expected ')'")
		case tokError:
			return 0, p.errHere(p.tok.text)
		case tokLParen:
			depth++
		case tokRParen:
			if depth == 0 {
				return p.tok.pos, nil
			}
			depth--
		}
		p.advance()
	}
}

func (p *Parser) allocChildParser(inheritFuncResolver bool) *Parser {
	if p.nested == nil {
		p.nested = new(nestedParsers)
	}
	if p.nested.used == len(p.nested.parsers) {
		p.nested.parsers = append(p.nested.parsers, new(Parser))
	}
	child := p.nested.parsers[p.nested.used]
	p.nested.used++
	child.cancel = p.cancel
	child.binding = p.binding
	if inheritFuncResolver {
		if p.deferResolve {
			// The enclosing SELECT-list subquery is parsed again once the outer
			// FROM is known; only that pass can bind outer references.
			child.binding = columnBinding{}
		}
		child.funcResolver = p.funcResolver
	}
	child.hiddenMutationTable = p.hiddenMutationTable
	child.hiddenMutationAlias = p.hiddenMutationAlias
	return child
}

func (p *Parser) parseSubqueryScopedInternal(
	exists bool,
	outerRanges *correlationRangeScope,
	capture *correlationCapture,
	allowValues bool,
) (*SelectStmt, error) {
	start := p.tok.pos
	if !p.atKeyword(kwSelect) && !p.atKeyword(kwWith) && p.tok.kind != tokLParen &&
		(!allowValues || !p.atKeyword(kwValues)) {
		return nil, p.errHere("expected SELECT, WITH ... SELECT, or a parenthesized query expression in a subquery")
	}
	end, err := p.scanSubqueryEnd(start)
	if err != nil {
		return nil, err
	}
	child := p.allocChildParser(true)
	sub := &child.sel
	if err := child.parseSelectText(
		sub, p.lx.src[start:end], &p.activeCTEs,
		outerRanges, capture, p.nesting+1, exists,
	); err != nil {
		return nil, p.rebaseSubqueryError(err, start)
	}
	if p.params+sub.Params > maxParams {
		return nil, p.errfAt(start, "a statement may hold at most %d placeholders", maxParams)
	}
	sub.ParamBase = p.params
	p.params += sub.Params
	sub.shiftPositions(start)
	p.advance() // consume the caller's ')'
	return sub, nil
}

// parseDeferredSelectScalarSubquery parses a scalar subquery authored in a
// SELECT target list before the outer FROM clause has been parsed. Syntax and
// parameter ordinals are parsed immediately so lexical placeholder numbering
// stays exact across the whole statement, while path resolution and correlation
// capture are finalized inside resolveDeferredSelectSubqueries once outer FROM
// is populated.
func (p *Parser) parseDeferredSelectScalarSubquery(openPos int, exists bool) (*SelectStmt, error) {
	start := p.tok.pos
	end, err := p.scanSubqueryEnd(start)
	if err != nil {
		return nil, err
	}
	child := p.allocChildParser(false)
	sub := &child.sel
	child.deferResolve = true
	err = child.parseSelectText(
		sub, p.lx.src[start:end], &p.activeCTEs,
		nil, nil, p.nesting+1, false,
	)
	child.deferResolve = false
	if err != nil {
		return nil, p.rebaseSubqueryError(err, start)
	}
	if p.params+sub.Params > maxParams {
		return nil, p.errfAt(start, "a statement may hold at most %d placeholders", maxParams)
	}
	sub.ParamBase = p.params
	p.params += sub.Params
	p.nested.deferredSelect = append(p.nested.deferredSelect, deferredSelectSubquery{
		child:  child,
		sub:    sub,
		start:  start,
		end:    end,
		openAt: openPos,
		exists: exists,
	})
	p.advance() // consume ')'
	return sub, nil
}

func (p *Parser) validateScalarSubqueryColumns(sub *SelectStmt, openPos int) error {
	if sub == nil {
		return nil
	}
	if sub.Set != nil {
		if !sub.Set.ArityDeferred && len(sub.Set.Outputs) != 1 {
			return p.errAt(openPos, "subquery must return only one column")
		}
		return nil
	}
	if len(sub.Columns) != 1 {
		return p.errAt(openPos, "subquery must return only one column")
	}
	col := &sub.Columns[0]
	if col.Scalar == nil && col.Window == nil && col.isStar() {
		return p.errAt(openPos, "subquery must return only one column")
	}
	return nil
}

func (p *Parser) resolveDeferredSelectSubqueries() error {
	if p.nested == nil || len(p.nested.deferredSelect) == 0 {
		return nil
	}
	for i := range p.nested.deferredSelect {
		ds := p.nested.deferredSelect[i]
		if ds.sub.Set == nil && (ds.child.nested == nil || ds.child.nested.used == 0) {
			capture := p.beginPredicateCorrelation()
			capture.pos = ds.start
			childState := ds.child.correlationState()
			childState.outerRanges = &capture.scope
			childState.capture = capture
			if err := ds.child.resolvePaths(); err != nil {
				return p.rebaseSubqueryError(err, ds.start)
			}
			if err := ds.child.validate(); err != nil {
				return p.rebaseSubqueryError(err, ds.start)
			}
			ds.sub.shiftPositions(ds.start)
			ds.sub.Correlation = p.finishCorrelationCapture(capture, false, false)
		} else {
			// A set operation, like a nested subquery, resolves while it is
			// parsed, so the subquery is parsed again now that the outer FROM
			// scope is known; the first pass only fixed its syntax and
			// placeholder count.
			capture := p.beginPredicateCorrelation()
			capture.pos = ds.start
			paramBase, params := ds.sub.ParamBase, ds.sub.Params
			if err := ds.child.parseSelectText(
				ds.sub, p.lx.src[ds.start:ds.end], &p.activeCTEs,
				&capture.scope, capture, p.nesting+1, ds.exists,
			); err != nil {
				return p.rebaseSubqueryError(err, ds.start)
			}
			if ds.sub.Params != params {
				return p.errfAt(ds.start, "set subquery placeholder count changed on resolution")
			}
			ds.sub.ParamBase = paramBase
			ds.sub.shiftPositions(ds.start)
			ds.sub.Correlation = p.finishCorrelationCapture(capture, false, false)
		}
		if ds.exists {
			continue
		}
		if err := p.validateScalarSubqueryColumns(ds.sub, ds.openAt); err != nil {
			return err
		}
	}
	return nil
}

// rebaseSubqueryError moves a child parser's source-relative position into the
// containing statement while preserving its semantic error class. In
// particular, a valid-but-unsupported construct inside a nested SELECT must
// remain a FeatureNotSupportedError so protocol adapters can still map it to
// SQLSTATE 0A000 without matching prose.
func (p *Parser) rebaseSubqueryError(err error, start int) error {
	var invalidTable *InvalidTableReferenceError
	if errors.As(err, &invalidTable) {
		return newInvalidTableReferenceError(
			p.lx.src, start+invalidTable.Pos,
			invalidTable.Table, invalidTable.Alias,
		)
	}
	// A child binder returns these unwrapped; a type switch keeps the
	// rejection path free of the allocations errors.As targets would cost.
	switch bound := err.(type) {
	case *UndefinedColumnError:
		rebased := *bound
		rebased.ParseError = parseErrorAt(p.lx.src, start+bound.Pos, bound.Msg)
		return &rebased
	case *MissingFromEntryError:
		return newMissingFromEntryError(p.lx.src, start+bound.Pos, bound.Table)
	case *AmbiguousColumnError:
		rebased := *bound
		rebased.ParseError = parseErrorAt(p.lx.src, start+bound.Pos, bound.Msg)
		return &rebased
	}
	var qualifiedTarget *QualifiedAssignmentTargetError
	if errors.As(err, &qualifiedTarget) {
		return newQualifiedAssignmentTargetError(
			p.lx.src, start+qualifiedTarget.Pos,
			qualifiedTarget.Table, qualifiedTarget.Qualifier,
		)
	}
	var duplicate *DuplicateCTEError
	if errors.As(err, &duplicate) {
		return newDuplicateCTEError(
			p.lx.src, start+duplicate.Pos, duplicate.Name,
			start+duplicate.FirstPos,
		)
	}
	var arity *CTEColumnAliasArityError
	if errors.As(err, &arity) {
		return newCTEColumnAliasArityError(
			p.lx.src, start+arity.Pos, arity.Name,
			arity.Aliases, arity.Outputs,
		)
	}
	var invalidText *InvalidTextRepresentationError
	if errors.As(err, &invalidText) {
		return newInvalidTextRepresentationError(
			p.lx.src, start+invalidText.Pos, invalidText.Target, invalidText.Msg,
		)
	}
	var cannotCoerce *CannotCoerceError
	if errors.As(err, &cannotCoerce) {
		return newCannotCoerceError(
			p.lx.src, start+cannotCoerce.Pos,
			cannotCoerce.Source, cannotCoerce.Target,
		)
	}
	var undefinedOperator *UndefinedOperatorError
	if errors.As(err, &undefinedOperator) {
		return newUndefinedOperatorError(
			p.lx.src, start+undefinedOperator.Pos,
			undefinedOperator.Left, undefinedOperator.Right,
		)
	}
	var unsupported *FeatureNotSupportedError
	if errors.As(err, &unsupported) {
		return newFeatureNotSupportedError(
			p.lx.src, start+unsupported.Pos, unsupported.Msg,
		)
	}
	var parse *ParseError
	if errors.As(err, &parse) {
		return newParseError(p.lx.src, start+parse.Pos, parse.Msg)
	}
	return err
}

func (c *CorrelationSpec) shiftPositions(delta int) {
	if c == nil {
		return
	}
	c.Pos += delta
	for i := range c.Bindings {
		c.Bindings[i].Pos += delta
	}
}

func (s *SelectStmt) shiftPositions(delta int) {
	s.Correlation.shiftPositions(delta)
	if s.With != nil {
		s.With.Pos += delta
		for i := range s.With.CTEs {
			s.With.CTEs[i].Pos += delta
			for j := range s.With.CTEs[i].ColumnPos {
				s.With.CTEs[i].ColumnPos[j] += delta
			}
			if s.With.CTEs[i].HintPos >= 0 {
				s.With.CTEs[i].HintPos += delta
			}
			s.With.CTEs[i].Query.shiftPositions(delta)
		}
	}
	for i := range s.Windows {
		s.Windows[i].Pos += delta
		s.Windows[i].Spec.shiftPositions(delta)
	}
	for i := range s.Columns {
		s.Columns[i].Pos += delta
		s.Columns[i].Path.shiftPosition(delta)
		s.Columns[i].Window.shiftPositions(delta)
		s.Columns[i].Scalar.shiftPositions(delta)
	}
	for i := range s.From {
		s.From[i].Pos += delta
		s.From[i].Lateral.shiftPositions(delta)
		if s.From[i].Kind == RelationDerived && s.From[i].Query != nil {
			s.From[i].Query.shiftPositions(delta)
		}
		if s.From[i].UnresolvedCTE.Kind != CTEReferenceNone {
			s.From[i].UnresolvedCTE.DefinitionPos += delta
		}
		if s.From[i].On != nil {
			s.From[i].On.Pos += delta
			for k := range s.From[i].On.Keys {
				s.From[i].On.Keys[k].Pos += delta
			}
			if s.From[i].On.Expr != nil {
				s.From[i].On.Expr.shiftPositions(delta)
			} else {
				for k := range s.From[i].On.Keys {
					s.From[i].On.Keys[k].Left.shiftPosition(delta)
					s.From[i].On.Keys[k].Right.shiftPosition(delta)
				}
			}
		}
	}
	s.Where.shiftPositions(delta)
	for _, path := range s.GroupBy {
		path.shiftPosition(delta)
	}
	s.Having.shiftPositions(delta)
	for i := range s.OrderBy {
		s.OrderBy[i].Pos += delta
		s.OrderBy[i].Path.shiftPosition(delta)
		s.OrderBy[i].Scalar.shiftPositions(delta)
	}
	if s.Limit != nil {
		s.Limit.Pos += delta
	}
	if s.Offset != nil {
		s.Offset.Pos += delta
	}
	s.Set.shiftPositions(delta)
}

func (w *WindowExpr) shiftPositions(delta int) {
	if w == nil {
		return
	}
	w.Pos += delta
	w.Argument.shiftPosition(delta)
	w.ArgumentScalar.shiftPositions(delta)
	if w.HasOffset {
		w.Offset.Pos += delta
	}
	if w.HasBuckets {
		w.Buckets.Pos += delta
	}
	if w.HasNth {
		w.Nth.Pos += delta
	}
	if w.HasDefault {
		w.Default.Pos += delta
	}
	w.Spec.shiftPositions(delta)
}

func (spec *WindowSpec) shiftPositions(delta int) {
	if spec == nil {
		return
	}
	spec.Pos += delta
	if spec.Name != "" {
		spec.NamePos += delta
	}
	if len(spec.PartitionBy) != 0 {
		spec.PartitionPos += delta
	}
	if len(spec.OrderBy) != 0 {
		spec.OrderPos += delta
	}
	if !spec.PartitionInherited {
		for _, path := range spec.PartitionBy {
			path.shiftPosition(delta)
		}
		for _, sc := range spec.PartitionScalars {
			sc.shiftPositions(delta)
		}
	}
	if !spec.OrderInherited {
		for i := range spec.OrderBy {
			spec.OrderBy[i].Pos += delta
			spec.OrderBy[i].Path.shiftPosition(delta)
			spec.OrderBy[i].Scalar.shiftPositions(delta)
		}
	}
	if spec.Frame.Explicit {
		spec.Frame.Pos += delta
		if spec.Frame.ExclusionExplicit {
			spec.Frame.ExclusionPos += delta
		}
		spec.Frame.Start.shiftPositions(delta)
		spec.Frame.End.shiftPositions(delta)
	}
}

func (b *WindowFrameBound) shiftPositions(delta int) {
	b.Pos += delta
	if b.Kind == WindowPreceding || b.Kind == WindowFollowing {
		b.Offset.Pos += delta
	}
}

func (p *PathExpr) shiftPosition(delta int) {
	if p != nil {
		p.Pos += delta
	}
}

func (e *Expr) shiftPositions(delta int) {
	if e == nil {
		return
	}
	e.Pos += delta
	e.Path.shiftPosition(delta)
	e.RightPath.shiftPosition(delta)
	e.ScalarLeft.shiftPositions(delta)
	e.ScalarRight.shiftPositions(delta)
	e.Value.Pos += delta
	for i := range e.List {
		e.List[i].Pos += delta
	}
	for _, kid := range e.Kids {
		kid.shiftPositions(delta)
	}
	if e.Subquery != nil {
		e.Subquery.shiftPositions(delta)
	}
}
