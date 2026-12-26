package sql

import "context"

// Path resolution and the semantic checks that keep an accepted statement
// executable.
//
// Everything here runs after the whole statement has been read, for one
// structural reason: the SELECT list is written before FROM, and a JOIN may
// declare a range variable later still, so no path can be bound to a source at
// the point it is parsed. Deferring all of them to one pass means a path in
// SELECT is resolved by exactly the same rule as a path in HAVING, rather than
// by whatever happened to be known when it was read.

// ColumnResolver supplies declared table columns during statement parsing.
// AppendTableColumns appends the flat declaration in ordinal order or leaves
// dst unchanged for an unknown, schemaless or nested table. Implementations
// must not retain parser buffers or consult the contents of individual rows.
//
// LookupColumn answers whether a relation binds names strictly and, if so,
// whether it declares a top-level column. A relation whose declaration is
// flat (every column a top-level field) is relational: a name it does not
// declare is an undefined column, as in PostgreSQL. An unknown, schemaless or
// nested-declaration relation is a JSON document relation and answers
// [ColumnUnchecked], so any field name binds to it.
type ColumnResolver interface {
	AppendTableColumns(context.Context, []string, string) ([]string, error)
	LookupColumn(ctx context.Context, table, column string) (ColumnDeclaration, error)
}

// ColumnDeclaration is the answer of [ColumnResolver.LookupColumn].
type ColumnDeclaration uint8

const (
	// ColumnUnchecked: the relation is not bound by a declared column list.
	ColumnUnchecked ColumnDeclaration = iota
	// ColumnDeclared: the relation declares the column.
	ColumnDeclared
	// ColumnUndeclared: the relation has a declared column list without it.
	ColumnUndeclared
)

type columnBinding struct {
	ctx     context.Context
	catalog ColumnResolver
}

// ParseStatementWithCatalog adds declared-column binding to ParseStatement.
// The parser borrows the catalog and context only for this call.
func (p *Parser) ParseStatementWithCatalog(ctx context.Context, dst *Statement, src string, catalog ColumnResolver) error {
	p.binding = columnBinding{ctx, catalog}
	defer p.clearBinding()
	if err := p.ParseStatement(dst, src); err != nil {
		return err
	}
	if catalog == nil {
		return nil
	}
	var projection *SelectStmt
	switch dst.Kind {
	case KindSelect:
		projection = dst.Select
	case KindInsert:
		projection = dst.Insert.Returning
	case KindUpdate:
		projection = dst.Update.Returning
	case KindDelete:
		projection = dst.Delete.Returning
	}
	if projection != nil {
		if err := p.expandDeclaredStar(projection); err != nil {
			*dst = Statement{}
			return err
		}
	}
	return nil
}

func (p *Parser) clearBinding() {
	p.binding = columnBinding{}
	if p.nested != nil {
		for _, child := range p.nested.parsers[:p.nested.used] {
			child.clearBinding()
		}
	}
}

func (p *Parser) declaredColumns(table string, pos int) ([]string, error) {
	names, err := p.binding.catalog.AppendTableColumns(p.binding.ctx, p.joinNameScratch[:0], table)
	if err != nil {
		return nil, err
	}
	if len(names) > maxClauseItems {
		return nil, p.errfAt(pos, "too many columns in %q (maximum %d)", table, maxClauseItems)
	}
	p.joinNameScratch = names[:0]
	return names, nil
}

func (p *Parser) declaredPath(name string, pos int) *PathExpr {
	path := p.paths.one()
	segments := p.segs.allocDirty(1)
	segments[0] = Segment{Key: name}
	*path = PathExpr{Segments: segments, Pos: pos}
	return path
}

// Both * and alias.* expand on one declared table. The explicit "$doc"
// path carries its own alias, so it remains one complete document.
func (p *Parser) expandDeclaredStar(sel *SelectStmt) error {
	if len(sel.Columns) != 1 || len(sel.From) != 1 || sel.From[0].Kind != RelationTable || sel.Set != nil {
		return nil
	}
	col := sel.Columns[0]
	if col.Path == nil || len(col.Path.Segments) != 0 || col.Agg != AggNone || col.Alias != "" {
		return nil
	}
	names, err := p.declaredColumns(sel.From[0].Name, col.Pos)
	if err != nil || len(names) == 0 {
		return err
	}
	columns := p.columns[:0]
	for _, name := range names {
		columns = append(columns, ResultColumn{Path: p.declaredPath(name, col.Pos), Alias: name, Pos: col.Pos})
	}
	p.columns, sel.Columns = columns, columns
	return nil
}

// resolvePaths binds every parsed path to a range variable.
//
// The rule is stated once here and in the package documentation, because it is
// the one place this dialect makes a decision SQL does not have to: SQL knows
// its tables' columns, so `u.address` is unambiguous, while a schemaless
// document may itself contain a field called `u`. With no catalog, binding uses the
// following rules:
//
//   - A leading identifier immediately followed by '.' is a range variable if
//     the statement declares one by that name; the rest of the chain is then
//     the path into that source's documents.
//   - Otherwise the whole chain, leading identifier included, is a path into
//     the statement's only source. A statement with more than one source has
//     no "only source", so an unqualified path there is rejected rather than
//     guessed at.
//
// The rule gives range variables priority over top-level fields of the same
// name, which is the only choice that keeps `u.city` meaning what a join author
// expects. The field a range variable shadows is still addressable, and by the
// same rule: qualify it. In a source aliased `u`, the field `u` is `u.u`, and
// its member `city` is `u.u.city`. Nothing becomes unreachable, so the priority
// costs a longer spelling in a rare case rather than expressiveness.
func (p *Parser) resolvePaths() error {
	for i := range p.pending {
		entry := &p.pending[i]
		path := entry.path
		limit := p.funcArgLimit(i)
		if entry.eligible {
			if source := p.rangeVarBefore(path.Segments[0].Key, limit); source >= 0 {
				path.Source = source
				path.Segments = path.Segments[1:]
				if err := p.checkBoundPath(entry, &p.out.From[source]); err != nil {
					return err
				}
				continue
			}
			if limit < len(p.out.From) &&
				p.rangeVarBefore(path.Segments[0].Key, len(p.out.From)) >= 0 {
				return p.errfAt(path.Pos,
					"a FROM function argument may read only earlier FROM items, but %q is declared after it",
					path.Segments[0].Key)
			}
			if source, depth, ok := p.outerRangeVar(path.Segments[0].Key); ok {
				path.Source = source
				path.Segments = path.Segments[1:]
				if err := p.checkBoundPath(entry, p.outerFrom(depth, source)); err != nil {
					return err
				}
				p.bindCorrelationPath(path, depth, source)
				continue
			}
		}
		if p.hiddenMutationTable != "" &&
			entry.qualifier == p.hiddenMutationTable {
			return newInvalidTableReferenceError(
				p.lx.src, path.Pos,
				p.hiddenMutationTable, p.hiddenMutationAlias,
			)
		}
		if entry.eligible {
			p.noteLateralForwardCandidate(path, path.Segments[0].Key)
			if entry.star {
				return p.errfAt(path.Pos,
					"%q is not a table or alias declared in FROM or JOIN, so %q projects nothing",
					path.Segments[0].Key, path.Segments[0].Key+".*")
			}
		}
		if source, merged, ok := p.usingColumnSource(path); ok {
			path.Source = source
			path.MergedUsing = int32(merged)
			continue
		}
		if !p.hasTableFunction() {
			// Fast path: no FROM item has a statically known column list.
		} else if source, ok := p.uniqueColumnCandidate(path, p.out.From, limit); ok {
			path.Source = source
			if err := p.checkBoundPath(entry, &p.out.From[source]); err != nil {
				return err
			}
			continue
		} else if source < 0 {
			// No local relation can own the name (every visible FROM item is a
			// table function with other columns): it is an outer reference.
			if source, depth, ok := p.outerColumnCandidate(path); ok {
				path.Source = source
				if err := p.checkBoundPath(entry, p.outerFrom(depth, source)); err != nil {
					return err
				}
				p.bindCorrelationPath(path, depth, source)
				continue
			}
		}
		if len(p.out.From) == 0 {
			return newFeatureNotSupportedError(
				p.lx.src, path.Pos,
				"a FROM-less SELECT cannot read a document path; add FROM to name its relation",
			)
		}
		if len(p.out.From) != 1 {
			if entry.star {
				return p.errAt(path.Pos,
					"'*' is ambiguous when the statement joins more than one table; write alias.* to name one")
			}
			if p.binding.catalog != nil && len(path.Segments) > 0 && !path.Segments[0].IsIndex && !entry.documentRoot {
				bound, err := p.bindDeclaredColumn(entry, limit)
				if err != nil {
					return err
				}
				if bound {
					continue
				}
			}
			return p.errfAt(path.Pos,
				"path %q is unqualified and the statement declares %d tables; qualify it with a range variable, as in %s.%s",
				path.Spec(), len(p.out.From), p.out.From[0].Alias, path.Spec())
		}
		path.Source = 0
		if p.binding.catalog != nil && !entry.joinedSource && len(path.Segments) > 0 && !path.Segments[0].IsIndex && !entry.documentRoot {
			if _, err := p.bindDeclaredColumn(entry, 1); err != nil {
				return err
			}
		}
	}
	return p.resolveDeferredSelectSubqueries()
}

// lookupDeclared answers whether ref declares the top-level column name. Only
// a physical table can bind strictly; the reserved document and key names
// always bind.
func (p *Parser) lookupDeclared(ref *TableRef, name string) (ColumnDeclaration, error) {
	if p.binding.catalog == nil || ref == nil || ref.Kind != RelationTable ||
		ref.UnresolvedCTE.Kind != CTEReferenceNone ||
		name == DocumentColumn || name == "$key" {
		return ColumnUnchecked, nil
	}
	return p.binding.catalog.LookupColumn(p.binding.ctx, ref.Name, name)
}

// checkBoundPath rejects a path that a range variable bound to a relation
// that does not declare its first field.
func (p *Parser) checkBoundPath(entry *pendingPath, ref *TableRef) error {
	path := entry.path
	if p.binding.catalog == nil || entry.documentRoot || len(path.Segments) == 0 || path.Segments[0].IsIndex {
		return nil
	}
	declaration, err := p.lookupDeclared(ref, path.Segments[0].Key)
	if err != nil || declaration != ColumnUndeclared {
		return err
	}
	return newUndefinedColumnError(p.lx.src, path.Pos, entry.qualifier, path.Segments[0].Key)
}

// outerFrom returns the relation an outer reference at depth binds to.
func (p *Parser) outerFrom(depth, source int) *TableRef {
	if p.correlation == nil {
		return nil
	}
	scope := p.correlation.outerRanges
	for ; scope != nil && depth > 1; depth-- {
		scope = scope.outer
	}
	if scope == nil || scope.parser == nil || source >= len(scope.parser.from) {
		return nil
	}
	return &scope.parser.from[source]
}

// declaredOwner chooses the relation among from[:limit] that owns an
// unqualified name from declarations alone. It reports the owner, or -1 with
// the number of relations that declare the name and whether some relation
// could own it without declaring it.
func (p *Parser) declaredOwner(from []TableRef, limit int, name string) (owner, declared int, unchecked bool, err error) {
	owner = -1
	for i := 0; i < limit && i < len(from); i++ {
		ref := &from[i]
		if ref.Kind == RelationFunction {
			if tableFunctionHasColumn(ref.Function, name) {
				owner = i
				declared++
			}
			continue
		}
		declaration, err := p.lookupDeclared(ref, name)
		if err != nil {
			return -1, 0, false, err
		}
		switch declaration {
		case ColumnDeclared:
			owner = i
			declared++
		case ColumnUnchecked:
			unchecked = true
		}
	}
	if declared != 1 || unchecked {
		owner = -1
	}
	return owner, declared, unchecked, nil
}

// bindDeclaredColumn binds an unqualified path that syntax and aliases left
// to the first limit local relations, by declared columns. It reports false
// with no error when declarations cannot decide, so the caller keeps its own
// rule. When every visible relation is declared and none local owns the name,
// PostgreSQL looks in the enclosing query levels, nearest first, and reports
// an undefined column when none has it.
func (p *Parser) bindDeclaredColumn(entry *pendingPath, limit int) (bool, error) {
	path := entry.path
	name := path.Segments[0].Key
	owner, declared, unchecked, err := p.declaredOwner(p.out.From, limit, name)
	if err != nil {
		return false, err
	}
	switch {
	case owner >= 0:
		path.Source = owner
		return true, nil
	case declared > 1:
		return false, newAmbiguousColumnReferenceError(p.lx.src, path.Pos, name)
	case unchecked || declared == 1:
		return false, nil
	}
	if p.correlation != nil {
		depth := 1
		for scope := p.correlation.outerRanges; scope != nil; scope = scope.outer {
			if scope.parser != nil {
				outerLimit := min(scope.limit, len(scope.parser.from))
				owner, declared, unchecked, err := p.declaredOwner(scope.parser.from, outerLimit, name)
				if err != nil {
					return false, err
				}
				switch {
				case owner >= 0:
					path.Source = owner
					p.bindCorrelationPath(path, depth, owner)
					return true, nil
				case declared > 1:
					return false, newAmbiguousColumnReferenceError(p.lx.src, path.Pos, name)
				case unchecked || declared == 1:
					// A document relation may own the name; keep the local rule.
					return false, nil
				}
			}
			depth++
		}
	}
	if entry.eligible && len(path.Segments) > 1 {
		return false, newMissingFromEntryError(p.lx.src, path.Pos, entry.qualifier)
	}
	return false, newUndefinedColumnError(p.lx.src, path.Pos, "", name)
}

// funcArgLimit answers how many FROM items pending path i may see: all of
// them, or only those before the table function whose argument it is.
func (p *Parser) funcArgLimit(i int) int {
	for _, scope := range p.funcArgScopes {
		if i >= scope.start && i < scope.end {
			return scope.limit
		}
	}
	return len(p.out.From)
}

func (p *Parser) rangeVarBefore(name string, limit int) int {
	for i := 0; i < limit && i < len(p.out.From); i++ {
		if p.out.From[i].Alias == name {
			return i
		}
	}
	return -1
}

func (p *Parser) hasTableFunction() bool {
	for i := range p.out.From {
		if p.out.From[i].Kind == RelationFunction {
			return true
		}
	}
	return p.outerHasTableFunction()
}

func (p *Parser) outerHasTableFunction() bool {
	if p.correlation == nil {
		return false
	}
	for scope := p.correlation.outerRanges; scope != nil; scope = scope.outer {
		if scope.parser == nil {
			continue
		}
		limit := min(scope.limit, len(scope.parser.from))
		for i := 0; i < limit; i++ {
			if scope.parser.from[i].Kind == RelationFunction {
				return true
			}
		}
	}
	return false
}

// uniqueColumnCandidate resolves an unqualified path among the first limit
// relations of from. A table function's columns are known statically, so it
// owns the name exactly when one of its columns is spelled that way, and such
// a match wins; otherwise any other relation might own it. ok reports exactly
// one candidate; otherwise source is -1 for none and 0 for several.
func (p *Parser) uniqueColumnCandidate(path *PathExpr, from []TableRef, limit int) (source int, ok bool) {
	if len(path.Segments) == 0 || path.Segments[0].IsIndex {
		return 0, false
	}
	name := path.Segments[0].Key
	found, matches := -1, 0
	fnFound, fnMatches := -1, 0
	for i := 0; i < limit && i < len(from); i++ {
		ref := &from[i]
		if ref.Kind == RelationFunction {
			if tableFunctionHasColumn(ref.Function, name) {
				fnFound = i
				fnMatches++
			}
			continue
		}
		found = i
		matches++
	}
	// A table function's column list is static, so a name it declares is a
	// certain match; schemaless relations are only possible matches.
	switch fnMatches {
	case 0:
	case 1:
		return fnFound, true
	default:
		return 0, false
	}
	switch matches {
	case 0:
		return -1, false
	case 1:
		return found, true
	default:
		return 0, false
	}
}

func tableFunctionHasColumn(fn *TableFunction, name string) bool {
	if fn == nil {
		return false
	}
	for _, column := range fn.Columns {
		if column == name {
			return true
		}
	}
	return false
}

// outerColumnCandidate resolves an unqualified name that no local relation
// can own against the nearest enclosing SELECT that has exactly one candidate.
func (p *Parser) outerColumnCandidate(path *PathExpr) (source, depth int, ok bool) {
	if p.correlation == nil {
		return 0, 0, false
	}
	depth = 1
	for scope := p.correlation.outerRanges; scope != nil; scope = scope.outer {
		if scope.parser != nil {
			limit := min(scope.limit, len(scope.parser.from))
			source, ok := p.uniqueColumnCandidate(path, scope.parser.from, limit)
			if ok {
				return source, depth, true
			}
			if source == 0 {
				return 0, 0, false
			}
		}
		depth++
	}
	return 0, 0, false
}

func (p *Parser) outerRangeVar(name string) (source, depth int, ok bool) {
	if p.correlation == nil {
		return 0, 0, false
	}
	depth = 1
	for scope := p.correlation.outerRanges; scope != nil; scope = scope.outer {
		if scope.parser != nil {
			limit := min(scope.limit, len(scope.parser.from))
			for i := 0; i < limit; i++ {
				if scope.parser.from[i].Alias == name {
					return i, depth, true
				}
			}
		}
		depth++
	}
	return 0, 0, false
}

func (p *Parser) bindCorrelationPath(path *PathExpr, depth, source int) {
	if p.correlation == nil {
		return
	}
	capture := p.correlation.capture
	if capture == nil || capture.owner == nil {
		return
	}
	bindCorrelationCapture(capture, path, depth, source, true)
	// A nested correlation may reach through its parent query to an ancestor of
	// that parent. Propagate the dependency through every owning capture so no
	// intermediate relation or predicate subquery is incorrectly treated as
	// uncorrelated.
	for depth > 1 {
		if capture.owner.correlation == nil {
			break
		}
		capture = capture.owner.correlation.capture
		if capture == nil || capture.owner == nil {
			break
		}
		depth--
		bindCorrelationCapture(capture, path, depth, source, false)
	}
}

func bindCorrelationCapture(
	capture *correlationCapture,
	path *PathExpr,
	depth, source int,
	reference bool,
) int {
	state := capture.owner.correlationState()
	bindings := state.bindingScratch[capture.bindingBase:]
	bindingIndex := -1
	for i := range bindings {
		binding := &bindings[i].binding
		if binding.Depth == depth && binding.Source == source &&
			sameSegments(binding.Segments, path.Segments) {
			bindingIndex = i
			break
		}
	}
	if bindingIndex < 0 {
		state.bindingScratch = append(state.bindingScratch, correlationScratchBinding{
			binding: CorrelationBinding{
				Depth: depth, Source: source, Segments: path.Segments, Pos: path.Pos,
			},
			path: path,
		})
		bindingIndex = len(state.bindingScratch) - capture.bindingBase - 1
	}
	if reference {
		state.referenceScratch = append(state.referenceScratch, correlationScratchReference{
			path: path, binding: bindingIndex,
		})
	}
	return bindingIndex
}

func sameSegments(left, right []Segment) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func (p *Parser) isCorrelationReference(path *PathExpr) bool {
	_, ok := p.correlationReferenceBinding(path)
	return ok
}

func (p *Parser) correlationReferenceBinding(path *PathExpr) (int, bool) {
	if path == nil || p.correlation == nil {
		return 0, false
	}
	capture := p.correlation.capture
	if capture == nil || capture.owner == nil ||
		capture.owner.correlation == nil {
		return 0, false
	}
	references := capture.owner.correlation.referenceScratch[capture.referenceBase:]
	for i := range references {
		if references[i].path == path {
			return references[i].binding, true
		}
	}
	return 0, false
}

func (p *Parser) noteLateralForwardCandidate(path *PathExpr, alias string) {
	if p.correlation == nil {
		return
	}
	capture := p.correlation.capture
	if capture == nil || capture.owner == nil {
		return
	}
	state := capture.owner.correlationState()
	state.forward = append(state.forward, correlationForwardCandidate{
		path: path, alias: alias, source: capture.source,
	})
}

// usingColumnSource resolves the one unqualified column JOIN ... USING adds to
// the joined row.
//
// SQL defines that column as COALESCE(left.key, right.key). MergedUsing records
// the exact join-stage output carrying that value; Source remains the
// accumulated-left binding for consumers that only need name resolution.
// RIGHT and FULL therefore need no AST source rewrite, and repeated USING in a
// chain can feed the prior synthetic merge into the next one.
//
// Only each exact, simple name in the USING list is merged. Qualified spellings
// continue to address their relation's own key.
func (p *Parser) usingColumnSource(path *PathExpr) (source, merged int, ok bool) {
	if len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return 0, 0, false
	}
	// The latest merge wins for a repeated USING name in a chain: it is the
	// output of the accumulated left relation joined with source i.
	for i := len(p.out.From) - 1; i >= 1; i-- {
		ref := &p.out.From[i]
		cond := ref.On
		if cond == nil || !cond.Using {
			continue
		}
		for _, name := range cond.UsingColumns {
			if name == path.Segments[0].Key {
				return cond.Left.Source, i, true
			}
		}
	}
	return 0, 0, false
}

// rangeVar answers the index of the range variable named name, or -1.
//
// The comparison is case-sensitive, unlike keyword matching. Identifiers here
// are overwhelmingly JSON object keys, and JSON keys are case-sensitive, so
// folding them would make `SELECT Name` and `SELECT name` read the same field
// and one of them silently return nothing. Applying one rule to every
// identifier — range variables included — is what stops the same spelling from
// meaning different things in different clauses.
func (p *Parser) rangeVar(name string) int {
	for i := range p.out.From {
		if p.out.From[i].Alias == name {
			return i
		}
	}
	return -1
}

// validate enforces the plan rules the engine already has, at parse time and
// with a position.
//
// Duplicating them here is deliberate. query enforces the same rules when it
// compiles, but by then the statement text is gone and the error can only name
// a path spec; a driver's user gets "projected path is not a GROUP BY key" with
// a byte offset instead. The rules restated are the ones documented in query's
// own package comment, so they are a contract rather than an implementation
// detail that could drift.
func (p *Parser) validate() error {
	if err := p.validateJoins(); err != nil {
		return err
	}
	if err := p.validateDistinctOnOrder(); err != nil {
		return err
	}
	if err := p.validateDistinctOrder(); err != nil {
		return err
	}
	grouped := len(p.out.GroupBy) > 0 || len(p.out.GroupByScalarExprs()) > 0
	aggregates, projections := 0, 0
	firstProjection := -1
	if _, hasAggregate := predicateScalarDependencyKinds(p.out.Having); hasAggregate {
		aggregates++
	}
	for i := range p.out.OrderBy {
		if _, hasAggregate := scalarDependencyKinds(p.out.OrderBy[i].Scalar); hasAggregate {
			aggregates++
		}
	}
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		if column.Window != nil {
			continue
		}
		if column.Scalar != nil {
			hasPath, hasAggregate := scalarDependencyKinds(column.Scalar)
			if hasPath {
				projections++
				if firstProjection < 0 {
					firstProjection = i
				}
			}
			if hasAggregate {
				aggregates++
			}
			continue
		}
		if column.Agg == AggNone {
			projections++
			if firstProjection < 0 {
				firstProjection = i
			}
			continue
		}
		aggregates++
	}
	if grouped {
		for i := range p.out.Columns {
			column := &p.out.Columns[i]
			if column.Scalar != nil {
				if p.isGroupScalar(column.Scalar) {
					continue
				}
				if path := firstUngroupedScalarPath(p, column.Scalar); path != nil {
					return p.errfAt(path.Pos,
						"scalar expression reads path %q, which is not a GROUP BY key",
						path.Spec())
				}
				continue
			}
			if column.Window != nil || column.Agg != AggNone {
				continue
			}
			if !p.isGroupKey(column.Path) {
				return p.errfAt(column.Path.Pos,
					"projected path %q is not a GROUP BY key: with GROUP BY, one row stands for many, so every projection must be a key or an aggregate",
					column.Path.Spec())
			}
		}
	} else if aggregates > 0 && projections > 0 {
		return p.errAt(p.out.Columns[firstProjection].Pos,
			"a plain path cannot be selected alongside an aggregate without GROUP BY: the aggregate collapses every row into one, and the path has no single value there")
	}
	if err := p.validateWindows(grouped, aggregates > 0); err != nil {
		return err
	}
	if err := p.validateOrder(grouped, aggregates > 0); err != nil {
		return err
	}
	if err := p.validateHaving(grouped, aggregates > 0); err != nil {
		return err
	}
	return p.validateLocking(grouped, aggregates > 0)
}

func (p *Parser) validateLocking(grouped, hasAggregate bool) error {
	if p.out.LockMode == RowLockNone {
		return nil
	}
	if p.out.Distinct || len(p.out.DistinctOnExprs()) > 0 {
		return newFeatureNotSupportedError(
			p.lx.src, p.lockPos,
			"FOR UPDATE/SHARE is not allowed with DISTINCT clause",
		)
	}
	if grouped {
		return newFeatureNotSupportedError(
			p.lx.src, p.lockPos,
			"FOR UPDATE/SHARE is not allowed with GROUP BY clause",
		)
	}
	if hasAggregate {
		return newFeatureNotSupportedError(
			p.lx.src, p.lockPos,
			"FOR UPDATE/SHARE is not allowed with aggregate functions",
		)
	}
	if p.out.Having != nil {
		return newFeatureNotSupportedError(
			p.lx.src, p.lockPos,
			"FOR UPDATE/SHARE is not allowed with HAVING clause",
		)
	}
	if p.hasWindowColumns() {
		return newFeatureNotSupportedError(
			p.lx.src, p.lockPos,
			"FOR UPDATE/SHARE is not allowed with window functions",
		)
	}
	if len(p.out.From) == 0 {
		return newFeatureNotSupportedError(
			p.lx.src, p.lockPos,
			"FOR UPDATE/SHARE requires a FROM clause",
		)
	}
	for _, target := range p.out.LockTables() {
		matched := false
		for i := range p.out.From {
			if p.out.From[i].Alias == target || p.out.From[i].Name == target {
				matched = true
				break
			}
		}
		if !matched {
			return p.errfAt(p.lockPos, "relation %q in FOR UPDATE/SHARE OF clause not found in FROM clause", target)
		}
	}
	return nil
}

func scalarDependencyKinds(expr *ScalarExpr) (path, aggregate bool) {
	if expr == nil {
		return false, false
	}
	switch expr.Kind {
	case ScalarPath:
		path = true
	case ScalarAggregate:
		// Aggregate arguments and ORDER BY keys inside Whens operate on
		// pre-grouped input rows, not post-GROUP BY output columns.
		return false, true
	}
	lp, la := scalarDependencyKinds(expr.Left)
	rp, ra := scalarDependencyKinds(expr.Right)
	ep, ea := scalarDependencyKinds(expr.Else)
	path, aggregate = path || lp || rp || ep, aggregate || la || ra || ea
	for i := range expr.Whens {
		arm := &expr.Whens[i]
		mp, ma := scalarDependencyKinds(arm.Match)
		vp, va := scalarDependencyKinds(arm.Result)
		pp, pa := predicateScalarDependencyKinds(arm.Predicate)
		path = path || mp || vp || pp
		aggregate = aggregate || ma || va || pa
	}
	return path, aggregate
}

func predicateScalarDependencyKinds(expr *Expr) (path, aggregate bool) {
	if expr == nil {
		return false, false
	}
	if p, a := scalarDependencyKinds(expr.ScalarLeft); p || a {
		path, aggregate = path || p, aggregate || a
	}
	if p, a := scalarDependencyKinds(expr.ScalarRight); p || a {
		path, aggregate = path || p, aggregate || a
	}
	if expr.Path != nil && expr.Agg == AggNone {
		path = true
	}
	if expr.Agg != AggNone {
		aggregate = true
	}
	if expr.RightPath != nil {
		path = true
	}
	for _, kid := range expr.Kids {
		p, a := predicateScalarDependencyKinds(kid)
		path, aggregate = path || p, aggregate || a
	}
	return path, aggregate
}

func firstUngroupedScalarPath(p *Parser, expr *ScalarExpr) *PathExpr {
	if expr == nil || p.isGroupScalar(expr) {
		return nil
	}
	if expr.Kind == ScalarSubquery {
		sub := expr.Subquery()
		if sub != nil && sub.Correlation != nil {
			for i := range sub.Correlation.Bindings {
				b := &sub.Correlation.Bindings[i]
				if b.Depth != 1 {
					continue
				}
				candidate := &PathExpr{Source: b.Source, Segments: b.Segments, Pos: b.Pos}
				if !p.isGroupKey(candidate) {
					return candidate
				}
			}
		}
		return nil
	}
	if expr.Kind == ScalarAggregate {
		return nil
	}
	if expr.Kind == ScalarPath && !p.isGroupKey(expr.Path) {
		return expr.Path
	}
	if path := firstUngroupedScalarPath(p, expr.Left); path != nil {
		return path
	}
	if path := firstUngroupedScalarPath(p, expr.Right); path != nil {
		return path
	}
	if path := firstUngroupedScalarPath(p, expr.Else); path != nil {
		return path
	}
	for i := range expr.Whens {
		arm := &expr.Whens[i]
		if path := firstUngroupedScalarPath(p, arm.Match); path != nil {
			return path
		}
		if path := firstUngroupedScalarPath(p, arm.Result); path != nil {
			return path
		}
		if path := firstUngroupedPredicatePath(p, arm.Predicate); path != nil {
			return path
		}
	}
	return nil
}

func firstUngroupedPredicatePath(p *Parser, expr *Expr) *PathExpr {
	if expr == nil {
		return nil
	}
	if expr.Agg == AggNone && expr.Path != nil && !p.isGroupKey(expr.Path) {
		return expr.Path
	}
	if expr.RightPath != nil && !p.isGroupKey(expr.RightPath) {
		return expr.RightPath
	}
	if path := firstUngroupedScalarPath(p, expr.ScalarLeft); path != nil {
		return path
	}
	if path := firstUngroupedScalarPath(p, expr.ScalarRight); path != nil {
		return path
	}
	for _, kid := range expr.Kids {
		if path := firstUngroupedPredicatePath(p, kid); path != nil {
			return path
		}
	}
	return nil
}

func (p *Parser) rejectLateralForwardAlias(alias string, source int) error {
	for i := range p.correlation.forward {
		candidate := &p.correlation.forward[i]
		if source < candidate.source || alias != candidate.alias {
			continue
		}
		if source == candidate.source {
			return p.errfAt(candidate.path.Pos,
				"LATERAL derived table %q cannot reference its own output while it is being computed",
				candidate.alias,
			)
		}
		return p.errfAt(candidate.path.Pos,
			"LATERAL reference %q is joined later; only preceding FROM sources are visible",
			candidate.alias,
		)
	}
	return nil
}

func (p *Parser) validateWindows(grouped, hasAggregate bool) error {
	for i := range p.out.Windows {
		if err := p.validateWindowSpecPaths(
			&p.out.Windows[i].Spec, grouped, hasAggregate,
		); err != nil {
			return err
		}
	}
	for i := range p.out.Columns {
		window := p.out.Columns[i].Window
		if window == nil {
			continue
		}
		if err := p.validateWindowPath(
			window.Argument, "window function argument", grouped, hasAggregate,
		); err != nil {
			return err
		}
		if err := p.validateWindowScalar(
			window.ArgumentScalar, "window function argument", grouped, hasAggregate,
		); err != nil {
			return err
		}
		if err := p.validateWindowSpecPaths(&window.Spec, grouped, hasAggregate); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) validateWindowSpecPaths(
	spec *WindowSpec,
	grouped, hasAggregate bool,
) error {
	for i, path := range spec.PartitionBy {
		if i < len(spec.PartitionScalars) && spec.PartitionScalars[i] != nil {
			if err := p.validateWindowScalar(spec.PartitionScalars[i], "PARTITION BY", grouped, hasAggregate); err != nil {
				return err
			}
			continue
		}
		if err := p.validateWindowPath(path, "PARTITION BY", grouped, hasAggregate); err != nil {
			return err
		}
	}
	for i := range spec.OrderBy {
		if spec.OrderBy[i].Scalar != nil {
			if err := p.validateWindowScalar(
				spec.OrderBy[i].Scalar, "window ORDER BY", grouped, hasAggregate,
			); err != nil {
				return err
			}
			continue
		}
		if err := p.validateWindowPath(
			spec.OrderBy[i].Path, "window ORDER BY", grouped, hasAggregate,
		); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) validateWindowScalar(
	sc *ScalarExpr,
	clause string,
	grouped, hasAggregate bool,
) error {
	if sc == nil || (!grouped && !hasAggregate) {
		return nil
	}
	if path := firstUngroupedScalarPath(p, sc); path != nil {
		return p.validateWindowPath(path, clause, grouped, hasAggregate)
	}
	return nil
}

func (p *Parser) validateWindowPath(
	path *PathExpr,
	clause string,
	grouped, hasAggregate bool,
) error {
	if path == nil || !grouped && !hasAggregate {
		return nil
	}
	if grouped && p.isGroupKey(path) {
		return nil
	}
	if hasAggregate && !grouped {
		return p.errfAt(path.Pos,
			"%s path %q is unavailable after an aggregate without GROUP BY",
			clause, path.Spec())
	}
	return p.errfAt(path.Pos,
		"%s path %q is not a GROUP BY key and is unavailable to the window stage",
		clause, path.Spec())
}

func (p *Parser) validateJoins() error {
	for i := 1; i < len(p.out.From); i++ {
		ref := &p.out.From[i]
		condition := ref.On
		if ref.Join == JoinCross {
			if condition != nil {
				return p.errAt(ref.Pos, "CROSS JOIN must not carry a condition")
			}
			continue
		}
		if condition == nil {
			return p.errAt(ref.Pos, "JOIN requires ON or USING")
		}
		if condition.Using {
			for _, key := range condition.Keys {
				if len(key.Left.Segments) == 0 || len(key.Right.Segments) == 0 {
					return p.errAt(key.Pos, "a join key must be a field path")
				}
			}
			continue
		}
		if condition.Expr == nil {
			return p.errAt(condition.Pos, "ON requires a predicate")
		}
		var validateExpr func(*Expr) error
		var validateScalar func(*ScalarExpr) error
		validateScalar = func(sc *ScalarExpr) error {
			if sc == nil {
				return nil
			}
			if sc.Path != nil && !p.isCorrelationReference(sc.Path) && sc.Path.Source > i {
				return p.errfAt(sc.Path.Pos,
					"ON references %q, which this statement joins later",
					p.out.From[sc.Path.Source].Alias)
			}
			if err := validateScalar(sc.Left); err != nil {
				return err
			}
			if err := validateScalar(sc.Right); err != nil {
				return err
			}
			if err := validateScalar(sc.Else); err != nil {
				return err
			}
			for _, arm := range sc.Whens {
				if err := validateExpr(arm.Predicate); err != nil {
					return err
				}
				if err := validateScalar(arm.Match); err != nil {
					return err
				}
				if err := validateScalar(arm.Result); err != nil {
					return err
				}
			}
			return nil
		}
		validateExpr = func(expr *Expr) error {
			if expr == nil {
				return nil
			}
			if expr.Subquery != nil || expr.Kind == ExprExists {
				return newFeatureNotSupportedError(
					p.lx.src, expr.Pos, joinOnPredicateSubqueryUnsupported,
				)
			}
			if expr.Path != nil && !p.isCorrelationReference(expr.Path) && expr.Path.Source > i {
				return p.errfAt(expr.Path.Pos,
					"ON references %q, which this statement joins later",
					p.out.From[expr.Path.Source].Alias)
			}
			if expr.RightPath != nil && !p.isCorrelationReference(expr.RightPath) && expr.RightPath.Source > i {
				return p.errfAt(expr.RightPath.Pos,
					"ON references %q, which this statement joins later",
					p.out.From[expr.RightPath.Source].Alias)
			}
			if err := validateScalar(expr.ScalarLeft); err != nil {
				return err
			}
			if err := validateScalar(expr.ScalarRight); err != nil {
				return err
			}
			for _, kid := range expr.Kids {
				if err := validateExpr(kid); err != nil {
					return err
				}
			}
			return nil
		}
		if err := validateExpr(condition.Expr); err != nil {
			return err
		}
		base := len(p.joinKeyScratch)
		var singleTerm [1]*Expr
		var terms []*Expr
		if condition.Expr.Kind == ExprAnd {
			terms = condition.Expr.Kids
		} else {
			singleTerm[0] = condition.Expr
			terms = singleTerm[:]
		}
		keyTerms := 0
		for _, term := range terms {
			if term.Kind != ExprCompare || term.Op != OpEq ||
				term.Path == nil || term.RightPath == nil ||
				p.isCorrelationReference(term.Path) || p.isCorrelationReference(term.RightPath) {
				continue
			}
			left, right := term.Path, term.RightPath
			if left.Source == i && right.Source < i {
				left, right = right, left
			}
			if left.Source >= i || right.Source != i {
				continue
			}
			if len(left.Segments) == 0 || len(right.Segments) == 0 {
				return p.errAt(term.Pos, "a join key must be a field path, not a whole document")
			}
			p.joinKeyScratch = append(p.joinKeyScratch, JoinKeyCond{
				Left: left, Right: right, Pos: term.Pos,
			})
			keyTerms++
		}
		keys := p.joinKeyScratch[base:]
		if len(keys) != 0 {
			run := p.keys.allocDirty(len(keys))
			copy(run, keys)
			condition.Keys = run
			condition.Left, condition.Right = run[0].Left, run[0].Right
		}
		p.joinKeyScratch = p.joinKeyScratch[:base]
		condition.Residual = keyTerms != len(terms)
	}
	return nil
}

func (p *Parser) validateOrder(grouped, hasAggregate bool) error {
	if len(p.out.OrderBy) == 0 {
		return nil
	}
	if grouped {
		for i := range p.out.OrderBy {
			term := &p.out.OrderBy[i]
			if term.Output != 0 {
				continue
			}
			if term.Scalar != nil {
				if path := firstUngroupedScalarPath(p, term.Scalar); path != nil {
					return p.errfAt(path.Pos,
						"ORDER BY expression reads path %q, which is not a GROUP BY key", path.Spec())
				}
				continue
			}
			if !p.isGroupKey(term.Path) {
				return p.errfAt(term.Pos,
					"ORDER BY %q is not a GROUP BY key: grouped rows are ordered by their key",
					term.Path.Spec())
			}
		}
		return nil
	}
	if hasAggregate {
		for i := range p.out.OrderBy {
			if scalar := p.out.OrderBy[i].Scalar; scalar != nil {
				if hasPath, _ := scalarDependencyKinds(scalar); !hasPath {
					continue
				}
			}
			if p.out.OrderBy[i].Output == 0 {
				// query's compiler silently drops ORDER BY for a single-row
				// aggregate result. A window output may legitimately supply
				// multiple post-aggregate rows only when it is named by Output;
				// every ordinary path remains unavailable here.
				return p.errAt(p.out.OrderBy[i].Pos,
					"ORDER BY has no effect on an aggregate without GROUP BY, which returns exactly one row")
			}
		}
		return nil
	}
	return nil
}

func (p *Parser) validateHaving(grouped, hasAggregate bool) error {
	if p.out.Having == nil {
		return nil
	}
	if !grouped && !hasAggregate {
		return p.errAt(p.out.Having.Pos,
			"HAVING requires GROUP BY or an aggregate: without one there are no groups to filter, and a per-row condition belongs in WHERE")
	}
	return p.bindHaving(p.out.Having)
}

// bindHaving resolves a HAVING leaf to its selected output when available.
// A missing aggregate or grouping key retains Column=-1 so the lowerer can
// add that dependency to the same reduction without exposing another output.
func (p *Parser) bindHaving(e *Expr) error {
	if e.Subquery != nil || e.Kind == ExprExists {
		return p.errAt(e.Pos, "subqueries are not supported in HAVING; put the uncorrelated condition in WHERE")
	}
	switch e.Kind {
	case ExprAnd, ExprOr, ExprNot:
		for _, kid := range e.Kids {
			if err := p.bindHaving(kid); err != nil {
				return err
			}
		}
		return nil
	case ExprScalarCompare, ExprScalarIsNull, ExprScalarTruth:
		if path := firstUngroupedScalarPath(p, e.ScalarLeft); path != nil {
			return p.errfAt(path.Pos,
				"HAVING scalar expression reads path %q, which is not a GROUP BY key",
				path.Spec())
		}
		if path := firstUngroupedScalarPath(p, e.ScalarRight); path != nil {
			return p.errfAt(path.Pos,
				"HAVING scalar expression reads path %q, which is not a GROUP BY key",
				path.Spec())
		}
		return nil
	case ExprLike:
		if e.ScalarLeft != nil || e.ScalarRight != nil {
			if path := firstUngroupedScalarPath(p, e.ScalarLeft); path != nil {
				return p.errfAt(path.Pos,
					"HAVING scalar expression reads path %q, which is not a GROUP BY key",
					path.Spec())
			}
			if path := firstUngroupedScalarPath(p, e.ScalarRight); path != nil {
				return p.errfAt(path.Pos,
					"HAVING scalar expression reads path %q, which is not a GROUP BY key",
					path.Spec())
			}
			return nil
		}
	case ExprArrayQuant:
		if e.ScalarLeft != nil {
			if path := firstUngroupedScalarPath(p, e.ScalarLeft); path != nil {
				return p.errfAt(path.Pos,
					"HAVING scalar expression reads path %q, which is not a GROUP BY key",
					path.Spec())
			}
			if e.Path != nil && !p.isGroupKey(e.Path) {
				return p.errfAt(e.Pos,
					"HAVING tests %q, which is neither an aggregate nor a GROUP BY key: a condition on a single row's value belongs in WHERE",
					e.Path.Spec())
			}
			return nil
		}
	}
	if e.Agg != AggNone {
		e.Column = p.aggregateColumn(e.Agg, e.Path)
		return nil
	}
	if !p.isGroupKey(e.Path) {
		return p.errfAt(e.Pos,
			"HAVING tests %q, which is neither an aggregate nor a GROUP BY key: a condition on a single row's value belongs in WHERE",
			e.Path.Spec())
	}
	e.Column = p.projectionColumn(e.Path)
	return nil
}

// isGroupKey reports whether path is one of the GROUP BY keys.
func (p *Parser) isGroupKey(path *PathExpr) bool {
	for _, key := range p.out.GroupBy {
		if p.sameResolvedPath(key, path) {
			return true
		}
	}
	return false
}

// isGroupScalar reports whether expr structurally matches one of the
// GROUP BY scalar expressions.
func (p *Parser) isGroupScalar(expr *ScalarExpr) bool {
	for _, key := range p.out.GroupByScalarExprs() {
		if SameScalarExpr(key, expr) {
			return true
		}
	}
	return false
}

// SameScalarExpr compares two scalar expression ASTs structurally (ignoring
// source byte positions).
func SameScalarExpr(a, b *ScalarExpr) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Kind != b.Kind || a.Op != b.Op || a.Agg != b.Agg || a.Cast != b.Cast ||
		a.TypedConstant != b.TypedConstant {
		return false
	}
	if a.Value.Kind != b.Value.Kind || a.Value.Text != b.Value.Text ||
		a.Value.Bool != b.Value.Bool || a.Value.Ordinal != b.Value.Ordinal {
		return false
	}
	if (a.Path == nil) != (b.Path == nil) {
		return false
	}
	if a.Path != nil && !sameSpec(a.Path, b.Path) {
		return false
	}
	if !SameScalarExpr(a.Left, b.Left) || !SameScalarExpr(a.Right, b.Right) || !SameScalarExpr(a.Else, b.Else) {
		return false
	}
	if len(a.Whens) != len(b.Whens) {
		return false
	}
	for i := range a.Whens {
		if !SameScalarExpr(a.Whens[i].Match, b.Whens[i].Match) || !SameScalarExpr(a.Whens[i].Result, b.Whens[i].Result) {
			return false
		}
		if !SamePredicateExpr(a.Whens[i].Predicate, b.Whens[i].Predicate) {
			return false
		}
	}
	return true
}

// SamePredicateExpr reports whether two predicates are structurally the same
// expression, the predicate counterpart of SameScalarExpr. A subquery is
// never the same as another node: two textually equal subqueries can
// differ in correlation, so only the identical node compares equal.
func SamePredicateExpr(a, b *Expr) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil || a.Subquery != nil || b.Subquery != nil {
		return false
	}
	if a.Kind != b.Kind || a.Op != b.Op || a.Negated != b.Negated ||
		a.Agg != b.Agg || a.AggDistinct != b.AggDistinct ||
		a.Insensitive != b.Insensitive || !sameOperand(a.Value, b.Value) ||
		len(a.List) != len(b.List) || len(a.Kids) != len(b.Kids) {
		return false
	}
	if !sameOptionalSpec(a.Path, b.Path) || !sameOptionalSpec(a.RightPath, b.RightPath) ||
		!SameScalarExpr(a.ScalarLeft, b.ScalarLeft) || !SameScalarExpr(a.ScalarRight, b.ScalarRight) {
		return false
	}
	for i := range a.List {
		if !sameOperand(a.List[i], b.List[i]) {
			return false
		}
	}
	for i := range a.Kids {
		if !SamePredicateExpr(a.Kids[i], b.Kids[i]) {
			return false
		}
	}
	return true
}

func sameOperand(a, b Operand) bool {
	return a.Kind == b.Kind && a.Text == b.Text && a.Bool == b.Bool && a.Ordinal == b.Ordinal
}

func sameOptionalSpec(a, b *PathExpr) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameSpec(a, b)
}

func (p *Parser) sameResolvedPath(left, right *PathExpr) bool {
	leftBinding, leftOuter := p.correlationReferenceBinding(left)
	rightBinding, rightOuter := p.correlationReferenceBinding(right)
	if leftOuter != rightOuter {
		return false
	}
	if leftOuter && leftBinding != rightBinding {
		return false
	}
	return sameSpec(left, right)
}

// aggregateColumn answers the output column computing agg over path, or -1.
func (p *Parser) aggregateColumn(agg AggKind, path *PathExpr) int {
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		if column.Agg != agg {
			continue
		}
		if column.Path == nil || path == nil {
			if column.Path == path {
				return i // COUNT(*) on both sides
			}
			continue
		}
		if p.sameResolvedPath(column.Path, path) {
			return i
		}
	}
	return -1
}

// projectionColumn answers the output column projecting path, or -1 when the
// statement groups by a key it does not project.
func (p *Parser) projectionColumn(path *PathExpr) int {
	for i := range p.out.Columns {
		if p.out.Columns[i].Agg == AggNone && p.sameResolvedPath(p.out.Columns[i].Path, path) {
			return i
		}
	}
	return -1
}

// validateDistinctOnOrder applies PostgreSQL's rule that the DISTINCT ON keys
// must match the leftmost ORDER BY terms, in any order among themselves: no
// key may follow an ORDER BY term that is not a key, and a key absent from
// ORDER BY is allowed only when every ORDER BY term is a key (the missing keys
// then extend the sort).
func (p *Parser) validateDistinctOnOrder() error {
	keys := p.out.DistinctOnExprs()
	if len(keys) == 0 || len(p.out.OrderBy) == 0 {
		return nil
	}
	skipped := false
	matched := 0
	var seen [maxClauseItems]bool
	for i := range p.out.OrderBy {
		term := &p.out.OrderBy[i]
		k := p.out.distinctOnKeyOf(term, keys)
		if k < 0 {
			skipped = true
			continue
		}
		if skipped {
			return p.errfAt(term.Pos, "SELECT DISTINCT ON expressions must match initial ORDER BY expressions")
		}
		if k < len(seen) && !seen[k] {
			seen[k] = true
			matched++
		}
	}
	if skipped && matched < len(keys) {
		return p.errfAt(keys[0].Pos, "SELECT DISTINCT ON expressions must match initial ORDER BY expressions")
	}
	// Keys absent from ORDER BY extend the sort, as in PostgreSQL, so each
	// DISTINCT ON group is contiguous and the output follows the keys.
	for k, key := range keys {
		if k < len(seen) && seen[k] {
			continue
		}
		term := OrderTerm{Pos: key.Pos}
		if key.Kind == ScalarPath && key.Path != nil {
			term.Path = key.Path
		} else {
			term.Scalar = key
		}
		p.out.OrderBy = append(p.out.OrderBy, term)
	}
	return nil
}

// distinctOnKeyOf answers the index of the DISTINCT ON key an ORDER BY term
// sorts by, or -1.
func (s *SelectStmt) distinctOnKeyOf(term *OrderTerm, keys []*ScalarExpr) int {
	var path *PathExpr
	var scalar *ScalarExpr
	switch {
	case term.Output > 0 && term.Output <= len(s.Columns):
		column := &s.Columns[term.Output-1]
		path, scalar = column.Path, column.Scalar
	case term.Scalar != nil:
		scalar = term.Scalar
	default:
		path = term.Path
	}
	for k, key := range keys {
		if scalar != nil && SameScalarExpr(scalar, key) {
			return k
		}
		if key.Kind == ScalarPath && key.Path != nil {
			if (path != nil && sameSpec(path, key.Path)) ||
				(scalar != nil && scalar.Kind == ScalarPath && sameSpec(scalar.Path, key.Path)) {
				return k
			}
			continue
		}
		if path != nil && key.Kind != ScalarPath {
			continue
		}
	}
	// A key naming an output column by its alias resolves like ORDER BY does.
	if term.Output > 0 {
		for k, key := range keys {
			if key.Kind == ScalarPath && key.Path != nil && len(key.Path.Segments) == 1 &&
				s.Columns[term.Output-1].Alias == key.Path.Segments[0].Key {
				return k
			}
		}
	}
	return -1
}

// validateDistinctOrder applies PostgreSQL's rule that with SELECT DISTINCT
// every ORDER BY expression must appear in the select list; otherwise the
// sort would read a value the deduplication discarded.
func (p *Parser) validateDistinctOrder() error {
	if !p.out.Distinct || p.out.Set != nil {
		return nil
	}
	for i := range p.out.OrderBy {
		term := &p.out.OrderBy[i]
		if term.Output > 0 || p.orderTermInSelectList(term) {
			continue
		}
		return p.errfAt(term.Pos, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
	}
	return nil
}

func (p *Parser) orderTermInSelectList(term *OrderTerm) bool {
	if term.Scalar != nil && term.Scalar.Kind == ScalarAggregate &&
		len(term.Scalar.Whens) == 0 && term.Scalar.Value.Text == "" {
		// A plain aggregate sort key matches the same aggregate output.
		for i := range p.out.Columns {
			column := &p.out.Columns[i]
			if column.Agg != term.Scalar.Agg || column.Window != nil || column.Scalar != nil ||
				column.AggDistinct != term.Scalar.TypedConstant ||
				column.AggFilter != nil || column.AggSeparator != "" || len(column.AggOrder) != 0 {
				continue
			}
			if column.Path == nil && term.Scalar.Path == nil ||
				column.Path != nil && term.Scalar.Path != nil && sameSpec(column.Path, term.Scalar.Path) {
				return true
			}
		}
		return false
	}
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		if column.Agg != AggNone || column.Window != nil {
			continue
		}
		switch {
		case term.Scalar != nil && column.Scalar != nil:
			if SameScalarExpr(term.Scalar, column.Scalar) {
				return true
			}
		case term.Scalar != nil && term.Scalar.Kind == ScalarPath && column.Path != nil:
			if sameSpec(term.Scalar.Path, column.Path) {
				return true
			}
		case term.Path != nil && column.Path != nil:
			if sameSpec(term.Path, column.Path) ||
				len(column.Path.Segments) == 0 && column.Path.Source == term.Path.Source {
				return true
			}
		case term.Path != nil && column.Path == nil && column.Scalar == nil:
			return true // a whole-document or star projection carries every field
		}
	}
	return false
}

// resolveDefinitionPaths binds the paths of a table or index definition. A
// definition may name the columns it creates, so it does not bind against
// the current declaration.
func (p *Parser) resolveDefinitionPaths() error {
	saved := p.binding
	p.binding = columnBinding{}
	defer func() { p.binding = saved }()
	return p.resolvePaths()
}
