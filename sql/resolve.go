package sql

import (
	"context"
	"slices"
)

// Path resolution and the semantic checks that keep an accepted statement
// executable.

// ColumnResolver supplies declared table columns during statement parsing.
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

// Both * and alias.* expand on one declared table. A multi-table SELECT *
// also expands when every FROM item is a declared table, coalescing JOIN ...
// USING columns once ahead of the remaining columns in PostgreSQL order.
func (p *Parser) canExpandDeclaredMultiStar(sel *SelectStmt) (bool, error) {
	if p.binding.catalog == nil || sel == nil || len(sel.Columns) != 1 || len(sel.From) <= 1 || sel.Set != nil {
		return false, nil
	}
	col := sel.Columns[0]
	if !col.isStar() || col.Alias != "" {
		return false, nil
	}
	for i := range sel.From {
		ref := &sel.From[i]
		if ref.Kind != RelationTable {
			return false, nil
		}
		names, err := p.declaredColumns(ref.Name, col.Pos)
		if err != nil {
			return false, err
		}
		if len(names) == 0 {
			return false, nil
		}
	}
	return true, nil
}

func isExpandableQualifiedStar(col ResultColumn, from []TableRef) bool {
	return col.isStar() && col.Alias == "" && col.Path != nil &&
		col.Path.Source >= 0 && col.Path.Source < len(from) &&
		from[col.Path.Source].Kind == RelationTable
}

func (p *Parser) expandDeclaredStar(sel *SelectStmt) error {
	if len(sel.Columns) == 0 || len(sel.From) == 0 || sel.Set != nil {
		return nil
	}
	if len(sel.Columns) == 1 && sel.Columns[0].isStar() && sel.Columns[0].Alias == "" {
		col := sel.Columns[0]
		if len(sel.From) == 1 {
			if sel.From[0].Kind != RelationTable {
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
		type expandedCol struct {
			name   string
			source int
			merged int32
		}
		var out []expandedCol
		for i := range sel.From {
			ref := &sel.From[i]
			if ref.Kind != RelationTable {
				return nil
			}
			rawNames, err := p.declaredColumns(ref.Name, col.Pos)
			if err != nil || len(rawNames) == 0 {
				return err
			}
			if i == 0 {
				out = make([]expandedCol, 0, len(rawNames))
				for _, name := range rawNames {
					out = append(out, expandedCol{name: name, source: 0})
				}
				continue
			}
			if ref.On != nil && ref.On.Using && len(ref.On.UsingColumns) > 0 {
				usingCols := ref.On.UsingColumns
				inUsing := func(name string) bool {
					for _, u := range usingCols {
						if u == name {
							return true
						}
					}
					return false
				}
				next := make([]expandedCol, 0, len(out)+len(rawNames))
				for _, u := range usingCols {
					next = append(next, expandedCol{name: u, source: ref.On.Left.Source, merged: int32(i)})
				}
				for _, prev := range out {
					if !inUsing(prev.name) {
						next = append(next, prev)
					}
				}
				for _, name := range rawNames {
					if !inUsing(name) {
						next = append(next, expandedCol{name: name, source: i})
					}
				}
				out = next
			} else {
				for _, name := range rawNames {
					out = append(out, expandedCol{name: name, source: i})
				}
			}
			if len(out) > maxClauseItems {
				return p.errfAt(col.Pos, "too many columns in SELECT * expansion (maximum %d)", maxClauseItems)
			}
		}
		columns := p.columns[:0]
		for _, item := range out {
			path := p.declaredPath(item.name, col.Pos)
			path.Source = item.source
			path.MergedUsing = item.merged
			columns = append(columns, ResultColumn{Path: path, Alias: item.name, Pos: col.Pos})
		}
		p.columns, sel.Columns = columns, columns
		return nil
	}
	// Expand qualified alias.* projections (e.g. SELECT a.*, b.* FROM a, b)
	// when the referenced FROM item is a declared table.
	hasExpandable := false
	for i := range sel.Columns {
		if isExpandableQualifiedStar(sel.Columns[i], sel.From) {
			hasExpandable = true
			break
		}
	}
	if !hasExpandable {
		return nil
	}
	expanded := make([]ResultColumn, 0, len(sel.Columns)+4)
	for i := range sel.Columns {
		col := sel.Columns[i]
		if isExpandableQualifiedStar(col, sel.From) {
			names, err := p.declaredColumns(sel.From[col.Path.Source].Name, col.Pos)
			if err != nil {
				return err
			}
			if len(names) > 0 {
				for _, name := range names {
					path := p.declaredPath(name, col.Pos)
					path.Source = col.Path.Source
					expanded = append(expanded, ResultColumn{Path: path, Alias: name, Pos: col.Pos})
				}
				if len(expanded) > maxClauseItems {
					return p.errfAt(col.Pos, "too many columns in SELECT * expansion (maximum %d)", maxClauseItems)
				}
				continue
			}
		}
		expanded = append(expanded, col)
	}
	p.columns = append(p.columns[:0], expanded...)
	sel.Columns = p.columns
	return nil
}

// resolvePaths binds every parsed path to a range variable.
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
				if ok, err := p.canExpandDeclaredMultiStar(p.out); err != nil {
					return err
				} else if ok {
					continue
				}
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
			if ref.Function.hasColumn(name) {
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
func (p *Parser) resolveDeclaredOutcome(path *PathExpr, name string, owner, declared int, unchecked bool, depth int) (resolved, done bool, err error) {
	switch {
	case owner >= 0:
		path.Source = owner
		if depth > 0 {
			p.bindCorrelationPath(path, depth, owner)
		}
		return true, true, nil
	case declared > 1:
		return false, true, newAmbiguousColumnReferenceError(p.lx.src, path.Pos, name)
	case unchecked || declared == 1:
		return false, true, nil
	default:
		return false, false, nil
	}
}

func (p *Parser) bindDeclaredColumn(entry *pendingPath, limit int) (bool, error) {
	path := entry.path
	name := path.Segments[0].Key
	owner, declared, unchecked, err := p.declaredOwner(p.out.From, limit, name)
	if err != nil {
		return false, err
	}
	if resolved, done, err := p.resolveDeclaredOutcome(path, name, owner, declared, unchecked, 0); done {
		return resolved, err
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
				if resolved, done, err := p.resolveDeclaredOutcome(path, name, owner, declared, unchecked, depth); done {
					return resolved, err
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
			if ref.Function.hasColumn(name) {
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

func (fn *TableFunction) hasColumn(name string) bool {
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
	capture.bind(path, depth, source, true)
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
		capture.bind(path, depth, source, false)
	}
}

func (capture *correlationCapture) bind(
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
			slices.Equal(binding.Segments, path.Segments) {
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

func (p *Parser) sameResolvedPath(left, right *PathExpr) bool {
	leftBinding, leftOuter := p.correlationReferenceBinding(left)
	rightBinding, rightOuter := p.correlationReferenceBinding(right)
	if leftOuter != rightOuter {
		return false
	}
	if leftOuter && leftBinding != rightBinding {
		return false
	}
	return left.sameSpec(right)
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
