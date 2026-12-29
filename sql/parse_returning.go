package sql

import "slices"

// RETURNING projection parsing for INSERT, UPDATE, and DELETE.

func (p *Parser) parseReturningProjection(name, alias string, pos int, aggMsg string) error {
	p.from = append(p.from, mutationTargetRef(name, alias, pos))
	p.out.From = p.from
	parameterBase, projectionPos := p.params, p.tok.pos
	if err := p.parseResultColumns(); err != nil {
		return err
	}
	if p.params != parameterBase {
		return newFeatureNotSupportedError(
			p.lx.src, firstParameterPosition(p.lx.src, projectionPos),
			"parameters in RETURNING require a distinct bind frame for its independently prepared projection; that frame is not available yet",
		)
	}
	for i := range p.out.Columns {
		if p.out.Columns[i].Agg != AggNone {
			return p.errAt(p.out.Columns[i].Pos, aggMsg)
		}
	}
	return nil
}

// parseInsertReturning parses the projection over the documents already
// materialized by INSERT. Keeping it inside a SelectStmt makes RETURNING a
// reuse of the query engine's projection lane rather than a second JSON path
// evaluator in the write adapter.
func (p *Parser) parseInsertReturning(name, alias string, pos int) error {
	p.out = &p.sel
	*p.out = SelectStmt{}
	// INSERT's optional field list is parsed as paths but is not part of a
	// range-variable expression. Do not let RETURNING's resolver bind those
	// retained field names to its synthetic FROM entry.
	p.pending = p.pending[:0]
	p.from = p.from[:0]
	if err := p.parseReturningProjection(
		name, alias, pos,
		"RETURNING projects each inserted document; aggregate functions are not allowed",
	); err != nil {
		return err
	}
	if err := p.rejectTail(); err != nil {
		return err
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	// RETURNING is prepared and executed independently from the mutation. The
	// positioned guard above keeps its bind frame empty while still allowing
	// parameter-free scalar expressions such as CASE and CAST.
	p.out.Params = 0
	if err := p.validate(); err != nil {
		return err
	}
	p.ins.Returning = p.out
	return nil
}

// parseMutationReturning parses the projection over documents selected by an
// UPDATE or DELETE. It is deliberately a projection-only SELECT: mutation
// RETURNING has no row source visible to SQL and therefore cannot group or
// aggregate.
func (p *Parser) parseMutationReturning(name, alias string, pos int, update *UpdateStmt, del *DeleteStmt) error {
	p.out = &p.returning
	*p.out = SelectStmt{}
	p.pending = p.pending[:0]
	p.columns = p.columns[:0]
	p.from = p.from[:0]
	p.groupBy = p.groupBy[:0]
	p.orderBy = p.orderBy[:0]
	if err := p.parseReturningProjection(
		name, alias, pos,
		"RETURNING projects each affected document; aggregate functions are not allowed",
	); err != nil {
		return err
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	var sources *[]PathExpr
	if update != nil {
		sources = &update.ReturningSources
	} else if del != nil {
		sources = &del.ReturningSources
	}
	// PostgreSQL includes FROM/USING columns in an unqualified star and allows
	// qualified source columns and wildcards (src.col, src.*).
	joined, hasStar := false, false
	if len(p.filterFrom) > 1 {
		for i := range p.pending {
			path := &p.pending[i]
			if path.star {
				hasStar = true
				if !path.eligible && !path.document {
					joined = true
					continue
				}
			}
			if path.eligible {
				for _, source := range p.filterFrom[1:] {
					if path.path.Segments[0].Key == source.Alias {
						if sources == nil {
							return newFeatureNotSupportedError(p.lx.src, path.path.Pos,
								"RETURNING cannot project these joined source columns")
						}
						joined = true
						path.joinedSource = true
						if !path.star && len(path.path.Segments) > 1 && !path.path.Segments[1].IsIndex {
							declaration, err := p.lookupDeclared(&source, path.path.Segments[1].Key)
							if err != nil {
								return err
							}
							if declaration == ColumnUndeclared {
								return newUndefinedColumnError(p.lx.src, path.path.Pos, source.Alias, path.path.Segments[1].Key)
							}
						}
						break
					}
				}
			}
		}
	}
	if joined && hasStar {
		if err := p.expandJoinedReturningStars(); err != nil {
			return err
		}
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	if joined {
		p.bindMutationReturning(sources)
	}
	p.out.Params = 0
	return p.validate()
}

func (p *Parser) returningSourceColumns(ref *TableRef, pos int) ([]string, error) {
	switch ref.Kind {
	case RelationTable:
		if p.binding.catalog == nil {
			return nil, nil
		}
		names, err := p.declaredColumns(ref.Name, pos)
		if err != nil || len(names) == 0 {
			return nil, err
		}
		return slices.Clone(names), nil
	case RelationDerived, RelationCTE:
		if ref.Query == nil {
			return nil, nil
		}
		if ref.Query.Set != nil && len(ref.Query.Set.Outputs) > 0 {
			names := make([]string, 0, len(ref.Query.Set.Outputs))
			for i := range ref.Query.Set.Outputs {
				name := ref.Query.Set.Outputs[i].Name
				if name == "" {
					return nil, nil
				}
				names = append(names, name)
			}
			return names, nil
		}
		if len(ref.Query.Columns) == 0 {
			return nil, nil
		}
		names := make([]string, 0, len(ref.Query.Columns))
		for i := range ref.Query.Columns {
			col := &ref.Query.Columns[i]
			if col.isStar() {
				return nil, nil
			}
			name := col.Alias
			if name == "" && col.Path != nil && len(col.Path.Segments) > 0 && !col.Path.Segments[len(col.Path.Segments)-1].IsIndex {
				name = col.Path.Segments[len(col.Path.Segments)-1].Key
			}
			if name == "" {
				return nil, nil
			}
			names = append(names, name)
		}
		return names, nil
	case RelationFunction:
		if ref.Function == nil || len(ref.Function.Columns) == 0 {
			return nil, nil
		}
		return slices.Clone(ref.Function.Columns), nil
	default:
		return nil, nil
	}
}

func (p *Parser) expandJoinedReturningStars() error {
	newCols := make([]ResultColumn, 0, len(p.out.Columns)+8)
	newPending := make([]pendingPath, 0, len(p.pending)+8)
	replaced := make([]*PathExpr, 0, 2)
	for i := range p.out.Columns {
		col := p.out.Columns[i]
		if col.Path == nil || col.Agg != AggNone {
			newCols = append(newCols, col)
			continue
		}
		idx := -1
		for j := range p.pending {
			if p.pending[j].path == col.Path {
				idx = j
				break
			}
		}
		if idx < 0 || !p.pending[idx].star {
			newCols = append(newCols, col)
			continue
		}
		entry := p.pending[idx]
		startRef, endRef := 0, 0
		var msg string
		if !entry.eligible && !entry.document {
			startRef, endRef = 0, len(p.filterFrom)
			msg = "RETURNING * includes joined source columns that cannot be expanded statically; use target_alias.* or explicit columns"
		} else if entry.eligible && len(entry.path.Segments) == 1 && !entry.path.Segments[0].IsIndex {
			qual := entry.path.Segments[0].Key
			found := -1
			for r := range p.filterFrom {
				if p.filterFrom[r].Alias == qual {
					found = r
					break
				}
			}
			if found < 0 {
				newCols = append(newCols, col)
				continue
			}
			startRef, endRef = found, found+1
			if found == 0 {
				msg = "RETURNING target.* requires statically known target columns alongside joined source columns"
			} else {
				msg = "RETURNING source.* requires statically known source columns"
			}
		} else {
			newCols = append(newCols, col)
			continue
		}
		replaced = append(replaced, col.Path)
		for r := startRef; r < endRef; r++ {
			ref := &p.filterFrom[r]
			names, err := p.returningSourceColumns(ref, col.Pos)
			if err != nil {
				return err
			}
			if len(names) == 0 {
				return newFeatureNotSupportedError(p.lx.src, col.Pos, msg)
			}
			for _, name := range names {
				path := p.paths.one()
				if r == 0 {
					segs := p.segs.allocDirty(1)
					segs[0] = Segment{Key: name}
					*path = PathExpr{Segments: segs, Pos: col.Pos}
					newPending = append(newPending, pendingPath{path: path, qualifier: name})
				} else {
					segs := p.segs.allocDirty(2)
					segs[0] = Segment{Key: ref.Alias}
					segs[1] = Segment{Key: name}
					*path = PathExpr{Segments: segs, Pos: col.Pos}
					newPending = append(newPending, pendingPath{
						path:         path,
						eligible:     true,
						qualifier:    ref.Alias,
						joinedSource: true,
					})
				}
				newCols = append(newCols, ResultColumn{Path: path, Alias: name, Pos: col.Pos})
				if len(newCols) > maxClauseItems {
					return p.errfAt(col.Pos, "too many columns in RETURNING * expansion (maximum %d)", maxClauseItems)
				}
			}
		}
	}
	if len(replaced) == 0 {
		return nil
	}
	kept := make([]pendingPath, 0, len(p.pending)+len(newPending))
	for i := range p.pending {
		drop := false
		for _, path := range replaced {
			if p.pending[i].path == path {
				drop = true
				break
			}
		}
		if !drop {
			kept = append(kept, p.pending[i])
		}
	}
	kept = append(kept, newPending...)
	p.columns = append(p.columns[:0], newCols...)
	p.out.Columns = p.columns
	p.pending = append(p.pending[:0], kept...)
	return nil
}

// Preserve target-only binding for bare columns. Explicit FROM/USING paths
// still include the qualifier after resolvePaths, since the projection's only
// physical input is the target. Rewrite them to slots after the target row.
func (p *Parser) bindMutationReturning(sources *[]PathExpr) {
	for i := range p.out.Columns {
		col := &p.out.Columns[i]
		if col.Path == nil || col.Alias != "" {
			continue
		}
		path := *col.Path
		for _, ref := range p.filterFrom[1:] {
			if len(path.Segments) > 1 && path.Segments[0].Key == ref.Alias {
				path.Segments = path.Segments[1:]
				break
			}
		}
		if len(path.Segments) == 1 && !path.Segments[0].IsIndex {
			col.Alias = path.Segments[0].Key
		} else {
			col.Alias = path.Spec()
		}
	}
	for _, entry := range p.pending {
		path := entry.path
		slot := 0
		if entry.eligible {
			for i, ref := range p.filterFrom[1:] {
				if ref.Alias != entry.qualifier {
					continue
				}
				src := PathExpr{Source: i + 1, JSONStep: path.JSONStep, Segments: path.Segments[1:], Pos: path.Pos}
				for j := range *sources {
					if src.sameSpec(&(*sources)[j]) {
						slot = j + 1
						break
					}
				}
				if slot == 0 {
					*sources = append(*sources, src)
					slot = len(*sources)
				}
				path.Segments = nil
				break
			}
		}
		segs := p.segs.allocDirty(1 + len(path.Segments))
		segs[0] = Segment{IsIndex: true, Index: slot}
		copy(segs[1:], path.Segments)
		path.Segments = segs
	}
}
