package sql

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
func (p *Parser) parseMutationReturning(name, alias string, pos int, update *UpdateStmt) error {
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
	// PostgreSQL includes FROM/USING columns in an unqualified star.
	// Preserve target-only star expansion. A joined star needs the full
	// relation schema, including when there are no matches.
	joined := false
	if len(p.filterFrom) > 1 {
		for i := range p.pending {
			path := &p.pending[i]
			if path.star && !path.eligible && !path.document {
				return newFeatureNotSupportedError(p.lx.src, path.path.Pos,
					"RETURNING * includes joined source columns; use target_alias.* or explicit target columns")
			}
			if path.eligible {
				for _, source := range p.filterFrom[1:] {
					if path.path.Segments[0].Key == source.Alias {
						if update == nil || len(update.Assignments) == 0 || path.star {
							return newFeatureNotSupportedError(p.lx.src, path.path.Pos,
								"RETURNING cannot project these joined source columns")
						}
						joined = true
						path.joinedSource = true
						if len(path.path.Segments) > 1 && !path.path.Segments[1].IsIndex {
							declaration, err := p.lookupDeclared(&source, path.path.Segments[1].Key)
							if err != nil {
								return err
							}
							if declaration == ColumnUndeclared {
								return newUndefinedColumnError(p.lx.src, path.path.Pos, source.Alias, path.path.Segments[1].Key)
							}
						}
					}
				}
			}
		}
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	if joined {
		p.bindUpdateReturning(update)
	}
	p.out.Params = 0
	return p.validate()
}

// Preserve target-only binding for bare columns. Explicit FROM paths still
// include the qualifier after resolvePaths, since the projection's only
// physical input is the target. Rewrite them to slots after the postimage.
func (p *Parser) bindUpdateReturning(update *UpdateStmt) {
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
				for j := range update.ReturningSources {
					if sameSpec(&src, &update.ReturningSources[j]) {
						slot = j + 1
						break
					}
				}
				if slot == 0 {
					update.ReturningSources = append(update.ReturningSources, src)
					slot = len(update.ReturningSources)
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
