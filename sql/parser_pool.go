package sql

// ResetForReuse invalidates the last result and detaches the source, output,
// callbacks and catalog. It keeps only owned, budgeted parser storage. False
// means the storage exceeded maxBytes and the parser has been released.
func (p *Parser) ResetForReuse(maxBytes int64) bool {
	*p = Parser{
		parserArenas:   p.parserArenas,
		parserScratch:  p.parserScratch,
		parserClauses:  p.parserClauses,
		parserOptional: parserOptional{scalar: p.scalar},
	}
	if size, ok := p.SessionReadRetainedBytes(); !ok || size > maxBytes {
		p.Release()
		return false
	}

	// A parse can shorten a run (or grow it off the initial storage) before
	// returning. Clear every pointer slot, including unused capacity.
	p.parserArenas.clearReferences()
	p.parserScratch.clearReferences()
	p.parserClauses.clearReferences()
	if sc := p.scalar; sc != nil {
		sc.nodes.clearReferences()
		sc.whenRuns.clearReferences()
		clear(sc.whenScratch[:cap(sc.whenScratch)])
		clear(sc.arguments[:cap(sc.arguments)])
	}
	return true
}

func (a *chunkArena[T]) clearReferences() {
	clear(a.head)
	for _, chunk := range a.chunks {
		clear(chunk)
	}
}

func (a *parserArenas) clearReferences() {
	if buf := a.start; buf != nil {
		clear(buf.columns[:])
		clear(buf.from[:])
		clear(buf.kidStack[:])
		clear(buf.pending[:])
	}
	a.exprs.clearReferences()
	a.kids.clearReferences()
	a.ops.clearReferences()
	a.paths.clearReferences()
	a.segs.clearReferences()
	a.conds.clearReferences()
	a.keys.clearReferences()
	a.ctes.clearReferences()
	a.names.clearReferences()
}

func (s *parserScratch) clearReferences() {
	clear(s.kidStack[:cap(s.kidStack)])
	clear(s.opScratch[:cap(s.opScratch)])
	clear(s.pending[:cap(s.pending)])
	clear(s.cteScratch[:cap(s.cteScratch)])
	clear(s.cteNameScratch[:cap(s.cteNameScratch)])
	clear(s.joinKeyScratch[:cap(s.joinKeyScratch)])
	clear(s.joinNameScratch[:cap(s.joinNameScratch)])
}

func (c *parserClauses) clearReferences() {
	clear(c.columns[:cap(c.columns)])
	clear(c.from[:cap(c.from)])
	clear(c.groupBy[:cap(c.groupBy)])
	clear(c.orderBy[:cap(c.orderBy)])
	clear(c.rows[:cap(c.rows)])
	clear(c.updateAssignments[:cap(c.updateAssignments)])
	clear(c.conflictAssignments[:cap(c.conflictAssignments)])
	clear(c.idxPaths[:cap(c.idxPaths)])
	clear(c.filterColumns[:cap(c.filterColumns)])
	clear(c.filterFrom[:cap(c.filterFrom)])
	clear(c.filterGroupBy[:cap(c.filterGroupBy)])
	clear(c.filterOrderBy[:cap(c.filterOrderBy)])
	clear(c.mutationOrderBy[:cap(c.mutationOrderBy)])
	c.mutationLimit = nil
}
