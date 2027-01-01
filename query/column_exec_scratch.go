package query

// colWorkerScratch holds reusable per-worker high-water buffers borrowed from
// Exec.colScratch during execution of a high-cardinality document column plan.
type colWorkerScratch struct {
	texts colInterner
	store colStore
	sort  colSort
	group colGroupBuffers
}

// colGroupBuffers holds the data-bearing slices and arenas of a colGrouping,
// separate from its compiled expressions and aggregate metadata.
type colGroupBuffers struct {
	levels []colIDs
	gids   []int32
	fresh  []int32
	groups colStore
	picked []colGather
	first  []colVec
	arena  byteSlabArena
	out    colBatch
	aggs   []colAggBuffers
}

type colAggBuffers struct {
	acc    []int64
	count  []int64
	nulls  []bool
	best   []colString
	bestGS []germanString
	seen   colIDs
	ids    [2][]int64
}

func (buf *colGroupBuffers) matches(g *colGrouping) bool {
	return len(buf.levels) == len(g.keys.exprs) && len(buf.aggs) == len(g.aggs)
}

func (buf *colGroupBuffers) bytes() int64 {
	n := buf.groups.bytes() + int64(buf.arena.cap()) + int64(4*(cap(buf.gids)+cap(buf.fresh)))
	for i := range buf.levels {
		n += buf.levels[i].bytes()
	}
	for i := range buf.aggs {
		a := &buf.aggs[i]
		n += a.seen.bytes() + int64(8*(cap(a.acc)+cap(a.count))+48*cap(a.best)+16*cap(a.bestGS)+cap(a.nulls))
	}
	return n
}

func (g *colGrouping) dataBytes() int64 {
	n := g.groups.bytes() + int64(g.arena.cap()) + int64(4*(cap(g.gids)+cap(g.fresh)))
	for i := range g.levels {
		n += g.levels[i].bytes()
	}
	for i := range g.aggs {
		a := &g.aggs[i]
		n += a.seen.bytes() + int64(8*(cap(a.acc)+cap(a.count))+48*cap(a.best)+16*cap(a.bestGS)+cap(a.nulls))
	}
	return n
}

func (g *colGrouping) swapBuffers(buf *colGroupBuffers) {
	if g == nil {
		return
	}
	g.levels, buf.levels = buf.levels, g.levels
	g.gids, buf.gids = buf.gids, g.gids
	g.fresh, buf.fresh = buf.fresh, g.fresh
	g.groups.swapData(&buf.groups)
	g.picked, buf.picked = buf.picked, g.picked
	g.first, buf.first = buf.first, g.first
	g.arena, buf.arena = buf.arena, g.arena
	g.out, buf.out = buf.out, g.out
	if len(buf.aggs) < len(g.aggs) {
		grown := make([]colAggBuffers, len(g.aggs))
		copy(grown, buf.aggs)
		buf.aggs = grown
	}
	for i := range g.aggs {
		a, b := &g.aggs[i], &buf.aggs[i]
		a.acc, b.acc = b.acc, a.acc
		a.count, b.count = b.count, a.count
		a.nulls, b.nulls = b.nulls, a.nulls
		a.best, b.best = b.best, a.best
		a.bestGS, b.bestGS = b.bestGS, a.bestGS
		a.seen, b.seen = b.seen, a.seen
		a.ids, b.ids = b.ids, a.ids
	}
}

func (s *colStore) swapData(other *colStore) {
	s.n, other.n = other.n, s.n
	s.cols, other.cols = other.cols, s.cols
	s.arena, other.arena = other.arena, s.arena
}

// colExecScratch owns high-cardinality document column-plan scratch buffers
// tied to one Exec/Session lifetime, keeping sharedPlanCache bounded to
// <= colPlanKeepBytes per statement while warm runs allocate 0 B/op.
type colExecScratch struct {
	distScratch colDistinctMergeScratch
	grpScratch  colGroupMergeScratch
	texts       colInterner
	outStore    colStore
	outSwap     colStore
	outSort     colSort
	outIdx      []int32
	group       colGroupBuffers
	workers     []colWorkerScratch
}

func (e *Exec) ensureColScratch() *colExecScratch {
	if e.colScratch == nil {
		e.colScratch = new(colExecScratch)
	}
	return e.colScratch
}

func (cs *colExecScratch) release() {
	if cs == nil {
		return
	}
	*cs = colExecScratch{}
}

func (cs *colExecScratch) workerAt(i int) *colWorkerScratch {
	if len(cs.workers) <= i {
		grown := make([]colWorkerScratch, i+1)
		copy(grown, cs.workers)
		cs.workers = grown
	}
	return &cs.workers[i]
}

func (b *colBlock) usesInterner() bool {
	if b == nil {
		return false
	}
	if b.group != nil {
		for _, e := range b.group.keys.exprs {
			if e.typ.kind == colText {
				return true
			}
		}
		for i := range b.group.aggs {
			if b.group.aggs[i].distinct && b.group.aggs[i].arg != nil && b.group.aggs[i].arg.typ.kind == colText {
				return true
			}
		}
	}
	for i := range b.steps {
		for _, e := range b.steps[i].probe.exprs {
			if e.typ.kind == colText {
				return true
			}
		}
	}
	return false
}

func (b *colBlock) usesLargeOutput() bool {
	if b == nil {
		return false
	}
	return len(b.output.order) > 0 && (b.output.keep < 0 || b.output.keep > colTopKMax) ||
		(b.group != nil && len(b.group.keys.exprs) > 0)
}

// borrowFromScratch swaps any larger retained buffers from cs into p.
func (p *colPlan) borrowFromScratch(cs *colExecScratch) {
	if cs == nil || p.block == nil {
		return
	}
	b := p.block
	needTexts := b.usesInterner()
	needOut := b.usesLargeOutput()
	if b.group != nil && len(b.group.keys.exprs) == 0 && cs.distScratch.bytes() > p.distScratch.bytes() {
		p.distScratch, cs.distScratch = cs.distScratch, p.distScratch
	}
	if b.group != nil && len(b.group.keys.exprs) > 0 && cs.grpScratch.bytes() > p.grpScratch.bytes() {
		p.grpScratch, cs.grpScratch = cs.grpScratch, p.grpScratch
	}
	if needTexts && cs.texts.bytes() > p.run.texts.bytes() {
		p.run.texts.swapState(&cs.texts)
	}
	if needOut {
		if cs.outStore.bytes() > b.output.rows.bytes() {
			b.output.rows.swapData(&cs.outStore)
		}
		if cs.outSwap.bytes() > b.output.swap.bytes() {
			b.output.swap.swapData(&cs.outSwap)
		}
		if cs.outSort.bytes() > b.output.sorter.bytes() {
			b.output.sorter, cs.outSort = cs.outSort, b.output.sorter
		}
		if cap(cs.outIdx) > cap(b.output.idx) {
			b.output.idx, cs.outIdx = cs.outIdx, b.output.idx
		}
	}
	if b.group != nil && cs.group.matches(b.group) && cs.group.bytes() > b.group.dataBytes() {
		b.group.swapBuffers(&cs.group)
	}
	for i, w := range p.crew {
		if i >= len(cs.workers) {
			break
		}
		ws := &cs.workers[i]
		if needTexts && ws.texts.bytes() > w.run.texts.bytes() {
			w.run.texts.swapState(&ws.texts)
		}
		if wb := w.block; wb != nil {
			if needOut {
				if ws.store.bytes() > wb.output.rows.bytes() {
					wb.output.rows.swapData(&ws.store)
				}
				if ws.sort.bytes() > wb.output.sorter.bytes() {
					wb.output.sorter, ws.sort = ws.sort, wb.output.sorter
				}
			}
			if wb.group != nil && ws.group.matches(wb.group) && ws.group.bytes() > wb.group.dataBytes() {
				wb.group.swapBuffers(&ws.group)
			}
		}
	}
}

// returnToScratch moves oversized buffers (> colPlanKeepBytes) out of p into cs
// so sharedPlanCache stays <= colPlanKeepBytes per statement while p.block and
// p.crew remain compiled for the next warm execution on this Exec.
func (p *colPlan) returnToScratch(cs *colExecScratch) {
	if cs == nil {
		return
	}
	if p.distScratch.bytes() > colPlanKeepBytes {
		p.distScratch, cs.distScratch = cs.distScratch, p.distScratch
		p.distScratch = colDistinctMergeScratch{}
	}
	if p.grpScratch.bytes() > colPlanKeepBytes {
		p.grpScratch, cs.grpScratch = cs.grpScratch, p.grpScratch
		p.grpScratch = colGroupMergeScratch{}
	}
	if p.run.used+p.run.texts.bytes() <= colPlanKeepBytes {
		return
	}
	b := p.block
	needTexts := b.usesInterner()
	needOut := b.usesLargeOutput()
	// Move high-water buffers out to cs symmetrically with borrowFromScratch
	// and clear run.used so p.finish() keeps the compiled block/crew alive
	// (while still respecting colPlanKeepBytes when no Exec scratch is attached).
	if needTexts {
		p.run.texts.reset()
		if p.run.texts.bytes() > cs.texts.bytes() {
			p.run.texts.swapState(&cs.texts)
		}
		p.run.texts = colInterner{}
	}
	if b != nil {
		if needOut {
			if b.output.rows.bytes() > cs.outStore.bytes() {
				b.output.rows.swapData(&cs.outStore)
			}
			b.output.rows = colStore{}
			if b.output.swap.bytes() > cs.outSwap.bytes() {
				b.output.swap.swapData(&cs.outSwap)
			}
			b.output.swap = colStore{}
			if b.output.sorter.bytes() > cs.outSort.bytes() {
				b.output.sorter, cs.outSort = cs.outSort, b.output.sorter
			}
			b.output.sorter = colSort{}
			if cap(b.output.idx) > cap(cs.outIdx) {
				b.output.idx, cs.outIdx = cs.outIdx, b.output.idx
			}
			b.output.idx = nil
		}
		if b.group != nil {
			b.group.swapBuffers(&cs.group)
			b.group.n, b.group.charged = 0, 0
		}
	}
	for i, w := range p.crew {
		ws := cs.workerAt(i)
		if needTexts {
			w.run.texts.reset()
			if w.run.texts.bytes() > ws.texts.bytes() {
				w.run.texts.swapState(&ws.texts)
			}
			w.run.texts = colInterner{}
		}
		if wb := w.block; wb != nil {
			if needOut {
				if wb.output.rows.bytes() > ws.store.bytes() {
					wb.output.rows.swapData(&ws.store)
				}
				wb.output.rows = colStore{}
				if wb.output.sorter.bytes() > ws.sort.bytes() {
					wb.output.sorter, ws.sort = ws.sort, wb.output.sorter
				}
				wb.output.sorter = colSort{}
			}
			if wb.group != nil {
				wb.group.swapBuffers(&ws.group)
				wb.group.n, wb.group.charged = 0, 0
			}
		}
	}
	p.run.used = 0
}
