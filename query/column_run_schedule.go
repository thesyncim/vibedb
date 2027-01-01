package query

import (
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// attach binds the plan's blocks to the run they execute in.
func (b *colBlock) attach(run *colRun) {
	b.run = run
	b.drive = func(batch *colBatch) error { return b.flow(0, batch) }
	b.keep = func(batch *colBatch) error { return b.output.add(run, batch) }
	for _, s := range b.sources {
		s.run, s.block = run, b
		s.filtered = func(batch *colBatch) error {
			if s.scan.lastExact && s.scan.wantsAll && len(s.filter.semis) == 0 {
				if keep := s.scan.lastKeep; keep != nil {
					out := s.filter.gatherKeep(batch, keep)
					if out.n == 0 {
						return nil
					}
					return s.emit(out)
				}
				return s.emit(batch)
			}
			if keep := s.scan.lastKeep; keep != nil {
				out, err := s.filter.applyKeep(run, batch, keep)
				if err != nil || out.n == 0 {
					return err
				}
				return s.emit(out)
			}
			out, err := s.filter.apply(run, batch)
			if err != nil || out.n == 0 {
				return err
			}
			return s.emit(out)
		}
		if s.query != nil {
			s.query.attach(run)
			s.pass = s.passBatch
			for _, more := range s.more {
				more.attach(run)
			}
		}
	}
	for i := range b.edges {
		b.markKeys(b.edges[i].left, b.edges[i].right)
	}
	if b.group != nil {
		b.markKeys(b.group.keys.exprs...)
	}
	for _, q := range b.scalars {
		q.attach(run)
	}
	for _, s := range b.semis {
		b.markKeys(s.outer.exprs...)
		s.query.markKeys(s.inner.exprs...)
		s.query.attach(run)
		s.add = s.addKeys
		s.run = run
	}
}

// restrict confines the only table to a primary range.
func (b *colBlock) restrict(span *FileRangeSource) bool {
	if b.windows != nil {
		return b.windows.inner.restrict(span)
	}
	if len(b.sources) != 1 || b.sources[0].query != nil || len(b.sources[0].slots) == 0 {
		return false
	}
	s := b.sources[0]
	s.lower, s.upper = append(s.lower[:0], span.lower...), append(s.upper[:0], span.upper...)
	if span.lowerExclusive && len(s.lower) != 0 {
		s.lower = append(s.lower, 0)
	}
	b.run.stats.PrimaryRangeBounded = true
	return true
}

// useKeyOrder drops a sort that the scan of a single table makes pointless.
func (b *colBlock) useKeyOrder(run *colRun, span *FileRangeSource) {
	o := &b.output
	if b.windows != nil {
		return // The windows know.
	}
	o.sorted = false
	if len(b.sources) != 1 || b.sources[0].query != nil || b.group != nil || o.keep < 0 || len(o.order) == 0 || o.order[0].desc {
		return
	}
	e := o.exprs[o.order[0].col]
	if e.op != colOpSlot {
		return
	}
	path := b.slots[e.slot].path
	if span != nil && span.orderedPath != "" {
		o.sorted = path == span.orderedPath
		return
	}
	if primary := run.exec.Options.PrimaryPath; primary != "" {
		o.sorted = path == primary
		return
	}
	run.loadIndexes(b.sources[0].table)
	for i := range run.indexes {
		if x := &run.indexes[i]; x.Primary && x.ColumnCount == 1 {
			o.sorted = path[1:] == strings.TrimPrefix(x.Columns[0], "/")
		}
	}
}

// colEarlyRows is how many rows a scan reads at a time when it may end early.
const colEarlyRows = 256

// stopEarly keeps a scan that ends at a LIMIT from reading far beyond it.
func (b *colBlock) stopEarly() {
	o := &b.output
	o.passed = 0
	if o.keep < 0 || b.group != nil || !o.unsorted() || len(b.sources) != 1 || b.sources[0].query != nil {
		return
	}
	s := b.sources[0]
	s.scan.chunk = colEarlyRows
	if len(s.filter.preds)+len(s.filter.semis)+len(b.preds) == 0 {
		s.scan.offset, s.scan.limit = o.skip, o.keep-o.skip
		o.passed = o.skip
	}
}

// markKeys notes the columns that are keys by themselves.
func (b *colBlock) markKeys(keys ...*colExpr) {
	for _, e := range keys {
		if e.op == colOpSlot {
			b.slots[e.slot].key = true
		}
	}
}

// arrange orders the joins: the largest table drives when every join is inner,
// and the FROM order stands otherwise. It reports false when some source has
// no key to join on. rows ranks the sources by size.
func (b *colBlock) arrange(rows func(i int) int) bool {
	n := len(b.sources)
	fixed := false
	for _, s := range b.sources {
		fixed = fixed || s.outer
	}
	order := make([]int, 0, 8)
	joined := uint64(0)
	next := 0
	if !fixed {
		for i := range n {
			if rows(i) > rows(next) {
				next = i
			}
		}
	}
	linked := func(i int) bool {
		for e := range b.edges {
			edge := &b.edges[e]
			if edge.on >= 0 && edge.on != i || edge.on < 0 && b.sources[i].outer {
				continue
			}
			for side, s := range edge.sources {
				if s == i && joined&(1<<edge.sources[1-side]) != 0 {
					return true
				}
			}
		}
		return false
	}
	for {
		order = append(order, next)
		joined |= 1 << next
		if len(order) == n {
			break
		}
		next = -1
		for i := range n {
			if joined&(1<<i) != 0 || !linked(i) {
				if fixed && i == len(order) {
					return false
				}
				continue
			}
			if next < 0 || rows(i) < rows(next) {
				next = i
			}
			if fixed {
				break
			}
		}
		if next < 0 {
			return false
		}
	}
	if len(b.order) == n {
		same := true
		for i := range order {
			same = same && b.order[i] == order[i]
		}
		if same {
			return true
		}
	}
	b.order = append(b.order[:0], order...)
	b.schedule()
	return true
}

func appendColPred(f *colFilter, p *colPred) {
	p.placed = true
	if p.semi != nil {
		f.semis = append(f.semis, p.semi)
	} else {
		f.preds = append(f.preds, p.expr)
	}
}

// schedule builds the join steps for b.order and works out how long each slot
// must live: the probe of step k is stage 2k, the conditions after it are stage
// 2k+1, and the end of the pipeline comes after them all.
func (b *colBlock) schedule() {
	b.driver = b.sources[b.order[0]]
	b.steps = make([]colJoin, len(b.order)-1)
	for i := range b.edges {
		b.edges[i].placed = false
	}
	for i := range b.preds {
		b.preds[i].placed = false
	}
	joined := uint64(1) << b.order[0]
	for k := range b.steps {
		j, at := &b.steps[k], b.order[k+1]
		j.source, j.outer, j.run = b.sources[at], b.sources[at].outer, b.run
		j.add = j.addRows
		j.next = func(batch *colBatch) error { return b.flow(k+1, batch) }
		for i := range b.edges {
			edge := &b.edges[i]
			if edge.placed || edge.on >= 0 && edge.on != at || edge.on < 0 && j.outer {
				continue
			}
			probe, build := edge.left, edge.right
			other := edge.sources[0]
			if edge.sources[0] == at {
				probe, build, other = edge.right, edge.left, edge.sources[1]
			} else if edge.sources[1] != at {
				continue
			}
			if joined&(1<<other) == 0 {
				continue
			}
			edge.placed = true
			j.probe.exprs, j.build.exprs = append(j.probe.exprs, probe), append(j.build.exprs, build)
		}
		joined |= 1 << at
		last := k == len(b.steps)-1
		for i := range b.edges {
			edge := &b.edges[i]
			if set := uint64(1)<<edge.sources[0] | 1<<edge.sources[1]; !edge.placed && set&^joined == 0 &&
				(last || !b.sources[edge.sources[0]].nullable && !b.sources[edge.sources[1]].nullable) {
				edge.placed = true
				j.after.preds = append(j.after.preds, edge.pred)
			}
		}
		for i := range b.preds {
			p := &b.preds[i]
			if p.placed || p.sources&^joined != 0 || p.final && !last {
				continue
			}
			appendColPred(&j.after, p)
		}
	}
	if len(b.steps) == 0 {
		for i := range b.preds {
			if p := &b.preds[i]; p.final && !p.placed {
				appendColPred(&b.driver.filter, p)
			}
		}
	}

	for i := range b.slots {
		b.slots[i].need = -1
	}
	need := func(e *colExpr, stage int) {
		if e != nil {
			e.uses(func(slot int) { b.slots[slot].need = max(b.slots[slot].need, stage) })
		}
	}
	for k := range b.steps {
		j := &b.steps[k]
		for _, e := range j.probe.exprs {
			need(e, 2*k)
		}
		for _, e := range j.after.preds {
			need(e, 2*k+1)
		}
		for _, s := range j.after.semis {
			for _, e := range s.outer.exprs {
				need(e, 2*k+1)
			}
		}
	}
	b.rowExprs(func(e *colExpr) { need(e, 2*len(b.steps)) })
	carry := func(dst []int, sources []int, stage int) []int {
		for _, s := range sources {
			for _, slot := range b.sources[s].slots {
				if b.slots[slot].need >= stage {
					dst = append(dst, slot)
				}
			}
		}
		return dst
	}
	b.driver.filter.carry = carry(nil, b.order[:1], 0)
	for k := range b.steps {
		j := &b.steps[k]
		j.carry = carry(nil, b.order[:k+1], 2*k+1)
		j.stored = carry(nil, b.order[k+1:k+2], 2*k+1)
		j.after.carry = carry(nil, b.order[:k+2], 2*k+2)
		j.source.filter.carry = append([]int(nil), j.stored...)
		for _, e := range j.build.exprs {
			e.uses(func(slot int) { j.source.filter.carry = append(j.source.filter.carry, slot) })
		}
	}
}

// each passes the source's filtered rows to emit.
func (s *colSource) each(emit func(*colBatch) error) error {
	run, q := s.run, s.block
	s.emit = emit
	if s.query != nil {
		return s.eachDerived()
	}
	snap, ok := run.snapshot(s.table)
	if !ok {
		return errColumnPlan
	}
	if s.scan.filter == nil && len(s.slots) != 0 {
		paths := make([]string, 0, len(s.slots))
		s.scan.place = -1
		for _, slot := range s.slots {
			if q.slots[slot].typ.kind == colRow {
				s.scan.place = slot
				continue
			}
			s.scan.slots = append(s.scan.slots, slot)
			pointer, err := vibejson.CompilePointer(q.slots[slot].path)
			if err != nil {
				return errColumnPlan
			}
			paths = append(paths, q.slots[slot].path)
			s.scan.pointers = append(s.scan.pointers, pointer)
			s.scan.readers = append(s.scan.readers, colReader{
				typ:      q.slots[slot].typ,
				key:      q.slots[slot].key,
				unlisted: !q.slots[slot].listed && len(q.sources) == 1,
				eqExpr:   s.exclusiveTextEqConst(slot),
			})
		}
		if len(paths) == 0 {
			return errColumnPlan
		}
		filter, err := durable.NewProjectionFilter(paths)
		if err != nil {
			return errColumnPlan
		}
		s.scan.filter = filter
		s.buildWants()
	}
	if len(s.slots) == 0 { // only the number of rows matters
		s.derived.n = int(snap.Len())
		s.derived.cols = colGrow(s.derived.cols, len(q.slots))
		if s.derived.n == 0 {
			return nil
		}
		return s.filtered(&s.derived)
	}
	return s.scan.each(run, snap, s.lower, s.upper, len(q.slots), s.filtered)
}

func (s *colSource) eachDerived() error {
	q := s.block
	s.derived.cols = colGrow(s.derived.cols, len(q.slots))
	s.picked = colGrow(s.picked, len(q.slots))
	if q.windows != nil {
		rows, err := q.windows.collect(s.run)
		if err != nil {
			return err
		}
		return s.emitRows(s.query, rows)
	}
	s.operand = colVec{ints: append(s.operand.ints[:0], 0), constant: true}
	if err := s.eachOf(s.query); err != nil {
		return err
	}
	for i, more := range s.more {
		s.operand.ints[0] = int64(i + 1)
		if err := s.eachOf(more); err != nil {
			return err
		}
	}
	return nil
}

// eachOf passes on the rows of a query, as they come unless they need a sort
// or a limit.
func (s *colSource) eachOf(query *colBlock) error {
	if o := &query.output; len(o.order) != 0 || o.keep >= 0 {
		rows, err := query.collect()
		if err != nil {
			return err
		}
		return s.emitRows(query, rows)
	}
	s.reading = query
	return query.stream(s.pass)
}

// passBatch passes on a batch of the query that s reads.
func (s *colSource) passBatch(b *colBatch) error {
	s.derived.n = b.n
	for _, slot := range s.slots {
		at := s.block.slots[slot].output
		if at == colOperand {
			s.derived.cols[slot] = s.operand
			continue
		}
		v, err := s.reading.output.exprs[at].eval(b)
		if err != nil {
			return err
		}
		s.derived.cols[slot] = *v
	}
	return s.filtered(&s.derived)
}

// emitRows passes on the numbered rows of a query's output.
func (s *colSource) emitRows(query *colBlock, rows []int32) error {
	q := s.block
	for len(rows) != 0 {
		n := min(len(rows), colJoinRows)
		s.derived.n = n
		for _, slot := range s.slots {
			var v colVec
			if at := q.slots[slot].output; at == colOperand {
				s.derived.cols[slot] = s.operand
				continue
			} else if at >= 0 {
				v = query.output.rows.vec(at)
			} else {
				v = q.windows.vec(&q.windows.calls[-1-at])
			}
			s.derived.cols[slot] = s.picked[slot].pick(&v, rows[:n], false)
		}
		if err := s.filtered(&s.derived); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// stream passes the block's rows, or its groups, to b.sink.
func (b *colBlock) stream(sink func(*colBatch) error) error {
	run := b.run
	b.sink = sink
	for _, e := range b.reads {
		q := e.scalar
		rows, err := q.collect()
		if err != nil {
			return err
		}
		if len(rows) > 1 {
			return errColumnPlan
		}
		e.konstN = len(rows) == 0
		if !e.konstN {
			v := q.output.rows.vec(0)
			r := int(rows[0])
			if e.konstN = v.null(r); !e.konstN {
				e.out = colVec{ints: append(e.out.ints[:0], v.ints[r]), dict: v.dict, interned: v.interned, constant: true}
				if v.aux != nil {
					e.out.aux = append(e.aux[:0], v.aux[r])
					e.aux = e.out.aux
				}
			}
		}
		if e.konstN {
			e.setNull()
		}
	}
	for _, s := range b.semis {
		if err := s.prepare(); err != nil {
			return err
		}
	}
	if b.group != nil {
		b.group.reset(run)
	}
	for i := range b.steps {
		if err := b.steps[i].prepare(); err != nil {
			return err
		}
	}
	if err := b.scanDriver(); err != nil {
		return err
	}
	if b.group == nil {
		return nil
	}
	groups, err := b.having.apply(run, b.group.batch())
	if err != nil || groups.n == 0 {
		return err
	}
	return b.sink(groups)
}

// flow takes a batch through the joins from step on.
func (b *colBlock) flow(step int, batch *colBatch) error {
	if step == len(b.steps) {
		if b.group != nil {
			return b.group.add(b.run, batch)
		}
		return b.sink(batch)
	}
	return b.steps[step].apply(batch)
}

// collect runs the block and returns the numbers of its rows in b.output.
func (b *colBlock) collect() ([]int32, error) {
	b.output.reset(b.run)
	if err := b.stream(b.keep); err != nil && !errors.Is(err, errColumnDone) {
		return nil, err
	}
	return b.output.result(), nil
}
