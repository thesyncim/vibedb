package query

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibejson"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// errColumnDone ends a pipeline whose result needs no more rows.
var errColumnDone = errors.New("query: column plan finished")

// colRun is one execution of a column plan.
type colRun struct {
	exec  *Exec
	src   Source
	args  []any
	texts colInterner
	limit int64
	used  int64
	node  ownedNodeAccount
	stats ExecStats
	tape  evalScratch
	rows  colFetch
	// workers share one memory limit, their plan's run's.
	parent *colRun
	mu     sync.Mutex

	indexes []JoinIndexInfo
	catalog []store.IndexInfo

	// index probes
	needle  []byte
	entries [store.MaxIndexColumns + 2]vibejson.IndexEntry
	needles [store.MaxIndexColumns + 2]vibejson.Index
	probe   durable.IndexWorkspace

	// averages
	decimal sqlScalarDecimal
	average aggAcc
	budget  aggregateBudget
	digits  []byte
}

// charge raises what one operator holds from *mark to bytes. A statement that
// does not fit is left to the row executor, which spills or reports the limit.
func (r *colRun) charge(mark *int64, bytes int64) error {
	if bytes <= *mark {
		return nil
	}
	grown := bytes - *mark
	*mark = bytes
	if r.parent != nil {
		r.used += grown
		r.parent.mu.Lock()
		defer r.parent.mu.Unlock()
		r = r.parent
	}
	r.used += grown
	total := r.used + r.texts.bytes()
	if total > r.limit || r.node.charge(total) != nil {
		return errColumnPlan
	}
	return nil
}

func (r *colRun) canceled() error { return cancellationError(r.exec.Options.Cancel) }

func (r *colRun) snapshot(table string) (*durable.Snapshot, bool) {
	var snap *durable.Snapshot
	switch r.src.kind {
	case sourceFileSnapshot, sourceFileRange:
		snap = r.src.file
	case sourceFileDatabase:
		var ok bool
		if snap, ok = r.src.files.Table(table); !ok {
			return nil, false
		}
	}
	return snap, snap.HasDocumentLeaves()
}

// colPlan is a statement's column plan and its execution state.
type colPlan struct {
	tree  *sqlast.SelectStmt
	block *colBlock // nil until the next execution compiles it again
	run   colRun
	crew  []*colWorker
}

// colPlanKeepBytes is the most memory a plan holds on to between executions.
const colPlanKeepBytes = 4 << 20

// finish ends an execution. Its results are copied out by now.
func (p *colPlan) finish() {
	r := &p.run
	r.exec, r.src, r.args = nil, Source{}, nil
	if r.used+r.texts.bytes() > colPlanKeepBytes {
		p.block, p.crew, r.texts = nil, nil, colInterner{}
	}
}

// attach binds the plan's blocks to the run they execute in.
func (b *colBlock) attach(run *colRun) {
	b.run = run
	b.drive = func(batch *colBatch) error { return b.flow(0, batch) }
	b.keep = func(batch *colBatch) error { return b.output.add(run, batch) }
	for _, s := range b.sources {
		s.run, s.block = run, b
		s.filtered = func(batch *colBatch) error {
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

// compileColumns reports whether s can run over stored columns.
func (s *Statement) compileColumns() bool {
	if s.columnTree == nil {
		return false
	}
	if s.columns != nil && s.columns.block != nil {
		return true
	}
	block := compileColumnPlan(s.columnTree)
	if block == nil {
		s.columnTree, s.columns = nil, nil
		return false
	}
	if s.columns == nil {
		s.columns = &colPlan{tree: s.columnTree}
	}
	s.columns.block, block.plan = block, s.columns
	block.attach(&s.columns.run)
	return true
}

// runColumnPlan executes s over columns. It reports false when the row
// executor must run the statement instead, from the start.
func (s *Statement) runColumnPlan(e *Exec, src Source, args []any) (Cursor, bool, error) {
	if e.Options.RowExecutor {
		return Cursor{}, false, nil
	}
	var span *FileRangeSource
	switch src.kind {
	case sourceFileDatabase, sourceFileSnapshot:
	case sourceFileRange:
		if span = (*FileRangeSource)(src.payload); span == nil || span.keep.filter != nil {
			return Cursor{}, false, nil
		}
	default:
		return Cursor{}, false, nil
	}
	limit, err := normalizeIntermediateBytes(e.Options)
	if err != nil {
		return Cursor{}, false, nil
	}
	memory, err := normalizeHeapMemoryBytes(e.Options)
	if err != nil {
		return Cursor{}, false, nil
	}
	if limit < 0 || memory < limit {
		limit = memory
	}
	if !s.compileColumns() {
		return Cursor{}, false, nil
	}
	p, run := s.columns, &s.columns.run
	run.exec, run.src, run.args, run.limit, run.used = e, src, args, limit, 0
	run.node.bind(e.Options.Memory)
	run.texts.reset()
	run.rows.places.reset()
	run.stats = ExecStats{Workers: 1}
	defer p.finish()
	if err := run.canceled(); err != nil {
		return Cursor{}, false, err
	}
	ok, err := p.block.bind(run)
	if err != nil || !ok || p.block.prefersRows(run) {
		return Cursor{}, false, err
	}
	if span != nil && !p.block.restrict(span) {
		return Cursor{}, false, nil
	}
	p.block.useKeyOrder(run, span)
	p.block.stopEarly()
	rows, err := p.block.collect()
	if err == nil {
		err = p.block.write(run, &e.Result, s.names, rows)
	}
	if err != nil {
		if errors.Is(err, errColumnPlan) {
			clearExecBorrowedViews(e)
			return Cursor{}, false, nil
		}
		return Cursor{}, false, err
	}
	cursor, err := NewResultCursor(&e.Result)
	return cursor, true, err
}

// bind resolves placeholders and tables, and arranges the joins.
func (b *colBlock) bind(run *colRun) (bool, error) {
	for _, e := range b.params {
		if !e.bindParam(run.args) {
			return false, nil
		}
	}
	if !b.limit.bind(run.args) || !b.offset.bind(run.args) {
		return false, nil
	}
	b.output.keep, b.output.skip = -1, b.offset.n
	if b.limit.set {
		b.output.keep = b.limit.n + b.offset.n
	}
	for _, s := range b.sources {
		if s.query != nil {
			if ok, err := s.query.bind(run); !ok || err != nil {
				return ok, err
			}
			s.rows = s.query.size()
			for _, more := range s.more {
				if ok, err := more.bind(run); !ok || err != nil {
					return ok, err
				}
				s.rows += more.size()
			}
			continue
		}
		snap, ok := run.snapshot(s.table)
		if !ok {
			return false, nil
		}
		s.rows, s.scan.charged = int(snap.Len()), 0
		s.lower, s.upper = s.lower[:0], s.upper[:0]
		s.scan.offset, s.scan.limit, s.scan.chunk = 0, -1, 0
		run.stats.RowsTotal += uint64(s.rows)
	}
	for _, q := range b.scalars {
		if ok, err := q.bind(run); !ok || err != nil {
			return ok, err
		}
	}
	for _, s := range b.semis {
		if ok, err := s.query.bind(run); !ok || err != nil {
			return ok, err
		}
	}
	if b.windows != nil && !b.windows.bind(run) {
		return false, nil
	}
	return b.arrange(func(i int) int { return b.sources[i].rows }), nil
}

// size estimates the rows b yields.
func (b *colBlock) size() int {
	n := 0
	for _, s := range b.sources {
		n = max(n, s.rows)
	}
	if b.group != nil {
		n /= 8
	}
	return n
}

func (c *colCount) bind(args []any) bool {
	if c.param == 0 {
		return true
	}
	e := colExpr{typ: colType{kind: colInt, width: 8}, param: c.param, out: colVec{ints: make([]int64, 1)}}
	if !e.bindParam(args) || e.konstN || e.out.ints[0] < 0 || e.out.ints[0] >= 1<<30 {
		return false
	}
	c.n = int(e.out.ints[0])
	return true
}

// bindParam reads e's placeholder and reports whether its value has e's type.
func (e *colExpr) bindParam(args []any) bool {
	if e.param > len(args) {
		return false
	}
	e.konstN, e.out.nulls = false, nil
	var text string
	isText := false
	n := int64(0)
	switch v := args[e.param-1].(type) {
	case int64:
		n = v
	case *int64:
		if v == nil {
			e.setNull()
			return true
		}
		n = *v
	case int:
		n = int64(v)
	case int32:
		n = int64(v)
	case int16:
		n = int64(v)
	case bool:
		e.out.ints[0] = colBit(v)
		return e.typ.kind == colBool
	case *bool:
		if v == nil {
			e.setNull()
			return true
		}
		e.out.ints[0] = colBit(*v)
		return e.typ.kind == colBool
	case string:
		text, isText = v, true
	case *string:
		if v == nil {
			e.setNull()
			return true
		}
		text, isText = *v, true
	case Number:
		parsed, err := strconv.ParseInt(string(v), 10, 64)
		if err != nil {
			return false
		}
		n = parsed
	case *Number:
		if v == nil {
			e.setNull()
			return true
		}
		parsed, err := strconv.ParseInt(string(*v), 10, 64)
		if err != nil {
			return false
		}
		n = parsed
	case nil:
		e.setNull()
		return true
	default:
		return false
	}
	if isText {
		if e.typ.kind != colText {
			return false
		}
		e.out.ints[0], e.out.dict[0] = 0, colString{text: byteview.Bytes(text)}
		return true
	}
	e.out.ints[0] = n
	return e.typ.integral()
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
			p.placed = true
			if p.semi != nil {
				j.after.semis = append(j.after.semis, p.semi)
			} else {
				j.after.preds = append(j.after.preds, p.expr)
			}
		}
	}
	if len(b.steps) == 0 {
		for i := range b.preds {
			if p := &b.preds[i]; !p.final || p.placed {
				continue
			} else if p.placed = true; p.semi != nil {
				b.driver.filter.semis = append(b.driver.filter.semis, p.semi)
			} else {
				b.driver.filter.preds = append(b.driver.filter.preds, p.expr)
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
				eqExpr:   exclusiveTextEqConst(s, slot),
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

// write renders the block's rows as r's cells.
func (b *colBlock) write(run *colRun, r *Result, names []string, rows []int32) error {
	maxRows, maxBytes, err := normalizeResultBudget(run.exec.Options)
	if err != nil {
		return errColumnPlan
	}
	if len(names) != b.width {
		return errColumnPlan
	}
	r.beginResultBudget(maxRows, maxBytes)
	if err := r.admitResultShape(b.width, len(rows)); err != nil {
		return err
	}
	for i := b.width; i < len(r.Columns); i++ {
		clear(r.Columns[i].Cells)
	}
	r.Columns = resize(r.Columns, b.width)
	r.RowCount = len(rows)
	payload := int64(0)
	run.budget.begin(math.MaxInt64)
	for i := range r.Columns {
		c, col := &r.Columns[i], i
		if b.shown != nil {
			col = b.shown[i]
		}
		c.Header = names[i]
		if len(rows) < len(c.Cells) {
			clear(c.Cells[len(rows):])
		}
		c.Cells = resize(c.Cells, len(rows))
		if col < 0 {
			continue
		}
		v := b.output.rows.vec(col)
		for at, row := range rows {
			cell, size, err := run.cell(r, b.output.types[col], &v, row)
			if err != nil {
				return err
			}
			c.Cells[at] = cell
			payload += size
		}
	}
	for i := range b.late {
		late := &b.late[i]
		v := b.output.rows.vec(late.col)
		size, err := run.rows.read(run, late, b.sources[late.source].table, r, &v, rows)
		if err != nil {
			return err
		}
		payload += size
	}
	run.stats.ColumnPlan, run.stats.ProjectedRows = true, uint64(len(rows))
	run.exec.Stats = run.stats
	return r.admitResultBytes(payload)
}

// cell returns row of v as a cell that r owns, and its size.
func (run *colRun) cell(r *Result, typ colType, v *colVec, row int32) (cell Cell, size int64, err error) {
	if v.nulls != nil && v.nulls[row] {
		return nullCell(), int64(len(nullBytes)), nil
	}
	x := v.ints[row]
	switch typ.kind {
	case colInt, colNum:
		size = int64(intDigits64(x))
		if x < 0 {
			size++
		}
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, size, nil
	case colBool:
		cell = Cell{kind: TypeBool, raw: falseBytes}
		if x != 0 {
			cell = Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
	case colText:
		s := v.dict[x]
		if s.raw == nil {
			raw := r.fileData.appendJSONString(byteview.String(s.text))
			cell = Cell{kind: TypeString, raw: raw, text: byteview.String(r.fileData.appendBytes(s.text))}
		} else {
			cell = r.ownProjectedCell(Cell{kind: TypeString, raw: s.raw, text: byteview.String(s.text)})
		}
	case colSpell:
		var text []byte
		if cell, err = ParseJSONCellInto(v.dict[x].raw, &text); err != nil {
			return cell, 0, err
		}
		cell = r.ownFileCell(cell)
	case colAvg:
		a := &run.average
		a.flags, a.smallCoeff, a.numN = aggFlagInlineSum, x, int(v.aux[row])
		if run.digits, cell, err = numericAggregateCell(&run.decimal, a, true, run.digits[:0], &a.lease, &run.budget); err != nil {
			return cell, 0, errColumnPlan
		}
		cell = r.ownFileCell(cell)
	}
	return cell, resultCellPayloadBytes(cell), nil
}

// Rough costs in nanoseconds that weigh a scan against index probes.
const (
	colProbeCost        = 4500 // finding and joining one row through an index
	colFusedPKProbeCost = 450  // batched 3-way INNER+LEFT exact-PK lookup join
	colFetchCost        = 3000 // reading one row that an index of the only table lists
	colMaskAggCost      = 300  // aggregating one matched row via fused mask scan (compileMaskSingleRowAgg)
	colLateCost         = 2000 // reading the late columns of one row of the result
	colNumberCost       = 8    // reading one number or boolean of a column
	colTextCost         = 60   // reading and numbering one string of a column
)

// exclusiveTextEqConst returns the constant expression when slot is a colText
// column that is read solely by OpEq/OpNe comparisons against that constant
// inside s.filter.preds (and never carried downstream).
func exclusiveTextEqConst(s *colSource, slot int) *colExpr {
	if s.block == nil || s.block.slots[slot].typ.kind != colText {
		return nil
	}
	for _, c := range s.filter.carry {
		if c == slot {
			return nil
		}
	}
	for _, semi := range s.filter.semis {
		for _, e := range semi.outer.exprs {
			if exprUsesSlot(e, slot) {
				return nil
			}
		}
	}
	var match *colExpr
	ok := true
	var visit func(e *colExpr)
	visit = func(e *colExpr) {
		if e == nil || !ok {
			return
		}
		if e.op == colOpCompare && (e.cmp == sqlast.OpEq || e.cmp == sqlast.OpNe) &&
			e.kids[0].op == colOpSlot && e.kids[0].slot == slot &&
			e.kids[1].op == colOpConst && e.kids[1].typ.kind == colText {
			if match == nil || match == e.kids[1] {
				match = e.kids[1]
				return
			}
			ok = false
			return
		}
		if e.op == colOpSlot && e.slot == slot {
			ok = false
			return
		}
		for _, kid := range e.kids {
			visit(kid)
		}
	}
	for _, p := range s.filter.preds {
		visit(p)
	}
	if !ok {
		return nil
	}
	return match
}

func exprUsesSlot(e *colExpr, slot int) bool {
	if e == nil {
		return false
	}
	if e.op == colOpSlot && e.slot == slot {
		return true
	}
	for _, kid := range e.kids {
		if exprUsesSlot(kid, slot) {
			return true
		}
	}
	return false
}

// cost estimates the time that scanning the columns of s takes.
func (b *colBlock) cost(s *colSource) uint64 {
	cost := uint64(0)
	for _, slot := range s.slots {
		switch b.slots[slot].typ.kind {
		case colText, colSpell:
			cost += colTextCost
		case colRow: // counted, not read
		default:
			cost += colNumberCost
		}
	}
	return cost * uint64(s.rows)
}

// prefersRows reports whether indexes reach so few rows that reading only those
// costs less than scanning columns. Every table must be reachable through an
// index, from a constant or from a table that is reached already.
func (b *colBlock) prefersRows(run *colRun) bool {
	if s := b.sources[0]; len(b.sources) == 1 && s.query != nil {
		for _, more := range s.more {
			if !more.prefersRows(run) {
				return false
			}
		}
		return s.query.prefersRows(run)
	}
	if len(b.scalars) != 0 {
		return false
	}
	scan, matches := uint64(0), uint64(math.MaxInt64)
	for _, s := range b.sources {
		if s.query != nil {
			return false
		}
		scan += b.cost(s)
	}
	reached := uint64(0)
	if len(b.sources) > 1 && !b.grouped() && b.limit.set && len(b.output.order) == 0 {
		// LIMIT stops the rows of the first table early, but not a hash table.
		reached, matches = 1, uint64(b.output.keep)
	}
	if run.ordered(b) {
		reached, matches = 1, uint64(b.output.keep)
	}
	for grew := true; grew; {
		grew = false
		for i, s := range b.sources {
			if reached&(1<<i) == 0 && run.reaches(b, s, reached) {
				reached |= 1 << i
				grew = true
			}
		}
	}
	if reached != 1<<len(b.sources)-1 {
		return false
	}
	for _, s := range b.semis {
		q := s.query
		if len(q.sources) != 1 || q.sources[0].query != nil || q.group != nil || s.inner.exprs[0].op != colOpSlot {
			return false
		}
		run.loadIndexes(q.sources[0].table)
		if !run.leads(q.slots[s.inner.exprs[0].slot].path) {
			return false
		}
		scan += q.cost(q.sources[0])
	}
	probeCost := uint64(colProbeCost)
	if b.fusedLeftPKProbeEligible(run) {
		probeCost = colFusedPKProbeCost
	}
	limit := scan / (probeCost * uint64(len(b.sources)+len(b.semis)))
	if len(b.sources)+len(b.semis) == 1 {
		fetchCost := uint64(colFetchCost)
		if b.maskSingleRowAggEligible() {
			fetchCost = colMaskAggCost
		}
		limit = scan / fetchCost
		if len(b.late) != 0 {
			// Both ways read the rows that stay, but the index reads all it finds.
			if limit = scan / (colFetchCost - colLateCost); b.output.keep >= 0 {
				limit = min(limit, (scan+colLateCost*uint64(b.output.keep))/colFetchCost)
			}
		}
	}
	for _, s := range b.sources {
		if matches <= limit {
			break
		}
		matches = min(matches, run.matches(b, s, limit))
	}
	return matches <= limit
}

// maskSingleRowAggEligible reports whether b is a single-table ungrouped
// aggregate matching runFileSmall's compileMaskSingleRowAgg fused mask-scan
// path (only COUNT/integer SUM over conjunctive simple predicates, with no
// HAVING, ORDER BY, LIMIT, OFFSET, or late columns).
func (b *colBlock) maskSingleRowAggEligible() bool {
	if len(b.sources) != 1 || len(b.semis) != 0 || len(b.late) != 0 ||
		b.group == nil || len(b.group.keys.exprs) != 0 ||
		len(b.group.aggs) == 0 || len(b.group.aggs) > 8 ||
		len(b.having.preds) != 0 || len(b.output.order) != 0 ||
		b.limit.set || b.offset.n != 0 {
		return false
	}
	for i := range b.group.aggs {
		a := &b.group.aggs[i]
		if a.distinct || a.filter != nil {
			return false
		}
		switch a.kind {
		case sqlast.AggCount:
			if a.arg != nil && a.arg.op != colOpSlot {
				return false
			}
		case sqlast.AggSum:
			if a.arg == nil || a.arg.op != colOpSlot || a.arg.typ.kind != colInt {
				return false
			}
		default:
			return false
		}
	}
	preds := b.sources[0].filter.preds
	if len(preds) > 8 {
		return false
	}
	for _, e := range preds {
		if e == nil {
			return false
		}
		switch e.op {
		case colOpIsNull:
			if len(e.kids) != 1 || e.kids[0].op != colOpSlot {
				return false
			}
		case colOpCompare:
			if e.negated || len(e.kids) != 2 || e.kids[0].op != colOpSlot || e.kids[1].op != colOpConst || e.kids[1].konstN {
				return false
			}
			switch e.kids[1].typ.kind {
			case colInt, colText, colBool:
			default:
				return false
			}
		default:
			return false
		}
	}
	return true
}

// fusedLeftPKProbeEligible reports whether b matches the batched 3-way
// (driving INNER PK LEFT PK) LIMIT+ORDER BY shape accelerated by
// tryRunFused3WayLeftPK, whose per-row probe cost is far lower than generic
// document-level INLJ.
func (b *colBlock) fusedLeftPKProbeEligible(run *colRun) bool {
	if len(b.sources) != 3 || len(b.steps) != 2 || len(b.semis) != 0 ||
		b.grouped() || !b.limit.set || b.offset.n != 0 ||
		b.output.keep <= 0 || b.output.keep > maxFusedLeftPKLimit ||
		len(b.output.order) < 1 || len(b.output.order) > 2 {
		return false
	}
	// Exactly one source must be the LEFT JOIN target (nullable).
	leftIdx := -1
	for i, s := range b.sources {
		if s.nullable {
			if leftIdx >= 0 {
				return false
			}
			leftIdx = i
		}
	}
	if leftIdx < 0 {
		return false
	}
	// Try either of the two non-nullable sources as the driving indexed scan,
	// requiring the other non-nullable source and the LEFT source to both be
	// reachable by full primary-key lookups.
	for driveIdx := range 3 {
		if driveIdx == leftIdx {
			continue
		}
		innerIdx := 3 - driveIdx - leftIdx
		drive := b.sources[driveIdx]
		run.loadIndexes(drive.table)
		hasDriveIdx := false
		for i := range run.indexes {
			x := &run.indexes[i]
			if !x.Primary && x.ColumnCount != 0 && b.constOrEquiv(drive, x.Columns[0]) {
				hasDriveIdx = true
				break
			}
		}
		if !hasDriveIdx {
			continue
		}
		reached := uint64(1 << driveIdx)
		if !b.fullPKBound(run, innerIdx, reached) {
			continue
		}
		reached |= 1 << innerIdx
		if !b.fullPKBound(run, leftIdx, reached) {
			continue
		}
		return true
	}
	return false
}

// constOrEquivExpr returns the constant expression that path on s is equated to
// directly or through an inner equality join edge to another non-nullable source.
func (b *colBlock) constOrEquivExpr(s *colSource, path string) *colExpr {
	if c := b.constant(s, path); c != nil {
		return c
	}
	if s.nullable {
		return nil
	}
	path = strings.TrimPrefix(path, "/")
	for i := range b.edges {
		edge := &b.edges[i]
		if edge.on >= 0 {
			continue
		}
		for side, at := range edge.sources {
			if b.sources[at] != s {
				continue
			}
			key, other := edge.left, edge.right
			otherSrc := b.sources[edge.sources[1-side]]
			if side == 1 {
				key, other = edge.right, edge.left
			}
			if otherSrc.nullable || key.op != colOpSlot || other.op != colOpSlot {
				continue
			}
			if b.slots[key.slot].path[1:] == path {
				if c := b.constant(otherSrc, b.slots[other.slot].path); c != nil {
					return c
				}
			}
		}
	}
	return nil
}

func (b *colBlock) constOrEquiv(s *colSource, path string) bool {
	return b.constOrEquivExpr(s, path) != nil
}

// fullPKBound reports whether every column of b.sources[idx]'s primary key is
// bound by constants or sources in reached.
func (b *colBlock) fullPKBound(run *colRun, idx int, reached uint64) bool {
	s := b.sources[idx]
	run.loadIndexes(s.table)
	for i := range run.indexes {
		x := &run.indexes[i]
		if !x.Primary || x.ColumnCount == 0 {
			continue
		}
		bound := 0
		for bound < int(x.ColumnCount) && b.binds(s, x.Columns[bound], true, reached) {
			bound++
		}
		if bound == int(x.ColumnCount) {
			return true
		}
	}
	return false
}

// binds reports whether a constant or a source in reached fixes the column
// path of s, or limits it for an index that is not the primary one.
func (b *colBlock) binds(s *colSource, path string, primary bool, reached uint64) bool {
	path = strings.TrimPrefix(path, "/")
	if b.constant(s, path) != nil || !primary && b.bounded(s, path) {
		return true
	}
	for i := range b.edges {
		edge := &b.edges[i]
		for side, at := range edge.sources {
			key := edge.left
			if side == 1 {
				key = edge.right
			}
			if b.sources[at] == s && reached&(1<<edge.sources[1-side]) != 0 && key.op == colOpSlot && b.slots[key.slot].path[1:] == path {
				return true
			}
		}
	}
	return false
}

// anchor returns the column that e compares for equality with a constant.
func (e *colExpr) anchor() *colExpr {
	if e.op == colOpCompare && e.cmp == sqlast.OpEq && e.kids[0].op == colOpSlot && e.kids[1].op == colOpConst {
		return e.kids[0]
	}
	return nil
}

func (b *colBlock) grouped() bool { return b.group != nil }

// loadIndexes reads the indexes of table into r.indexes.
func (r *colRun) loadIndexes(table string) {
	r.indexes = r.indexes[:0]
	if source := r.exec.Options.JoinIndexSource; source != nil {
		if prober, ok := source.JoinProber(table); ok {
			r.indexes = prober.AppendJoinIndexes(r.indexes)
		}
	} else if snap, ok := r.snapshot(table); ok {
		r.catalog = snap.AppendIndexes(r.catalog[:0])
		for i := range r.catalog {
			if x := &r.catalog[i]; x.Kind == store.IndexExact {
				r.indexes = append(r.indexes, JoinIndexInfo{
					Name: x.Name, Columns: x.Columns, ColumnCount: x.ColumnCount, Prefixable: true,
				})
			}
		}
	}
}

// leads reports whether path leads one of the loaded indexes.
func (r *colRun) leads(path string) bool {
	for i := range r.indexes {
		x := &r.indexes[i]
		if x.ColumnCount != 0 && (x.ColumnCount == 1 || !x.Primary) && strings.TrimPrefix(x.Columns[0], "/") == path[1:] {
			return true
		}
	}
	return false
}

// ordered reports whether an index yields the rows that LIMIT keeps first.
func (r *colRun) ordered(b *colBlock) bool {
	o := &b.output
	if len(b.sources) != 1 || b.grouped() || o.keep < 0 || len(o.order) == 0 || o.exprs[o.order[0].col].op != colOpSlot {
		return false
	}
	s, path := b.sources[0], b.slots[o.exprs[o.order[0].col].slot].path[1:]
	r.loadIndexes(s.table)
	for i := range r.indexes {
		x := &r.indexes[i]
		n := 0
		for n < int(x.ColumnCount) && b.constant(s, x.Columns[n]) != nil {
			n++
		}
		if n < int(x.ColumnCount) && strings.TrimPrefix(x.Columns[n], "/") == path && (!x.Primary || o.order[0].desc) {
			return true
		}
	}
	return false
}

// reaches reports whether an index finds the rows of s from constants and the
// sources in reached: a key needs all its columns, another index the first.
func (r *colRun) reaches(b *colBlock, s *colSource, reached uint64) bool {
	r.loadIndexes(s.table)
	for i := range r.indexes {
		x := &r.indexes[i]
		need := min(int(x.ColumnCount), 1)
		if x.Primary {
			need = int(x.ColumnCount)
		}
		bound := 0
		for bound < need && b.binds(s, x.Columns[bound], x.Primary, reached) {
			bound++
		}
		if need != 0 && bound == need {
			return true
		}
	}
	return false
}

// matches returns how many rows of s an index finds for the constants its
// leading columns must equal. It asks the index with the most such columns and
// stops summing an IN list once the total exceeds stopAt.
func (r *colRun) matches(b *colBlock, s *colSource, stopAt uint64) uint64 {
	const unknown = math.MaxInt64
	snap, ok := r.snapshot(s.table)
	if !ok {
		return unknown
	}
	r.loadIndexes(s.table)
	name, most, prefix := "", 0, 0
	var span store.IndexRange
	var list *colExpr // a column that equals one of several constants
	for i := range r.indexes {
		x := &r.indexes[i]
		n := 0
		for n < int(x.ColumnCount) && b.constOrEquivExpr(s, x.Columns[n]) != nil {
			n++
		}
		score := 2 * n
		if !x.Primary && n < int(x.ColumnCount) && b.bounded(s, x.Columns[n]) {
			score++
		}
		if x.Primary {
			if n != 0 && n == int(x.ColumnCount) {
				return 1
			}
			continue
		}
		if score <= most {
			continue
		}
		name, most, prefix = x.Name, score, n
		span, list = store.IndexRange{}, nil
		r.needle = r.needle[:0]
		for j := range n {
			if !r.appendNeedle(j, b.constOrEquivExpr(s, x.Columns[j])) {
				return unknown
			}
		}
		if score&1 == 0 {
			continue
		}
		if list = b.listed(s, x.Columns[n]); list == nil && !r.appendRange(b, s, x.Columns[n], &span) {
			return unknown
		}
	}
	if most == 0 {
		return unknown
	}
	if list == nil {
		return r.count(snap, name, prefix, span)
	}
	total := uint64(0)
	for i := range list.list {
		mark := len(r.needle)
		if !r.appendNeedle(prefix, &list.list[i]) {
			return unknown
		}
		n := r.count(snap, name, prefix+1, span)
		if r.needle = r.needle[:mark]; n == unknown {
			return unknown
		}
		total += n
		if total > stopAt {
			return total
		}
	}
	return total
}

// count returns about how many rows the index has for the first n needles and
// span.
func (r *colRun) count(snap *durable.Snapshot, name string, n int, span store.IndexRange) uint64 {
	rows, err := snap.EstimateIndexRows(&r.probe, name, r.needles[:n], span)
	if err != nil {
		return math.MaxInt64
	}
	return rows
}

// bound returns the constant that e compares a column of path to by order.
func (b *colBlock) bound(e *colExpr, path string) *colExpr {
	if e.op != colOpCompare || e.kids[0].op != colOpSlot || e.kids[1].op != colOpConst ||
		b.slots[e.kids[0].slot].path[1:] != strings.TrimPrefix(path, "/") {
		return nil
	}
	switch e.cmp {
	case sqlast.OpLt, sqlast.OpLe, sqlast.OpGt, sqlast.OpGe:
		return e.kids[1]
	}
	return nil
}

// listed returns the condition of s that the column at path is in a list.
func (b *colBlock) listed(s *colSource, path string) *colExpr {
	for _, e := range s.filter.preds {
		if e.op == colOpIn && !e.negated && e.kids[0].op == colOpSlot &&
			b.slots[e.kids[0].slot].path[1:] == strings.TrimPrefix(path, "/") {
			return e
		}
	}
	return nil
}

// bounded reports whether the condition of s limits the column at path.
func (b *colBlock) bounded(s *colSource, path string) bool {
	if b.listed(s, path) != nil {
		return true
	}
	for _, e := range s.filter.preds {
		if b.bound(e, path) != nil {
			return true
		}
	}
	return false
}

// appendRange writes the bounds of the column at path as index components.
func (r *colRun) appendRange(b *colBlock, s *colSource, path string, span *store.IndexRange) bool {
	for _, e := range s.filter.preds {
		value := b.bound(e, path)
		if value == nil {
			continue
		}
		if e.cmp == sqlast.OpLt || e.cmp == sqlast.OpLe {
			if !r.appendNeedle(store.MaxIndexColumns, value) {
				return false
			}
			span.Upper, span.HasUpper, span.UpperInclusive = r.needles[store.MaxIndexColumns], true, e.cmp == sqlast.OpLe
			continue
		}
		if !r.appendNeedle(store.MaxIndexColumns+1, value) {
			return false
		}
		span.Lower, span.HasLower, span.LowerInclusive = r.needles[store.MaxIndexColumns+1], true, e.cmp == sqlast.OpGe
	}
	return true
}

// constant returns what the condition of s fixes the column at path to, or nil.
func (b *colBlock) constant(s *colSource, path string) *colExpr {
	path = strings.TrimPrefix(path, "/")
	for _, e := range s.filter.preds {
		if key := e.anchor(); key != nil && b.slots[key.slot].path[1:] == path {
			return e.kids[1]
		}
	}
	return nil
}

// appendNeedle writes the constant e as component i of an index probe.
func (r *colRun) appendNeedle(i int, e *colExpr) bool {
	start := len(r.needle)
	switch {
	case e.konstN || e.out.nulls != nil:
		return false
	case e.typ.kind == colInt:
		r.needle = strconv.AppendInt(r.needle, e.out.ints[0], 10)
	case e.typ.kind == colBool:
		r.needle = strconv.AppendBool(r.needle, e.out.ints[0] != 0)
	case e.typ.kind == colText:
		r.needle = appendJSONString(r.needle, byteview.String(e.out.dict[e.out.ints[0]].text))
	default:
		return false
	}
	index, err := vibejson.BuildIndex(r.needle[start:len(r.needle):len(r.needle)], r.entries[i:i:i+1])
	r.needles[i] = index
	return err == nil
}

// explainJoins describes the joins of the last execution.
func (p *colPlan) explainJoins() []explainJoin {
	if p.block == nil {
		return nil
	}
	b := p.block
	name := func(e *colExpr) string {
		if e.op != colOpSlot {
			return "expression"
		}
		slot := &b.slots[e.slot]
		return b.sources[slot.source].name + slot.path
	}
	joins := make([]explainJoin, 0, len(b.steps))
	for i := range b.steps {
		j := &b.steps[i]
		join := explainJoin{
			Table: j.source.table, Type: "inner", AccessPath: "column-scan",
			Algorithm: "column-hash", ActualAlgorithm: "column-hash", BuildSide: "right",
			KeyCount: len(j.probe.exprs), Residual: len(j.after.preds) != 0, Pairs: &j.pairs,
		}
		if j.outer {
			join.Type = "left"
		}
		if j.source.query != nil {
			join.Table, join.AccessPath = j.source.name, "column-plan"
		}
		for k := range j.probe.exprs {
			join.Keys = append(join.Keys, explainJoinKey{Left: name(j.probe.exprs[k]), Right: name(j.build.exprs[k])})
		}
		joins = append(joins, join)
	}
	return joins
}
