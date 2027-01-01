package query

import (
	"errors"
	"math"
	"runtime"
	"strconv"
	"sync"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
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

func (r *colRun) canceled() error { return r.exec.Options.Cancel.err() }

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
	tree        *sqlast.SelectStmt
	block       *colBlock // nil until the next execution compiles it again
	run         colRun
	crew        []*colWorker
	spans       colSpans
	barrier     colBarrier
	pool        *colWorkerPool
	poolCleanup runtime.Cleanup
	hasCleanup  bool
	active      []*colWorker
	distScratch colDistinctMergeScratch
	grpScratch  colGroupMergeScratch
}

func (p *colPlan) ensurePool() *colWorkerPool {
	if p.pool == nil {
		wp := new(colWorkerPool)
		p.pool = wp
		p.poolCleanup = runtime.AddCleanup(p, (*colWorkerPool).stop, wp)
		p.hasCleanup = true
	}
	return p.pool
}

func (p *colPlan) stopPool() {
	if p == nil || p.pool == nil {
		return
	}
	if p.hasCleanup {
		p.poolCleanup.Stop()
		p.hasCleanup = false
	}
	p.pool.stop()
	p.pool = nil
}

func (p *colPlan) release() {
	if p == nil {
		return
	}
	p.stopPool()
	p.block, p.crew, p.active = nil, nil, nil
	p.barrier.active = nil
	p.run = colRun{}
	p.distScratch = colDistinctMergeScratch{}
	p.grpScratch = colGroupMergeScratch{}
}

// colPlanKeepBytes is the most memory a plan holds on to between executions.
const colPlanKeepBytes = 4 << 20

// finish ends an execution. Its results are copied out by now.
func (p *colPlan) finish() {
	r := &p.run
	r.exec, r.src, r.args = nil, Source{}, nil
	if r.used+r.texts.bytes() > colPlanKeepBytes {
		p.stopPool()
		p.block, p.crew, r.texts = nil, nil, colInterner{}
		p.active = nil
		p.barrier.active = nil
	}
	if p.distScratch.bytes() > colPlanKeepBytes {
		p.distScratch = colDistinctMergeScratch{}
	}
	if p.grpScratch.bytes() > colPlanKeepBytes {
		p.grpScratch = colGroupMergeScratch{}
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
	cs := e.ensureColScratch()
	p.borrowFromScratch(cs)
	run.exec, run.src, run.args, run.limit, run.used = e, src, args, limit, 0
	run.node.bind(e.Options.Memory)
	run.texts.reset()
	run.rows.places.reset()
	run.stats = ExecStats{Workers: 1}
	defer func() {
		p.returnToScratch(cs)
		p.finish()
	}()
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
			e.clearBorrowedViews()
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
		s.rows, s.scan.charged, s.scan.placed = int(snap.Len()), 0, 0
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

// write renders the block's rows as r's cells.
func (b *colBlock) write(run *colRun, r *Result, names []string, rows []int32) error {
	maxRows, maxBytes, err := normalizeResultBudget(run.exec.Options)
	if err != nil || len(names) != b.width {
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
		if run.digits, cell, err = run.decimal.aggregateCell(a, true, run.digits[:0], &a.lease, &run.budget); err != nil {
			return cell, 0, errColumnPlan
		}
		cell = r.ownFileCell(cell)
	}
	return cell, resultCellPayloadBytes(cell), nil
}
