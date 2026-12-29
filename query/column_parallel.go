package query

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// colParallelRows is the fewest rows of the driving table that pay for
	// starting workers.
	colParallelRows = 32_768
	// colSpanRows and colSpanBytes size the key ranges workers claim.
	colSpanRows  = 16_384
	colSpanBytes = 1 << 20
)

// colWorker runs a copy of a plan's pipeline over some key ranges of the
// driving table. It shares the plan's finished hash tables.
type colWorker struct {
	block *colBlock
	run   colRun
	err   error
}

// colSpans deals out key ranges.
type colSpans struct {
	mu     sync.Mutex
	cursor durable.SpanCursor
	lower  []byte // of the next range
	first  []byte // the end of the first range, until a worker takes it
	upper  []byte // of all ranges
	done   bool
	stop   atomic.Bool // no more rows are needed, or a worker failed
}

// next copies the next range to the worker, or reports false.
func (s *colSpans) next(w *colWorker) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.stop.Load() {
		return false, nil
	}
	d := w.block.driver
	d.lower = append(d.lower[:0], s.lower...)
	if len(s.first) != 0 {
		d.upper = append(d.upper[:0], s.first...)
		s.first = nil
	} else {
		upper, more, err := s.cursor.Next(d.upper[:0])
		if err != nil {
			return false, err
		}
		d.upper = upper
		if s.done = !more; s.done {
			d.upper = append(d.upper[:0], s.upper...)
		}
	}
	s.lower = append(s.lower[:0], d.upper...)
	return true, nil
}

// scanDriver runs the pipeline over the driving table, on several cores when it
// is large.
func (b *colBlock) scanDriver() error {
	workers := 0
	if b.plan != nil {
		workers = b.workers()
	}
	if workers < 2 {
		return b.driver.each(b.drive)
	}
	snap, ok := b.run.snapshot(b.driver.table)
	if !ok {
		return errColumnPlan
	}
	spans := &colSpans{lower: slices.Clone(b.driver.lower), upper: b.driver.upper}
	if err := snap.Spans(&spans.cursor, spans.lower, spans.upper, colSpanRows, colSpanBytes); err != nil {
		return err
	}
	defer spans.cursor.Close()
	first, more, err := spans.cursor.Next(nil)
	if err != nil {
		return err
	}
	if !more { // a short range of a large table
		return b.driver.each(b.drive)
	}
	spans.first = first
	p := b.plan
	for len(p.crew) < workers {
		block := compileColumnPlan(p.tree)
		if block == nil {
			return b.driver.each(b.drive)
		}
		w := &colWorker{block: block}
		block.attach(&w.run)
		p.crew = append(p.crew, w)
	}
	var wg sync.WaitGroup
	for _, w := range p.crew[:workers] {
		if !w.join(b) {
			return errColumnPlan
		}
	}
	for _, w := range p.crew[:workers] {
		wg.Go(func() {
			if w.err = w.work(spans); w.err != nil {
				spans.stop.Store(true)
			}
		})
	}
	wg.Wait()
	b.run.stats.Workers = workers
	for _, w := range p.crew[:workers] {
		if w.err != nil && !errors.Is(w.err, errColumnDone) {
			return w.err
		}
	}
	for _, w := range p.crew[:workers] {
		if err := b.absorb(w); err != nil {
			return err
		}
	}
	return nil
}

// workers returns how many workers suit the driving table, zero when the
// pipeline must run on one.
func (b *colBlock) workers() int {
	if b.driver.query != nil || b.driver.rows < colParallelRows || len(b.driver.slots) == 0 {
		return 0
	}
	options, err := normalizeFileOptions(b.run.exec.Options)
	if err != nil {
		return 0
	}
	if b.group == nil && b.output.unsorted() && b.output.keep >= 0 {
		return 0 // stops after a few rows
	}
	if b.group != nil && slices.ContainsFunc(b.group.aggs, func(a colAgg) bool {
		return a.kept != nil && (len(a.kept.order) == 0 || a.distinct)
	}) {
		return 0 // its values keep the order of the scan
	}
	// The codes of strings are a run's own, so a worker cannot probe with them.
	text := func(k *colKeys) bool {
		for _, e := range k.exprs {
			if e.typ.kind == colText {
				return true
			}
		}
		return false
	}
	for i := range b.steps {
		if text(&b.steps[i].probe) {
			return 0
		}
	}
	for _, s := range b.semis {
		if text(&s.outer) {
			return 0
		}
	}
	return min(options.workers, (b.driver.rows+colSpanRows-1)/colSpanRows)
}

// join readies the worker for one execution of the plan of b.
func (w *colWorker) join(b *colBlock) bool {
	run, own := &w.run, w.block
	run.exec, run.src, run.args, run.parent = b.run.exec, b.run.src, b.run.args, b.run
	run.used, run.stats, w.err = 0, ExecStats{}, nil
	run.texts.reset()
	if ok, err := own.bind(run); !ok || err != nil {
		return false
	}
	for i := range own.steps {
		own.steps[i].store, own.steps[i].hash, own.steps[i].pairs = b.steps[i].store, b.steps[i].hash, 0
	}
	for i := range own.semis {
		own.semis[i].hash = b.semis[i].hash
	}
	for i, e := range own.reads {
		e.out, e.konstN = b.reads[i].out, b.reads[i].konstN
		e.out.interned = false
	}
	if own.group != nil {
		own.group.reset(run)
	}
	own.output.reset(run)
	own.sink = own.keep
	return true
}

func (w *colWorker) work(spans *colSpans) error {
	defer func() { w.run.exec, w.run.src, w.run.args, w.run.parent = nil, Source{}, nil, nil }()
	for {
		more, err := spans.next(w)
		if !more || err != nil {
			return err
		}
		if err := w.block.driver.each(w.block.drive); err != nil {
			return err
		}
	}
}

// absorb adds a finished worker's groups or rows to b's.
func (b *colBlock) absorb(w *colWorker) error {
	b.run.stats.Batches += w.run.stats.Batches
	b.run.stats.RowsScanned += w.run.stats.RowsScanned
	b.run.stats.JoinProbes += w.run.stats.JoinProbes
	b.run.stats.JoinPairs += w.run.stats.JoinPairs
	for i := range b.steps {
		b.steps[i].pairs += w.block.steps[i].pairs
	}
	if b.group != nil {
		return b.group.merge(b.run, w.block.group)
	}
	from, o := &w.block.output, &b.output
	if from.rows.n == 0 {
		return nil
	}
	o.vecs, o.views = colGrow(o.vecs, len(o.exprs)), colGrow(o.views, len(o.exprs))
	for i := range o.views {
		o.views[i] = from.rows.vec(i)
		o.views[i].interned = false
		o.vecs[i] = &o.views[i]
	}
	return o.append(b.run, from.rows.n, nil)
}

// merge folds the groups of from into g's. Their keys number strings with
// another interner.
func (g *colGrouping) merge(run *colRun, from *colGrouping) error {
	if from.n == 0 {
		return nil
	}
	if len(g.levels) == 0 {
		g.gids = append(g.gids[:0], 0)
	} else {
		g.keys.vecs = colGrow(g.keys.vecs, len(g.levels))
		g.keys.ids = colGrow(g.keys.ids, len(g.levels))
		for i := range g.keys.vecs {
			v := &g.keys.vecs[i]
			*v = from.groups.vec(i)
			if v.interned = false; g.types[i].kind == colText {
				run.texts.intern(v, from.n, &g.keys.ids[i][0], &g.keys.ids[i][1])
			}
		}
		g.assign(from.n)
	}
	for i := range g.aggs {
		if err := g.aggs[i].merge(run, g, &from.aggs[i], from.groups.texts); err != nil {
			return err
		}
	}
	return nil
}

func (a *colAgg) merge(run *colRun, g *colGrouping, from *colAgg, texts *colInterner) error {
	if a.kept != nil {
		for r, count := range from.count {
			a.count[g.gids[r]] += count
		}
		a.kept.merge(from.kept, g.gids)
		return nil
	}
	if a.distinct {
		return from.seen.each(func(prev int32, key int64) error {
			if a.arg.typ.kind == colText {
				key = run.texts.id(texts.dict[key])
			}
			gid, before := g.gids[prev], a.seen.n
			if a.seen.id(gid, key, false); a.seen.n != before {
				a.count[gid]++
				if a.kind != sqlast.AggCount {
					return a.fold(g, gid, key, 1, colString{})
				}
			}
			return nil
		})
	}
	for r, count := range from.count {
		if count == 0 {
			continue
		}
		gid := g.gids[r]
		a.count[gid] += count
		if a.kind == sqlast.AggCount {
			continue
		}
		var best colString
		if a.typ.kind == colText {
			best = from.best[r]
		}
		if err := a.fold(g, gid, from.acc[r], count, best); err != nil {
			return err
		}
	}
	return nil
}
