package query

import (
	"errors"
	"math/bits"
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
	// colParallelMergeGroups is the minimum total groups or distinct keys
	// across workers that justify hash-partitioned parallel merge.
	colParallelMergeGroups = 4_096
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
	// Share one hash seed across all workers so merge phases reuse hashes.
	b.run.texts.texts.ensureSeed()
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
	if b.group != nil {
		return b.absorbGroups(p.crew[:workers])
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
	run.texts.texts.setSeed(b.run.texts.texts.seed)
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

func (b *colBlock) absorbStats(w *colWorker) {
	b.run.stats.Batches += w.run.stats.Batches
	b.run.stats.RowsScanned += w.run.stats.RowsScanned
	b.run.stats.JoinProbes += w.run.stats.JoinProbes
	b.run.stats.JoinPairs += w.run.stats.JoinPairs
	for i := range b.steps {
		b.steps[i].pairs += w.block.steps[i].pairs
	}
}

// absorb adds a finished worker's groups or rows to b's.
func (b *colBlock) absorb(w *colWorker) error {
	b.absorbStats(w)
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

// absorbGroups merges all workers' groups into b.group, taking over worker 0's
// groups without copying when merging sequentially, or using hash-partitioned
// parallel merge when worker count and cardinality justify it.
func (b *colBlock) absorbGroups(crew []*colWorker) error {
	active := make([]*colWorker, 0, len(crew))
	for _, w := range crew {
		b.absorbStats(w)
		if w.block.group.n > 0 {
			active = append(active, w)
		}
	}
	if len(active) == 0 {
		return nil
	}
	if len(active) == 1 {
		b.group.takeOver(b.run, active[0].block.group, &active[0].run)
		return nil
	}
	if b.group.canParallelGroupMerge(active) {
		return b.group.mergeParallel(b.run, active)
	}
	if b.group.canParallelDistinctMerge(active) {
		return b.group.mergeDistinctParallel(b.run, active)
	}
	// Take over the first active worker's groups and interner without copying.
	b.group.takeOver(b.run, active[0].block.group, &active[0].run)
	for _, w := range active[1:] {
		if err := b.group.merge(b.run, w.block.group); err != nil {
			return err
		}
	}
	return nil
}

// takeOver swaps data ownership of from (and its interner) into g without
// copying hash tables, groups, or string storage.
func (g *colGrouping) takeOver(run *colRun, from *colGrouping, fromRun *colRun) {
	run.texts.swapState(&fromRun.texts)
	g.n, from.n = from.n, g.n
	g.levels, from.levels = from.levels, g.levels
	g.groups, from.groups = from.groups, g.groups
	g.groups.texts = &run.texts
	from.groups.texts = &fromRun.texts
	g.arena, from.arena = from.arena, g.arena
	for i := range g.aggs {
		a, fa := &g.aggs[i], &from.aggs[i]
		a.acc, fa.acc = fa.acc, a.acc
		a.count, fa.count = fa.count, a.count
		a.nulls, fa.nulls = fa.nulls, a.nulls
		a.best, fa.best = fa.best, a.best
		a.bestGS, fa.bestGS = fa.bestGS, a.bestGS
		a.seen, fa.seen = fa.seen, a.seen
		if a.kept != nil {
			a.kept.rows, fa.kept.rows = fa.kept.rows, a.kept.rows
			a.kept.rows.texts = &run.texts
			fa.kept.rows.texts = &fromRun.texts
			a.kept.data, fa.kept.data = fa.kept.data, a.kept.data
			a.kept.ends, fa.kept.ends = fa.kept.ends, a.kept.ends
		}
	}
	g.charged = from.charged
}

func (g *colGrouping) hasKeptAgg() bool {
	for i := range g.aggs {
		if g.aggs[i].kept != nil {
			return true
		}
	}
	return false
}

func (g *colGrouping) canParallelGroupMerge(active []*colWorker) bool {
	if len(g.levels) == 0 || len(active) < 2 || g.hasKeptAgg() {
		return false
	}
	total := 0
	for _, w := range active {
		total += w.block.group.n
	}
	return total >= colParallelMergeGroups
}

func (g *colGrouping) canParallelDistinctMerge(active []*colWorker) bool {
	if len(g.levels) != 0 || len(active) < 2 || g.hasKeptAgg() {
		return false
	}
	hasDistinct := false
	total := 0
	for i := range g.aggs {
		if !g.aggs[i].distinct {
			continue
		}
		if g.aggs[i].arg.typ.kind == colText && g.aggs[i].kind != sqlast.AggCount {
			return false
		}
		hasDistinct = true
		for _, w := range active {
			total += int(w.block.group.aggs[i].seen.n)
		}
	}
	return hasDistinct && total >= colParallelMergeGroups
}

func colMergePartitionCount(workers int) int {
	p := 1 << bits.Len(uint(workers-1))
	return min(32, max(2, p))
}

func colHashUint64(x uint64) uint32 {
	h := x * 0x9E3779B97F4A7C15
	return uint32(h ^ (h >> 32))
}

func (g *colGrouping) hashGroupRow(from *colGrouping, r int) uint32 {
	var gh uint32
	texts := &from.groups.texts.texts
	for i := range g.types {
		c := &from.groups.cols[i]
		var kh uint32
		if len(c.nulls) != 0 && c.nulls[r] {
			kh = 0x517CC1B7
		} else if g.types[i].kind == colText {
			kh = texts.hashAt(c.ints[r])
		} else {
			kh = colHashUint64(uint64(c.ints[r]))
		}
		gh = gh*0x9E3779B9 ^ kh
	}
	return gh
}

type colDistinctItem struct {
	pos int32 // position of group prev inside parts[w][p]
	key int64
}

func (g *colGrouping) initPartitionGrouping(partRun *colRun) *colGrouping {
	pg := &colGrouping{
		types: slices.Clone(g.types),
		aggs:  make([]colAgg, len(g.aggs)),
	}
	pg.levels = make([]colIDs, len(g.levels))
	pg.keys.exprs = g.keys.exprs
	for i := range g.aggs {
		src := &g.aggs[i]
		pg.aggs[i] = colAgg{
			kind:     src.kind,
			distinct: src.distinct,
			arg:      src.arg,
			filter:   src.filter,
			typ:      src.typ,
		}
	}
	pg.groups.reset(pg.types, &partRun.texts)
	return pg
}

// mergeParallel partitions worker groups by hash into P independent buckets,
// merges each bucket concurrently without locks, and concatenates the merged
// partitions in deterministic order 0..P-1.
func (g *colGrouping) mergeParallel(run *colRun, active []*colWorker) error {
	W := len(active)
	P := colMergePartitionCount(W)
	mask := uint32(P - 1)
	seed := run.texts.texts.seed
	hasDistinct := false
	for i := range g.aggs {
		if g.aggs[i].distinct {
			hasDistinct = true
			break
		}
	}

	parts := make([][][]int32, W)
	var distParts [][][][]colDistinctItem
	if hasDistinct {
		distParts = make([][][][]colDistinctItem, W)
	}
	var scatterWG sync.WaitGroup
	for wi := range W {
		parts[wi] = make([][]int32, P)
		if hasDistinct {
			distParts[wi] = make([][][]colDistinctItem, P)
			for p := range P {
				distParts[wi][p] = make([][]colDistinctItem, len(g.aggs))
			}
		}
		from := active[wi].block.group
		scatterWG.Go(func() {
			var gPart []uint32
			var gPos []int32
			if hasDistinct {
				gPart = make([]uint32, from.n)
				gPos = make([]int32, from.n)
			}
			for r := range from.n {
				p := g.hashGroupRow(from, r) & mask
				if hasDistinct {
					gPart[r] = p
					gPos[r] = int32(len(parts[wi][p]))
				}
				parts[wi][p] = append(parts[wi][p], int32(r))
			}
			if !hasDistinct {
				return
			}
			for ai := range from.aggs {
				if !from.aggs[ai].distinct {
					continue
				}
				_ = from.aggs[ai].seen.each(func(prev int32, key int64) error {
					p := gPart[prev]
					distParts[wi][p][ai] = append(distParts[wi][p][ai], colDistinctItem{
						pos: gPos[prev],
						key: key,
					})
					return nil
				})
			}
		})
	}
	scatterWG.Wait()

	partRuns := make([]colRun, P)
	partGroups := make([]*colGrouping, P)
	partErrs := make([]error, P)
	var mergeWG sync.WaitGroup
	for p := range P {
		pr := &partRuns[p]
		pr.texts.texts.setSeed(seed)
		pg := g.initPartitionGrouping(pr)
		partGroups[p] = pg
		mergeWG.Go(func() {
			var gathers []colGather
			var keyIDs [][2][]int64
			for wi := range W {
				rows := parts[wi][p]
				if len(rows) == 0 {
					continue
				}
				from := active[wi].block.group
				var distSlice [][]colDistinctItem
				if hasDistinct {
					distSlice = distParts[wi][p]
				}
				if err := pg.mergeWorkerSlice(pr, from, rows, distSlice, &gathers, &keyIDs); err != nil {
					partErrs[p] = err
					return
				}
			}
		})
	}
	mergeWG.Wait()
	for _, err := range partErrs {
		if err != nil {
			return err
		}
	}
	return g.gatherPartitions(run, partGroups, partRuns)
}

func (g *colGrouping) mergeWorkerSlice(
	run *colRun,
	from *colGrouping,
	rows []int32,
	dist [][]colDistinctItem,
	gathers *[]colGather,
	keyIDs *[][2][]int64,
) error {
	n := len(rows)
	*gathers = colGrow(*gathers, len(g.levels))
	*keyIDs = colGrow(*keyIDs, len(g.levels))
	g.keys.vecs = colGrow(g.keys.vecs, len(g.levels))
	fromTexts := &from.groups.texts.texts
	for i := range g.levels {
		src := from.groups.rawVec(i)
		v := (*gathers)[i].pick(&src, rows, false)
		if g.types[i].kind == colText {
			out := colGrow((*keyIDs)[i][1], n)
			(*keyIDs)[i][1] = out
			run.texts.internBatchFromTexts(fromTexts, v.ints[:n], v.nulls, false, out, &(*keyIDs)[i][0])
			v.ints, v.interned, v.dict = out, true, nil
		}
		g.keys.vecs[i] = v
	}
	g.assign(n)
	for i := range g.aggs {
		a, fa := &g.aggs[i], &from.aggs[i]
		if a.distinct {
			for _, item := range dist[i] {
				key := item.key
				var text colString
				if a.arg.typ.kind == colText {
					text = fromTexts.get(key)
					key = run.texts.idWithHash(text, fromTexts.hashAt(key))
				}
				gid, before := g.gids[item.pos], a.seen.n
				if a.seen.id(gid, key, false); a.seen.n != before {
					a.count[gid]++
					if a.kind != sqlast.AggCount {
						if err := a.fold(g, gid, key, 1, text); err != nil {
							return err
						}
					}
				}
			}
			continue
		}
		for pos, r := range rows {
			count := fa.count[r]
			if count == 0 {
				continue
			}
			gid := g.gids[pos]
			a.count[gid] += count
			if a.kind == sqlast.AggCount {
				continue
			}
			var best colString
			if a.typ.kind == colText {
				best = fa.best[r]
			}
			if err := a.fold(g, gid, fa.acc[r], count, best); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *colGrouping) gatherPartitions(run *colRun, partGroups []*colGrouping, partRuns []colRun) error {
	seed := run.texts.texts.seed
	run.texts.reset()
	run.texts.texts.setSeed(seed)
	g.n = 0
	g.groups.reset(g.types, &run.texts)
	g.arena.reset()
	for i := range g.aggs {
		a := &g.aggs[i]
		clear(a.best)
		a.acc, a.count, a.best, a.bestGS = a.acc[:0], a.count[:0], a.best[:0], a.bestGS[:0]
		a.seen.reset()
	}
	vecs := make([]colVec, len(g.types))
	keyIDs := make([][2][]int64, len(g.types))
	for p, pg := range partGroups {
		if pg.n == 0 {
			continue
		}
		srcTexts := &partRuns[p].texts.texts
		for i := range g.types {
			v := pg.groups.rawVec(i)
			if g.types[i].kind == colText {
				out := colGrow(keyIDs[i][1], pg.n)
				keyIDs[i][1] = out
				run.texts.internBatchFromTexts(srcTexts, v.ints[:pg.n], v.nulls, false, out, &keyIDs[i][0])
				v.ints, v.interned, v.dict = out, true, nil
			} else {
				v.interned = false
			}
			vecs[i] = v
		}
		g.groups.add(func(i int) *colVec { return &vecs[i] }, pg.n)
		for i := range g.aggs {
			a, pa := &g.aggs[i], &pg.aggs[i]
			a.acc = append(a.acc, pa.acc[:pg.n]...)
			a.count = append(a.count, pa.count[:pg.n]...)
			if a.typ.dictionary() {
				for _, s := range pa.best[:pg.n] {
					a.best = append(a.best, g.arena.copyColString(s))
				}
			}
		}
		g.n += pg.n
	}
	size := g.groups.bytes() + int64(g.arena.cap())
	for i := range g.aggs {
		a := &g.aggs[i]
		size += int64(8*(cap(a.acc)+cap(a.count)) + 48*cap(a.best))
	}
	return run.charge(&g.charged, size)
}

// mergeDistinctParallel merges global (0-GROUP-BY) COUNT/SUM/AVG/MIN/MAX(DISTINCT)
// aggregates across workers by partitioning distinct keys by hash into P buckets.
func (g *colGrouping) mergeDistinctParallel(run *colRun, active []*colWorker) error {
	W := len(active)
	P := colMergePartitionCount(W)
	mask := uint32(P - 1)

	g.n = 1
	for i := range g.aggs {
		a := &g.aggs[i]
		a.acc = append(a.acc[:0], 0)
		a.count = append(a.count[:0], 0)
		if a.typ.dictionary() {
			clear(a.best)
			a.best = append(a.best[:0], colString{})
			a.bestGS = append(a.bestGS[:0], germanString{})
		}
		a.seen.reset()
		if !a.distinct {
			for _, w := range active {
				fa := &w.block.group.aggs[i]
				if fa.count[0] == 0 {
					continue
				}
				a.count[0] += fa.count[0]
				if a.kind == sqlast.AggCount {
					continue
				}
				var best colString
				if a.typ.kind == colText {
					best = fa.best[0]
				}
				if err := a.fold(g, 0, fa.acc[0], fa.count[0], best); err != nil {
					return err
				}
			}
			continue
		}
		if err := g.mergeOneDistinctAggParallel(run, active, i, W, P, mask); err != nil {
			return err
		}
	}
	return nil
}

// mergeOneDistinctAggParallel merges one global DISTINCT aggregate across W
// workers using P hash-partitioned sets.
func (g *colGrouping) mergeOneDistinctAggParallel(
	run *colRun, active []*colWorker, ai, W, P int, mask uint32,
) error {
	a := &g.aggs[ai]
	isText := a.arg.typ.kind == colText
	parts := make([][][]int64, W)
	var scatterWG sync.WaitGroup
	for wi := range W {
		parts[wi] = make([][]int64, P)
		from := active[wi].block.group
		texts := &from.groups.texts.texts
		scatterWG.Go(func() {
			_ = from.aggs[ai].seen.each(func(_ int32, key int64) error {
				var p uint32
				if isText {
					p = texts.hashAt(key) & mask
				} else {
					p = colHashUint64(uint64(key)) & mask
				}
				parts[wi][p] = append(parts[wi][p], key)
				return nil
			})
		})
	}
	scatterWG.Wait()

	partCounts := make([]int64, P)
	partAccs := make([]int64, P)
	partErrs := make([]error, P)
	var mergeWG sync.WaitGroup
	for p := range P {
		mergeWG.Go(func() {
			var localTexts colTexts
			localTexts.setSeed(run.texts.texts.seed)
			var localIDs colIDs
			var count, acc int64
			for wi := range W {
				keys := parts[wi][p]
				if len(keys) == 0 {
					continue
				}
				srcTexts := &active[wi].block.group.groups.texts.texts
				for _, key := range keys {
					if isText {
						h := srcTexts.hashAt(key)
						s := srcTexts.get(key)
						before := localTexts.len()
						localTexts.idWithHash(s, h)
						if localTexts.len() == before {
							continue
						}
						count++
						continue
					}
					before := localIDs.n
					localIDs.id(0, key, false)
					if localIDs.n == before {
						continue
					}
					count++
					switch a.kind {
					case sqlast.AggSum, sqlast.AggAvg:
						next := acc + key
						if (acc^next)&(key^next) < 0 {
							partErrs[p] = errColumnPlan
							return
						}
						acc = next
					case sqlast.AggMin:
						if count == 1 || key < acc {
							acc = key
						}
					case sqlast.AggMax:
						if count == 1 || key > acc {
							acc = key
						}
					}
				}
			}
			partCounts[p] = count
			partAccs[p] = acc
		})
	}
	mergeWG.Wait()
	for _, err := range partErrs {
		if err != nil {
			return err
		}
	}
	for p := range P {
		if partCounts[p] == 0 {
			continue
		}
		a.count[0] += partCounts[p]
		if a.kind == sqlast.AggCount {
			continue
		}
		if err := a.fold(g, 0, partAccs[p], partCounts[p], colString{}); err != nil {
			return err
		}
	}
	return nil
}

// merge folds the groups of from into g's. Their keys number strings with
// another interner sharing the same hash seed.
func (g *colGrouping) merge(run *colRun, from *colGrouping) error {
	if from.n == 0 {
		return nil
	}
	fromTexts := &from.groups.texts.texts
	if len(g.levels) == 0 {
		g.gids = append(g.gids[:0], 0)
	} else {
		g.keys.vecs = colGrow(g.keys.vecs, len(g.levels))
		g.keys.ids = colGrow(g.keys.ids, len(g.levels))
		for i := range g.keys.vecs {
			v := &g.keys.vecs[i]
			*v = from.groups.rawVec(i)
			if g.types[i].kind == colText {
				out := colGrow(g.keys.ids[i][1], from.n)
				g.keys.ids[i][1] = out
				run.texts.internBatchFromTexts(fromTexts, v.ints[:from.n], v.nulls, false, out, &g.keys.ids[i][0])
				v.ints, v.interned, v.dict = out, true, nil
			} else {
				v.interned = false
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
		srcTexts := &texts.texts
		sameSeed := srcTexts.hasSeed && run.texts.texts.hasSeed && srcTexts.seed == run.texts.texts.seed
		return from.seen.each(func(prev int32, key int64) error {
			var text colString
			if a.arg.typ.kind == colText {
				text = srcTexts.get(key)
				if sameSeed {
					key = run.texts.idWithHash(text, srcTexts.hashAt(key))
				} else {
					key = run.texts.id(text)
				}
			}
			gid, before := g.gids[prev], a.seen.n
			if a.seen.id(gid, key, false); a.seen.n != before {
				a.count[gid]++
				if a.kind != sqlast.AggCount {
					return a.fold(g, gid, key, 1, text)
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
