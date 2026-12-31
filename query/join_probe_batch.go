package query

import exprjit "github.com/thesyncim/vibeexpr"

type joinProbeTask struct {
	build      *joinBuild
	scalarKeys []scalar
	intKeys    []int64
	useInt     bool
	kind       joinProbeKind
	useBloom   bool
}

func (t joinProbeTask) len() int {
	if t.useInt {
		return len(t.intKeys)
	}
	return len(t.scalarKeys)
}

func (t joinProbeTask) runPairsMorsel(dst []joinProbePair, start, end int, sc *joinProbeScratch) []joinProbePair {
	if t.useInt {
		return t.build.probeInt64PairsMorsel(dst, t.intKeys, start, end, t.kind, t.useBloom, sc)
	}
	return t.build.probePairsMorsel(dst, t.scalarKeys, start, end, t.kind, t.useBloom, sc)
}

func (t joinProbeTask) runRowsMorsel(dst []uint32, start, end int, sc *joinProbeScratch) []uint32 {
	if t.useInt {
		return t.build.probeInt64RowsMorsel(dst, t.intKeys, start, end, t.kind, t.useBloom, sc)
	}
	return t.build.probeRowsMorsel(dst, t.scalarKeys, start, end, t.kind, t.useBloom, sc)
}

func (t joinProbeTask) runWorker(arena *joinProbeArena, w *joinProbeWorker, id uint16, n, morselSize, nMorsels int, isPairs bool) {
	for {
		m := int(arena.nextMorsel.Add(1) - 1)
		if m >= nMorsels {
			break
		}
		start := m * morselSize
		end := min(start+morselSize, n)
		var off, ln int
		if isPairs {
			off = len(w.pairs)
			w.pairs = t.runPairsMorsel(w.pairs, start, end, &w.scratch)
			ln = len(w.pairs) - off
		} else {
			off = len(w.rows)
			w.rows = t.runRowsMorsel(w.rows, start, end, &w.scratch)
			ln = len(w.rows) - off
		}
		w.spans = append(w.spans, joinProbeSpan{morsel: uint32(m), start: uint32(off), length: uint32(ln)})
		arena.morselMap[m] = joinProbeMorselLoc{worker: id, start: uint32(off), length: uint32(ln)}
	}
	w.stats = w.scratch.stats
}

func (t joinProbeTask) runParallel(arena *joinProbeArena, n, workers, morselSize int, isPairs bool) (*joinProbeArena, bool, int, joinProbeStats) {
	pooled := false
	if arena == nil {
		arena = joinProbeArenaPool.Get()
		pooled = true
	}
	nMorsels := (n + morselSize - 1) / morselSize
	arena.prepare(workers, nMorsels)
	arena.nextMorsel.Store(0)
	arena.wg.Add(workers - 1)
	for wIdx := 1; wIdx < workers; wIdx++ {
		go func(w *joinProbeWorker, id uint16) {
			defer arena.wg.Done()
			t.runWorker(arena, w, id, n, morselSize, nMorsels, isPairs)
		}(&arena.workers[wIdx], uint16(wIdx))
	}
	t.runWorker(arena, &arena.workers[0], 0, n, morselSize, nMorsels, isPairs)
	arena.wg.Wait()
	var stats joinProbeStats
	for i := range workers {
		stats.add(arena.workers[i].stats)
	}
	return arena, pooled, nMorsels, stats
}

func (b *joinBuild) runProbeBatchPairs(dst []joinProbePair, scalarKeys []scalar, intKeys []int64, useInt bool, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]joinProbePair, joinProbeStats) {
	return runProbeBatch(b, dst, scalarKeys, intKeys, useInt, kind, opts, arena, true,
		func(dst []joinProbePair, n int) []joinProbePair {
			if kind != joinProbeLeft {
				return dst
			}
			dst = resizeJoinProbePairs(dst, n)
			for i := range n {
				dst[i] = makeJoinProbeUnmatched(uint32(i))
			}
			return dst
		},
		func(t joinProbeTask, dst []joinProbePair, n int, sc *joinProbeScratch) []joinProbePair {
			return t.runPairsMorsel(dst, 0, n, sc)
		},
		func(w *joinProbeWorker) []joinProbePair { return w.pairs },
	)
}

func (b *joinBuild) runProbeBatchRows(dst []uint32, scalarKeys []scalar, intKeys []int64, useInt bool, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]uint32, joinProbeStats) {
	if (kind == joinProbeSemi || kind == joinProbeAnti) && !opts.DisableBloom && b.sem == semanticDefault && exprjit.NativeJITSupported() {
		switch {
		case useInt && b.allInt64 && len(b.int64Keys) >= 64 && len(intKeys) >= max(256, len(b.int64Keys)*4):
			b.ensureNativeSemiTables()
		case !useInt && b.allString && len(b.values) >= 64 && len(scalarKeys) >= max(256, len(b.values)*4):
			b.ensureNativeSemiTables()
		}
	}
	return runProbeBatch(b, dst, scalarKeys, intKeys, useInt, kind, opts, arena, false,
		func(dst []uint32, n int) []uint32 {
			if kind != joinProbeAnti {
				return dst
			}
			dst = ensureSliceCap(dst, n)
			for i := range n {
				dst = append(dst, uint32(i))
			}
			return dst
		},
		func(t joinProbeTask, dst []uint32, n int, sc *joinProbeScratch) []uint32 {
			return t.runRowsMorsel(dst, 0, n, sc)
		},
		func(w *joinProbeWorker) []uint32 { return w.rows },
	)
}

func runProbeBatch[T any](
	b *joinBuild,
	dst []T,
	scalarKeys []scalar,
	intKeys []int64,
	useInt bool,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
	isPairs bool,
	emptyFn func([]T, int) []T,
	singleFn func(joinProbeTask, []T, int, *joinProbeScratch) []T,
	workerBuf func(*joinProbeWorker) []T,
) ([]T, joinProbeStats) {
	dst = dst[:0]
	task := joinProbeTask{
		build: b, scalarKeys: scalarKeys, intKeys: intKeys,
		useInt: useInt, kind: kind, useBloom: !opts.DisableBloom,
	}
	n := task.len()
	if n == 0 {
		return dst, joinProbeStats{}
	}
	if !b.active {
		return emptyFn(dst, n), joinProbeStats{}
	}
	workers, morselSize := opts.normalize(n)
	if workers == 1 {
		local, pooled := arena.acquireScratch()
		dst = singleFn(task, dst, n, local)
		stats := local.stats
		if pooled {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	runArena, pooled, nMorsels, stats := task.runParallel(arena, n, workers, morselSize, isPairs)
	total := 0
	for i := range workers {
		total += len(workerBuf(&runArena.workers[i]))
	}
	dst = ensureSliceCap(dst, total)
	for m := range nMorsels {
		loc := runArena.morselMap[m]
		if loc.length == 0 {
			continue
		}
		dst = append(dst, workerBuf(&runArena.workers[loc.worker])[loc.start:loc.start+loc.length]...)
	}
	if pooled {
		joinProbeArenaPool.Put(runArena)
	}
	return dst, stats
}

// probePairsBatch probes keys against the immutable joinBuild b for INNER or
// LEFT join, appending deterministic results into dst[:0].
func (b *joinBuild) probePairsBatch(dst []joinProbePair, keys []scalar, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]joinProbePair, joinProbeStats) {
	return b.runProbeBatchPairs(dst, keys, nil, false, kind, opts, arena)
}

// probeRowsBatch probes keys against the immutable joinBuild b for SEMI or ANTI
// join, appending deterministic probe indices into dst[:0].
func (b *joinBuild) probeRowsBatch(dst []uint32, keys []scalar, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]uint32, joinProbeStats) {
	return b.runProbeBatchRows(dst, keys, nil, false, kind, opts, arena)
}

// probeInt64PairsBatch probes typed int64 keys against the immutable joinBuild b
// for INNER or LEFT join using SIMD Bloom pushdown, flat pointer-free int64
// entries, 4-way batched bucket lookup, and morsel parallelism.
func (b *joinBuild) probeInt64PairsBatch(dst []joinProbePair, keys []int64, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]joinProbePair, joinProbeStats) {
	return b.runProbeBatchPairs(dst, nil, keys, true, kind, opts, arena)
}

// probeInt64RowsBatch probes typed int64 keys against the immutable joinBuild b
// for SEMI or ANTI join using SIMD Bloom pushdown and morsel parallelism.
func (b *joinBuild) probeInt64RowsBatch(dst []uint32, keys []int64, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]uint32, joinProbeStats) {
	return b.runProbeBatchRows(dst, nil, keys, true, kind, opts, arena)
}

func resizeJoinProbePairs(dst []joinProbePair, n int) []joinProbePair {
	if cap(dst) < n {
		return make([]joinProbePair, n)
	}
	return dst[:n]
}

func ensureSliceCap[T any](dst []T, n int) []T {
	if cap(dst) < n {
		return make([]T, 0, n)
	}
	return dst[:0]
}
