package query

func (b *joinBuild) runProbeBatchPairs(dst []joinProbePair, scalarKeys []scalar, intKeys []int64, useInt bool, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]joinProbePair, joinProbeStats) {
	dst = dst[:0]
	n := len(scalarKeys)
	if useInt {
		n = len(intKeys)
	}
	if n == 0 {
		return dst, joinProbeStats{}
	}
	if !b.active {
		if kind == joinProbeLeft {
			dst = resizeJoinProbePairs(dst, n)
			for i := range n {
				dst[i] = makeJoinProbeUnmatched(uint32(i))
			}
		}
		return dst, joinProbeStats{}
	}
	workers, morselSize := opts.normalize(n)
	useBloom := !opts.DisableBloom
	if workers == 1 {
		local, pooled := arena.acquireScratch()
		if useInt {
			dst = b.probeInt64PairsMorsel(dst, intKeys, 0, n, kind, useBloom, local)
		} else {
			dst = b.probePairsMorsel(dst, scalarKeys, 0, n, kind, useBloom, local)
		}
		stats := local.stats
		if pooled {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	return runJoinProbeParallel(dst, n, useBloom, workers, morselSize, arena,
		func(w *joinProbeWorker) *[]joinProbePair { return &w.pairs },
		func(out []joinProbePair, s, e int, ub bool, sc *joinProbeScratch) []joinProbePair {
			if useInt {
				return b.probeInt64PairsMorsel(out, intKeys, s, e, kind, ub, sc)
			}
			return b.probePairsMorsel(out, scalarKeys, s, e, kind, ub, sc)
		})
}

func (b *joinBuild) runProbeBatchRows(dst []uint32, scalarKeys []scalar, intKeys []int64, useInt bool, kind joinProbeKind, opts joinProbeOptions, arena *joinProbeArena) ([]uint32, joinProbeStats) {
	dst = dst[:0]
	n := len(scalarKeys)
	if useInt {
		n = len(intKeys)
	}
	if n == 0 {
		return dst, joinProbeStats{}
	}
	if !b.active {
		if kind == joinProbeAnti {
			dst = ensureSliceCap(dst, n)
			for i := range n {
				dst = append(dst, uint32(i))
			}
		}
		return dst, joinProbeStats{}
	}
	workers, morselSize := opts.normalize(n)
	useBloom := !opts.DisableBloom
	if workers == 1 {
		local, pooled := arena.acquireScratch()
		if useInt {
			dst = b.probeInt64RowsMorsel(dst, intKeys, 0, n, kind, useBloom, local)
		} else {
			dst = b.probeRowsMorsel(dst, scalarKeys, 0, n, kind, useBloom, local)
		}
		stats := local.stats
		if pooled {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	return runJoinProbeParallel(dst, n, useBloom, workers, morselSize, arena,
		func(w *joinProbeWorker) *[]uint32 { return &w.rows },
		func(out []uint32, s, e int, ub bool, sc *joinProbeScratch) []uint32 {
			if useInt {
				return b.probeInt64RowsMorsel(out, intKeys, s, e, kind, ub, sc)
			}
			return b.probeRowsMorsel(out, scalarKeys, s, e, kind, ub, sc)
		})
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

func runJoinProbeParallel[Out any](
	dst []Out,
	n int,
	useBloom bool,
	workers, morselSize int,
	arena *joinProbeArena,
	workerOut func(*joinProbeWorker) *[]Out,
	morselFn func([]Out, int, int, bool, *joinProbeScratch) []Out,
) ([]Out, joinProbeStats) {
	pooled := false
	if arena == nil {
		arena = joinProbeArenaPool.Get()
		pooled = true
	}
	nMorsels := (n + morselSize - 1) / morselSize
	arena.prepare(workers, nMorsels)
	arena.nextMorsel.Store(0)
	runWorker := func(w *joinProbeWorker, id uint16) {
		out := workerOut(w)
		for {
			m := int(arena.nextMorsel.Add(1) - 1)
			if m >= nMorsels {
				break
			}
			start := m * morselSize
			end := min(start+morselSize, n)
			off := len(*out)
			*out = morselFn(*out, start, end, useBloom, &w.scratch)
			ln := len(*out) - off
			w.spans = append(w.spans, joinProbeSpan{morsel: uint32(m), start: uint32(off), length: uint32(ln)})
			arena.morselMap[m] = joinProbeMorselLoc{worker: id, start: uint32(off), length: uint32(ln)}
		}
		w.stats = w.scratch.stats
	}
	arena.wg.Add(workers - 1)
	for wIdx := 1; wIdx < workers; wIdx++ {
		go func(w *joinProbeWorker, id uint16) {
			defer arena.wg.Done()
			runWorker(w, id)
		}(&arena.workers[wIdx], uint16(wIdx))
	}
	runWorker(&arena.workers[0], 0)
	arena.wg.Wait()
	total := 0
	var stats joinProbeStats
	for i := range workers {
		total += len(*workerOut(&arena.workers[i]))
		stats.add(arena.workers[i].stats)
	}
	dst = ensureSliceCap(dst, total)
	for m := range nMorsels {
		loc := arena.morselMap[m]
		if loc.length == 0 {
			continue
		}
		src := (*workerOut(&arena.workers[loc.worker]))[loc.start : loc.start+loc.length]
		dst = append(dst, src...)
	}
	if pooled {
		joinProbeArenaPool.Put(arena)
	}
	return dst, stats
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
