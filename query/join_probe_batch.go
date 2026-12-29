package query

func (b *joinBuild) runProbeBatchPairs(
	dst []joinProbePair,
	n int,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
	morselFn func([]joinProbePair, int, int, bool, *joinProbeScratch) []joinProbePair,
) ([]joinProbePair, joinProbeStats) {
	return runProbeBatchCommon(dst, n, opts, arena,
		func(d []joinProbePair) []joinProbePair {
			if kind != joinProbeLeft {
				return d
			}
			d = resizeJoinProbePairs(d, n)
			for i := range n {
				d[i] = makeJoinProbeUnmatched(uint32(i))
			}
			return d
		},
		func(w *joinProbeWorker) *[]joinProbePair { return &w.pairs },
		morselFn,
		b.active,
	)
}

func (b *joinBuild) runProbeBatchRows(
	dst []uint32,
	n int,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
	morselFn func([]uint32, int, int, bool, *joinProbeScratch) []uint32,
) ([]uint32, joinProbeStats) {
	return runProbeBatchCommon(dst, n, opts, arena,
		func(d []uint32) []uint32 {
			if kind != joinProbeAnti {
				return d
			}
			d = ensureSliceCap(d, n)
			for i := range n {
				d = append(d, uint32(i))
			}
			return d
		},
		func(w *joinProbeWorker) *[]uint32 { return &w.rows },
		morselFn,
		b.active,
	)
}

func runProbeBatchCommon[Out any](
	dst []Out,
	n int,
	opts joinProbeOptions,
	arena *joinProbeArena,
	inactiveFill func([]Out) []Out,
	workerOut func(*joinProbeWorker) *[]Out,
	morselFn func([]Out, int, int, bool, *joinProbeScratch) []Out,
	active bool,
) ([]Out, joinProbeStats) {
	dst = dst[:0]
	if n == 0 {
		return dst, joinProbeStats{}
	}
	if !active {
		return inactiveFill(dst), joinProbeStats{}
	}
	workers, morselSize := opts.normalize(n)
	useBloom := !opts.DisableBloom
	if workers == 1 {
		local, pooledScratch := arena.acquireScratch()
		dst = morselFn(dst, 0, n, useBloom, local)
		stats := local.stats
		if pooledScratch {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	return runJoinProbeParallel(dst, n, useBloom, workers, morselSize, arena, workerOut, morselFn)
}

// probePairsBatch probes keys against the immutable joinBuild b for INNER or
// LEFT join, appending deterministic results into dst[:0].
func (b *joinBuild) probePairsBatch(
	dst []joinProbePair,
	keys []scalar,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
) ([]joinProbePair, joinProbeStats) {
	return b.runProbeBatchPairs(dst, len(keys), kind, opts, arena,
		func(out []joinProbePair, s, e int, ub bool, sc *joinProbeScratch) []joinProbePair {
			return b.probePairsMorsel(out, keys, s, e, kind, ub, sc)
		})
}

// probeRowsBatch probes keys against the immutable joinBuild b for SEMI or ANTI
// join, appending deterministic probe indices into dst[:0].
func (b *joinBuild) probeRowsBatch(
	dst []uint32,
	keys []scalar,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
) ([]uint32, joinProbeStats) {
	return b.runProbeBatchRows(dst, len(keys), kind, opts, arena,
		func(out []uint32, s, e int, ub bool, sc *joinProbeScratch) []uint32 {
			return b.probeRowsMorsel(out, keys, s, e, kind, ub, sc)
		})
}

// probeInt64PairsBatch probes typed int64 keys against the immutable joinBuild b
// for INNER or LEFT join using SIMD Bloom pushdown, flat pointer-free int64
// entries, 4-way batched bucket lookup, and morsel parallelism.
func (b *joinBuild) probeInt64PairsBatch(
	dst []joinProbePair,
	keys []int64,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
) ([]joinProbePair, joinProbeStats) {
	return b.runProbeBatchPairs(dst, len(keys), kind, opts, arena,
		func(out []joinProbePair, s, e int, ub bool, sc *joinProbeScratch) []joinProbePair {
			return b.probeInt64PairsMorsel(out, keys, s, e, kind, ub, sc)
		})
}

// probeInt64RowsBatch probes typed int64 keys against the immutable joinBuild b
// for SEMI or ANTI join using SIMD Bloom pushdown and morsel parallelism.
func (b *joinBuild) probeInt64RowsBatch(
	dst []uint32,
	keys []int64,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
) ([]uint32, joinProbeStats) {
	return b.runProbeBatchRows(dst, len(keys), kind, opts, arena,
		func(out []uint32, s, e int, ub bool, sc *joinProbeScratch) []uint32 {
			return b.probeInt64RowsMorsel(out, keys, s, e, kind, ub, sc)
		})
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
