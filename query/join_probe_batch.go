package query

// probePairsBatch probes keys against the immutable joinBuild b for INNER or
// LEFT join, appending deterministic results into dst[:0].
//
// When workers <= 1 or len(keys) < ParallelMin, the call executes inline using
// arena (or a pooled scratch) with 0 heap allocations once warm.
// When parallelized, morsels are stolen lock-free via atomic.Uint64 into flat
// pointer-free per-worker slabs and merged in ascending morsel order.
func (b *joinBuild) probePairsBatch(
	dst []joinProbePair,
	keys []scalar,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
) ([]joinProbePair, joinProbeStats) {
	dst = dst[:0]
	n := len(keys)
	if n == 0 {
		return dst, joinProbeStats{}
	}
	if !b.active {
		if kind == joinProbeLeft {
			dst = resizeJoinProbePairs(dst, n)
			for i := range n {
				dst[i] = makeJoinProbeUnmatched(uint32(i))
			}
			return dst, joinProbeStats{}
		}
		return dst, joinProbeStats{}
	}
	workers, morselSize := opts.normalize(n)
	useBloom := !opts.DisableBloom
	if workers == 1 {
		local, pooledScratch := arena.acquireScratch()
		dst = b.probePairsMorsel(dst, keys, 0, n, kind, useBloom, local)
		stats := local.stats
		if pooledScratch {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	return b.probePairsParallel(dst, keys, kind, useBloom, workers, morselSize, arena)
}

func (b *joinBuild) probePairsParallel(
	dst []joinProbePair,
	keys []scalar,
	kind joinProbeKind,
	useBloom bool,
	workers, morselSize int,
	arena *joinProbeArena,
) ([]joinProbePair, joinProbeStats) {
	n := len(keys)
	pooled := false
	if arena == nil {
		arena = joinProbeArenaPool.Get()
		pooled = true
	}
	nMorsels := (n + morselSize - 1) / morselSize
	arena.prepare(workers, nMorsels)
	arena.nextMorsel.Store(0)
	runWorker := func(w *joinProbeWorker, id uint16) {
		for {
			m := int(arena.nextMorsel.Add(1) - 1)
			if m >= nMorsels {
				break
			}
			start := m * morselSize
			end := start + morselSize
			if end > n {
				end = n
			}
			off := len(w.pairs)
			w.pairs = b.probePairsMorsel(w.pairs, keys, start, end, kind, useBloom, &w.scratch)
			ln := len(w.pairs) - off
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
		total += len(arena.workers[i].pairs)
		stats.add(arena.workers[i].stats)
	}
	dst = ensureJoinProbePairsCap(dst, total)
	for m := range nMorsels {
		loc := arena.morselMap[m]
		if loc.length == 0 {
			continue
		}
		src := arena.workers[loc.worker].pairs[loc.start : loc.start+loc.length]
		dst = append(dst, src...)
	}
	if pooled {
		joinProbeArenaPool.Put(arena)
	}
	return dst, stats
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
	dst = dst[:0]
	n := len(keys)
	if n == 0 {
		return dst, joinProbeStats{}
	}
	if !b.active {
		if kind == joinProbeAnti {
			dst = ensureUint32Cap(dst, n)
			for i := range n {
				dst = append(dst, uint32(i))
			}
		}
		return dst, joinProbeStats{}
	}
	workers, morselSize := opts.normalize(n)
	useBloom := !opts.DisableBloom
	if workers == 1 {
		local, pooledScratch := arena.acquireScratch()
		dst = b.probeRowsMorsel(dst, keys, 0, n, kind, useBloom, local)
		stats := local.stats
		if pooledScratch {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	return b.probeRowsParallel(dst, keys, kind, useBloom, workers, morselSize, arena)
}

func (b *joinBuild) probeRowsParallel(
	dst []uint32,
	keys []scalar,
	kind joinProbeKind,
	useBloom bool,
	workers, morselSize int,
	arena *joinProbeArena,
) ([]uint32, joinProbeStats) {
	n := len(keys)
	pooled := false
	if arena == nil {
		arena = joinProbeArenaPool.Get()
		pooled = true
	}
	nMorsels := (n + morselSize - 1) / morselSize
	arena.prepare(workers, nMorsels)
	arena.nextMorsel.Store(0)
	runWorker := func(w *joinProbeWorker, id uint16) {
		for {
			m := int(arena.nextMorsel.Add(1) - 1)
			if m >= nMorsels {
				break
			}
			start := m * morselSize
			end := start + morselSize
			if end > n {
				end = n
			}
			off := len(w.rows)
			w.rows = b.probeRowsMorsel(w.rows, keys, start, end, kind, useBloom, &w.scratch)
			ln := len(w.rows) - off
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
		total += len(arena.workers[i].rows)
		stats.add(arena.workers[i].stats)
	}
	dst = ensureUint32Cap(dst, total)
	for m := range nMorsels {
		loc := arena.morselMap[m]
		if loc.length == 0 {
			continue
		}
		src := arena.workers[loc.worker].rows[loc.start : loc.start+loc.length]
		dst = append(dst, src...)
	}
	if pooled {
		joinProbeArenaPool.Put(arena)
	}
	return dst, stats
}

// probeInt64PairsBatch probes typed int64 keys against the immutable joinBuild b
// for INNER or LEFT join using SIMD Bloom pushdown, flat pointer-free int64
// entries, 4-way batched bucket lookup, and morsel parallelism.
// Warm single-worker calls with a reusable arena allocate 0 B/op, 0 allocs/op.
func (b *joinBuild) probeInt64PairsBatch(
	dst []joinProbePair,
	keys []int64,
	kind joinProbeKind,
	opts joinProbeOptions,
	arena *joinProbeArena,
) ([]joinProbePair, joinProbeStats) {
	dst = dst[:0]
	n := len(keys)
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
		local, pooledScratch := arena.acquireScratch()
		dst = b.probeInt64PairsMorsel(dst, keys, 0, n, kind, useBloom, local)
		stats := local.stats
		if pooledScratch {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	return b.probeInt64PairsParallel(dst, keys, kind, useBloom, workers, morselSize, arena)
}

func (b *joinBuild) probeInt64PairsParallel(
	dst []joinProbePair,
	keys []int64,
	kind joinProbeKind,
	useBloom bool,
	workers, morselSize int,
	arena *joinProbeArena,
) ([]joinProbePair, joinProbeStats) {
	n := len(keys)
	pooled := false
	if arena == nil {
		arena = joinProbeArenaPool.Get()
		pooled = true
	}
	nMorsels := (n + morselSize - 1) / morselSize
	arena.prepare(workers, nMorsels)
	arena.nextMorsel.Store(0)
	runWorker := func(w *joinProbeWorker, id uint16) {
		for {
			m := int(arena.nextMorsel.Add(1) - 1)
			if m >= nMorsels {
				break
			}
			start := m * morselSize
			end := start + morselSize
			if end > n {
				end = n
			}
			off := len(w.pairs)
			w.pairs = b.probeInt64PairsMorsel(w.pairs, keys, start, end, kind, useBloom, &w.scratch)
			ln := len(w.pairs) - off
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
		total += len(arena.workers[i].pairs)
		stats.add(arena.workers[i].stats)
	}
	dst = ensureJoinProbePairsCap(dst, total)
	for m := range nMorsels {
		loc := arena.morselMap[m]
		if loc.length == 0 {
			continue
		}
		src := arena.workers[loc.worker].pairs[loc.start : loc.start+loc.length]
		dst = append(dst, src...)
	}
	if pooled {
		joinProbeArenaPool.Put(arena)
	}
	return dst, stats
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
	dst = dst[:0]
	n := len(keys)
	if n == 0 {
		return dst, joinProbeStats{}
	}
	if !b.active {
		if kind == joinProbeAnti {
			dst = ensureUint32Cap(dst, n)
			for i := range n {
				dst = append(dst, uint32(i))
			}
		}
		return dst, joinProbeStats{}
	}
	workers, morselSize := opts.normalize(n)
	useBloom := !opts.DisableBloom
	if workers == 1 {
		local, pooledScratch := arena.acquireScratch()
		dst = b.probeInt64RowsMorsel(dst, keys, 0, n, kind, useBloom, local)
		stats := local.stats
		if pooledScratch {
			joinProbeScratchPool.Put(local)
		}
		return dst, stats
	}
	return b.probeInt64RowsParallel(dst, keys, kind, useBloom, workers, morselSize, arena)
}

func (b *joinBuild) probeInt64RowsParallel(
	dst []uint32,
	keys []int64,
	kind joinProbeKind,
	useBloom bool,
	workers, morselSize int,
	arena *joinProbeArena,
) ([]uint32, joinProbeStats) {
	n := len(keys)
	pooled := false
	if arena == nil {
		arena = joinProbeArenaPool.Get()
		pooled = true
	}
	nMorsels := (n + morselSize - 1) / morselSize
	arena.prepare(workers, nMorsels)
	arena.nextMorsel.Store(0)
	runWorker := func(w *joinProbeWorker, id uint16) {
		for {
			m := int(arena.nextMorsel.Add(1) - 1)
			if m >= nMorsels {
				break
			}
			start := m * morselSize
			end := start + morselSize
			if end > n {
				end = n
			}
			off := len(w.rows)
			w.rows = b.probeInt64RowsMorsel(w.rows, keys, start, end, kind, useBloom, &w.scratch)
			ln := len(w.rows) - off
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
		total += len(arena.workers[i].rows)
		stats.add(arena.workers[i].stats)
	}
	dst = ensureUint32Cap(dst, total)
	for m := range nMorsels {
		loc := arena.morselMap[m]
		if loc.length == 0 {
			continue
		}
		src := arena.workers[loc.worker].rows[loc.start : loc.start+loc.length]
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

func ensureJoinProbePairsCap(dst []joinProbePair, n int) []joinProbePair {
	if cap(dst) < n {
		return make([]joinProbePair, 0, n)
	}
	return dst[:0]
}

func ensureUint32Cap(dst []uint32, n int) []uint32 {
	if cap(dst) < n {
		return make([]uint32, 0, n)
	}
	return dst[:0]
}
