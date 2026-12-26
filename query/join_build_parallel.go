package query

import (
	"hash/maphash"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/store"
)

// joinProbeKind selects the join semantics evaluated by batched and
// morsel-driven parallel joinBuild probes.
type joinProbeKind uint8

const (
	joinProbeInner joinProbeKind = iota
	joinProbeLeft
	joinProbeSemi
	joinProbeAnti
)

// joinProbePair is a compact, pointer-free (noscan) match record produced by
// INNER and LEFT batch/parallel probes. Keeping it 12 bytes with zero Go
// pointers keeps large output slabs invisible to the GC mark phase.
type joinProbePair struct {
	probeIdx   uint32
	buildChunk uint32
	buildSlot  uint8
	unmatched  bool
}

func makeJoinProbePair(probeIdx uint32, row store.Location) joinProbePair {
	return joinProbePair{
		probeIdx:   probeIdx,
		buildChunk: row.Chunk,
		buildSlot:  row.Slot,
	}
}

func makeJoinProbeUnmatched(probeIdx uint32) joinProbePair {
	return joinProbePair{
		probeIdx:  probeIdx,
		unmatched: true,
	}
}

func (p joinProbePair) location() store.Location {
	return store.Location{Chunk: p.buildChunk, Slot: p.buildSlot}
}

// joinProbeOptions configures batched and morsel-parallel joinBuild probes.
type joinProbeOptions struct {
	// Workers caps goroutine fan-out. Values <= 1 run inline on the caller
	// goroutine with zero synchronization overhead.
	Workers int
	// MorselSize is the number of probe keys per work-stealing unit.
	// Zero uses joinProbeDefaultMorselSize.
	MorselSize int
	// ParallelMin is the minimum probe slice length before spawning workers.
	// Zero uses joinProbeDefaultParallelMin.
	ParallelMin int
	// DisableBloom bypasses the attached SIMD Bloom filter even when active.
	DisableBloom bool
}

const (
	joinProbeChunkSize          = 256
	joinProbeDefaultMorselSize  = 2048
	joinProbeDefaultParallelMin = 4096
	// When a sampled chunk admits >75% of keys through the Bloom filter, the
	// extra random Bloom lookup costs more than the few skipped hash-table
	// probes. Skip Bloom for the next joinProbeBloomRecheckEvery-1 chunks and
	// then re-sample so clustered data re-enables Bloom when selectivity drops.
	joinProbeBloomSkipPct      = 75
	joinProbeBloomRecheckEvery = 16
)

// joinProbeStats records per-run probe counters without shared atomics.
type joinProbeStats struct {
	Tested   uint64
	Admitted uint64
	Probed   uint64
	Matched  uint64
}

func (s *joinProbeStats) add(o joinProbeStats) {
	s.Tested += o.Tested
	s.Admitted += o.Admitted
	s.Probed += o.Probed
	s.Matched += o.Matched
}

// joinProbeScratch holds caller-owned, pointer-free (noscan) per-worker batch
// buffers for hashing and SIMD Bloom pre-filtering.
type joinProbeScratch struct {
	hashes      [joinProbeChunkSize]uint64
	nonNullIdx  [joinProbeChunkSize]uint32
	admittedIdx [joinProbeChunkSize]uint32
	stats       joinProbeStats
}

type joinProbeSpan struct {
	morsel uint32
	start  uint32
	length uint32
}

type joinProbeMorselLoc struct {
	worker uint16
	_      uint16
	start  uint32
	length uint32
}

// joinProbeWorker is padded to avoid false sharing across 128-byte cache
// lines on Apple Silicon and 64-byte lines on x86-64. All slices inside are
// pointer-free (noscan).
type joinProbeWorker struct {
	_       [64]byte
	scratch joinProbeScratch
	pairs   []joinProbePair
	rows    []uint32
	spans   []joinProbeSpan
	stats   joinProbeStats
	_       [64]byte
}

func (w *joinProbeWorker) reset() {
	w.pairs = w.pairs[:0]
	w.rows = w.rows[:0]
	w.spans = w.spans[:0]
	w.stats = joinProbeStats{}
	w.scratch.stats = joinProbeStats{}
}

// joinProbeArena holds reusable per-worker output slabs and morsel maps for
// morsel-driven parallel probes. Reusing an arena across executions avoids
// reallocating slabs and keeps steady-state GC scanning at zero.
type joinProbeArena struct {
	workers        []joinProbeWorker
	morselMap      []joinProbeMorselLoc
	hyperJoin      HyperJoinArena
	hyperBuildKeys []int64
	nextMorsel     atomic.Uint64
	wg             sync.WaitGroup
}

func (a *joinProbeArena) prepare(numWorkers, nMorsels int) {
	if cap(a.workers) < numWorkers {
		a.workers = make([]joinProbeWorker, numWorkers)
	} else {
		a.workers = a.workers[:numWorkers]
	}
	for i := range a.workers {
		a.workers[i].reset()
	}
	if cap(a.morselMap) < nMorsels {
		a.morselMap = make([]joinProbeMorselLoc, nMorsels)
	} else {
		a.morselMap = a.morselMap[:nMorsels]
	}
}

var joinProbeArenaPool = sync.Pool{
	New: func() any { return new(joinProbeArena) },
}

var joinProbeScratchPool = sync.Pool{
	New: func() any { return new(joinProbeScratch) },
}

func acquireJoinProbeScratch(arena *joinProbeArena) (*joinProbeScratch, bool) {
	if arena != nil && cap(arena.workers) > 0 {
		if len(arena.workers) == 0 {
			arena.workers = arena.workers[:1]
		}
		sc := &arena.workers[0].scratch
		sc.stats = joinProbeStats{}
		return sc, false
	}
	sc := joinProbeScratchPool.Get().(*joinProbeScratch)
	sc.stats = joinProbeStats{}
	return sc, true
}

func (o joinProbeOptions) normalize(n int) (workers, morselSize int) {
	morselSize = o.MorselSize
	if morselSize <= 0 {
		morselSize = joinProbeDefaultMorselSize
	}
	parallelMin := o.ParallelMin
	if parallelMin <= 0 {
		parallelMin = joinProbeDefaultParallelMin
	}
	if o.Workers <= 1 || n < parallelMin {
		return 1, morselSize
	}
	nMorsels := (n + morselSize - 1) / morselSize
	workers = o.Workers
	if workers > nMorsels {
		workers = nMorsels
	}
	if workers > 65535 {
		workers = 65535
	}
	return workers, morselSize
}

// appendMatchesHash appends all matching build rows for cell using a
// precomputed canonical hash h, preserving ascending store.Location order.
func (b *joinBuild) appendMatchesPairHash(dst []joinProbePair, probeIdx uint32, cell scalar, h uint64) ([]joinProbePair, int) {
	found := 0
	if b.allInt64 && cell.kind == kindNumber && cell.isInt {
		want := cell.ival
		entries := b.int64Entries
		for i := b.buckets[uint32(h)&b.mask]; i != joinBuildEmpty; {
			ent := entries[i]
			if ent.key == want {
				dst = append(dst, makeJoinProbePair(probeIdx, b.rows[i]))
				found++
			}
			i = ent.next
		}
		return dst, found
	}
	for i := b.buckets[uint32(h)&b.mask]; i != joinBuildEmpty; i = b.next[i] {
		v := &b.values[i]
		matched := false
		if v.kind == cell.kind {
			switch v.kind {
			case kindNumber:
				if v.isInt && cell.isInt {
					matched = v.ival == cell.ival
				} else {
					matched = compareScalar(*v, cell) == 0
				}
			case kindString:
				matched = v.sval == cell.sval
			case kindBool:
				matched = v.bval == cell.bval
			default:
				matched = compareScalar(*v, cell) == 0
			}
		} else {
			matched = compareScalar(*v, cell) == 0
		}
		if matched {
			dst = append(dst, makeJoinProbePair(probeIdx, b.rows[i]))
			found++
		}
	}
	return dst, found
}

// hasHash reports whether cell has any matching build row using a precomputed
// canonical hash h.
func (b *joinBuild) hasHash(cell scalar, h uint64) bool {
	if b.allInt64 && cell.kind == kindNumber && cell.isInt {
		want := cell.ival
		entries := b.int64Entries
		for i := b.buckets[uint32(h)&b.mask]; i != joinBuildEmpty; {
			ent := entries[i]
			if ent.key == want {
				return true
			}
			i = ent.next
		}
		return false
	}
	for i := b.buckets[uint32(h)&b.mask]; i != joinBuildEmpty; i = b.next[i] {
		v := &b.values[i]
		if v.kind == cell.kind {
			switch v.kind {
			case kindNumber:
				if v.isInt && cell.isInt {
					if v.ival == cell.ival {
						return true
					}
					continue
				}
			case kindString:
				if v.sval == cell.sval {
					return true
				}
				continue
			case kindBool:
				if v.bval == cell.bval {
					return true
				}
				continue
			}
		}
		if compareScalar(*v, cell) == 0 {
			return true
		}
	}
	return false
}

func (b *joinBuild) appendMatchesInt64PairHash(dst []joinProbePair, probeIdx uint32, want int64, h uint64) ([]joinProbePair, int) {
	found := 0
	if b.allInt64 {
		entries := b.int64Entries
		for i := b.buckets[uint32(h)&b.mask]; i != joinBuildEmpty; {
			ent := entries[i]
			if ent.key == want {
				dst = append(dst, makeJoinProbePair(probeIdx, b.rows[i]))
				found++
			}
			i = ent.next
		}
		return dst, found
	}
	cell := scalar{kind: kindNumber, isInt: true, ival: want}
	return b.appendMatchesPairHash(dst, probeIdx, cell, h)
}

func (b *joinBuild) hasInt64Hash(want int64, h uint64) bool {
	if b.allInt64 {
		entries := b.int64Entries
		for i := b.buckets[uint32(h)&b.mask]; i != joinBuildEmpty; {
			ent := entries[i]
			if ent.key == want {
				return true
			}
			i = ent.next
		}
		return false
	}
	return b.hasHash(scalar{kind: kindNumber, isInt: true, ival: want}, h)
}

func (b *joinBuild) canonicalHash(cell scalar) uint64 {
	if b.allInt64 && cell.kind == kindNumber && cell.isInt {
		return hashExactJoinInt64(b.seed, cell.ival)
	}
	return hashJoinValue(b.seed, cell)
}

// probePairsMorsel evaluates [start, end) of keys for INNER or LEFT join using
// SIMD Bloom pre-filter pushdown and appends deterministic pairs into dst.
func (b *joinBuild) probePairsMorsel(
	dst []joinProbePair,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []joinProbePair {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	for base := start; base < end; base += joinProbeChunkSize {
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		nn := 0
		for j := 0; j < chunkLen; j++ {
			cell := keys[base+j]
			if cell.kind == kindNull {
				continue
			}
			sc.hashes[nn] = b.canonicalHash(cell)
			sc.nonNullIdx[nn] = uint32(j)
			nn++
		}
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:nn], sc.admittedIdx[:nn], &pr)
			if nn >= 64 && len(admitted)*100 > nn*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < nn; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:nn]
			pr.tested += uint64(nn)
			pr.admitted += uint64(nn)
		}
		if kind == joinProbeInner {
			for _, ai := range admitted {
				localIdx := sc.nonNullIdx[ai]
				probeIdx := uint32(base) + localIdx
				h := sc.hashes[ai]
				var found int
				dst, found = b.appendMatchesPairHash(dst, probeIdx, keys[probeIdx], h)
				sc.stats.Probed++
				sc.stats.Matched += uint64(found)
			}
			continue
		}
		// LEFT outer join: two-pointer merge over [0, chunkLen) and strictly
		// ascending admitted indices preserves exact probeIdx order while
		// touching the hash table only for Bloom-admitted non-null keys.
		cursor := 0
		for j := 0; j < chunkLen; j++ {
			probeIdx := uint32(base + j)
			if cursor < len(admitted) {
				ai := admitted[cursor]
				if sc.nonNullIdx[ai] == uint32(j) {
					cursor++
					var found int
					dst, found = b.appendMatchesPairHash(dst, probeIdx, keys[probeIdx], sc.hashes[ai])
					sc.stats.Probed++
					if found > 0 {
						sc.stats.Matched += uint64(found)
						continue
					}
				}
			}
			dst = append(dst, makeJoinProbeUnmatched(probeIdx))
		}
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

// probeRowsMorsel evaluates [start, end) of keys for SEMI or ANTI join using
// SIMD Bloom pre-filter pushdown and appends deterministic probe indices into dst.
func (b *joinBuild) probeRowsMorsel(
	dst []uint32,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	for base := start; base < end; base += joinProbeChunkSize {
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		nn := 0
		for j := 0; j < chunkLen; j++ {
			cell := keys[base+j]
			if cell.kind == kindNull {
				continue
			}
			sc.hashes[nn] = b.canonicalHash(cell)
			sc.nonNullIdx[nn] = uint32(j)
			nn++
		}
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:nn], sc.admittedIdx[:nn], &pr)
			if nn >= 64 && len(admitted)*100 > nn*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < nn; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:nn]
			pr.tested += uint64(nn)
			pr.admitted += uint64(nn)
		}
		if kind == joinProbeSemi {
			for _, ai := range admitted {
				localIdx := sc.nonNullIdx[ai]
				probeIdx := uint32(base) + localIdx
				sc.stats.Probed++
				if b.hasHash(keys[probeIdx], sc.hashes[ai]) {
					dst = append(dst, probeIdx)
					sc.stats.Matched++
				}
			}
			continue
		}
		// ANTI join: 32-byte stack bitset tracks matched probe rows in the chunk.
		var matched [4]uint64
		for _, ai := range admitted {
			localIdx := sc.nonNullIdx[ai]
			probeIdx := uint32(base) + localIdx
			sc.stats.Probed++
			if b.hasHash(keys[probeIdx], sc.hashes[ai]) {
				matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
				sc.stats.Matched++
			}
		}
		for j := 0; j < chunkLen; j++ {
			if matched[j>>6]&(uint64(1)<<(j&63)) == 0 {
				dst = append(dst, uint32(base+j))
			}
		}
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

// probeInt64PairsMorsel evaluates [start, end) of typed int64 keys for INNER or
// LEFT join with zero scalar decoding overhead.
func (b *joinBuild) probeInt64PairsMorsel(
	dst []joinProbePair,
	keys []int64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []joinProbePair {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:chunkLen], sc.admittedIdx[:chunkLen], &pr)
			if chunkLen >= 64 && len(admitted)*100 > chunkLen*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < chunkLen; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:chunkLen]
			pr.tested += uint64(chunkLen)
			pr.admitted += uint64(chunkLen)
		}
		if kind == joinProbeInner {
			if b.allInt64 {
				buckets := b.buckets
				entries := b.int64Entries
				rows := b.rows
				mask := b.mask
				packed := b.packedLocs
				nAdm := len(admitted)
				ai := 0
				if packed {
					// 4-way batched bucket lookup with inline packed Location
					// avoids touching b.rows completely on every match.
					for ; ai+4 <= nAdm; ai += 4 {
						li0, li1, li2, li3 := admitted[ai], admitted[ai+1], admitted[ai+2], admitted[ai+3]
						i0 := buckets[uint32(sc.hashes[li0])&mask]
						i1 := buckets[uint32(sc.hashes[li1])&mask]
						i2 := buckets[uint32(sc.hashes[li2])&mask]
						i3 := buckets[uint32(sc.hashes[li3])&mask]
						p0, p1, p2, p3 := uint32(base)+li0, uint32(base)+li1, uint32(base)+li2, uint32(base)+li3
						k0, k1, k2, k3 := keys[p0], keys[p1], keys[p2], keys[p3]
						var found int
						for i := i0; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k0 {
								dst = append(dst, joinProbePair{probeIdx: p0, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						for i := i1; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k1 {
								dst = append(dst, joinProbePair{probeIdx: p1, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						for i := i2; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k2 {
								dst = append(dst, joinProbePair{probeIdx: p2, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						for i := i3; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == k3 {
								dst = append(dst, joinProbePair{probeIdx: p3, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						sc.stats.Probed += 4
						sc.stats.Matched += uint64(found)
					}
					for ; ai < nAdm; ai++ {
						localIdx := admitted[ai]
						probeIdx := uint32(base) + localIdx
						want := keys[probeIdx]
						var found int
						for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
							ent := entries[i]
							if ent.key == want {
								dst = append(dst, joinProbePair{probeIdx: probeIdx, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
								found++
							}
							i = ent.next
						}
						sc.stats.Probed++
						sc.stats.Matched += uint64(found)
					}
					continue
				}
				// Fallback when any row Chunk >= 1<<24.
				for ; ai < nAdm; ai++ {
					localIdx := admitted[ai]
					probeIdx := uint32(base) + localIdx
					want := keys[probeIdx]
					var found int
					for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
						ent := entries[i]
						if ent.key == want {
							dst = append(dst, makeJoinProbePair(probeIdx, rows[i]))
							found++
						}
						i = ent.next
					}
					sc.stats.Probed++
					sc.stats.Matched += uint64(found)
				}
				continue
			}
			for _, localIdx := range admitted {
				probeIdx := uint32(base) + localIdx
				var found int
				dst, found = b.appendMatchesInt64PairHash(dst, probeIdx, keys[probeIdx], sc.hashes[localIdx])
				sc.stats.Probed++
				sc.stats.Matched += uint64(found)
			}
			continue
		}
		cursor := 0
		for j := 0; j < chunkLen; j++ {
			probeIdx := uint32(base + j)
			if cursor < len(admitted) && admitted[cursor] == uint32(j) {
				cursor++
				var found int
				dst, found = b.appendMatchesInt64PairHash(dst, probeIdx, keys[probeIdx], sc.hashes[j])
				sc.stats.Probed++
				if found > 0 {
					sc.stats.Matched += uint64(found)
					continue
				}
			}
			dst = append(dst, makeJoinProbeUnmatched(probeIdx))
		}
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

// probeInt64RowsMorsel evaluates [start, end) of typed int64 keys for SEMI or
// ANTI join with zero scalar decoding overhead.
func (b *joinBuild) probeInt64RowsMorsel(
	dst []uint32,
	keys []int64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	bloomOn := useBloom && b.bloom.active
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		hi := base + joinProbeChunkSize
		if hi > end {
			hi = end
		}
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		var admitted []uint32
		if bloomOn && bloomSkipLeft == 0 {
			admitted = b.bloom.selectAdmitted(sc.hashes[:chunkLen], sc.admittedIdx[:chunkLen], &pr)
			if chunkLen >= 64 && len(admitted)*100 > chunkLen*joinProbeBloomSkipPct {
				bloomSkipLeft = joinProbeBloomRecheckEvery - 1
			}
		} else {
			if bloomSkipLeft > 0 {
				bloomSkipLeft--
			}
			for j := 0; j < chunkLen; j++ {
				sc.admittedIdx[j] = uint32(j)
			}
			admitted = sc.admittedIdx[:chunkLen]
			pr.tested += uint64(chunkLen)
			pr.admitted += uint64(chunkLen)
		}
		if kind == joinProbeSemi {
			if b.allInt64 {
				buckets := b.buckets
				entries := b.int64Entries
				mask := b.mask
				for _, localIdx := range admitted {
					probeIdx := uint32(base) + localIdx
					want := keys[probeIdx]
					sc.stats.Probed++
					for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
						ent := entries[i]
						if ent.key == want {
							dst = append(dst, probeIdx)
							sc.stats.Matched++
							break
						}
						i = ent.next
					}
				}
				continue
			}
			for _, localIdx := range admitted {
				probeIdx := uint32(base) + localIdx
				sc.stats.Probed++
				if b.hasInt64Hash(keys[probeIdx], sc.hashes[localIdx]) {
					dst = append(dst, probeIdx)
					sc.stats.Matched++
				}
			}
			continue
		}
		var matched [4]uint64
		for _, localIdx := range admitted {
			probeIdx := uint32(base) + localIdx
			sc.stats.Probed++
			if b.hasInt64Hash(keys[probeIdx], sc.hashes[localIdx]) {
				matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
				sc.stats.Matched++
			}
		}
		for j := 0; j < chunkLen; j++ {
			if matched[j>>6]&(uint64(1)<<(j&63)) == 0 {
				dst = append(dst, uint32(base+j))
			}
		}
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func hashInt64Chunk(seed maphash.Seed, keys []int64, hashes []uint64) {
	for i, k := range keys {
		hashes[i] = hashExactJoinInt64(seed, k)
	}
}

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
		local, pooledScratch := acquireJoinProbeScratch(arena)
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
		arena = joinProbeArenaPool.Get().(*joinProbeArena)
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
		local, pooledScratch := acquireJoinProbeScratch(arena)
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
		arena = joinProbeArenaPool.Get().(*joinProbeArena)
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

// probeInt64PairsHyper executes a high-cardinality all-int64 INNER equi-join
// via HyperExecJoin (8-way SWAR tag-filtered directory, automatic L1/L2 radix
// partitioning, morsel parallelism, late-materialized []uint32 output).
// Pairs are emitted in deterministic ascending radix-partition order.
// Warm single-worker calls with a reusable arena allocate 0 B/op, 0 allocs/op.
func (b *joinBuild) probeInt64PairsHyper(
	dst []joinProbePair,
	keys []int64,
	opts joinProbeOptions,
	arena *joinProbeArena,
) ([]joinProbePair, joinProbeStats, bool) {
	if !b.active || !b.allInt64 || len(b.values) == 0 || len(keys) == 0 {
		return dst[:0], joinProbeStats{}, false
	}
	pooled := false
	if arena == nil {
		arena = joinProbeArenaPool.Get().(*joinProbeArena)
		pooled = true
	}
	buildN := len(b.values)
	bKeys := b.int64Keys
	if len(bKeys) != buildN {
		if cap(arena.hyperBuildKeys) < buildN {
			arena.hyperBuildKeys = make([]int64, buildN)
		} else {
			arena.hyperBuildKeys = arena.hyperBuildKeys[:buildN]
		}
		bKeys = arena.hyperBuildKeys
		for i := range buildN {
			bKeys[i] = b.values[i].ival
		}
	}
	workers := opts.Workers
	if workers <= 0 {
		workers = 1
	}
	res, err := HyperExecJoin(&arena.hyperJoin, bKeys, nil, keys, nil, HyperConfig{Workers: workers})
	if err != nil {
		if pooled {
			joinProbeArenaPool.Put(arena)
		}
		return dst[:0], joinProbeStats{}, false
	}
	m := len(res.Left)
	if cap(dst) < m {
		dst = make([]joinProbePair, m)
	} else {
		dst = dst[:m]
	}
	rows := b.rows
	left := res.Left
	right := res.Right
	for i := range m {
		dst[i] = makeJoinProbePair(right[i], rows[left[i]])
	}
	stats := joinProbeStats{
		Tested:   uint64(len(keys)),
		Admitted: uint64(len(keys)),
		Probed:   uint64(len(keys)),
		Matched:  uint64(m),
	}
	if pooled {
		joinProbeArenaPool.Put(arena)
	}
	return dst, stats, true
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
		local, pooledScratch := acquireJoinProbeScratch(arena)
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
		arena = joinProbeArenaPool.Get().(*joinProbeArena)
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
		local, pooledScratch := acquireJoinProbeScratch(arena)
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
		arena = joinProbeArenaPool.Get().(*joinProbeArena)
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
