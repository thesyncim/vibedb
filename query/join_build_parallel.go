package query

import (
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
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
	workers    []joinProbeWorker
	morselMap  []joinProbeMorselLoc
	nextMorsel atomic.Uint64
	wg         sync.WaitGroup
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

var joinProbeArenaPool = memlife.NewPool(nil, (*joinProbeArena).resetForPool)

// Fixed-size arrays contain no pointers. acquireScratch resets the counters.
var joinProbeScratchPool = memlife.NewPool[joinProbeScratch](nil, nil)

func (a *joinProbeArena) resetForPool() bool {
	const maxBytes = 8 << 20
	total := readReuseStatementSliceBytes(a.workers) + readReuseStatementSliceBytes(a.morselMap)
	if total > maxBytes {
		return false
	}
	// A smaller run can leave larger workers in the unused tail.
	for i := range a.workers[:cap(a.workers)] {
		w := &a.workers[:cap(a.workers)][i]
		total += readReuseStatementSliceBytes(w.pairs) + readReuseStatementSliceBytes(w.rows) + readReuseStatementSliceBytes(w.spans)
		if total > maxBytes {
			return false
		}
		w.reset()
	}
	a.workers = a.workers[:0]
	a.morselMap = a.morselMap[:0]
	return true
}

func (arena *joinProbeArena) acquireScratch() (*joinProbeScratch, bool) {
	if arena != nil && cap(arena.workers) > 0 {
		if len(arena.workers) == 0 {
			arena.workers = arena.workers[:1]
		}
		sc := &arena.workers[0].scratch
		sc.stats = joinProbeStats{}
		return sc, false
	}
	sc := joinProbeScratchPool.Get()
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
