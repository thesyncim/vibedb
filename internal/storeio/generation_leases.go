package storeio

import (
	"errors"
	"fmt"
	"sync/atomic"
	"unsafe"
)

var (
	// ErrLeaseCapacity applies bounded backpressure when every configured
	// snapshot-generation lease is active.
	ErrLeaseCapacity = errors.New("vibedb: Store snapshot lease capacity exhausted")
	// ErrGenerationLeasesClosed reports acquisition after shutdown starts.
	ErrGenerationLeasesClosed = errors.New("vibedb: Store snapshot leases are closed")
	// ErrLeasesActive reports an attempted close while readers still protect
	// generations and their physical extents.
	ErrLeasesActive = errors.New("vibedb: Store snapshot leases are still active")
	// ErrRetiredExtentCapacity reports that reclamation metadata reached its
	// configured bound before readers or recovery roots released old extents.
	ErrRetiredExtentCapacity = errors.New("vibedb: Store retired extent capacity exhausted")
)

// GenerationLeaseOptions fixes snapshot tracking memory at construction.
type GenerationLeaseOptions struct {
	// MaxLeases is the maximum number of concurrently retained snapshots.
	MaxLeases int
}

func (o GenerationLeaseOptions) normalized() (GenerationLeaseOptions, error) {
	if o.MaxLeases == 0 {
		o.MaxLeases = 1024
	}
	if o.MaxLeases < 1 || o.MaxLeases > 1<<20 {
		return GenerationLeaseOptions{}, fmt.Errorf("%w: maximum leases %d", ErrInvalidWrite, o.MaxLeases)
	}
	return o, nil
}

// A slot owns its reuse counter. The bottom two bits move from free
// to reserved to published, then back to free in the next cycle. Keeping
// the generation separate leaves all 64 bits available to readers.
const (
	leasePhaseMask = 3
	leaseReserved  = 1
	leasePublished = 2
)

type generationLeaseSlot struct {
	token      atomic.Uint64
	generation atomic.Uint64
	// Pad to a full 128-byte cache line (x86-64 64 B + Apple Silicon 128 B)
	// so adjacent active readers never bounce the same coherence line.
	_ [112]byte
}

var _ [128]byte = [unsafe.Sizeof(generationLeaseSlot{})]byte{}

// A reservation already blocks reclamation. Until its owner publishes
// the generation, zero is the conservative floor.
func (s *generationLeaseSlot) load() (uint64, bool) {
	switch s.token.Load() & leasePhaseMask {
	case 0:
		return 0, false
	case leasePublished:
		return s.generation.Load(), true
	default:
		return 0, true
	}
}

// GenerationLeaseStats is an O(configured lease slots) accounting snapshot.
type GenerationLeaseStats struct {
	Capacity          uint64
	Active            uint64
	MinimumGeneration uint64
}

type generationLeaseState uint8

const (
	leasesOpen generationLeaseState = iota
	leasesClosing
	leasesClosed
)

const (
	leaseBlockShift = 5
	leaseBlockSize  = 1 << leaseBlockShift // 32 slots = 4 KiB
	leaseBlockMask  = leaseBlockSize - 1
)

type generationLeaseBlock [leaseBlockSize]generationLeaseSlot

// GenerationLeases owns a fixed-capacity snapshot table backed by lazily
// allocated 4 KiB blocks so small/low-concurrency servers pay 4 KiB instead of
// 128 KiB per table. Explicit leases make page lifetime independent of Go GC
// timing and let copy-on-write reclamation prove that no reader can still
// dereference a retired extent.
type GenerationLeases struct {
	capacity    uint32
	blocks      []atomic.Pointer[generationLeaseBlock]
	_           [96]byte
	allocBlocks atomic.Uint32
	_           [124]byte
	state       atomic.Uint32
	_           [124]byte
	scanned     atomic.Uint32
	_           [124]byte
}

// NewGenerationLeases creates a bounded lease table, reserving only the first
// block upfront and allocating additional 4 KiB blocks on demand.
func NewGenerationLeases(options GenerationLeaseOptions) (*GenerationLeases, error) {
	normalized, err := options.normalized()
	if err != nil {
		return nil, err
	}
	numBlocks := (normalized.MaxLeases + leaseBlockSize - 1) >> leaseBlockShift
	l := &GenerationLeases{
		capacity: uint32(normalized.MaxLeases),
		blocks:   make([]atomic.Pointer[generationLeaseBlock], numBlocks),
	}
	l.blocks[0].Store(new(generationLeaseBlock))
	l.allocBlocks.Store(1)
	return l, nil
}

func (l *GenerationLeases) slotAt(index uint32) *generationLeaseSlot {
	bi := index >> leaseBlockShift
	b := l.blocks[bi].Load()
	if b == nil {
		nb := new(generationLeaseBlock)
		if l.blocks[bi].CompareAndSwap(nil, nb) {
			b = nb
		} else {
			b = l.blocks[bi].Load()
		}
		for cur := l.allocBlocks.Load(); bi+1 > cur; cur = l.allocBlocks.Load() {
			if l.allocBlocks.CompareAndSwap(cur, bi+1) {
				break
			}
		}
	}
	return &b[index&leaseBlockMask]
}

func (l *GenerationLeases) residentSlotAt(index uint32) *generationLeaseSlot {
	b := l.blocks[index>>leaseBlockShift].Load()
	if b == nil {
		return nil
	}
	return &b[index&leaseBlockMask]
}

// GenerationLease is a single-owner snapshot token. Do not copy it after
// first use. Release is idempotent for one value.
type GenerationLease struct {
	owner *GenerationLeases
	index uint32
	token uint64
}

// Release stops protecting the generation.
func (l *GenerationLease) Release() {
	if l == nil || l.owner == nil {
		return
	}
	// Only this exact published token can advance the slot to free.
	if slot := l.owner.residentSlotAt(l.index); slot != nil {
		slot.token.CompareAndSwap(l.token, (l.token|leasePhaseMask)+1)
	}
	*l = GenerationLease{}
}

// Include a slot in every subsequent scan BEFORE reserving it. The bound
// never shrinks, so release and reuse need no additional synchronization.
// As with a full scan, reclamation still requires an admission fence.
func (l *GenerationLeases) includeSlot(index uint32) {
	for n := l.scanned.Load(); index >= n; n = l.scanned.Load() {
		if l.scanned.CompareAndSwap(n, index+1) {
			return
		}
	}
}

func (l *GenerationLeases) scanLimit() uint32 {
	return l.scanned.Load()
}

// Acquire protects generation until the returned lease is released.
func (l *GenerationLeases) Acquire(generation uint64) (GenerationLease, error) {
	if l == nil || generationLeaseState(l.state.Load()) != leasesOpen {
		return GenerationLease{}, ErrGenerationLeasesClosed
	}
	total := l.capacity
	for {
		curBlocks := l.allocBlocks.Load()
		curCap := curBlocks << leaseBlockShift
		if curCap > total {
			curCap = total
		}
		index := epochSlotHint() % curCap
		for probe := uint32(0); probe < curCap; probe++ {
			if probe != 0 {
				index++
				if index == curCap {
					index = 0
				}
			}
			l.includeSlot(index)
			slot := l.slotAt(index)
			free := slot.token.Load()
			if free&leasePhaseMask != 0 || !slot.token.CompareAndSwap(free, free+leaseReserved) {
				continue
			}
			if generationLeaseState(l.state.Load()) != leasesOpen {
				slot.token.Store(free)
				return GenerationLease{}, ErrGenerationLeasesClosed
			}
			token := free + leasePublished
			slot.generation.Store(generation)
			slot.token.Store(token)
			return GenerationLease{owner: l, index: index, token: token}, nil
		}
		if curCap >= total {
			return GenerationLease{}, ErrLeaseCapacity
		}
		// All currently allocated blocks are full; bring the next block online.
		nextIndex := curCap
		_ = l.slotAt(nextIndex)
		l.includeSlot(nextIndex)
	}
}

// Minimum returns the oldest active generation. If no reader is active it
// returns successor, denoting that every generation through current is free of
// reader references.
func (l *GenerationLeases) Minimum(current uint64) uint64 {
	if l == nil {
		return generationSuccessor(current)
	}
	minimum := generationSuccessor(current)
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		slot := l.residentSlotAt(i)
		if slot == nil {
			continue
		}
		if gen, active := slot.load(); active && gen < minimum {
			minimum = gen
		}
	}
	return minimum
}

// Pins reports whether a lease can still refer to this exact generation.
// An unpublished reservation protects every generation. The caller must
// prevent new admissions until reuse completes. This check is for records
// owned by one generation, never for pages shared across generations.
func (l *GenerationLeases) Pins(generation uint64) bool {
	if l == nil {
		return false
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		slot := l.residentSlotAt(i)
		if slot == nil {
			continue
		}
		if gen, active := slot.load(); active && (gen == 0 || gen == generation) {
			return true
		}
	}
	return false
}

// AnyActive reports whether any generation lease is currently held. The
// scan can race with admission and release. A caller using a false result
// as a storage-retirement proof must separately prevent a new Acquire until
// the corresponding root publication is complete.
func (l *GenerationLeases) AnyActive() bool {
	if l == nil {
		return false
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		slot := l.residentSlotAt(i)
		if slot == nil {
			continue
		}
		if slot.token.Load()&leasePhaseMask != 0 {
			return true
		}
	}
	return false
}

// AnyAtOrAfter reports whether a reader could hold objects created at
// generation or later. A reservation without a generation blocks reuse.
// As with Pins, a negative result needs an admission fence through reuse.
func (l *GenerationLeases) AnyAtOrAfter(generation uint64) bool {
	if l == nil {
		return false
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		slot := l.residentSlotAt(i)
		if slot == nil {
			continue
		}
		if gen, active := slot.load(); active && (gen == 0 || gen >= generation) {
			return true
		}
	}
	return false
}

// Stats returns bounded lease usage and the current reclamation floor.
func (l *GenerationLeases) Stats(current uint64) GenerationLeaseStats {
	if l == nil {
		return GenerationLeaseStats{MinimumGeneration: generationSuccessor(current)}
	}
	stats := GenerationLeaseStats{
		Capacity:          uint64(l.capacity),
		MinimumGeneration: generationSuccessor(current),
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		slot := l.residentSlotAt(i)
		if slot == nil {
			continue
		}
		if gen, active := slot.load(); active {
			stats.Active++
			stats.MinimumGeneration = min(stats.MinimumGeneration, gen)
		}
	}
	return stats
}

// BeginClose rejects new leases while retaining existing ones. It is separate
// from Close so table shutdown can establish reader admission before it
// performs persistence work, then test quiescence at final teardown.
func (l *GenerationLeases) BeginClose() {
	if l == nil {
		return
	}
	l.state.CompareAndSwap(uint32(leasesOpen), uint32(leasesClosing))
}

// Closing reports whether BeginClose has rejected future acquisitions.
func (l *GenerationLeases) Closing() bool {
	if l == nil {
		return true
	}
	return generationLeaseState(l.state.Load()) != leasesOpen
}

// Close prevents new leases. It returns ErrLeasesActive until every existing
// lease is released, then becomes idempotent.
func (l *GenerationLeases) Close() error {
	if l == nil {
		return nil
	}
	if generationLeaseState(l.state.Load()) == leasesClosed {
		return nil
	}
	l.state.CompareAndSwap(uint32(leasesOpen), uint32(leasesClosing))
	if l.AnyActive() {
		return ErrLeasesActive
	}
	l.state.Store(uint32(leasesClosed))
	return nil
}

func generationSuccessor(generation uint64) uint64 {
	if generation == ^uint64(0) {
		return generation
	}
	return generation + 1
}
