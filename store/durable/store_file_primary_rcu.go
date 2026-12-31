package durable

import (
	"math/rand/v2"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// primaryRCUEpochSlots is a power-of-two, cache-line-padded reader epoch table
// sized to eliminate overflow onto the snapshotGate/lease fallback under high
// core counts (16-64 concurrent readers).
const (
	primaryRCUEpochSlots        = 64
	primaryRCUEpochMask         = primaryRCUEpochSlots - 1
	primaryRCUEpochActive       = uint64(1) << 63
	primaryRCUEpochDivertClosed = uint32(1) << 31
)

type primaryRCUEpochSlot struct {
	word atomic.Uint64
	// Pad to a full 128-byte cache line (x86-64 64 B + Apple Silicon 128 B)
	// so adjacent active readers never bounce the same coherence line.
	_ [120]byte
}

// primaryRCUEpochs mirrors storeio.ReadEpochs' sequentially consistent
// claim/divert and publish/scan protocols with 64 cache-line-isolated slots so
// concurrent readers perform zero shared cache-line writes and never spill onto
// snapshotGate.RLock().
type primaryRCUEpochs struct {
	_      [128]byte
	slots  [primaryRCUEpochSlots]primaryRCUEpochSlot
	divert atomic.Uint32
	_      [124]byte
}

// primaryRCUEpoch is a single claimed slot. Its zero value is inert and Exit
// must be called on the goroutine that entered.
type primaryRCUEpoch struct {
	owner *primaryRCUEpochs
	index uint32
}

func primaryRCUSlotHint() uint32 {
	return rand.Uint32() & primaryRCUEpochMask
}

func (e *primaryRCUEpochs) Enter(generation uint64) (primaryRCUEpoch, bool) {
	if e == nil || generation == 0 || generation >= primaryRCUEpochActive ||
		e.divert.Load() != 0 {
		return primaryRCUEpoch{}, false
	}
	word := generation | primaryRCUEpochActive
	start := primaryRCUSlotHint()
	for probe := uint32(0); probe < primaryRCUEpochSlots; probe++ {
		index := (start + probe) & primaryRCUEpochMask
		if e.slots[index].word.CompareAndSwap(0, word) {
			return primaryRCUEpoch{owner: e, index: index}, true
		}
	}
	return primaryRCUEpoch{}, false
}

func (e *primaryRCUEpochs) Diverted() bool {
	return e != nil && e.divert.Load() != 0
}

func (r primaryRCUEpoch) Exit() {
	if r.owner == nil {
		return
	}
	r.owner.slots[r.index].word.Store(0)
}

func (e *primaryRCUEpochs) BeginWriterFence() {
	if e != nil {
		e.divert.Add(1)
	}
}

func (e *primaryRCUEpochs) EndWriterFence() {
	if e != nil {
		e.divert.Add(^uint32(0))
	}
}

func (e *primaryRCUEpochs) AnyActive() bool {
	if e == nil {
		return false
	}
	for index := range e.slots {
		if e.slots[index].word.Load() != 0 {
			return true
		}
	}
	return false
}

// A reusable reader claims this conservative floor before it can read
// the checkpoint generation. A real generation of one is equally safe.
const initialPublicationFloor = 1

// pinsPublication protects the record itself. Page reclamation still uses
// the minimum of all generations because a root also reaches older pages.
// The writer holds a fence. Late arrivals cannot dereference a displaced
// record and an early reader is either claiming or pinned to its physical cut.
func (e *primaryRCUEpochs) pinsPublication(generation uint64) bool {
	if e == nil {
		return false
	}
	for i := range e.slots {
		word := e.slots[i].word.Load()
		if word == primaryRCUEpochActive|initialPublicationFloor || word == primaryRCUEpochActive|generation {
			return true
		}
	}
	return false
}

func (e *primaryRCUEpochs) Minimum(current uint64) uint64 {
	minimum := current + 1
	if current == ^uint64(0) {
		minimum = current
	}
	if e == nil {
		return minimum
	}
	for index := range e.slots {
		word := e.slots[index].word.Load()
		if word != 0 {
			if generation := word &^ primaryRCUEpochActive; generation < minimum {
				minimum = generation
			}
		}
	}
	return minimum
}

func (e *primaryRCUEpochs) Stats(current uint64) storeio.ReadEpochStats {
	minimum := current + 1
	if current == ^uint64(0) {
		minimum = current
	}
	if e == nil {
		return storeio.ReadEpochStats{MinimumGeneration: minimum}
	}
	active := uint64(0)
	for index := range e.slots {
		word := e.slots[index].word.Load()
		if word != 0 {
			active++
			if generation := word &^ primaryRCUEpochActive; generation < minimum {
				minimum = generation
			}
		}
	}
	return storeio.ReadEpochStats{
		Active:            active,
		MinimumGeneration: minimum,
	}
}

func (e *primaryRCUEpochs) BeginClose() {
	if e != nil {
		e.divert.Or(primaryRCUEpochDivertClosed)
	}
}

func (e *primaryRCUEpochs) Close() error {
	if e == nil {
		return nil
	}
	e.BeginClose()
	if e.AnyActive() {
		return storeio.ErrLeasesActive
	}
	return nil
}

func (c *Table) anyActiveReadEpochs() bool {
	return c.readEpochs.AnyActive() || c.rcuEpochs.AnyActive()
}

// trySnapshotIntoRCU captures a consistent, already-materialized unindexed
// snapshot cut without taking c.writer or c.snapshotGate. Any raised reader
// fence, online index activity, pending parent/overlay write, or indexed table
// diverts to the locked path. It never reads mutable index catalog fields,
// relying instead on the packedLogicalCutDisabled, primaryExactReady and
// onlineIndexBuild atomics alongside rcuUnindexedSnapshotReady and the root's
// index count, so it is race-free with zero allocations.
func (c *Table) trySnapshotIntoRCU(dst *Snapshot) (bool, error) {
	if !c.rcuUnindexedSnapshotReady.Load() ||
		c.packedLogicalCutDisabled.Load() ||
		c.onlineIndexBuild.Load() ||
		c.primaryExactReady.Load() ||
		c.rcuEpochs.Diverted() ||
		c.primaryPendingParentsNonEmpty.Load() ||
		(c.overlay() != nil && c.overlay().hasPending()) {
		return false, nil
	}
	state, stateErr := c.readerFileState()
	if stateErr != nil || state == nil || c.reusableFileState(state) || state.root.IndexCount != 0 {
		return false, nil
	}
	router := c.primaryRouter.Load()
	if router != nil && router.Generation() != state.root.Generation {
		return false, nil
	}
	epoch, ok := c.rcuEpochs.Enter(state.retentionGeneration())
	if !ok {
		return false, nil
	}
	if c.rcuEpochs.Diverted() ||
		c.packedLogicalCutDisabled.Load() ||
		c.onlineIndexBuild.Load() ||
		c.primaryExactReady.Load() ||
		c.primaryPendingParentsNonEmpty.Load() ||
		(c.overlay() != nil && c.overlay().hasPending()) ||
		c.visibleState.Load() != state ||
		c.primaryRouter.Load() != router ||
		c.PersistenceError() != nil {
		epoch.Exit()
		return false, nil
	}
	lease, err := c.leases.Acquire(state.retentionGeneration())
	epoch.Exit()
	if err != nil {
		return true, publicReaderLeaseError(err)
	}
	dst.collection = c
	dst.state = state
	dst.primaryRouter = router
	dst.indexes = nil
	dst.indexNameIDs = nil
	dst.indexDefinitions = nil
	dst.epoch = nil
	dst.lease = lease
	return true, nil
}
