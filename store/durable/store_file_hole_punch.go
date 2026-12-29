package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/holepunch"
)

const (
	fileStoreHolePunchCandidateRuns   = holepunch.CandidateRuns
	fileStoreHolePunchSelectedCalls   = holepunch.SelectedCalls
	fileStoreHolePunchSelectedBytes   = holepunch.SelectedBytes
	fileStoreHolePunchCandidateWindow = holepunch.CandidateWindow
	fileStoreHolePunchOffsetSweepDone = holepunch.OffsetSweepDone
)

// rewindHolePunchReusable makes a newly added/coalesced physical range visible
// to the offset sweep without throwing away progress below the affected point.
func (c *Table) rewindHolePunchReusable(offset uint64) {
	if c == nil {
		return
	}
	c.holePunchScheduler.RewindReusable(offset)
}

func (c *Table) holePunchInBackoff() bool {
	return c != nil && c.holePunchScheduler.InBackoff()
}

// punchNewPhysicalGenerationLocked grants exactly one bounded scheduler pass
// to each newly authoritative physical generation.
func (c *Table) punchNewPhysicalGenerationLocked(generation uint64) error {
	if c == nil || c.holePunchDisabled || !c.holePunchScheduler.CanRun(generation) {
		return nil
	}
	authority, err := c.punchDurableFreeExtentsBatchLocked()
	if err == nil && !c.holePunchScheduler.InBackoff() {
		c.holePunchScheduler.RecordGeneration(authority)
	}
	return err
}

// punchDurableFreeExtentsLocked releases physical blocks for free extents only
// after the corresponding root is durable and the recovery journal has been
// recycled.
func (c *Table) punchDurableFreeExtentsLocked() error {
	_, err := c.punchDurableFreeExtentsBatchLocked()
	return err
}

func (c *Table) prepareHolePunchBatchLocked() (state *fileStoreState, current, fallback uint64, ready bool, err error) {
	if c == nil || c.file == nil || c.committer == nil || c.reclaimer == nil ||
		c.holePunchDisabled || c.holePunchScheduler.Disabled() || c.holePunchScheduler.InBackoff() ||
		c.syncDeferral.Deferred() ||
		(cap(c.freeImageScratch) == 0 && c.freeImageScratchCapacity == 0) {
		return nil, 0, 0, false, nil
	}
	if c.freeImageScratchInUse {
		return nil, 0, 0, false, fmt.Errorf(
			"%w: hole punch raced free-image planner",
			storeio.ErrFreeLogCorrupt,
		)
	}
	if len(c.reusable) == 0 && c.reclaimer.PendingCount() == 0 &&
		len(c.retirementAbsorbed) == 0 {
		return nil, 0, 0, false, nil
	}
	if cap(c.freeImageScratch) < fileStoreHolePunchCandidateWindow &&
		c.freeImageScratchCapacity > 0 {
		if err := c.ensureFreeScratchCapacityLocked(
			0, fileStoreHolePunchCandidateWindow,
		); err != nil {
			return nil, 0, 0, false, err
		}
	}

	c.snapshotGate.Lock()
	state = c.durableState.Load()
	if state == nil || state.root.Generation == 0 {
		c.snapshotGate.Unlock()
		return nil, 0, 0, false, nil
	}
	current = c.committer.DurableGeneration()
	fallback = c.effectiveRecoveryFloor(state.root.Generation)
	if current == 0 || fallback == 0 || state.root.Generation < current {
		c.snapshotGate.Unlock()
		return nil, 0, 0, false, nil
	}
	if c.journalEnabled() && c.journal.BaseGeneration() < current {
		c.snapshotGate.Unlock()
		return nil, 0, 0, false, nil
	}
	return state, current, fallback, true, nil
}

// punchDurableFreeExtentsBatchLocked does nothing while DeferSyncs is in
// effect. Neither fence it must follow has been issued then, and the load that
// deferred them reuses the freed extents it would punch, so the punch would
// only be paid for twice. The pass returns authority zero, so the first
// physical generation after ResumeSyncs runs it as usual.
func (c *Table) punchDurableFreeExtentsBatchLocked() (uint64, error) {
	state, current, fallback, ready, err := c.prepareHolePunchBatchLocked()
	if err != nil || !ready {
		return 0, err
	}
	c.holePunchScheduler.SetPunchFunc(c.holePunch)
	c.holePunchScheduler.SetCandidateFencedHook(c.holePunchCandidateFenced)

	c.beginReaderFence()
	readerFenceHeld := true
	defer func() {
		if readerFenceHeld {
			c.endReaderFence()
			c.snapshotGate.Unlock()
		}
	}()

	var batch holepunch.Batch
	c.holePunchScheduler.Discover(&batch, holepunch.BatchInput{
		File:               c.file,
		Scratch:            c.freeImageScratch[:0],
		PhysicalFileEnd:    state.fileEnd,
		LogicalFileEnd:     state.fileEnd,
		CurrentGeneration:  current,
		FallbackGeneration: fallback,
		Reusable:           c.reusable,
		Absorbed:           c.retirementAbsorbed,
		AppendPending:      c.reclaimer.AppendPunchableAfter,
	})
	defer func() {
		clear(batch.Ranges)
		c.freeImageScratch = c.freeImageScratch[:0]
	}()
	readerFenceHeld = false
	c.endReaderFence()
	c.snapshotGate.Unlock()

	if logical := c.state.Load(); logical != nil &&
		logical.root.Generation >= state.root.Generation {
		batch.LogicalFileEnd = max(batch.LogicalFileEnd, logical.fileEnd)
	}
	layout, err := storeio.MutableStoreLayout(state.root.PageSize)
	if err != nil {
		return current, err
	}
	if err := c.holePunchScheduler.Execute(c.file, &batch, layout.DataStart, uint64(state.root.PageSize)); err != nil {
		if errors.Is(err, holepunch.ErrCorruptExtent) {
			return current, fmt.Errorf("%w: %w", storeio.ErrFreeLogCorrupt, err)
		}
		return current, err
	}
	return current, nil
}

// punchFileStoreExtent performs at most one successful deallocation operation
// for one durable free identity.
func (c *Table) punchFileStoreExtent(extent storeio.FreeExtent) bool {
	if c == nil || c.holePunchDisabled {
		return false
	}
	c.holePunchScheduler.SetPunchFunc(c.holePunch)
	return c.holePunchScheduler.PunchExtent(c.file, extent)
}
