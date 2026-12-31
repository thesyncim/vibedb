package durable

import (
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/pageio"
)

const (
	// tailReclaimMinFileBytes avoids extra metadata-only root advances for
	// tiny stores where the normal two-generation COW footprint of the 64 KiB
	// primary root and routing path already accounts for ~200-256 KiB.
	tailReclaimMinFileBytes = 512 << 10
	// tailReclaimMinBytes avoids extra metadata-only root advances for tiny
	// files or trivial churn.
	tailReclaimMinBytes = 64 << 10
	// tailRelocateMinFreeBytes requires meaningful free space before
	// relocating high-offset live leaves into low-offset holes.
	tailRelocateMinFreeBytes = 128 << 10
	// tailRelocateQuarterMinFreeBytes requires at least 256 KiB of reusable
	// space before opportunistic tail relocation triggers in the 25%-50% waste
	// band, keeping normal 2-generation COW turnover on small (~512-768 KiB)
	// overwrite-churn files from thrashing leaf relocations.
	tailRelocateQuarterMinFreeBytes = 256 << 10
	// tailRelocateMaxLeavesBase bounds opportunistic tail relocation in the
	// 25%-50% waste band; tailRelocateMaxLeavesMid caps the top of that band;
	// tailRelocateMaxLeavesHigh scales inline relocation up to 16 leaves/flush
	// when waste >= 50%. Below 10% (and below tailRelocateThresholdMet) zero
	// extra relocation work is performed.
	tailRelocateMaxLeavesBase = 4
	tailRelocateMaxLeavesMid  = 8
	tailRelocateMaxLeavesHigh = 16
	// tailOverflowScanMaxLeaves bounds how many resident leaves are inspected
	// when searching for high-offset PageOverflow chains pinning the file tail.
	tailOverflowScanMaxLeaves     = 16
	tailOverflowScanMaxLeavesHigh = 64
	// tailRelocateMaxOverflowPages bounds how many PageOverflow extents one
	// tail-relocation transaction may copy into low-offset holes.
	tailRelocateMaxOverflowPages     = 32
	tailRelocateMaxOverflowPagesHigh = 128
	// tailReclaimMaxRootAdvances bounds metadata-only root advances performed
	// at one checkpoint boundary: enough to lift pending retirements after
	// relocation, fold any high-offset free-log pages, trim the coalesced tail
	// extent, and advance the alternate superblock slot so ftruncate is
	// power-safe in a single Flush.
	tailReclaimMaxRootAdvances = 8
	// tailReclaimHighWasteRounds bounds additional inline relocate+trim passes
	// inside one Flush when waste remains >= 50%. Healthy tables (< 50% waste)
	// never enter the extra rounds.
	tailReclaimHighWasteRounds = 6
)

func (c *Table) canTrimTailFreeExtent(
	tx *storeio.WriteTransaction, state *fileStoreState, foldLimit int,
) bool {
	if c == nil || tx == nil || state == nil ||
		c.options.PhysicalCapacityBytes != 0 ||
		c.options.MaterializationDamageGranule != 0 ||
		!c.exactRootTailReclaimEnabled() ||
		c.freeNonResident != 0 ||
		state.root.MigrationManifestOffset != 0 ||
		len(c.reusable) == 0 {
		return false
	}
	limit := c.freeFoldPageLimitFor(foldLimit)
	// Bound worst-case dirty segments after this commit's retirements and the
	// tail-trim edit, and ensure tx has page headroom for the forced fold so
	// trimming never fails a user commit with ErrTooManyPages.
	estSegments := max(
		len(c.freeSegments)+2,
		freeLogPageCount(
			len(c.reusable)+int(c.reclaimer.PendingCount())+len(c.retireScratch)+
				len(c.freeIndexPages)+len(c.freeDeltaPages)+len(c.freeSegments),
			c.freeImagePerPage,
		),
	)
	worstDirty := min(estSegments, c.freeDirtySegments()+len(c.retireScratch)+1)
	if worstDirty >= limit {
		return false
	}
	needPages := min(estSegments, limit) +
		storeio.FreeLogMaxIndexPages + storeio.FreeLogMaxDeltaPages
	return tx.RemainingPages() >= needPages
}

func (c *Table) tailTrimFloorLocked(state *fileStoreState) uint64 {
	var floor uint64
	if extent, ok := storeio.StateRootPageCatalogExtent(state.root); ok {
		floor = max(floor, extent.Offset+extent.Length)
	}
	for _, extent := range c.retireScratch {
		floor = max(floor, extent.Offset+extent.Length)
	}
	for _, ref := range c.freeDeltaPages {
		floor = max(floor, ref.Offset+uint64(ref.Length))
	}
	for _, ref := range c.freeIndexPages {
		floor = max(floor, ref.Offset+uint64(ref.Length))
	}
	for _, seg := range c.freeSegments {
		floor = max(floor, seg.Ref.Offset+uint64(seg.Ref.Length))
	}
	return floor
}

// truncateTailIfSafeLocked shrinks the underlying OS file to the highest file
// end still required by either physical superblock slot or any selectable
// exact-root checkpoint bank, once the recovery journal is recycled past the
// durable generation and no active reader or snapshot can address bytes beyond
// that bound.
//
// The caller holds c.writer.Lock(). Because c.observedFileSize tracks the
// highest known file size, the common steady-state path performs zero syscalls.
func (c *Table) truncateTailIfSafeLocked() error {
	if c == nil || c.file == nil || c.committer == nil {
		return nil
	}
	state := c.state.Load()
	if state != nil && state.fileEnd > c.observedFileSize {
		c.observedFileSize = state.fileEnd
	}
	maxDurable := c.committer.MaxDurableFileEnd()
	target, ok := c.safeTruncateFileEnd(maxDurable)
	if !ok {
		return nil
	}
	if target > c.observedFileSize {
		c.observedFileSize = target
		return nil
	}
	if target == c.observedFileSize {
		return nil
	}
	if c.options.PhysicalCapacityBytes != 0 ||
		c.options.MaterializationDamageGranule != 0 {
		return nil
	}
	durableGen := c.committer.DurableGeneration()
	if durableGen == 0 ||
		(c.journalEnabled() && c.journal.BaseGeneration() < durableGen) {
		return nil
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	logical := c.state.Load()
	activeReaders := c.anyActiveReaders()
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if activeReaders || logical == nil || logical.fileEnd > target {
		return nil
	}
	size, err := storeio.FileSize(c.file)
	if err != nil {
		return err
	}
	if size < 0 || uint64(size) <= target {
		if size >= 0 {
			c.observedFileSize = uint64(size)
		}
		return nil
	}
	if err := c.file.Truncate(int64(target)); err != nil {
		return err
	}
	if err := pageio.DataSync(c.file); err != nil {
		return err
	}
	c.observedFileSize = target
	return nil
}

func (c *Table) trailingReusableBytesLocked(fileEnd uint64) uint64 {
	if len(c.reusable) == 0 {
		return 0
	}
	last := c.reusable[len(c.reusable)-1]
	if last.Length != 0 && last.Offset+last.Length == fileEnd {
		return last.Length
	}
	return 0
}

func (c *Table) totalReusableBytesLocked() uint64 {
	var total uint64
	for _, extent := range c.reusable {
		total += extent.Length
	}
	return total
}

func (c *Table) hasHighFreeLogPagesLocked(fileEnd uint64) bool {
	if len(c.reusable) == 0 {
		return false
	}
	last := c.reusable[len(c.reusable)-1]
	if last.Length < tailRelocateMinFreeBytes {
		return false
	}
	tailStart := last.Offset + last.Length
	for _, ref := range c.freeDeltaPages {
		if ref.Offset >= tailStart && ref.Offset+uint64(ref.Length) <= fileEnd {
			return true
		}
	}
	for _, ref := range c.freeIndexPages {
		if ref.Offset >= tailStart && ref.Offset+uint64(ref.Length) <= fileEnd {
			return true
		}
	}
	for _, seg := range c.freeSegments {
		if seg.Ref.Offset >= tailStart && seg.Ref.Offset+uint64(seg.Ref.Length) <= fileEnd {
			return true
		}
	}
	return false
}

func (c *Table) markHighFreeSegmentsDirtyLocked(fileEnd uint64) {
	if len(c.reusable) == 0 {
		return
	}
	last := c.reusable[len(c.reusable)-1]
	if last.Length < tailRelocateMinFreeBytes {
		return
	}
	tailStart := last.Offset + last.Length
	for i, seg := range c.freeSegments {
		if seg.Ref.Offset >= tailStart && seg.Ref.Offset+uint64(seg.Ref.Length) <= fileEnd {
			if !c.freeDirtyAll && i < len(c.freeDirty) && !c.freeDirty[i] {
				c.freeDirty[i] = true
				c.freeDirtyCount++
			}
		}
	}
}

func tailRelocateThresholdMet(reusableBytes, fileEnd uint64) bool {
	if fileEnd < tailReclaimMinFileBytes || reusableBytes < tailRelocateMinFreeBytes {
		return false
	}
	if reusableBytes >= fileEnd/2 {
		return true
	}
	return reusableBytes >= tailRelocateQuarterMinFreeBytes &&
		reusableBytes >= fileEnd/4
}

// tailRelocateLeafBudget scales inline tail relocation strictly in proportion
// to free-space waste:
//   - 0 leaves when waste < 10% (or below tailRelocateThresholdMet)
//   - 4..8 leaves/pass in the 25%-50% waste band
//   - 16 leaves/pass when waste >= 50%
func tailRelocateLeafBudget(reusableBytes, fileEnd uint64) int {
	if fileEnd < tailReclaimMinFileBytes || reusableBytes < tailRelocateMinFreeBytes {
		return 0
	}
	if reusableBytes*10 < fileEnd {
		return 0
	}
	if reusableBytes*2 >= fileEnd {
		return tailRelocateMaxLeavesHigh
	}
	if !tailRelocateThresholdMet(reusableBytes, fileEnd) {
		return 0
	}
	pct := reusableBytes * 100 / fileEnd
	extra := int(((pct - 25) * (tailRelocateMaxLeavesMid - tailRelocateMaxLeavesBase)) / 25)
	return min(tailRelocateMaxLeavesMid, tailRelocateMaxLeavesBase+max(0, extra))
}

func (c *Table) canLiftPendingRetirementsLocked(stats storeio.ExtentReclaimerStats) bool {
	if stats.Pending == 0 || stats.PendingBytes == 0 {
		return false
	}
	if exactFloor := c.exactRootRecoveryFloor.Load(); exactFloor != 0 && stats.OldestRetired >= exactFloor {
		return false
	}
	return true
}

func (c *Table) shouldAdvanceTailReclaimLocked(state *fileStoreState) bool {
	if state == nil || state.root.MigrationManifestOffset != 0 {
		return false
	}
	if maxDurable := c.committer.MaxDurableFileEnd(); maxDurable > state.fileEnd &&
		maxDurable-state.fileEnd >= tailReclaimMinBytes {
		return true
	}
	if state.fileEnd < tailReclaimMinFileBytes {
		return false
	}
	if c.trailingReusableBytesLocked(state.fileEnd) >= tailReclaimMinBytes {
		return true
	}
	if c.hasHighFreeLogPagesLocked(state.fileEnd) {
		return true
	}
	stats := c.reclaimer.Stats()
	if c.canLiftPendingRetirementsLocked(stats) {
		pendingBytes := stats.PendingBytes
		if pendingBytes >= tailRelocateMinFreeBytes && pendingBytes >= state.fileEnd/4 {
			return true
		}
		if pendingBytes > 0 &&
			tailRelocateThresholdMet(c.totalReusableBytesLocked()+pendingBytes, state.fileEnd) {
			return true
		}
	}
	return false
}

// reclaimTrailingSpaceLocked performs bounded, synchronous, inline metadata-only
// root advances and waste-proportional tail relocation at a checkpoint boundary
// when bulk deletes or churn leave unpinned space in the file.
//
// Invariants:
//   - Zero background goroutines and zero VACUUM scans.
//   - Performs zero extra relocation work when waste < 10%.
//   - Active snapshots immediately veto relocation and root advances.
func (c *Table) reclaimTrailingSpaceLocked() {
	if c == nil || c.closed || c.journalReplaying || c.file == nil || c.committer == nil ||
		c.onlineMigrationObserver != nil ||
		c.options.PhysicalCapacityBytes != 0 ||
		c.options.MaterializationDamageGranule != 0 ||
		!c.exactRootTailReclaimEnabled() {
		return
	}
	prev := c.primaryStructuralActive
	c.primaryStructuralActive = true
	defer func() { c.primaryStructuralActive = prev }()

	maxRounds := 1
	for round := 0; round < maxRounds; round++ {
		if !c.liftPendingTailRetirementsLocked() {
			return
		}
		before := c.state.Load()
		if before == nil {
			return
		}
		beforeEnd := before.fileEnd
		beforePending := c.reclaimer.Stats().PendingBytes
		moved := c.relocateTailLeavesLocked()
		if c.PersistenceError() != nil {
			return
		}
		if !c.advanceTailRootsLocked() {
			return
		}
		after := c.state.Load()
		if after == nil || after.fileEnd < tailReclaimMinFileBytes {
			return
		}
		reusable := c.totalReusableBytesLocked()
		pending := c.reclaimer.Stats().PendingBytes
		highWaste := reusable+pending >= after.fileEnd/2
		if round == 0 && highWaste {
			maxRounds = tailReclaimHighWasteRounds
		}
		if !highWaste {
			return
		}
		// Stop immediately if a high-waste pass made no measurable progress.
		if !moved && after.fileEnd >= beforeEnd && pending >= beforePending {
			return
		}
	}
}

func (c *Table) liftPendingTailRetirementsLocked() bool {
	// Lift any heavy pending retirements into c.reusable (at most 2 passes:
	// 1 to advance FallbackGeneration past RetiredGeneration and 1 to promote
	// unpinned extents into c.reusable) so low holes are visible before
	// deciding whether tail leaves should relocate.
	for range 2 {
		if c.closed || c.leases.AnyActive() {
			return false
		}
		state := c.state.Load()
		if state == nil || state.fileEnd < tailReclaimMinFileBytes {
			break
		}
		stats := c.reclaimer.Stats()
		if !c.canLiftPendingRetirementsLocked(stats) {
			break
		}
		pendingBytes := stats.PendingBytes
		if !((pendingBytes >= tailRelocateMinFreeBytes && pendingBytes >= state.fileEnd/4) ||
			(pendingBytes > 0 &&
				tailRelocateThresholdMet(c.totalReusableBytesLocked()+pendingBytes, state.fileEnd))) {
			break
		}
		beforePending := pendingBytes
		beforeFloor := c.effectiveRecoveryFloor(state.root.Generation)
		if err := c.advanceFreeReclaimRootLocked(); err != nil {
			break
		}
		afterState := c.state.Load()
		if afterState == nil {
			break
		}
		if c.reclaimer.Stats().PendingBytes == beforePending &&
			c.effectiveRecoveryFloor(afterState.root.Generation) == beforeFloor {
			break
		}
	}
	return true
}

// advanceTailRootsLocked reports whether reclamation can safely continue.
func (c *Table) advanceTailRootsLocked() bool {
	for range tailReclaimMaxRootAdvances {
		if c.closed || c.leases.AnyActive() {
			return false
		}
		state := c.state.Load()
		if !c.shouldAdvanceTailReclaimLocked(state) {
			return true
		}
		beforeFileEnd := state.fileEnd
		beforeMaxDurable := c.committer.MaxDurableFileEnd()
		beforePending := c.reclaimer.Stats().PendingBytes
		beforeFloor := c.effectiveRecoveryFloor(state.root.Generation)
		if err := c.advanceFreeReclaimRootLocked(); err != nil {
			return false
		}
		afterState := c.state.Load()
		if afterState == nil {
			return false
		}
		if afterState.fileEnd == beforeFileEnd &&
			c.committer.MaxDurableFileEnd() == beforeMaxDurable &&
			c.reclaimer.Stats().PendingBytes == beforePending &&
			c.effectiveRecoveryFloor(afterState.root.Generation) == beforeFloor {
			return false
		}
	}
	return true
}
