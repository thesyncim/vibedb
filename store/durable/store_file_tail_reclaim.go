package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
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
	for round := range maxRounds {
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

func (c *Table) relocateTailLeavesLocked() bool {
	if c.freeNonResident != 0 {
		return false
	}
	pendingFlush := 0
	movedAny := false
	defer func() {
		if pendingFlush > 0 && !c.closed {
			_ = c.flushPublishedPhysicalLocked()
		}
	}()
	startState := c.state.Load()
	if startState == nil {
		return false
	}
	budget := tailRelocateLeafBudget(c.totalReusableBytesLocked(), startState.fileEnd)
	if budget == 0 {
		return false
	}
	for range budget {
		if c.closed || c.leases.AnyActive() {
			return movedAny
		}
		if pendingFlush > 0 {
			retired := c.reclaimer.Stats()
			if c.committer.NeedsFrameCheckpointFor(c.options.maxTransactionPages) ||
				c.cache.DirtyCapacityAvailable() < c.options.maxTransactionBytes ||
				retired.Pending+64 >= retired.Capacity {
				if err := c.flushPublishedPhysicalLocked(); err != nil {
					pendingFlush = 0
					return movedAny
				}
				pendingFlush = 0
			}
		}
		state := c.state.Load()
		if state == nil || state.root.MigrationManifestOffset != 0 ||
			state.root.PrimaryRoot == (storeio.PageRef{}) {
			return movedAny
		}
		if tailRelocateLeafBudget(c.totalReusableBytesLocked(), state.fileEnd) == 0 {
			return movedAny
		}
		moved, err := c.relocateHighestTailLeafLocked(state)
		if err != nil || !moved {
			return movedAny
		}
		movedAny = true
		pendingFlush++
	}
	return movedAny
}

func (c *Table) hasLowerHoleForOverflowLocked(
	head storeio.PageRef, fileEnd uint64,
) bool {
	reusable := c.totalReusableBytesLocked()
	minOffset := fileEnd / 2
	if reusable*2 >= fileEnd {
		minOffset = fileEnd / 4
	}
	if head.Offset < minOffset {
		return false
	}
	want := uint64(head.Length)
	for _, ext := range c.reusable {
		if ext.Offset+want+tailRelocateMinFreeBytes >= head.Offset {
			return false
		}
		if ext.Length >= want {
			return true
		}
	}
	return false
}

func (c *Table) relocateHighestTailLeafLocked(state *fileStoreState) (moved bool, err error) {
	router := c.primaryRouter.Load()
	if router == nil || router.Len() == 0 || len(c.reusable) == 0 {
		return false, nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return false, err
	}
	var target storeio.ResidentPrimaryRoute
	var maxEnd uint64
	for rank := range router.Len() {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			continue
		}
		end := route.Ref.Offset + uint64(route.Ref.Length)
		if end > maxEnd {
			maxEnd = end
			target = route
		}
	}
	_, targetFloor, _ := router.ResolveBucketFloor(target.Bucket)
	if len(targetFloor) == 0 {
		targetFloor = []byte{0}
	}
	rootEnd := state.root.PrimaryRoot.Offset + uint64(state.root.PrimaryRoot.Length)
	highestLive := max(maxEnd, rootEnd)
	// Require a free hole near the front that can meaningfully pull the
	// highest live page (leaf, primary root, or overflow chain) down toward
	// DataStart.
	lowOffset := c.reusable[0].Offset
	overflowDriven := false
	if highestLive <= lowOffset+tailRelocateMinFreeBytes {
		// All leaves and PrimaryRoot are already at low offsets. When >=25% of
		// the file is free yet the trailing free extent is small, high-offset
		// PageOverflow chains owned by a surviving leaf may be pinning the tail.
		if c.trailingReusableBytesLocked(state.fileEnd) >= state.fileEnd/4 {
			return false, nil
		}
		bounds := c.primaryLeafBounds(state)
		var maxOverflowEnd uint64
		var overflowTarget storeio.ResidentPrimaryRoute
		nLeaves := router.Len()
		overflowScanCap := tailOverflowScanMaxLeaves
		if c.totalReusableBytesLocked()*2 >= state.fileEnd {
			overflowScanCap = tailOverflowScanMaxLeavesHigh
		}
		scanLimit := min(nLeaves, overflowScanCap)
		startRank := 0
		if nLeaves > 0 {
			startRank = c.tailOverflowScanCursor % nLeaves
			c.tailOverflowScanCursor = (startRank + scanLimit) % nLeaves
		}
		for step := range scanLimit {
			rank := (startRank + step) % nLeaves
			route, ok := router.RouteAtRank(rank)
			if !ok {
				continue
			}
			lease, acqErr := c.cache.Acquire(route.Ref)
			if acqErr != nil {
				continue
			}
			page := lease.Page()
			payload := lease.Payload()
			if storeio.PrimaryLeafClassPayload(payload) == storeio.CommonPrimaryLeafColumnar {
				// Columnar "VCSB" leaves are self-contained and hold no overflow chains.
			} else if storeio.PrimaryLeafClassPayload(payload) == storeio.CommonPrimaryLeafCompact {
				if stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
					lease.Header(), payload, c.storeID, route.Bucket,
				); ok && stripe.HasOverflowRows() {
					for row := range stripe.Len() {
						ref, isOv := stripe.OverflowRef(row)
						if !isOv || !c.hasLowerHoleForOverflowLocked(ref, state.fileEnd) {
							continue
						}
						end := ref.Offset + uint64(ref.Length)
						if end > maxOverflowEnd {
							maxOverflowEnd = end
							overflowTarget = route
						}
					}
				}
			} else {
				view := storeio.AdmittedCommonPrimaryLeaf(
					page, c.storeID, route.Bucket, bounds,
				)
				if view.HasOverflowRows() {
					it := view.AllRows()
					for {
						_, raw, isOverflow, ok := it.NextRawBorrowed()
						if !ok {
							break
						}
						if !isOverflow {
							continue
						}
						ref := storeio.DecodePrimaryOverflowRef(raw)
						if !c.hasLowerHoleForOverflowLocked(ref, state.fileEnd) {
							continue
						}
						end := ref.Offset + uint64(ref.Length)
						if end > maxOverflowEnd {
							maxOverflowEnd = end
							overflowTarget = route
						}
					}
				}
			}
			lease.Release()
		}
		if maxOverflowEnd <= lowOffset+tailRelocateMinFreeBytes {
			return false, nil
		}
		target = overflowTarget
		_, targetFloor, _ = router.ResolveBucketFloor(target.Bucket)
		if len(targetFloor) == 0 {
			targetFloor = []byte{0}
		}
		highestLive = maxOverflowEnd
		overflowDriven = true
	}
	// Ensure a low hole can actually hold the primary root (the actual catalog
	// root, or the direct leaf itself) or target leaf.
	needBytes := uint64(target.Ref.Length)
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryCatalog {
		needBytes = max(needBytes, uint64(state.root.PrimaryRoot.Length))
	}
	if overflowDriven {
		needBytes = uint64(c.options.PageSize)
	}
	hasLowHole := false
	for _, ext := range c.reusable {
		if ext.Offset+needBytes+tailReclaimMinBytes >= highestLive {
			break
		}
		if ext.Length >= needBytes {
			hasLowHole = true
			break
		}
	}
	if !hasLowHole {
		return false, nil
	}

	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, state, targetFloor, target); err != nil {
		return false, err
	}
	defer path.Release()

	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return false, storeio.ErrGenerationOrder
	}
	c.retireScratch = c.retireScratch[:0]
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
			NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
			ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
		},
	)
	if err != nil {
		return false, err
	}
	reserved := false
	defer func() {
		if err != nil {
			if reserved {
				_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()

	var (
		leafPage          storeio.TransactionPage
		retiredOverflows  []storeio.PageRef
		oldMaxOverflowEnd uint64
		newMaxOverflowEnd uint64
	)
	leafBounds := c.primaryLeafBounds(state)
	freeFoldReserve := c.freeFoldPageLimitFor(c.freeFoldLimit) +
		storeio.FreeLogMaxIndexPages + storeio.FreeLogMaxDeltaPages + 12
	maxOverflowPages := tailRelocateMaxOverflowPages
	if c.totalReusableBytesLocked()*2 >= state.fileEnd {
		maxOverflowPages = tailRelocateMaxOverflowPagesHigh
	}
	overflowBudget := min(maxOverflowPages, max(0, tx.RemainingPages()-freeFoldReserve))
	srcLeafPage := path.leafLease.Page()
	if storeio.PrimaryLeafClass(srcLeafPage) == storeio.CommonPrimaryLeafColumnar {
		leafPage, err = tx.AllocateLow(
			storeio.PagePrimaryLeaf, path.leafRoute.Ref.Length, path.leafRoute.Ref.LogicalID,
		)
		if err != nil {
			return false, err
		}
		if err = storeio.CopyPageWithGeneration(
			leafPage.Bytes(), srcLeafPage, generation,
		); err != nil {
			return false, err
		}
	} else if storeio.PrimaryLeafClassPayload(path.leafLease.Payload()) == storeio.CommonPrimaryLeafCompact {
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			path.leafLease.Header(), path.leafLease.Payload(), c.storeID, path.leafRoute.Bucket,
		)
		if !ok {
			err = storeio.ErrCommonPrimaryLeafCorrupt
			return false, err
		}
		needsOverflowReloc := false
		if overflowBudget > 0 && stripe.HasOverflowRows() {
			for row := range stripe.Len() {
				if ref, isOv := stripe.OverflowRef(row); isOv &&
					c.hasLowerHoleForOverflowLocked(ref, state.fileEnd) {
					needsOverflowReloc = true
					break
				}
			}
		}
		if needsOverflowReloc {
			records, renderErr := stripe.RenderRecordsWithScratch(
				c.primaryLeafMutationScratch,
			)
			if renderErr != nil {
				err = renderErr
				return false, err
			}
			for row := range records {
				if overflowBudget <= 0 || !records[row].Value.IsOverflow() {
					continue
				}
				head := records[row].Value.Overflow
				if !c.hasLowerHoleForOverflowLocked(head, state.fileEnd) {
					continue
				}
				extents, cErr := c.collectPrimaryOverflowExtents(nil, head, leafBounds)
				if cErr != nil {
					err = cErr
					return false, err
				}
				if len(extents) == 0 || len(extents) > overflowBudget {
					continue
				}
				resolved, rErr := c.appendPrimaryOverflowValue(
					c.overflowValueScratch[:0], head, leafBounds,
				)
				if rErr != nil {
					err = rErr
					return false, err
				}
				c.overflowValueScratch = resolved
				newHead, sErr := c.stagePrimaryOverflowChainLow(tx, resolved, generation)
				if sErr != nil {
					err = sErr
					return false, err
				}
				for _, ext := range extents {
					oldMaxOverflowEnd = max(oldMaxOverflowEnd, ext.Offset+uint64(ext.Length))
				}
				for _, staged := range c.overflowChainScratch {
					ref := staged.Ref()
					newMaxOverflowEnd = max(newMaxOverflowEnd, ref.Offset+uint64(ref.Length))
				}
				records[row].Value.Overflow = newHead
				retiredOverflows = append(retiredOverflows, extents...)
				overflowBudget -= len(extents)
			}
			leafHeader := stripe.Header()
			leafHeader.Generation = generation
			image, encErr := storeio.EncodeBestCompactPrimaryStripe(
				c.primaryLeafScratch, leafHeader, c.storeID,
				records, c.primaryUnifiedBuilder,
			)
			if encErr != nil {
				if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
					_ = tx.Abort()
					return false, nil
				}
				err = encErr
				return false, err
			}
			if path.directLeaf && uint32(len(image)) > storeio.DirectPrimaryLeafMaxBytes {
				_ = tx.Abort()
				return false, nil
			}
			leafPage, err = tx.AllocateLow(
				storeio.PagePrimaryLeaf, uint32(len(image)), path.leafRoute.Ref.LogicalID,
			)
			if err != nil {
				return false, err
			}
			copy(leafPage.Bytes(), image)
		} else {
			leafPage, err = tx.AllocateLow(
				storeio.PagePrimaryLeaf, path.leafRoute.Ref.Length, path.leafRoute.Ref.LogicalID,
			)
			if err != nil {
				return false, err
			}
			if err = storeio.CopyPageWithGeneration(
				leafPage.Bytes(), srcLeafPage, generation,
			); err != nil {
				return false, err
			}
		}
	} else {
		leafPage, err = tx.AllocateLow(
			storeio.PagePrimaryLeaf, path.leafRoute.Ref.Length, path.leafRoute.Ref.LogicalID,
		)
		if err != nil {
			return false, err
		}
		leafView := storeio.AdmittedCommonPrimaryLeaf(
			srcLeafPage, c.storeID, path.leafRoute.Bucket, leafBounds,
		)
		if overflowBudget > 0 && leafView.HasOverflowRows() {
			header := path.leafLease.Header()
			header.Generation = generation
			payload, initErr := storeio.InitPage(leafPage.Bytes(), header)
			if initErr != nil {
				err = initErr
				return false, err
			}
			copy(payload, path.leafLease.Payload())
			if err = leafView.RewriteOverflowRefs(
				payload, func(head storeio.PageRef) (storeio.PageRef, error) {
					if overflowBudget <= 0 || !c.hasLowerHoleForOverflowLocked(head, state.fileEnd) {
						return head, nil
					}
					extents, cErr := c.collectPrimaryOverflowExtents(nil, head, leafBounds)
					if cErr != nil {
						return storeio.PageRef{}, cErr
					}
					if len(extents) == 0 || len(extents) > overflowBudget {
						return head, nil
					}
					resolved, rErr := c.appendPrimaryOverflowValue(
						c.overflowValueScratch[:0], head, leafBounds,
					)
					if rErr != nil {
						return storeio.PageRef{}, rErr
					}
					c.overflowValueScratch = resolved
					newHead, sErr := c.stagePrimaryOverflowChainLow(tx, resolved, generation)
					if sErr != nil {
						return storeio.PageRef{}, sErr
					}
					for _, ext := range extents {
						oldMaxOverflowEnd = max(oldMaxOverflowEnd, ext.Offset+uint64(ext.Length))
					}
					for _, staged := range c.overflowChainScratch {
						ref := staged.Ref()
						newMaxOverflowEnd = max(newMaxOverflowEnd, ref.Offset+uint64(ref.Length))
					}
					retiredOverflows = append(retiredOverflows, extents...)
					overflowBudget -= len(extents)
					return newHead, nil
				},
			); err != nil {
				return false, err
			}
			if _, err = storeio.SealPage(leafPage.Bytes()); err != nil {
				return false, err
			}
		} else {
			if err = storeio.CopyPageWithGeneration(
				leafPage.Bytes(), srcLeafPage, generation,
			); err != nil {
				return false, err
			}
		}
	}
	if err = leafPage.Stage(); err != nil {
		return false, err
	}
	nextLeaf := leafPage.Ref()

	var nextPrimaryRoot storeio.PageRef
	if path.directLeaf {
		if !router.CanUpdateLeaf(target, nextLeaf, generation) {
			err = storeio.ErrSegmentedTabletRouterCorrupt
			return false, err
		}
		newMaxEnd := nextLeaf.Offset + uint64(nextLeaf.Length)
		if len(retiredOverflows) > 0 {
			if newMaxOverflowEnd >= oldMaxOverflowEnd || newMaxEnd > state.fileEnd {
				_ = tx.Abort()
				return false, nil
			}
		} else if overflowDriven || newMaxEnd >= highestLive {
			_ = tx.Abort()
			return false, nil
		}
		for _, ref := range retiredOverflows {
			if err = c.appendPrimaryRetirement(state, ref); err != nil {
				return false, err
			}
		}
		if err = c.appendPrimaryRetirement(state, state.root.PrimaryRoot); err != nil {
			return false, err
		}
		nextPrimaryRoot = nextLeaf
		goto stageTailRelocateState
	}

	{
		anchorPage, err := tx.AllocateLow(
			storeio.PagePrimaryAnchor,
			storeio.SegmentedTabletRouterAnchorPageBytes,
			path.anchorRoute.Ref.LogicalID,
		)
		if err != nil {
			return false, err
		}
		cow, err := path.tablet.RewriteHandle(
			c.primaryRootScratch,
			anchorPage.Bytes(),
			generation, path.leafRoute, nextLeaf,
			path.leafRoute.Zone, anchorPage.Ref(), &path.anchor,
		)
		if err != nil {
			return false, err
		}
		if err = anchorPage.Stage(); err != nil {
			return false, err
		}

		tabletPage, err := tx.AllocateLow(
			storeio.PageTabletRoute,
			storeio.GlobalTabletCatalogTabletBytes,
			path.tabletRoute.Ref.LogicalID,
		)
		if err != nil {
			return false, err
		}
		locator, ok := path.tablet.LocatorRef()
		if !ok {
			return false, storeio.ErrGlobalTabletCatalogCorrupt
		}
		var retiredLocator storeio.PageRef
		if locator != (storeio.PageRef{}) && locator.Offset > lowOffset+tailRelocateMinFreeBytes {
			locatorLease, locErr := c.cache.Acquire(locator)
			if locErr != nil {
				err = locErr
				return false, err
			}
			locatorPage, locAllocErr := tx.AllocateLow(
				locator.Kind, locator.Length, locator.LogicalID,
			)
			if locAllocErr != nil {
				locatorLease.Release()
				err = locAllocErr
				return false, err
			}
			locCopyErr := storeio.CopyPageWithGeneration(
				locatorPage.Bytes(), locatorLease.Page(), generation,
			)
			locatorLease.Release()
			if locCopyErr != nil {
				err = locCopyErr
				return false, err
			}
			if err = locatorPage.Stage(); err != nil {
				return false, err
			}
			retiredLocator = locator
			locator = locatorPage.Ref()
		}
		bounds := c.primaryMutationBounds(tx)
		if _, err = storeio.EncodeGlobalTabletCatalogTabletRoot(
			tabletPage.Bytes(),
			storeio.PageHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: tabletPage.Ref().LogicalID,
				PageSize:  storeio.GlobalTabletCatalogTabletBytes,
				PayloadLength: storeio.GlobalTabletCatalogRootHeader +
					storeio.SegmentedTabletRouterRootBytes,
				Kind: storeio.PageTabletRoute,
			},
			bounds, locator, cow.Root,
		); err != nil {
			return false, err
		}
		if err = tabletPage.Stage(); err != nil {
			return false, err
		}

		catalogPage, err := tx.AllocateLow(
			storeio.PagePrimaryCatalog,
			storeio.GlobalTabletCatalogNodeBytes,
			path.catalogLease.Header().LogicalID,
		)
		if err != nil {
			return false, err
		}
		bounds = c.primaryMutationBounds(tx)
		if _, err = path.catalog.RewriteHandle(
			catalogPage.Bytes(), generation, bounds,
			path.tabletRoute.ID, tabletPage.Ref(),
		); err != nil {
			return false, err
		}
		if err = catalogPage.Stage(); err != nil {
			return false, err
		}

		childID := path.catalogRoute.ID
		childRef := catalogPage.Ref()
		if path.hasBranch {
			branchPage, allocateErr := tx.AllocateLow(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				path.branchLease.Header().LogicalID,
			)
			if allocateErr != nil {
				err = allocateErr
				return false, err
			}
			bounds = c.primaryMutationBounds(tx)
			if _, err = path.branch.RewriteHandle(
				branchPage.Bytes(), generation, bounds,
				path.catalogRoute.ID, catalogPage.Ref(),
			); err != nil {
				return false, err
			}
			if err = branchPage.Stage(); err != nil {
				return false, err
			}
			childID = path.rootRoute.ID
			childRef = branchPage.Ref()
		}

		rootPage, err := tx.AllocateLow(
			storeio.PagePrimaryCatalog,
			state.root.PrimaryRoot.Length,
			state.root.PrimaryRoot.LogicalID,
		)
		if err != nil {
			return false, err
		}
		bounds = c.primaryMutationBounds(tx)
		if _, err = path.root.RewriteHandle(
			rootPage.Bytes(), generation, bounds, childID, childRef,
		); err != nil {
			return false, err
		}
		if err = rootPage.Stage(); err != nil {
			return false, err
		}
		if !router.CanUpdateLeaf(target, nextLeaf, generation) {
			err = storeio.ErrSegmentedTabletRouterCorrupt
			return false, err
		}
		// Check every newly allocated page in the relocation so we never commit a
		// relocation that spilled above highestLive (or grew fileEnd).
		newMaxEnd := max(
			nextLeaf.Offset+uint64(nextLeaf.Length),
			anchorPage.Ref().Offset+uint64(anchorPage.Ref().Length),
			tabletPage.Ref().Offset+uint64(tabletPage.Ref().Length),
			catalogPage.Ref().Offset+uint64(catalogPage.Ref().Length),
			childRef.Offset+uint64(childRef.Length),
			rootPage.Ref().Offset+uint64(rootPage.Ref().Length),
		)
		if retiredLocator != (storeio.PageRef{}) {
			newMaxEnd = max(newMaxEnd, locator.Offset+uint64(locator.Length))
		}
		if len(retiredOverflows) > 0 {
			if newMaxOverflowEnd >= oldMaxOverflowEnd || newMaxEnd > state.fileEnd {
				_ = tx.Abort()
				return false, nil
			}
		} else if overflowDriven || newMaxEnd >= highestLive {
			_ = tx.Abort()
			return false, nil
		}

		for _, ref := range [...]storeio.PageRef{
			path.leafRoute.Ref,
			path.anchorRoute.Ref,
			path.tabletRoute.Ref,
			path.catalogRef,
		} {
			if err = c.appendPrimaryRetirement(state, ref); err != nil {
				return false, err
			}
		}
		for _, ref := range retiredOverflows {
			if err = c.appendPrimaryRetirement(state, ref); err != nil {
				return false, err
			}
		}
		if retiredLocator != (storeio.PageRef{}) {
			if err = c.appendPrimaryRetirement(state, retiredLocator); err != nil {
				return false, err
			}
		}
		if path.hasBranch {
			if err = c.appendPrimaryRetirement(state, path.branchRef); err != nil {
				return false, err
			}
		}
		if err = c.appendPrimaryRetirement(state, state.root.PrimaryRoot); err != nil {
			return false, err
		}
		nextPrimaryRoot = rootPage.Ref()
	}

stageTailRelocateState:
	freeLog, err := c.syncFreeLogFor(tx, state, c.freeFoldLimit)
	if err != nil {
		return false, err
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, state, generation, nextPrimaryRoot,
		freeLog.head, freeLog.inline, state.root.DocumentCount,
	)
	if err != nil {
		return false, err
	}
	if err = c.reserveFileRetirements(); err != nil {
		return false, err
	}
	reserved = true
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err = tx.PublishInline(nextState.root, nextInline); err == nil {
		router.UpdateLeaf(target, nextLeaf, generation)
		c.pageValidator.update(nextState)
		c.declareSameRows(nextState.root.Generation)
		c.publishFileState(nextState)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if err != nil {
		return false, err
	}
	reserved = false
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	return true, nil
}

func (c *Table) advanceFreeReclaimRootLocked() (err error) {
	state := c.state.Load()
	if state == nil || c.closed {
		return ErrClosed
	}
	if !c.shouldAdvanceTailReclaimLocked(state) {
		return nil
	}
	if err := c.refreshReusableFor(
		state, c.options.singleDocumentTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return err
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	c.retireScratch = c.retireScratch[:0]
	tx, err := c.beginWriteTransaction(
		c.options.singleDocumentTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
			NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
			ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return err
	}
	reserved := false
	defer func() {
		if err != nil {
			if reserved {
				_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	if c.hasHighFreeLogPagesLocked(state.fileEnd) {
		c.markHighFreeSegmentsDirtyLocked(state.fileEnd)
		c.freeFoldRequired = true
	}
	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return err
	}
	next := c.nextFileState(state.root, tx.FileEnd(), freeLog.head)
	next.root.Generation = generation
	next.root.NextLogicalID = tx.NextLogicalID()
	nextInline := *freeLog.inline
	if err = c.reserveFileRetirements(); err != nil {
		return err
	}
	reserved = true
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err = tx.PublishInline(next.root, nextInline); err == nil {
		if router := c.primaryRouter.Load(); router != nil {
			router.AdvanceGeneration(generation)
		}
		c.pageValidator.update(next)
		c.declareSameRows(next.root.Generation)
		c.publishFileState(next)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if err != nil {
		return err
	}
	reserved = false
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	return c.flushPublishedPhysicalLocked()
}
