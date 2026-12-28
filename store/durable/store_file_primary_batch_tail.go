package durable

import (
	"bytes"
	"math"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// primaryTailSplitStage is the private, unpublished next state for an eligible
// append-only journal or checkpoint-group batch. admitted aliases the newly admitted tail
// frames in batchPrimaryAdmitted; that shared owner is responsible for abort
// cleanup until marker decision.
type primaryTailUpdatedLeaf struct {
	route storeio.ResidentPrimaryRoute
	ref   storeio.PageRef
}

type primaryTailSplitStage struct {
	nextRouter             *storeio.ResidentPrimaryRouter
	nextLineage            *primaryTailSplitLineage
	retireAtPublish        []storeio.PageRef
	updatedLeaves          []primaryTailUpdatedLeaf
	nextFileEnd            uint64
	nextLogicalID          uint64
	nextDocumentCount      uint64
	documentCountDelta     int
	routerWorstCaseBytes   uint64
	routerRetireBytes      uint64
	routerRetiredNextBytes uint64
	reservationBytes       uint64
	nextExtraFenceUsed     int
	updatedRoute           storeio.ResidentPrimaryRoute
	updatedRef             storeio.PageRef
}

func (c *Table) ensurePrimaryBatchConditionalJournalRoomNoCheckpoint(
	entries []storeio.RecoveryBatchEntry,
) error {
	if c.journalReplaying || !c.journalEnabled() || c.journalBypassed() {
		return nil
	}
	plan, err := c.journal.PrepareConditionalBatch(entries)
	if err != nil {
		return err
	}
	if c.journal.PreparedBatchFitsAllocated(plan) {
		return nil
	}
	// A non-empty journal that cannot fit this batch in its currently allocated
	// capacity must surface ErrCheckpointGroupPressure rather than issuing an
	// adaptive GrowCapacity header sync outside a group checkpoint. Only an
	// already-empty journal whose single record exceeds Capacity grows here
	// before admitting dirty frames.
	if c.journal.Cursor() != 0 {
		return ErrCheckpointGroupPressure
	}
	if c.journal.PreparedBatchFits(plan) {
		if err := c.journal.EnsureAdaptiveCapacityForBatch(
			plan, c.journalPowerSafe,
		); err != nil {
			return err
		}
		if c.journal.PreparedBatchFitsAllocated(plan) {
			return nil
		}
	}
	if err := c.growJournalForRecordLocked(plan.PaddedSize()); err != nil {
		return err
	}
	if c.journal.PreparedBatchFitsAllocated(plan) {
		return nil
	}
	return ErrCheckpointGroupPressure
}

func primaryTailAddCharge(total, amount uint64) (uint64, bool) {
	if amount > math.MaxUint64-total {
		return 0, false
	}
	return total + amount, true
}

func primaryTailSplitPlanningScratchCharge(
	currentRows, prospectiveRows, priorLeaves, maxFinalLeaves int,
) (uint64, bool) {
	maxInt := int(^uint(0) >> 1)
	if currentRows < 0 || prospectiveRows < 0 || priorLeaves < 0 ||
		maxFinalLeaves < 0 || currentRows > maxInt-prospectiveRows {
		return 0, false
	}
	keyCount := currentRows + prospectiveRows
	if keyCount == 0 || keyCount > maxInt/2 {
		return 0, false
	}
	prefixLeaves := max(0, priorLeaves-1)
	if prefixLeaves > maxInt-2 || maxFinalLeaves < prefixLeaves+2 {
		return 0, false
	}
	newLeafLimit := maxFinalLeaves - prefixLeaves
	startsLimit := max(currentRows, prospectiveRows)
	var charge uint64
	addProduct := func(count int, size uintptr) bool {
		if count < 0 || (size != 0 && uint64(count) >
			math.MaxUint64/uint64(size)) {
			return false
		}
		var ok bool
		charge, ok = primaryTailAddCharge(
			charge, uint64(count)*uint64(size),
		)
		return ok
	}
	// Planner payload: unionKeys (N), bounded cuts growth (old+new, 4N),
	// and bounded additions growth (old+new, 2N). Keys themselves are borrowed.
	if !addProduct(keyCount, 7*unsafe.Sizeof([]byte(nil))) ||
		!addProduct(startsLimit, unsafe.Sizeof(int(0))) {
		return 0, false
	}
	// newFloors and replacementFences each own up to newLeafLimit slice
	// headers. rightFences owns one header for every final route after the
	// source, including any existing prefix descendants.
	if !addProduct(prefixLeaves, unsafe.Sizeof(primaryTailSplitLeaf{})) ||
		!addProduct(newLeafLimit, unsafe.Sizeof([]byte(nil))) ||
		!addProduct(newLeafLimit, unsafe.Sizeof([]byte(nil))) ||
		!addProduct(maxFinalLeaves-1, unsafe.Sizeof([]byte(nil))) ||
		!addProduct(newLeafLimit, unsafe.Sizeof(uint16(0))) ||
		!addProduct(
			newLeafLimit,
			unsafe.Sizeof(storeio.SegmentedTabletRouterLeaf{}),
		) ||
		!addProduct(1, unsafe.Sizeof(primaryTailSplitStage{})) ||
		!addProduct(1, unsafe.Sizeof(storeio.PageRef{})) ||
		!addProduct(
			1, uintptr(storeio.TabletLocalIdentityLocalCount/8),
		) ||
		!addProduct(1, unsafe.Sizeof(primaryTailSplitLineage{})) ||
		!addProduct(maxFinalLeaves, unsafe.Sizeof(primaryTailSplitLeaf{})) ||
		!addProduct(
			maxFinalLeaves,
			uintptr(storeio.CommonPrimaryLeafMaxKeyBytes),
		) {
		return 0, false
	}
	return charge, true
}

func (lineage *primaryTailSplitLineage) metadataCharge() (uint64, bool) {
	if lineage == nil {
		return 0, true
	}
	charge := uint64(unsafe.Sizeof(*lineage))
	leaves := uint64(cap(lineage.leaves))
	leafSize := uint64(unsafe.Sizeof(primaryTailSplitLeaf{}))
	if leafSize != 0 && leaves > math.MaxUint64/leafSize {
		return 0, false
	}
	var ok bool
	charge, ok = primaryTailAddCharge(charge, leaves*leafSize)
	if !ok {
		return 0, false
	}
	for index := range lineage.leaves {
		charge, ok = primaryTailAddCharge(
			charge, uint64(cap(lineage.leaves[index].localFloor)),
		)
		if !ok {
			return 0, false
		}
	}
	return charge, true
}

func (c *Table) refreshPrimaryTailSplitChargeLocked() {
	current := c.primaryTailRetiredRouterBytes.Load()
	if c.primaryTailSplit != nil {
		var ok bool
		current, ok = primaryTailAddCharge(
			current, c.primaryTailSplit.chargedBytes,
		)
		if ok {
			current, ok = primaryTailAddCharge(
				current, c.primaryTailSplit.routerRetainedBytes,
			)
		}
		if !ok {
			current = math.MaxUint64
		}
	}
	c.primaryTailCurrentChargeBytes.Store(current)
	peak := current
	if c.cache != nil {
		var ok bool
		peak, ok = primaryTailAddCharge(peak, c.cache.DirtyReservedBytes())
		if !ok {
			peak = math.MaxUint64
		}
	}
	c.recordPrimaryTailSplitPeak(peak)
}

func (c *Table) recordPrimaryTailSplitPeak(value uint64) {
	for current := c.primaryTailPeakChargeBytes.Load(); value > current; {
		if c.primaryTailPeakChargeBytes.CompareAndSwap(current, value) {
			return
		}
		current = c.primaryTailPeakChargeBytes.Load()
	}
}

// recordPrimaryTailAdmissionPeak records the pre-admission dirty arena plus
// the complete transient reservation and retained router-history charge. The
// cache accessor is O(1), so this remains independent of cache size.
func (c *Table) recordPrimaryTailAdmissionPeak(reservation uint64) bool {
	if c == nil || c.cache == nil {
		return false
	}
	peak, ok := primaryTailAddCharge(
		c.cache.DirtyReservedBytes(), reservation,
	)
	if !ok {
		return false
	}
	peak, ok = primaryTailAddCharge(
		peak, c.primaryTailRetiredRouterBytes.Load(),
	)
	if !ok {
		return false
	}
	c.recordPrimaryTailSplitPeak(peak)
	return true
}

func (c *Table) primaryTailSplitAdmissionCharge(
	lineage *primaryTailSplitLineage, routerUpperBound uint64,
) (uint64, bool) {
	var charge uint64
	metadata, ok := lineage.metadataCharge()
	if !ok {
		return 0, false
	}
	charge, ok = primaryTailAddCharge(charge, metadata)
	if !ok {
		return 0, false
	}
	// The staged descriptor coexists with the published one until the marker
	// decides. Charge both slices during that interval, even where immutable
	// local-floor payloads are shared between them.
	if c.primaryTailSplit != nil {
		currentMetadata, metadataOK := c.primaryTailSplit.metadataCharge()
		if !metadataOK {
			return 0, false
		}
		charge, ok = primaryTailAddCharge(charge, currentMetadata)
		if !ok {
			return 0, false
		}
	}
	charge, ok = primaryTailAddCharge(charge, routerUpperBound)
	if !ok {
		return 0, false
	}
	if routerUpperBound == 0 {
		charge, ok = primaryTailAddCharge(charge, lineage.routerRetainedBytes)
		if !ok {
			return 0, false
		}
	} else {
		// SplitLeafPartition's bound covers its source image and path-copy
		// allocations. Also reserve the complete current root explicitly so the
		// old-root + new-root publication ledger is covered before the marker.
		router := c.primaryRouter.Load()
		if router == nil {
			return 0, false
		}
		charge, ok = primaryTailAddCharge(
			charge, uint64(router.ResidentBytes()),
		)
		if !ok {
			return 0, false
		}
	}
	foldScratch, ok := primaryTailSplitFoldScratchCharge(len(lineage.leaves))
	if !ok {
		return 0, false
	}
	charge, ok = primaryTailAddCharge(charge, foldScratch)
	if !ok {
		return 0, false
	}
	if _, ok := c.primaryTailFoldResourceCharge(len(lineage.leaves)); !ok {
		return 0, false
	}
	foldReserve, ok := c.primaryTailFoldResidentResourceCharge(
		len(lineage.leaves),
	)
	if !ok {
		return 0, false
	}
	return primaryTailAddCharge(charge, foldReserve)
}

// primaryTailFoldResourceCharge bounds the physical pages for the complete
// final lineage, not only the most recent replacement. Each descendant can
// require a maximum-sized leaf. The six metadata extents use their actual page
// kinds; free-log pages use PageSize.
func (c *Table) primaryTailFoldResourceCharge(leaves int) (uint64, bool) {
	if c == nil || leaves < 2 || leaves > storeio.TabletLocalIdentityLocalCount {
		return 0, false
	}
	const primaryMetadataPages = 6 // locator, anchor, tablet, catalog leaf/branch/root
	const freeMetadataPages = storeio.FreeLogMaxIndexPages +
		storeio.FreeLogMaxDeltaPages
	if c.options.freeFoldLimit > math.MaxInt-primaryMetadataPages-freeMetadataPages {
		return 0, false
	}
	metadataPages := primaryMetadataPages + freeMetadataPages +
		c.options.freeFoldLimit
	if leaves > math.MaxInt-metadataPages ||
		leaves+metadataPages > c.options.maxTransactionPages-c.options.exactIndexPages {
		return 0, false
	}
	leafCount := uint64(leaves)
	leafExtent := uint64(storeio.CommonPrimaryLeafMaxExtentBytes)
	if leafCount > math.MaxUint64/leafExtent {
		return 0, false
	}
	leafBytes := leafCount * leafExtent
	primaryMetadataBytes := uint64(
		storeio.GlobalTabletCatalogLocatorBytes +
			storeio.SegmentedTabletRouterAnchorPageBytes +
			storeio.GlobalTabletCatalogTabletBytes +
			2*storeio.GlobalTabletCatalogNodeBytes +
			storeio.GlobalTabletCatalogRootBytes,
	)
	freePageBytes := uint64(c.options.PageSize)
	freePageCount := uint64(c.options.freeFoldLimit + freeMetadataPages)
	if freePageBytes != 0 && freePageCount > math.MaxUint64/freePageBytes {
		return 0, false
	}
	physicalMetadataBytes, ok := primaryTailAddCharge(
		primaryMetadataBytes, freePageCount*freePageBytes,
	)
	if !ok {
		return 0, false
	}
	physicalBound, ok := primaryTailAddCharge(leafBytes, physicalMetadataBytes)
	if !ok || physicalBound > c.options.maxTransactionPhysicalBytes {
		return 0, false
	}
	return physicalBound, true
}

// primaryTailFoldResidentResourceCharge maps the same bounded transaction
// page mix into the page cache's resident classes. Persisted routing extents
// have fixed widths which may exceed MaxPageSize; cache admission follows its
// own configured class geometry instead.
func (c *Table) primaryTailFoldResidentResourceCharge(leaves int) (uint64, bool) {
	if c == nil || leaves < 2 {
		return 0, false
	}
	var charge uint64
	addPageClass := func(count int, length uint32) bool {
		if count < 0 || c.cache == nil {
			return false
		}
		perPage := c.cache.ReservationBytes(length)
		if perPage == 0 || uint64(count) > math.MaxUint64/perPage {
			return false
		}
		var ok bool
		charge, ok = primaryTailAddCharge(charge, uint64(count)*perPage)
		return ok
	}
	if !addPageClass(leaves, uint32(storeio.CommonPrimaryLeafMaxExtentBytes)) ||
		c.primaryExactActive() && !addPageClass(c.options.exactIndexPages, uint32(c.options.MaxPageSize)) ||
		!addPageClass(1, storeio.GlobalTabletCatalogLocatorBytes) ||
		!addPageClass(1, storeio.SegmentedTabletRouterAnchorPageBytes) ||
		!addPageClass(1, storeio.GlobalTabletCatalogTabletBytes) ||
		!addPageClass(2, storeio.GlobalTabletCatalogNodeBytes) ||
		!addPageClass(1, storeio.GlobalTabletCatalogRootBytes) ||
		!addPageClass(
			c.options.freeFoldLimit+storeio.FreeLogMaxIndexPages+
				storeio.FreeLogMaxDeltaPages,
			uint32(c.options.PageSize),
		) {
		return 0, false
	}
	return charge, true
}

func (c *Table) primaryTailBatchReservationBytes(extra uint64) (uint64, bool) {
	total, ok := primaryTailAddCharge(extra, c.batchPrimaryOverflowDirty)
	if !ok {
		return 0, false
	}
	for index := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[index]
		if leaf.skip {
			continue
		}
		total, ok = primaryTailAddCharge(
			total, c.cache.ReservationBytes(uint32(leaf.imageLength)),
		)
		if !ok {
			return 0, false
		}
	}
	return total, true
}

func (c *Table) primaryTailBatchBaseRows(
	state *fileStoreState, leaf *primaryBatchLeaf,
) ([]storeio.CommonPrimaryLeafRecord, storeio.PageLease, error) {
	if state == nil || leaf == nil {
		return nil, storeio.PageLease{}, storeio.ErrInvalidWrite
	}
	ref := leaf.resident.Ref
	if c.primaryTailSplit != nil {
		if leaf.tailLineageIndex < 0 ||
			leaf.tailLineageIndex >= len(c.primaryTailSplit.leaves) {
			return nil, storeio.PageLease{}, storeio.ErrSegmentedTabletRouterCorrupt
		}
		ref = c.primaryTailSplit.leaves[leaf.tailLineageIndex].volatile
	} else if leaf.pendingIndex >= 0 &&
		leaf.pendingIndex < len(c.primaryPendingParents) {
		if volatile := c.primaryPendingParents[leaf.pendingIndex].volatileRef; volatile != (storeio.PageRef{}) {
			ref = volatile
		}
	}
	lease, err := c.cache.Acquire(ref)
	if err != nil {
		return nil, storeio.PageLease{}, err
	}
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		lease.Release()
		return nil, storeio.PageLease{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, leaf.resident.Bucket,
	)
	if !ok {
		lease.Release()
		return nil, storeio.PageLease{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	rows, err := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
	if err != nil {
		lease.Release()
		return nil, storeio.PageLease{}, err
	}
	return rows, lease, nil
}

func (c *Table) validatePrimaryTailAppendOnly(
	leaf *primaryBatchLeaf, baseRows []storeio.CommonPrimaryLeafRecord,
) error {
	if leaf == nil || len(baseRows) == 0 {
		return ErrCheckpointGroupPressure
	}
	for index := range baseRows {
		if baseRows[index].Value.IsOverflow() {
			return ErrCheckpointGroupPressure
		}
	}
	maximum := baseRows[len(baseRows)-1].Key
	for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
		mutation := &c.batchPrimaryMutations[mutationAt]
		if mutation.remove || mutation.found ||
			bytes.Compare(mutation.key, maximum) <= 0 {
			return ErrCheckpointGroupPressure
		}
	}
	return nil
}

func (c *Table) preparePrimaryTailBatchUpdateLocked(
	state *fileStoreState, generation uint64,
) (stagedPrimaryBatch, error) {
	if !c.primaryTailBatchCandidate(state, !c.primaryExactActive()) ||
		c.primaryTailSplit == nil || len(c.batchPrimaryLeaves) != 1 {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	leaf := &c.batchPrimaryLeaves[0]
	if !leaf.tailAppendOnly {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	if generation != state.root.Generation+1 ||
		leaf.frameGen != generation || leaf.nextLeaf.Generation != generation {
		return stagedPrimaryBatch{}, storeio.ErrGenerationOrder
	}
	var lineage *primaryTailSplitLineage
	if c.primaryExactActive() {
		lineage = c.nextIndexedTail()
	} else {
		lineage = new(primaryTailSplitLineage)
	}
	leaves := append(lineage.leaves[:0], c.primaryTailSplit.leaves...)
	*lineage = *c.primaryTailSplit
	lineage.leaves = leaves
	if len(lineage.leaves) < 2 {
		return stagedPrimaryBatch{}, storeio.ErrSegmentedTabletRouterCorrupt
	}

	last := len(lineage.leaves) - 1
	previous := lineage.leaves[last].volatile
	if previous == (storeio.PageRef{}) || leaf.resident.Ref != previous ||
		leaf.pending.volatileRef != previous {
		return stagedPrimaryBatch{}, storeio.ErrSegmentedTabletRouterCorrupt
	}
	lineage.leaves[last].volatile = leaf.nextLeaf
	lineage.source.volatileRef = storeio.PageRef{}
	metadata, ok := lineage.metadataCharge()
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	lineage.chargedBytes = metadata
	lineage.peakChargedBytes = max(
		lineage.peakChargedBytes, metadata,
	)
	nextDocumentCount, ok := fileLogicalDocumentCount(
		state.root.DocumentCount, leaf.docDelta,
	)
	if !ok {
		return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
	}
	stage := c.tailStage(previous)
	stage.nextLineage = lineage
	stage.nextFileEnd = c.batchPrimaryFileEnd
	stage.nextLogicalID = c.batchPrimaryNextLogicalID
	stage.nextDocumentCount = nextDocumentCount
	stage.documentCountDelta = leaf.docDelta
	stage.updatedRoute = leaf.resident
	stage.updatedRef = leaf.nextLeaf
	leaf.pending = lineage.source
	leaf.pending.volatileRef = previous
	leaf.pendingIndex = 0 // the original source parent represents the lineage
	extra, ok := c.primaryTailSplitAdmissionCharge(stage.nextLineage, 0)
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	stage.reservationBytes, ok = c.primaryTailBatchReservationBytes(extra)
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	if _, err := c.ensurePrimaryBatchCapacityWithPolicy(
		!c.primaryExactActive(), extra, false,
	); err != nil {
		return stagedPrimaryBatch{}, err
	}
	if !c.recordPrimaryTailAdmissionPeak(stage.reservationBytes) {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
	if err := c.admitPrimaryBatchOverflow(); err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, err
	}
	if err := c.admitPrimaryBatchLeaves(); err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, err
	}
	return stagedPrimaryBatch{
		state: state, generation: generation,
		tailSplit: stage, live: true,
	}, nil
}
