package durable

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// planPrimaryBatch validates and routes every WriteBatch entry, groups the
// mutations by the leaf they land in, and builds the batch's journal record —
// every entry in WriteBatch order, so replay reproduces the group. An absent-key
// delete is still journaled (it replays as a harmless no-op) but produces no leaf
// change; the build discovers that and skips it. Nothing here mutates state, so a
// validation error rejects the whole batch with nothing done.
func (c *Table) planPrimaryBatch(state *fileStoreState, batch *WriteBatch) error {
	c.batchPrimaryLeaves = c.batchPrimaryLeaves[:0]
	c.batchPrimaryMutations = c.batchPrimaryMutations[:0]
	c.batchJournalPlan = storeio.RecoveryBatchPlan{}
	c.batchJournalEntries = c.batchJournalEntries[:0]
	c.batchOldRawArena = c.batchOldRawArena[:0]
	if err := c.canonicalizePrimaryBatchValues(batch); err != nil {
		return err
	}
	needJournalEntries := !c.walBackedCheckpointGroup() || len(c.options.uniqueIndexIDs) != 0
	c.batchPrimaryMutations = slices.Grow(c.batchPrimaryMutations, len(batch.entries))
	if needJournalEntries {
		c.batchJournalEntries = slices.Grow(c.batchJournalEntries, len(batch.entries))
	}
	for ei := range batch.entries {
		entry := batch.entries[ei]
		key := batch.key(entry)
		if len(key) == 0 || len(key) > c.options.MaxKeyBytes ||
			len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return ErrKeyTooLarge
		}
		var value []byte
		if !entry.remove {
			value = batch.value(entry)
			if len(value) == 0 || len(value) > c.options.MaxDocumentBytes {
				return ErrDocumentTooLarge
			}
		}
		resident, err := c.currentPrimaryResidentRoute(state, key)
		if err != nil {
			return err
		}
		c.batchPrimaryMutations = append(c.batchPrimaryMutations, primaryBatchMutation{
			key: key, value: value, resident: resident, remove: entry.remove,
		})
		if needJournalEntries {
			kind := uint16(storeio.RecoveryRecordKindPut)
			var journalValue []byte
			if entry.remove {
				kind = storeio.RecoveryRecordKindDelete
			} else {
				journalValue = value
			}
			c.batchJournalEntries = append(c.batchJournalEntries, storeio.RecoveryBatchEntry{
				Kind: kind, Key: key, Value: journalValue,
			})
		}
	}
	if needJournalEntries {
		// Atomic and conditional journal batches use a canonical strict key order.
		// WriteBatch has already deduplicated keys, and final-key mutations commute,
		// so this changes neither the published state nor generation semantics.
		slices.SortFunc(
			c.batchJournalEntries,
			func(a, b storeio.RecoveryBatchEntry) int {
				return bytes.Compare(a.Key, b.Key)
			},
		)
	}
	// The WriteBatch already deduplicated keys. Sort by the full stable bucket
	// identity and key, then form leaf ranges in one pass. This avoids the old
	// O(batch*touched-leaves) linear leaf lookup for dispersed batches and turns
	// final-image construction into one linear merge per leaf.
	slices.SortFunc(
		c.batchPrimaryMutations,
		func(a, b primaryBatchMutation) int {
			if a.resident.Bucket < b.resident.Bucket {
				return -1
			}
			if a.resident.Bucket > b.resident.Bucket {
				return 1
			}
			return bytes.Compare(a.key, b.key)
		},
	)
	leafIndex := -1
	var previousBucket storeio.BucketID
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if leafIndex < 0 || mutation.resident.Bucket != previousBucket {
			c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
				resident: mutation.resident, firstKey: mutation.key,
				pendingIndex: c.primaryPendingParentIndex(
					mutation.resident.Bucket,
				),
				tailLineageIndex: c.primaryTailSplitLeafIndex(
					mutation.resident.Bucket,
				),
				mutationAt: i, mutationEnd: i + 1,
			})
			leafIndex++
			previousBucket = mutation.resident.Bucket
		} else {
			c.batchPrimaryLeaves[leafIndex].mutationEnd = i + 1
		}
	}
	return c.planPrimaryBatchOverflow(state)
}

// planPrimaryBatchOverflow assigns every new out-of-line value a stable volatile
// PageRef range. It performs no cache admission: the complete batch can still be
// rejected for topology, journal, retirement, or cache pressure without leaving
// a dirty frame behind. All chains precede all rewritten leaves, making one
// monotonically checked FileEnd interval sufficient for the generation.
func (c *Table) planPrimaryBatchOverflow(state *fileStoreState) error {
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	running := state.fileEnd
	if len(c.primaryPendingParents) == 0 {
		var reserveErr error
		running, reserveErr = c.primaryVolatileReservationEnd(running)
		if reserveErr != nil {
			return reserveErr
		}
	}
	nextLogicalID := state.root.NextLogicalID
	c.batchPrimaryOverflowPages = 0
	c.batchPrimaryOverflowQuanta = 0
	c.batchPrimaryOverflowDirty = 0
	c.resetBatchOverflowPrepared(0)
	if c.isColumnar() {
		for i := range c.batchPrimaryMutations {
			mutation := &c.batchPrimaryMutations[i]
			mutation.stored = storeio.CommonPrimaryLeafValue{}
			if !mutation.remove {
				mutation.stored.Inline = mutation.value
			}
		}
		c.batchPrimaryOverflowFileEnd = running
		c.batchPrimaryNextLogicalID = nextLogicalID
		return nil
	}
	arenaBytes := 0
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if mutation.remove || c.primaryOverflowValueIsInline(len(mutation.value)) {
			continue
		}
		bound, ok := c.primaryOverflowCompressBound(len(mutation.value))
		if !ok || arenaBytes > math.MaxInt-bound {
			return storeio.ErrInvalidWrite
		}
		arenaBytes += bound
	}
	c.resetBatchOverflowPrepared(arenaBytes)
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		mutation.stored = storeio.CommonPrimaryLeafValue{}
		if mutation.remove {
			continue
		}
		if c.primaryOverflowValueIsInline(len(mutation.value)) {
			mutation.stored.Inline = mutation.value
			continue
		}
		head, bytes, dirtyBytes, pages, err := c.planPreparedPrimaryOverflowChain(
			mutation.value, generation, running, nextLogicalID,
		)
		if err != nil {
			return err
		}
		mutation.stored.Overflow = head
		if running > math.MaxUint64-bytes ||
			uint64(pages) > math.MaxUint64-nextLogicalID ||
			c.batchPrimaryOverflowDirty > math.MaxUint64-dirtyBytes {
			return storeio.ErrInvalidWrite
		}
		running += bytes
		nextLogicalID += uint64(pages)
		if pages > math.MaxInt-c.batchPrimaryOverflowPages {
			return storeio.ErrInvalidWrite
		}
		c.batchPrimaryOverflowPages += pages
		if bytes == uint64(pages)*uint64(c.options.PageSize) {
			// Every page of this chain is one quantum.
			c.batchPrimaryOverflowQuanta += pages
		}
		c.batchPrimaryOverflowDirty += dirtyBytes
	}
	c.batchPrimaryOverflowFileEnd = running
	c.batchPrimaryNextLogicalID = nextLogicalID
	return nil
}

func (c *Table) primaryBatchHasLiveLeaf() bool {
	for i := range c.batchPrimaryLeaves {
		if !c.batchPrimaryLeaves[i].skip {
			return true
		}
	}
	return false
}

// ensurePrimaryBatchCapacity reserves everything the batch's publish will consume
// before it admits a single frame, checkpointing to make room exactly as the
// single-document path does. It reports whether it checkpointed, because a
// checkpoint moves the published cut and the caller must re-plan. This runs
// after the read-only leaf/overflow plan, so every byte and retirement is exact:
//
//   - one pending-parent slot per newly touched leaf (a checkpoint drains the set);
//   - room in the preallocated journal for the whole batch record;
//   - dirty-cache room for every rounded overflow extent and encoded leaf frame;
//   - deferred retirement room for superseded leaves and volatile overflow pages;
//   - durable retirement room for every superseded on-device overflow page;
//   - admission bookkeeping for every new chain page and leaf.
func (c *Table) ensurePrimaryBatchCapacity(conditional bool) (bool, error) {
	return c.ensurePrimaryBatchCapacityWithCharge(conditional, 0)
}

// ensurePrimaryBatchCapacityWithCharge reserves ordinary batch resources and
// a caller-supplied bounded metadata allowance from the same dirty-capacity
// headroom. It prevents tail-router/fold reservations from being treated as a
// second independent budget beside the pending leaf frames.
func (c *Table) ensurePrimaryBatchCapacityWithCharge(
	conditional bool, extraCharge uint64,
) (bool, error) {
	return c.ensurePrimaryBatchCapacityWithPolicy(conditional, extraCharge, true)
}

func (c *Table) ensurePrimaryBatchCapacityWithPolicy(
	conditional bool, extraCharge uint64, checkpointOnPressure bool,
) (bool, error) {
	before := c.automaticCheckpoints.Load()
	// Retired immutable routers consume metadata headroom just like page-cache
	// dirty frames. Reclaim them before calculating every batch admission; a
	// held reader keeps the charge live through the reader fence.
	c.clearPrimaryVolatileRetiredLocked()
	newDistinct := 0
	liveLeaves := 0
	volatileRetirements := len(c.batchPrimaryOverflowVolatile)
	requiredDirty := c.batchPrimaryOverflowDirty
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		liveLeaves++
		if leaf.pendingIndex < 0 {
			newDistinct++
		}
		if leaf.pending.volatileRef != (storeio.PageRef{}) {
			volatileRetirements++
		}
		reserved := c.cache.ReservationBytes(uint32(leaf.imageLength))
		if requiredDirty > math.MaxUint64-reserved {
			return false, storeio.ErrInvalidWrite
		}
		requiredDirty += reserved
	}
	if requiredDirty > math.MaxUint64-extraCharge {
		return false, storeio.ErrInvalidWrite
	}
	requiredDirty += extraCharge
	historyCharge := c.primaryTailRetiredRouterBytes.Load()
	if requiredDirty > math.MaxUint64-historyCharge {
		return false, storeio.ErrInvalidWrite
	}
	requiredDirty += historyCharge
	if !c.reservePrimaryParents(len(c.primaryPendingParents) + newDistinct) {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		return true, nil
	}
	// A bypassed lane reserves no journal room below; this is its cadence.
	if checkpointed, err := c.ensureBypassedFoldHeadroomLocked(
		requiredDirty, checkpointOnPressure,
	); err != nil || checkpointed {
		return checkpointed, err
	}
	var journalErr error
	if !conditional && !checkpointOnPressure {
		// The indexed append lane may neither checkpoint nor grow the
		// journal between proving the source and admitting its replacement.
		plan, err := c.prepareJournalBatchLocked()
		if err != nil {
			return false, err
		}
		if !c.journal.PreparedBatchFitsAllocated(plan) {
			return false, ErrCheckpointGroupPressure
		}
	} else if conditional {
		if checkpointOnPressure {
			journalErr = c.ensurePrimaryBatchConditionalJournalRoom(c.batchJournalEntries)
		} else {
			journalErr = c.ensurePrimaryBatchConditionalJournalRoomNoCheckpoint(
				c.batchJournalEntries,
			)
		}
	} else {
		journalErr = c.ensurePrimaryBatchJournalRoom()
	}
	if journalErr != nil {
		return false, journalErr
	}
	if c.automaticCheckpoints.Load() != before {
		return true, nil
	}
	if c.cache.DirtyCapacityAvailable() < requiredDirty {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		// The checkpoint may have retired the lineage router history and then
		// swept it if no reader remained. Recompute that component before testing
		// the post-checkpoint admission instead of retaining a stale reservation.
		requiredDirty -= historyCharge
		c.clearPrimaryVolatileRetiredLocked()
		historyCharge = c.primaryTailRetiredRouterBytes.Load()
		if requiredDirty > math.MaxUint64-historyCharge {
			return false, storeio.ErrInvalidWrite
		}
		requiredDirty += historyCharge
		if c.cache.DirtyCapacityAvailable() < requiredDirty {
			return false, fmt.Errorf(
				"%w: ordered primary batch needs %d dirty bytes",
				storeio.ErrPageCachePinned, requiredDirty,
			)
		}
		return true, nil
	}
	// Bytes are not placement: the window this batch leaves must still fit its
	// fold extent by extent (see store_file_fold_placement.go).
	if relieved, err := c.ensurePrimaryFoldPlacementLocked(primaryFoldWrite{
		place: liveLeaves + c.batchPrimaryOverflowPages -
			c.batchPrimaryOverflowQuanta,
		placeValues: c.batchPrimaryOverflowQuanta,
		superseded:  volatileRetirements,
		batch:       true,
	}, checkpointOnPressure); err != nil || relieved {
		return relieved, err
	}
	// primaryPendingOverflowRetire grows lazily up to MaxRetiredExtents before
	// admission; check the configured bound here and reserve concrete slice
	// capacity below so post-publish appends never allocate or fail.
	if len(c.batchPrimaryOverflowDurable) > c.options.MaxRetiredExtents {
		return false, fmt.Errorf(
			"%w: ordered primary batch durable overflow retirements %d",
			storeio.ErrRetiredExtentCapacity,
			len(c.batchPrimaryOverflowDurable),
		)
	}
	if len(c.primaryPendingOverflowRetire)+
		len(c.batchPrimaryOverflowDurable) > c.options.MaxRetiredExtents {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		return true, nil
	}
	volatileNeeded := len(c.primaryVolatileRetired) + volatileRetirements
	if volatileNeeded > c.options.MaxRetiredExtents {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		c.retirementPressureCheckpoints.Add(1)
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.clearPrimaryVolatileRetiredLocked()
		volatileNeeded = len(c.primaryVolatileRetired) + volatileRetirements
		if volatileNeeded > c.options.MaxRetiredExtents {
			return false, c.absorbRetirementPressure(fmt.Errorf(
				"%w: buffered primary volatile-reference capacity %d",
				storeio.ErrRetiredExtentCapacity,
				c.options.MaxRetiredExtents,
			))
		}
		c.automaticCheckpoints.Add(1)
		return true, nil
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		volatileNeeded,
	); err != nil {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		return false, c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}
	if len(c.batchPrimaryOverflowDurable) != 0 {
		if err := c.ensurePrimaryPendingOverflowRetireCapacityLocked(
			len(c.primaryPendingOverflowRetire) + len(c.batchPrimaryOverflowDurable),
		); err != nil {
			return false, err
		}
	}
	if liveLeaves > math.MaxInt-c.batchPrimaryOverflowPages {
		return false, storeio.ErrInvalidWrite
	}
	requiredFrames := c.batchPrimaryOverflowPages + liveLeaves
	if requiredFrames > cap(c.batchPrimaryAdmitted) {
		c.batchPrimaryAdmitted = slices.Grow(
			c.batchPrimaryAdmitted,
			requiredFrames-len(c.batchPrimaryAdmitted),
		)
	}
	return false, nil
}
