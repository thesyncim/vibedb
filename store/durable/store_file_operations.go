package durable

import (
	"errors"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Put inserts or replaces one document or opaque value. Every table is an
// ordered primary graph. Eligible JSON inline mutations use its bounded row
// overlay; structural, indexed, overflow, and pressure paths use routed
// copy-on-write.
//
// key is borrowed for the duration of the call and not retained after it
// returns: the store copies it wherever it stages the key (leaf frame,
// recovery-journal record). Callers may reuse or mutate the backing array as
// soon as Put returns.
func (c *Table) Put(key []byte, src []byte) (created bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return false, err
	}
	if c.isColumnar() {
		existed, checkErr := c.ContainsKey(key)
		if checkErr != nil {
			return false, checkErr
		}
		if err := c.Update(func(batch *WriteBatch) error {
			return batch.Put(key, src)
		}); err != nil {
			return false, err
		}
		return !existed, nil
	}
	handled, concurrentCreated, concurrentErr :=
		c.tryConcurrentPrimaryPut(key, src)
	if handled {
		return concurrentCreated, nil
	}
	if errors.Is(concurrentErr, errConcurrentPrimaryPressure) {
		// Exactly one member of a pressure cohort takes the exclusive fold/retry.
		// Later members first retry the fast lane after that fold, so a full
		// overlay cannot turn one combined group into N queued writer.Lock calls.
		c.primaryConcurrentPressure.Lock()
		handled, concurrentCreated, concurrentErr =
			c.tryConcurrentPrimaryPut(key, src)
		if handled {
			c.primaryConcurrentPressure.Unlock()
			return concurrentCreated, nil
		}
		if concurrentErr != nil &&
			!errors.Is(concurrentErr, errConcurrentPrimaryPressure) {
			c.primaryConcurrentPressure.Unlock()
			return false, concurrentErr
		}
		created, err = c.putPrimaryInRAM(key, src, nil)
		if err == nil {
			c.concurrentPrimaryFallbacks.Add(1)
		}
		c.primaryConcurrentPressure.Unlock()
		return created, err
	}
	if concurrentErr != nil {
		return false, concurrentErr
	}
	if len(src) > 0 && c.shouldQueuePrimaryMutation(key, src) {
		created, _, err = c.submitPrimaryMutation(
			primaryMutationPut, key, src,
		)
		return created, err
	}
	created, err = c.putPrimaryInRAM(key, src, nil)
	return created, err
}

// PutIfAbsent atomically inserts key->src only if key does not currently exist,
// returning created=false with err=nil on duplicate key. Concurrent writers
// coalesce into the synchronous leader-follower group-commit batch.
func (c *Table) PutIfAbsent(key []byte, src []byte) (created bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return false, err
	}
	if c.isColumnar() {
		err = c.Update(func(batch *WriteBatch) error {
			existed, checkErr := c.ContainsKey(key)
			if checkErr != nil || existed {
				return checkErr
			}
			if putErr := batch.Put(key, src); putErr != nil {
				return putErr
			}
			created = true
			return nil
		})
		if err != nil {
			return false, err
		}
		return created, nil
	}
	if len(src) > 0 && c.shouldQueuePrimaryMutation(key, src) {
		created, _, err = c.submitPrimaryMutation(
			primaryMutationPutIfAbsent, key, src,
		)
		return created, err
	}
	created, err = c.putIfAbsentPrimaryDirect(key, src)
	return created, err
}

// Delete removes one document by key through the routed ordered-primary path.
// key is borrowed for the call only; the store copies it where it stages a
// tombstone (recovery-journal record).
func (c *Table) Delete(key []byte) (deleted bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return false, err
	}
	if c.isColumnar() {
		existed, checkErr := c.ContainsKey(key)
		if checkErr != nil {
			return false, checkErr
		}
		if !existed {
			return false, nil
		}
		if err := c.Update(func(batch *WriteBatch) error {
			return batch.Delete(key)
		}); err != nil {
			return false, err
		}
		return true, nil
	}
	handled, concurrentDeleted, concurrentErr :=
		c.tryConcurrentPrimaryDelete(key)
	if handled {
		return concurrentDeleted, nil
	}
	if errors.Is(concurrentErr, errConcurrentPrimaryPressure) {
		c.primaryConcurrentPressure.Lock()
		handled, concurrentDeleted, concurrentErr =
			c.tryConcurrentPrimaryDelete(key)
		if handled {
			c.primaryConcurrentPressure.Unlock()
			return concurrentDeleted, nil
		}
		if concurrentErr != nil &&
			!errors.Is(concurrentErr, errConcurrentPrimaryPressure) {
			c.primaryConcurrentPressure.Unlock()
			return false, concurrentErr
		}
		deleted, err = c.deletePrimaryWithEmptyReclaim(key)
		if err == nil && deleted {
			c.concurrentPrimaryFallbacks.Add(1)
		}
		c.primaryConcurrentPressure.Unlock()
		return deleted, err
	}
	if concurrentErr != nil {
		return false, concurrentErr
	}
	if c.shouldQueuePrimaryMutation(key, nil) {
		_, deleted, err = c.submitPrimaryMutation(
			primaryMutationDelete, key, nil,
		)
		return deleted, err
	}
	deleted, err = c.deletePrimaryWithEmptyReclaim(key)
	return deleted, err
}

// StateMetrics is one coherent, constant-size observation of reader-visible
// table state and its crash-safe watermark.
type StateMetrics struct {
	Documents           uint64
	PublishedGeneration uint64
	DurableGeneration   uint64
}

// StateMetrics samples one coherent logical view while holding only the narrow
// visibility mutex. A packed buffered overlay may advance publication and
// document count ahead of the physical root, so the logical cut—not the root
// alone—is authoritative. The durability watermark is capped at that sampled
// publication. This method never takes the writer lock or gathers heavyweight
// cache, queue, lease, or reclaimer statistics.
func (c *Table) StateMetrics() StateMetrics {
	if c == nil {
		return StateMetrics{}
	}
	c.visibilityMu.Lock()
	defer c.visibilityMu.Unlock()
	view := c.visibleLogicalViewNoError()
	if view.state == nil {
		return StateMetrics{}
	}
	published := view.generation
	durable := uint64(0)
	if c.committer != nil {
		durable = max(
			c.committer.DurableGeneration(),
			c.journalDeltaGeneration.Load(),
		)
	}
	return StateMetrics{
		Documents:           view.documentCount,
		PublishedGeneration: published,
		DurableGeneration:   min(durable, published),
	}
}

// DurableGeneration returns the newest crash-safe generation.
func (c *Table) DurableGeneration() uint64 {
	if c == nil || c.committer == nil {
		return 0
	}
	return max(
		c.committer.DurableGeneration(),
		c.journalDeltaGeneration.Load(),
	)
}

// Stats reports configured residency, page I/O, prefetch, durability queue,
// snapshot, and reclamation pressure without performing file I/O.
func (c *Table) Stats() Stats {
	if c == nil {
		return Stats{}
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.cache == nil || c.committer == nil || c.reclaimer == nil {
		return Stats{}
	}
	cache := c.cache.Stats()
	commit := c.committer.Stats()
	view := c.visibleLogicalViewNoError()
	state := view.state
	current := uint64(0)
	if state != nil {
		current = view.generation
	}
	leases := c.leases.Stats(current)
	retired := c.reclaimer.Stats()
	overlay := c.overlay().stats()
	tinSaves, tinSaveErrors, _ := c.tinSidecarSaveStats()
	tinCompactions, tinCompactionErrors, _ := c.tinCompactStats()
	concurrentPrimaryScratch := c.primaryConcurrentContexts.capacityBytes()
	if c.primaryConcurrentStripes != nil {
		concurrentPrimaryScratch += uint64(unsafe.Sizeof(*c.primaryConcurrentStripes))
		concurrentPrimaryScratch += uint64(unsafe.Sizeof(c.primaryOverlayPublish))
	}
	syncs := c.syncCounters.Snapshot()
	stats := Stats{
		CacheStats: CacheStats{
			CapacityBytes:                      cache.CapacityBytes + overlay.capacityBytes,
			PhysicalCapacityBytes:              c.options.PhysicalCapacityBytes,
			PhysicalHighWaterBytes:             c.physicalHighWater,
			ResidentBytes:                      cache.ResidentBytes + overlay.arenaBytes,
			PrimaryTailSplitCurrentChargeBytes: c.primaryTailCurrentChargeBytes.Load(),
			PrimaryTailSplitPeakChargeBytes:    c.primaryTailPeakChargeBytes.Load(),
			ReservedBytes:                      cache.ReservedBytes + overlay.capacityBytes,
			CommitCapacityBytes:                c.committer.StagingCapacityBytes(),
			PinnedPages:                        cache.PinnedPages,
			DirtyBytes:                         cache.DirtyBytes + overlay.logicalDirtyBytes,
			SnapshotFullScanCalls:              c.snapshotFullScanCalls.Load(),
			PageReads:                          cache.PageReads,
			ReadBytes:                          cache.ReadBytes,
			CacheHits:                          cache.CacheHits,
			CacheMisses:                        cache.Misses,
			CoalescedReads:                     cache.Coalesced,
			ReadErrors:                         cache.ReadErrors,
			PrefetchHits:                       cache.PrefetchHits,
			Evictions:                          cache.Evictions,
			PrefetchQueued:                     cache.PrefetchQueued,
			PrefetchDropped:                    cache.PrefetchDropped,
			PrefetchQueueDepth:                 cache.QueueDepth,
			ReadQueueDepth:                     cache.ReadQueueDepth,
			AsyncReadBatches:                   cache.AsyncReadBatches,
			LargestReadBatch:                   cache.LargestReadBatch,
		},
		CommitStats: CommitStats{
			PublishedGeneration: max(commit.PublishedGeneration, current),
			DurableGeneration: max(
				commit.DurableGeneration,
				c.journalDeltaGeneration.Load(),
			),
			CommitQueueDepth:              commit.QueuedGenerations,
			DeviceCommits:                 commit.DeviceCommits,
			CommittedBatches:              commit.CommittedBatches,
			SupersededRootWrites:          commit.SupersededRootWrites,
			SupersededRootBytes:           commit.SupersededRootBytes,
			TailWitnessWrites:             commit.TailWitnessWrites,
			TailWitnessBytes:              commit.TailWitnessBytes,
			PrewrittenPageWrites:          commit.PrewrittenPageWrites,
			PrewrittenPageBytes:           commit.PrewrittenPageBytes,
			AutomaticCheckpoints:          c.automaticCheckpoints.Load(),
			RetirementPressureCheckpoints: c.retirementPressureCheckpoints.Load(),
		},
		LargestCommitGroup:                    commit.LargestGroup,
		PrimaryOverlayFolds:                   c.primaryOverlayFolds.Load(),
		PrimaryOverlayMaterializationAttempts: c.primaryOverlayMaterializationAttempts.Load(),
		PrimaryOverlayMaterializations:        c.primaryOverlayMaterializations.Load(),
		PrimaryOverlayMaterializationFailures: c.primaryOverlayMaterializationFailures.Load(),
		PrimaryOverlayFoldNS:                  c.primaryOverlayFoldNS.snapshot(),
		PrimaryOverlayPressureFolds:           c.primaryOverlayPressureFolds.Load(),
		PrimaryOverlaySnapshotFolds:           c.primaryOverlaySnapshotFolds.Load(),
		PrimaryOverlayBarrierFolds:            c.primaryOverlayBarrierFolds.Load(),
		PrimaryOverlayCheckpointFolds:         c.primaryOverlayCheckpointFolds.Load(),
		PrimaryOverlayArenaBytes:              overlay.arenaBytes,
		PrimaryOverlayRetainedRecords:         overlay.retainedRecords,
		PrimaryOverlayDirtyBuckets:            overlay.dirtyBuckets,
		PrimaryOverlayReservedFoldBytes:       overlay.reservedFoldBytes,
		PrimaryOverlayDirtyBucketLimit:        overlay.dirtyBucketLimit,
		PrimaryOverlayDirtyByteLimit:          overlay.dirtyByteLimit,
		PrimaryCompactColumnPatchAttempts:     c.primaryCompactColumnPatchAttempts.Load(),
		PrimaryCompactColumnPatches:           c.primaryCompactColumnPatches.Load(),
		ConcurrentPrimaryScalarPatchAttempts:  c.concurrentPrimaryScalarPatchAttempts.Load(),
		ConcurrentPrimaryScalarPatches:        c.concurrentPrimaryScalarPatches.Load(),
		ConcurrentPrimaryReplaces:             c.concurrentPrimaryReplaces.Load(),
		ConcurrentPrimaryFallbacks:            c.concurrentPrimaryFallbacks.Load(),
		ConcurrentPrimaryPublishGroups:        c.concurrentPrimaryPublishGroups.Load(),
		ConcurrentPrimaryLargestPublishGroup:  c.concurrentPrimaryLargestPublishGroup.Load(),
		ConcurrentPrimaryStripeWaitNS:         c.concurrentPrimaryStripeWaitNS.snapshot(),
		ConcurrentPrimaryPublishGroupSize:     c.concurrentPrimaryPublishGroupSize.snapshot(),
		DeviceBytes:                           commit.DeviceBytes,
		JournalAcks:                           c.journalAcks.Load(),
		ChainAcks:                             c.chainAcks.Load(),
		JournalSyncs:                          c.journalSyncs.Load(),
		JournalLargestGroup:                   c.journalLargestGroup.Load(),
		JournalDeltaRecords:                   c.journalDeltaRecords.Load(),
		JournalDeltaBytes:                     c.journalDeltaBytes.Load(),
		JournalDeltaFullFallbacks:             c.journalDeltaFullFallbacks.Load(),
		Backend:                               Backend(commit.Backend),
		Durability:                            c.options.Durability,
		CheckpointStrength:                    c.options.CheckpointStrength,
		ReadBackend:                           Backend(cache.ReadBackend),
		DirectReads:                           c.directRead,
		DirectWrites:                          c.directWrite,
		MaterializationStats: MaterializationStats{
			MaterializedBatches:           commit.MaterializedBatches,
			MaterializationJournalBytes:   commit.MaterializationJournalBytes,
			MaterializationTargetBytes:    commit.MaterializationTargetBytes,
			MaterializationFullWriteBytes: commit.MaterializationFullWriteBytes,
			MaterializationBarriers:       commit.MaterializationBarriers,
			MaterializationAttempts:       c.materializationAttempts.Load(),
			MaterializationUpdates:        c.materializationUpdates.Load(),
			MaterializationFallbacks:      c.materializationFallbacks.Load(),
			MaterializationSnapshotSkips:  c.materializationSnapshotSkips.Load(),
			MaterializationBusySkips:      c.materializationBusySkips.Load(),
		},
		JournalStats: JournalStats{
			JournalGroupRecords:      c.journalGroupRecords.snapshot(),
			JournalGroupMutations:    c.journalGroupMutations.snapshot(),
			JournalGroupBytes:        c.journalGroupBytes.snapshot(),
			JournalGroupSyncNS:       c.journalGroupSyncNS.snapshot(),
			JournalStrictSyncs:       c.journalStrictSyncs.Load(),
			JournalStrictRecords:     c.journalStrictRecords.Load(),
			JournalStrictMutations:   c.journalStrictMutations.Load(),
			JournalStrictBytes:       c.journalStrictBytes.Load(),
			JournalStrictSyncNS:      c.journalStrictSyncNS.snapshot(),
			JournalDeltaCheckpoints:  c.journalDeltaCheckpoints.Load(),
			JournalDeltaBatchRecords: c.journalDeltaBatchRecords.snapshot(),
			JournalDeltaBatchBytes:   c.journalDeltaBatchBytes.snapshot(),
			JournalDeltaSyncNS:       c.journalDeltaSyncNS.snapshot(),
		},
		SyncStats: SyncStats{
			DeviceDataBarrierSyncs:      syncs.DataBarriers,
			DeviceRootSyncs:             syncs.RootSyncs,
			MaterializationBarrierSyncs: syncs.MaterializationBarriers,
			MaterializationRootSyncs:    syncs.MaterializationRootSyncs,
			JournalRecordSyncs:          syncs.JournalSyncs,
			JournalHeaderSyncs:          syncs.JournalHeaderSyncs,
		},
		StructuralStats: StructuralStats{
			PrimaryLeafSplitRequired:             c.primaryLeafSplitRequired.Load(),
			PrimaryEmptyLeaves:                   c.primaryEmptyLeaves.Load(),
			PrimaryLeafSplits:                    c.primaryLeafSplits.Load(),
			PrimaryEmptyReclaims:                 c.primaryEmptyReclaims.Load(),
			PrimaryLeafMerges:                    c.primaryLeafMerges.Load(),
			PrimaryMacroSplits:                   c.primaryMacroSplits.Load(),
			PrimaryTabletRoutingRebuilds:         c.primaryTabletRoutingRebuilds.Load(),
			PrimaryCatalogLeafSplits:             c.primaryCatalogLeafSplits.Load(),
			PrimaryCatalogBranchSplits:           c.primaryCatalogBranchSplits.Load(),
			PrimaryMacroSplitRequired:            c.primaryMacroSplitRequired.Load(),
			PrimarySplitMaxNS:                    c.primarySplitMaxNS.Load(),
			PrimaryEmptyReclaimMaxNS:             c.primaryEmptyReclaimMaxNS.Load(),
			PrimaryStructuralRoutingStagedBytes:  c.primaryStructuralRoutingStaged.Load(),
			PrimaryStructuralRoutingRetiredBytes: c.primaryStructuralRoutingRetired.Load(),
			PrimaryMutationScratchBytes: uint64(
				len(c.primaryLeafScratch)+len(c.primaryRootScratch),
			) + uint64(cap(c.primaryUnifiedReplacementScratch))*
				uint64(unsafe.Sizeof(storeio.CommonPrimaryUnifiedReplacement{})) +
				c.primaryUnifiedBuilder.CompactPatchCapacityBytes() +
				c.primaryNativeFoldAdditionalScratchBytes(),
			ConcurrentPrimaryScratchBytes: concurrentPrimaryScratch,
		},
		ReclaimStats: ReclaimStats{
			HolePunchRanges:        c.holePunchRanges.Load(),
			HolePunchBytes:         c.holePunchBytes.Load(),
			HolePunchSkippedRanges: c.holePunchSkippedRanges.Load(),
			HolePunchUnsupported:   c.holePunchUnsupported.Load(),
			HolePunchErrors:        c.holePunchErrors.Load(),
			RetiredExtentCapacity:  retired.Capacity,
			PendingRetiredExtents:  retired.Pending,
			PendingRetiredBytes:    retired.PendingBytes,
			ReusableExtents:        uint64(len(c.reusable)),
		},
		TinStats: TinStats{
			TinSidecarSaves:      tinSaves,
			TinSidecarSaveErrors: tinSaveErrors,
			TinCompactions:       tinCompactions - tinCompactionErrors,
			TinCompactionErrors:  tinCompactionErrors,
		},
		SnapshotStats: SnapshotStats{
			SnapshotCapacity:         leases.Capacity,
			ActiveSnapshots:          leases.Active,
			OldestSnapshotGeneration: leases.MinimumGeneration,
		},
	}
	if leases.Active != 0 && current > leases.MinimumGeneration {
		stats.OldestSnapshotAgeGenerations = current - leases.MinimumGeneration
	}
	if c.reusableBlock != nil {
		stats.ReusableCapacityBytes =
			uint64(cap(c.reusable)) * uint64(unsafe.Sizeof(storeio.FreeExtent{}))
		stats.ReusableIndexBytes = uint64(len(c.freeExtentMaxima)) * 8
		stats.RetiredIntervalIndexBytes = uint64(
			storeio.RetiredIntervalIndexStorageBytes(
				c.options.MaxRetiredExtents,
			),
		)
		stats.RetiredExtentArenaBytes = uint64(
			storeio.RetiredExtentStorageBytes(
				c.options.MaxRetiredExtents,
			),
		)
		stats.WriterScratchCapacityBytes = uint64(c.reusableBlock.Len()) -
			stats.ReusableCapacityBytes - stats.ReusableIndexBytes -
			stats.RetiredIntervalIndexBytes - stats.RetiredExtentArenaBytes
		if c.reusableBlock.OutsideHeap() {
			stats.WriterScratchExternalBytes = stats.WriterScratchCapacityBytes
			stats.ReusableExternalBytes = stats.ReusableCapacityBytes
			stats.ReusableIndexExternalBytes = stats.ReusableIndexBytes
			stats.RetiredIntervalIndexExternalBytes =
				stats.RetiredIntervalIndexBytes
			stats.RetiredExtentArenaExternalBytes =
				stats.RetiredExtentArenaBytes
		}
	}
	if c.freeScratchBlock != nil {
		stats.FreeScratchCapacityBytes = uint64(c.freeScratchBlock.Len())
		if c.freeScratchBlock.OutsideHeap() {
			stats.FreeScratchExternalBytes = stats.FreeScratchCapacityBytes
		}
		stats.FreeScratchLiveBytes =
			uint64(len(c.freeFenced)+len(c.freeImageScratch))*
				uint64(unsafe.Sizeof(storeio.FreeExtent{})) +
				uint64(len(c.freeFoldRanges))*uint64(unsafe.Sizeof([2]int{})) +
				uint64(len(c.freeFoldOrder))*uint64(unsafe.Sizeof(freeFoldSlot{}))
	}
	if c.materializationBlock != nil {
		stats.MaterializationScratchBytes =
			uint64(c.materializationBlock.Len())
	}
	for _, extent := range c.reusable {
		stats.ReusableBytes += extent.Length
	}
	if state != nil {
		stats.DocumentCount = view.documentCount
		stats.FileEnd = state.fileEnd
	}
	return stats
}
