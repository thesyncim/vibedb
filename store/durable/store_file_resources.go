package durable

import (
	"math"
	"os"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibedb/store"
)

// storeCommitterFactory constructs the persistence committer for a table.
// It is a package variable so durability crash tests can interpose a
// fault-injecting Device between the committer and the platform backend;
// production keeps the platform committer.
var storeCommitterFactory = storeio.NewCommitter

// newTableResources builds the committer and cache for a table.
// journalBacked is the recovered root contract on Open and the eager-journal
// contract Create is about to mint. Buffered-visible stores defer root
// publication regardless of whether their ordinary delta journal is still lazy;
// journal-backed synchronous stores defer too. Async-visible and a journal-less
// synchronous reopen leave the committer automatic because their mutations
// publish through (and, for sync, wait on) its root fence.
func newTableResources(
	file *os.File, options normalizedFileStoreOptions, storeID [16]byte,
	journalBacked bool,
) (*Table, error) {
	writeFile, directWrite, err := storeio.OpenPageCommitFile(file, storeio.DirectMode(options.WriteMode))
	if err != nil {
		return nil, err
	}
	var (
		committer     *storeio.Committer
		readFile      *os.File
		directRead    bool
		cache         *storeio.PageCache
		leases        *storeio.GenerationLeases
		reusableBlock *storemem.Block
		ready         bool
	)
	defer func() {
		if ready {
			return
		}
		if reusableBlock != nil {
			_ = reusableBlock.Close()
		}
		if leases != nil {
			_ = leases.Close()
		}
		if cache != nil {
			_ = cache.Close()
		}
		if readFile != nil && readFile != file {
			_ = readFile.Close()
		}
		if committer != nil {
			_ = committer.Close()
		}
		if writeFile != nil && writeFile != file {
			_ = writeFile.Close()
		}
	}()
	syncCounters := new(storeio.SyncCounters)
	syncDeferral := new(storeio.SyncDeferral)
	committer, err = storeCommitterFactory(writeFile, storeio.DeviceOptions{
		Backend: storeio.Backend(options.Backend), BufferCount: options.BufferCount,
		BufferSize: max(options.MaxPageSize, os.Getpagesize()), QueueDepth: options.BufferCount,
		CheckpointSync: storeio.CheckpointSync(options.CheckpointStrength),
		SyncCounters:   syncCounters,
		SyncDeferral:   syncDeferral,
	}, storeio.CommitterOptions{
		FrameNativeStaging: true,
		QueueSlots:         options.QueueSlots, MaxPagesPerBatch: options.maxTransactionPages,
		GroupLimit: options.GroupLimit, CoalesceDelay: options.CommitCoalesce,
		MaterializationDamageGranule: uint32(options.MaterializationDamageGranule),
		ManualCheckpoint: options.Durability == DurabilityBufferedVisible ||
			options.Durability == DurabilitySync && journalBacked,
		WakeByRingFD: storeio.WakeByRingFD,
	})
	if err != nil {
		return nil, err
	}
	readFile, directRead, err = storeio.OpenPageCacheFile(file, storeio.DirectMode(options.ReadMode))
	if err != nil {
		return nil, err
	}
	pageValidator := newFileStorePageValidator(
		uint32(options.PageSize), uint32(len(options.indexes)),
	)
	cache, err = storeio.NewPageCache(readFile, storeio.PageCacheOptions{
		PageSize: options.PageSize, MaxPageSize: options.MaxPageSize,
		ResidentBytes: options.ResidentBytes -
			int64(options.primaryUnifiedOverlayBytes),
		StoreID:       storeID,
		PrefetchQueue: options.PrefetchQueue, ReadConcurrency: options.ReadConcurrency,
		ReadQueueDepth: options.ReadQueueDepth,
		Backend:        storeio.Backend(options.Backend),
		ValidateLoaded: pageValidator.validateLoaded,
	})
	if err != nil {
		return nil, err
	}
	leases, err = storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{MaxLeases: options.MaxSnapshotLeases})
	if err != nil {
		return nil, err
	}
	extentSize := int(unsafe.Sizeof(storeio.FreeExtent{}))
	// Keep one bounded handoff batch beyond the retirement-table capacity. When
	// a long-held snapshot is released, refreshReusable can drain the full table
	// into this reserve before the next transaction consumes those extents. The
	// old equal-sized arenas deadlocked at exactly that boundary: neither side
	// had a slot in which to move the first extent.
	reusableCapacity := options.MaxRetiredExtents +
		min(options.MaxRetiredExtents, freeReclaimBatch)
	freeExtentMaximaCapacity :=
		storeio.FreeExtentIndexCapacity(reusableCapacity)
	retiredIntervalIndexBytes :=
		storeio.RetiredIntervalIndexStorageBytes(options.MaxRetiredExtents)
	retiredExtentArenaBytes :=
		storeio.RetiredExtentStorageBytes(options.MaxRetiredExtents)
	if reusableCapacity > math.MaxInt/extentSize ||
		freeExtentMaximaCapacity > (math.MaxInt-reusableCapacity*extentSize)/8 ||
		retiredIntervalIndexBytes == 0 || retiredExtentArenaBytes == 0 {
		return nil, store.ErrCheckpointTooLarge
	}
	reusableExtentBytes := reusableCapacity * extentSize
	reusableIndexBytes := freeExtentMaximaCapacity * 8
	reusableMetadataBytes := reusableExtentBytes + reusableIndexBytes
	retireScratchCapacity := options.maxTransactionPages +
		fileStorePointPrimaryRetirePages + 1 +
		storeio.FreeLogMaxChainPages + storeio.FreeLogMaxIndexPages +
		options.freeFoldLimit
	// Keep pointer-free writer scratch in the existing demand-paged
	// extent arena. Large transactions still have their full admission
	// budget, while small transactions touch only the used prefix.
	metaBytes, ok := checkedFileFreeScratchSum(reusableMetadataBytes, retiredExtentArenaBytes, retiredIntervalIndexBytes)
	layout := fileFreeScratchLayout{bytes: uintptr(metaBytes)}
	deltaCount, deltaOK := checkedFileFreeScratchSum(freePendingCapacity, options.maxTransactionPages, retireScratchCapacity)
	retireScratch := reserveWriterRegion[storeio.FreeExtent](&layout, retireScratchCapacity)
	retireRefScratch := reserveWriterRegion[storeio.PageRef](&layout, retireScratchCapacity)
	reuseJournal := reserveWriterRegion[storeio.ReuseEdit](&layout, options.maxTransactionPages)
	freeDeltas := reserveWriterRegion[storeio.FreeDelta](&layout, deltaCount)
	indexPerPage := storeio.FreeIndexRecordCapacity(uint32(options.PageSize))
	maxFreeSegments := storeio.FreeLogMaxIndexPages * indexPerPage
	freeSegments := reserveWriterRegion[storeio.FreeSegment](&layout, maxFreeSegments)
	freeNewSegments := reserveWriterRegion[storeio.FreeSegment](&layout, maxFreeSegments)
	freeIndexPages := reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxIndexPages)
	freeNewIndex := reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxIndexPages)
	freeDeltaPages := reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxChainPages)
	freeNewDelta := reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxDeltaPages)
	freeDirty := reserveWriterRegion[bool](&layout, maxFreeSegments)
	freeNamed := reserveWriterRegion[bool](&layout, maxFreeSegments)
	freeResident := reserveWriterRegion[bool](&layout, maxFreeSegments)
	freeReadBack := reserveWriterRegion[bool](&layout, maxFreeSegments)
	freeNewResident := reserveWriterRegion[bool](&layout, maxFreeSegments)
	freeRetired := reserveWriterRegion[bool](&layout, maxFreeSegments)
	freePending := reserveWriterRegion[storeio.FreeDelta](&layout, freePendingCapacity)
	freeSpill := reserveWriterRegion[storeio.FreeDelta](&layout, storeio.InlineFreeDeltaCapacity)
	freeFoldEdits := reserveWriterRegion[storeio.FreeDelta](&layout, freeFoldEditCapacity(options.freeFoldLimit))
	freeFoldEditsNext := reserveWriterRegion[storeio.FreeDelta](&layout, freeFoldEditCapacity(options.freeFoldLimit))
	freeNonResidentRanges := reserveWriterRegion[[2]uint64](&layout, maxFreeSegments)
	freeReclaimed := reserveWriterRegion[storeio.FreeExtent](&layout, freeReclaimBatch)
	retirementAbsorbed := reserveWriterRegion[storeio.FreeExtent](&layout, freeReclaimBatch)
	// Leaf rendering, raw mutation and compact encoding overlap. Reserve
	// disjoint byte ranges in the writer arena and leave unused pages cold.
	const leafExtent = storeio.CommonPrimaryLeafMaxExtentBytes
	leafAt, _, leafOK := layout.appendRegion(3*leafExtent, 1, 64)
	if !ok || !deltaOK || !leafOK || layout.bytes > math.MaxInt {
		return nil, store.ErrCheckpointTooLarge
	}
	reusableBlock, err = storemem.Allocate(int(layout.bytes))
	if err != nil {
		return nil, err
	}
	reusableArena := unsafe.Slice(
		(*storeio.FreeExtent)(unsafe.Pointer(unsafe.SliceData(reusableBlock.Bytes()))),
		reusableCapacity,
	)
	freeExtentMaxima := unsafe.Slice(
		(*uint64)(unsafe.Pointer(
			unsafe.SliceData(
				reusableBlock.Bytes()[reusableExtentBytes:reusableMetadataBytes],
			),
		)),
		freeExtentMaximaCapacity,
	)
	retiredExtentStorage := reusableBlock.Bytes()[reusableMetadataBytes : reusableMetadataBytes+retiredExtentArenaBytes]
	retiredIntervalIndexStorage := reusableBlock.Bytes()[reusableMetadataBytes+retiredExtentArenaBytes : metaBytes : metaBytes]
	readEpochs := storeio.NewReadEpochs()
	reclaimer, err := storeio.NewExtentReclaimer(
		leases,
		storeio.ExtentReclaimerOptions{
			MaxRetiredExtents:    options.MaxRetiredExtents,
			Epochs:               readEpochs,
			IntervalIndexStorage: retiredIntervalIndexStorage,
			RetiredExtentStorage: retiredExtentStorage,
		},
	)
	if err != nil {
		return nil, err
	}
	arena := reusableBlock.Bytes()
	leafStorage := fileFreeScratchSlice[byte](arena, leafAt, 3*leafExtent)
	var ownedRead *os.File
	if readFile != file {
		ownedRead = readFile
	}
	var ownedWrite *os.File
	if writeFile != file {
		ownedWrite = writeFile
	}
	pageSize := uint32(options.PageSize)
	deltaPerPage := storeio.FreeDeltaRecordCapacity(pageSize)
	imagePerPage := storeio.FreeImageRecordCapacity(pageSize)
	// The free set is capped at what the segment index can name, not at what one
	// image rewrite can hold. That is the whole change: the old cap was
	// FreeLogMaxImagePages*imagePerPage — sixteen pages, about 2,700 extents,
	// roughly 11 MiB of trackable free space at the 4 KiB page size — because a
	// fold rewrote the entire linked image and had to fit in one transaction.
	// At 4 KiB the index costs one page per 70 segments of 165 extents, so eight
	// index pages describe exactly 92,400 extents. The worst-case fold reserve
	// is 28 pages (8 index + 16 segment + 4 delta), and what must fit inside a
	// commit is a directory of the free set rather than the free set.
	//
	// A table that fragments past this ceiling still stalls reclamation and
	// eventually fails writes with ErrRetiredExtentCapacity, exactly as before;
	// the ceiling is simply much further away, and raising it again
	// is a policy edit against FreeLogMaxIndexPages rather than a redesign.
	// Half the index's capacity, because the durable set now carries the fenced
	// extents as well as the reusable ones: a retirement is written down by the
	// commit that makes it, so both halves have to fit the same image.
	freeSetLimit := min(reusableCapacity,
		storeio.FreeLogMaxIndexPages*indexPerPage*imagePerPage/2)
	// How many segments an open reads before it stops. Everything past this stays
	// on disk until something needs it, which is what keeps open time a function
	// of the working set rather than of the free set: at 165 extents per segment a
	// store with ninety thousand free extents has five hundred and forty-six of
	// them, and reading all of them costs half a megabyte before the first write.
	//
	// The arena is the natural bound. A resident segment's extents live in
	// c.reusable, so residency can never usefully exceed what that holds, and
	// capping it there means a store configured for a small free set does not
	// read a large one. The floor of four is so that a fresh store, whose whole
	// free set is a handful of segments, behaves exactly as it did before.
	freeResidentBudget := max(4, freeSetLimit/imagePerPage)
	freeFencedCapacity, freeImageScratchCapacity, ok :=
		checkedFileFreeScratchCounts(
			options.freeFoldLimit,
			imagePerPage,
			freeSetLimit,
			options.MaxRetiredExtents,
			options.maxTransactionPages,
		)
	var freeScratchLayout fileFreeScratchLayout
	if ok {
		freeScratchLayout, ok = planFileFreeScratch(
			freeFencedCapacity,
			freeImageScratchCapacity,
			options.freeFoldLimit,
			maxFreeSegments,
		)
	}
	if !ok || freeScratchLayout.bytes > uintptr(math.MaxInt) {
		return nil, store.ErrCheckpointTooLarge
	}
	concurrentContexts := newPrimaryConcurrentContextPool(options)
	var concurrentStripes *[primaryConcurrentStripeCount]primaryConcurrentStripe
	if concurrentContexts != nil {
		concurrentStripes = new(
			[primaryConcurrentStripeCount]primaryConcurrentStripe,
		)
	}
	collection := &Table{
		tableResources: tableResources{
			syncPointCuts: options.Durability == DurabilitySync &&
				!options.OpaqueValues && len(options.ColumnarCols) == 0 &&
				options.SealedRecoveryJournalBytes == 0,
			file:                      file,
			options:                   options,
			storeID:                   storeID,
			committer:                 committer,
			syncCounters:              syncCounters,
			syncDeferral:              syncDeferral,
			readFile:                  ownedRead,
			writeFile:                 ownedWrite,
			directRead:                directRead,
			directWrite:               directWrite,
			leases:                    leases,
			readEpochs:                readEpochs,
			reclaimer:                 reclaimer,
			pageValidator:             pageValidator,
			primaryConcurrentContexts: concurrentContexts,
			primaryConcurrentStripes:  concurrentStripes,
		},
		cache:             cache,
		holePunchDisabled: options.PhysicalCapacityBytes != 0,
		freeDirtyAll:      true,
		pendingVisible:    make([]*fileStoreState, fileVisibilitySlots(options.QueueSlots)),
		mutationCombiner: newPrimaryMutationCombiner(
			options.QueueSlots, options.MaxBatchDocuments, options.MaxBatchBytes,
		),
		tableRetirement: tableRetirement{
			// A fold retires the whole superseded chain on top of the commit's own
			// retirements, so the scratch reserves both.
			retireScratch:      retireScratch.empty(arena),
			retireRefScratch:   retireRefScratch.empty(arena),
			reusable:           reusableArena[:0],
			reuseJournal:       reuseJournal.empty(arena),
			reusableBlock:      reusableBlock,
			freeExtentMaxima:   freeExtentMaxima,
			freeReclaimed:      freeReclaimed.empty(arena),
			retirementAbsorbed: retirementAbsorbed.empty(arena),
		},
		tableLeafBuffers: tableLeafBuffers{
			primaryLeafScratch:         leafStorage[:leafExtent:leafExtent],
			primaryLeafMutationScratch: storeio.NewPrimaryLeafMutationScratchIn(leafStorage[leafExtent:]),
		},
		tableFreeSegments: tableFreeSegments{
			freeSegments:    freeSegments.empty(arena),
			freeNewSegments: freeNewSegments.empty(arena),
			freeIndexPages:  freeIndexPages.empty(arena),
			freeNewIndex:    freeNewIndex.empty(arena),
			freeDeltaPages:  freeDeltaPages.empty(arena),
			freeNewDelta:    freeNewDelta.empty(arena),
			freeDirty:       freeDirty.empty(arena),
			freeNamed:       freeNamed.empty(arena),
			freeResident:    freeResident.empty(arena),
			freeReadBack:    freeReadBack.empty(arena),
			freeNewResident: freeNewResident.empty(arena),
			freeRetired:     freeRetired.empty(arena),
			// A normal reclaim pulse retains every possible coalescing edit until the
			// commit selects a delta append or segmented fold. The separate delta
			// scratch also holds the transaction's reuse journal and complete
			// retirement set, so this decision allocates nothing on the Go heap.
			freePending: freePending.empty(arena),
			freeDeltas:  freeDeltas.empty(arena),
			freeSpill:   freeSpill.empty(arena),
			// A fold allocates at most its reserve of segment, index, and delta
			// pages, and each allocation states at most a delete and a set.
			freeFoldEdits:         freeFoldEdits.empty(arena),
			freeFoldEditsNext:     freeFoldEditsNext.empty(arena),
			freeNonResidentRanges: freeNonResidentRanges.empty(arena),
		},
		tableFreeLimits: tableFreeLimits{
			// The free-log fold arena (freeScratchBlock -> freeFenced,
			// freeImageScratch, freeFoldRanges, freeFoldOrder) and freeAllocMark are
			// materialized lazily on the first free-log fold, segment promotion,
			// reuse-delta write, or hole-punch pass so idle tables keep zero
			// fold-scratch RAM.
			freeSetLimit:             freeSetLimit,
			freeResidentBudget:       freeResidentBudget,
			freeFoldLimit:            options.freeFoldLimit,
			freeFencedCapacity:       freeFencedCapacity,
			freeImageScratchCapacity: freeImageScratchCapacity,
			freeMaxSegments:          maxFreeSegments,
			freeDeltaPerPage:         deltaPerPage,
			freeImagePerPage:         imagePerPage,
			freeIndexPerPage:         indexPerPage,
		},
	}
	if options.pageCatalog != nil && !collection.isColumnar() {
		if layout, ok := typedTupleSchemaFromCatalog(options.pageCatalog.Definition().Schema); ok {
			collection.typedTuples.Store(layout)
		}
	}
	if overlay := newLazyPrimaryUnifiedOverlay(
		options.primaryUnifiedOverlayBytes,
		options.primaryUnifiedOverlayBuckets,
		options.primaryUnifiedOverlayDirtyBytes,
		uint32(options.MaxPageSize),
		options.primaryUnifiedOverlayParentBytes,
	); overlay != nil {
		overlay.tableOwned = true
		collection.overlayWindow.Store(overlay)
	}
	if options.MaterializationDamageGranule != 0 {
		imageArenaBytes := options.MaxPageSize + options.PageSize
		block, allocateErr := storemem.Allocate(2 * imageArenaBytes)
		if allocateErr != nil {
			ready = true
			_ = collection.closeResources()
			return nil, allocateErr
		}
		collection.materializationBlock = block
		bytes := block.Bytes()
		collection.materializationBefore = bytes[:imageArenaBytes]
		collection.materializationAfter =
			bytes[imageArenaBytes : 2*imageArenaBytes]
	}
	if err := committer.SetCallbacks(
		collection.promoteDurableState,
		collection.poisonPersistence,
	); err != nil {
		ready = true
		_ = collection.closeResources()
		return nil, err
	}
	ready = true
	return collection, nil
}

func (c *Table) beginWriteTransaction(
	maxPages int,
	options storeio.WriteTransactionOptions,
) (*storeio.WriteTransaction, error) {
	if c.options.PhysicalCapacityBytes != 0 {
		// Callers cannot accidentally substitute the immutable ceiling. Live
		// transactions receive only the prefix that strict allocation and sync
		// have already certified.
		options.PhysicalHighWaterBytes = c.physicalHighWater
	}
	// Preserve runs for growing exact packs across ordinary folds and
	// structural commits. Sealed stores retain their placement policy.
	options.PreferExactReuse = len(c.options.indexes) > 0 && c.options.PhysicalCapacityBytes == 0
	if err := c.writeTransaction.Reset(
		c.committer, c.cache, maxPages, options,
	); err != nil {
		return nil, err
	}
	return &c.writeTransaction, nil
}
