package durable

import (
	"math"
	"os"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibedb/pkg/storeio"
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
type tableFreeScratchInit struct {
	retireScratch      writerRegion[storeio.FreeExtent]
	retireRefScratch   writerRegion[storeio.PageRef]
	reuseJournal       writerRegion[storeio.ReuseEdit]
	freeDeltas         writerRegion[storeio.FreeDelta]
	freeSegments       writerRegion[storeio.FreeSegment]
	freeNewSegments    writerRegion[storeio.FreeSegment]
	freeIndexPages     writerRegion[storeio.PageRef]
	freeNewIndex       writerRegion[storeio.PageRef]
	freeDeltaPages     writerRegion[storeio.PageRef]
	freeNewDelta       writerRegion[storeio.PageRef]
	freeDirty          writerRegion[bool]
	freeNamed          writerRegion[bool]
	freeResident       writerRegion[bool]
	freeReadBack       writerRegion[bool]
	freeNewResident    writerRegion[bool]
	freeRetired        writerRegion[bool]
	freePending        writerRegion[storeio.FreeDelta]
	freeSpill          writerRegion[storeio.FreeDelta]
	freeFoldEdits      writerRegion[storeio.FreeDelta]
	freeFoldEditsNext  writerRegion[storeio.FreeDelta]
	freeNonResRanges   writerRegion[[2]uint64]
	freeReclaimed      writerRegion[storeio.FreeExtent]
	retirementAbsorbed writerRegion[storeio.FreeExtent]
	leafAt             uintptr
	metaBytes          int
	reusableCap        int
	reusableExtBytes   int
	reusableMetaBytes  int
	freeExtentMaxCap   int
	retiredExtBytes    int
	freeSetLimit       int
	freeResidentBudget int
	freeFencedCap      int
	freeImageCap       int
	maxFreeSegments    int
	deltaPerPage       int
	imagePerPage       int
	indexPerPage       int
	block              *storemem.Block
}

var _ [unsafe.Sizeof(storeio.FreeExtent{}) % unsafe.Alignof(uint64(0))]byte

func allocateTableFreeScratch(options normalizedFileStoreOptions) (tableFreeScratchInit, error) {
	extentSize := int(unsafe.Sizeof(storeio.FreeExtent{}))
	reusableCapacity := options.MaxRetiredExtents + min(options.MaxRetiredExtents, freeReclaimBatch)
	freeExtentMaximaCapacity := storeio.FreeExtentIndexCapacity(reusableCapacity)
	retiredIntervalIndexBytes := storeio.RetiredIntervalIndexStorageBytes(options.MaxRetiredExtents)
	retiredExtentArenaBytes := storeio.RetiredExtentStorageBytes(options.MaxRetiredExtents)
	if reusableCapacity > math.MaxInt/extentSize ||
		freeExtentMaximaCapacity > (math.MaxInt-reusableCapacity*extentSize)/8 ||
		retiredIntervalIndexBytes == 0 || retiredExtentArenaBytes == 0 {
		return tableFreeScratchInit{}, store.ErrCheckpointTooLarge
	}
	reusableExtentBytes := reusableCapacity * extentSize
	reusableIndexBytes := freeExtentMaximaCapacity * 8
	reusableMetadataBytes := reusableExtentBytes + reusableIndexBytes
	retireScratchCapacity := options.maxTransactionPages +
		fileStorePointPrimaryRetirePages + 1 +
		storeio.FreeLogMaxChainPages + storeio.FreeLogMaxIndexPages +
		options.freeFoldLimit
	metaBytes, ok := checkedFileFreeScratchSum(reusableMetadataBytes, retiredExtentArenaBytes, retiredIntervalIndexBytes)
	layout := fileFreeScratchLayout{bytes: uintptr(metaBytes)}
	deltaCount, deltaOK := checkedFileFreeScratchSum(freePendingCapacity, options.maxTransactionPages, retireScratchCapacity)
	indexPerPage := storeio.FreeIndexRecordCapacity(uint32(options.PageSize))
	maxFreeSegments := storeio.FreeLogMaxIndexPages * indexPerPage
	foldEditCap := freeFoldEditCapacity(options.freeFoldLimit)
	const leafExtent = storeio.CommonPrimaryLeafMaxExtentBytes

	init := tableFreeScratchInit{
		retireScratch:      reserveWriterRegion[storeio.FreeExtent](&layout, retireScratchCapacity),
		retireRefScratch:   reserveWriterRegion[storeio.PageRef](&layout, retireScratchCapacity),
		reuseJournal:       reserveWriterRegion[storeio.ReuseEdit](&layout, options.maxTransactionPages),
		freeDeltas:         reserveWriterRegion[storeio.FreeDelta](&layout, deltaCount),
		freeSegments:       reserveWriterRegion[storeio.FreeSegment](&layout, maxFreeSegments),
		freeNewSegments:    reserveWriterRegion[storeio.FreeSegment](&layout, maxFreeSegments),
		freeIndexPages:     reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxIndexPages),
		freeNewIndex:       reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxIndexPages),
		freeDeltaPages:     reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxChainPages),
		freeNewDelta:       reserveWriterRegion[storeio.PageRef](&layout, storeio.FreeLogMaxDeltaPages),
		freeDirty:          reserveWriterRegion[bool](&layout, maxFreeSegments),
		freeNamed:          reserveWriterRegion[bool](&layout, maxFreeSegments),
		freeResident:       reserveWriterRegion[bool](&layout, maxFreeSegments),
		freeReadBack:       reserveWriterRegion[bool](&layout, maxFreeSegments),
		freeNewResident:    reserveWriterRegion[bool](&layout, maxFreeSegments),
		freeRetired:        reserveWriterRegion[bool](&layout, maxFreeSegments),
		freePending:        reserveWriterRegion[storeio.FreeDelta](&layout, freePendingCapacity),
		freeSpill:          reserveWriterRegion[storeio.FreeDelta](&layout, storeio.InlineFreeDeltaCapacity),
		freeFoldEdits:      reserveWriterRegion[storeio.FreeDelta](&layout, foldEditCap),
		freeFoldEditsNext:  reserveWriterRegion[storeio.FreeDelta](&layout, foldEditCap),
		freeNonResRanges:   reserveWriterRegion[[2]uint64](&layout, maxFreeSegments),
		freeReclaimed:      reserveWriterRegion[storeio.FreeExtent](&layout, freeReclaimBatch),
		retirementAbsorbed: reserveWriterRegion[storeio.FreeExtent](&layout, freeReclaimBatch),
		metaBytes:          metaBytes,
		reusableCap:        reusableCapacity,
		reusableExtBytes:   reusableExtentBytes,
		reusableMetaBytes:  reusableMetadataBytes,
		freeExtentMaxCap:   freeExtentMaximaCapacity,
		retiredExtBytes:    retiredExtentArenaBytes,
		maxFreeSegments:    maxFreeSegments,
		indexPerPage:       indexPerPage,
	}
	var leafOK bool
	init.leafAt, _, leafOK = layout.appendRegion(3*leafExtent, 1, 64)
	if !ok || !deltaOK || !leafOK || layout.bytes > math.MaxInt {
		return tableFreeScratchInit{}, store.ErrCheckpointTooLarge
	}
	pageSize := uint32(options.PageSize)
	init.deltaPerPage = storeio.FreeDeltaRecordCapacity(pageSize)
	init.imagePerPage = storeio.FreeImageRecordCapacity(pageSize)
	init.freeSetLimit = min(reusableCapacity, storeio.FreeLogMaxIndexPages*indexPerPage*init.imagePerPage/2)
	init.freeResidentBudget = max(4, init.freeSetLimit/init.imagePerPage)
	var freeScratchLayout fileFreeScratchLayout
	init.freeFencedCap, init.freeImageCap, ok = checkedFileFreeScratchCounts(
		options.freeFoldLimit, init.imagePerPage, init.freeSetLimit,
		options.MaxRetiredExtents, options.maxTransactionPages,
	)
	if ok {
		freeScratchLayout, ok = planFileFreeScratch(
			init.freeFencedCap, init.freeImageCap, options.freeFoldLimit, maxFreeSegments,
		)
	}
	if !ok || freeScratchLayout.bytes > uintptr(math.MaxInt) {
		return tableFreeScratchInit{}, store.ErrCheckpointTooLarge
	}
	block, err := storemem.Allocate(int(layout.bytes))
	if err != nil {
		return tableFreeScratchInit{}, err
	}
	init.block = block
	return init, nil
}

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
	pageValidator := newFileStorePageValidator(uint32(options.PageSize), uint32(len(options.indexes)))
	cache, err = storeio.NewPageCache(readFile, storeio.PageCacheOptions{
		PageSize: options.PageSize, MaxPageSize: options.MaxPageSize,
		ResidentBytes: options.ResidentBytes - int64(options.primaryUnifiedOverlayBytes),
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
	fs, err := allocateTableFreeScratch(options)
	if err != nil {
		return nil, err
	}
	reusableBlock = fs.block
	arena := reusableBlock.Bytes()
	reusableArena := fileFreeScratchSlice[storeio.FreeExtent](arena, 0, uintptr(fs.reusableCap))
	freeExtentMaxima := fileFreeScratchSlice[uint64](arena, uintptr(fs.reusableExtBytes), uintptr(fs.freeExtentMaxCap))
	retiredExtentStorage := arena[fs.reusableMetaBytes : fs.reusableMetaBytes+fs.retiredExtBytes]
	retiredIntervalIndexStorage := arena[fs.reusableMetaBytes+fs.retiredExtBytes : fs.metaBytes : fs.metaBytes]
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
	const leafExtent = storeio.CommonPrimaryLeafMaxExtentBytes
	leafStorage := fileFreeScratchSlice[byte](arena, fs.leafAt, 3*leafExtent)
	var ownedRead, ownedWrite *os.File
	if readFile != file {
		ownedRead = readFile
	}
	if writeFile != file {
		ownedWrite = writeFile
	}
	concurrentContexts := newPrimaryConcurrentContextPool(options)
	var concurrentStripes *[primaryConcurrentStripeCount]primaryConcurrentStripe
	if concurrentContexts != nil {
		concurrentStripes = new([primaryConcurrentStripeCount]primaryConcurrentStripe)
	}
	collection := &Table{
		tableResources: tableResources{
			syncPointCuts: options.Durability == DurabilitySync &&
				!options.OpaqueValues && len(options.ColumnarCols) == 0 &&
				options.SealedRecoveryJournalBytes == 0,
			file: file, options: options, storeID: storeID,
			committer: committer, syncCounters: syncCounters, syncDeferral: syncDeferral,
			readFile: ownedRead, writeFile: ownedWrite,
			directRead: directRead, directWrite: directWrite,
			leases: leases, readEpochs: readEpochs, reclaimer: reclaimer,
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
			retireScratch: fs.retireScratch.empty(arena), retireRefScratch: fs.retireRefScratch.empty(arena),
			reusable: reusableArena[:0], reuseJournal: fs.reuseJournal.empty(arena),
			reusableBlock: reusableBlock, freeExtentMaxima: freeExtentMaxima,
			freeReclaimed: fs.freeReclaimed.empty(arena), retirementAbsorbed: fs.retirementAbsorbed.empty(arena),
		},
		tableLeafBuffers: tableLeafBuffers{
			primaryLeafScratch:         leafStorage[:leafExtent:leafExtent],
			primaryLeafMutationScratch: storeio.NewPrimaryLeafMutationScratchIn(leafStorage[leafExtent:]),
		},
		tableFreeSegments: tableFreeSegments{
			freeSegments: fs.freeSegments.empty(arena), freeNewSegments: fs.freeNewSegments.empty(arena),
			freeIndexPages: fs.freeIndexPages.empty(arena), freeNewIndex: fs.freeNewIndex.empty(arena),
			freeDeltaPages: fs.freeDeltaPages.empty(arena), freeNewDelta: fs.freeNewDelta.empty(arena),
			freeDirty: fs.freeDirty.empty(arena), freeNamed: fs.freeNamed.empty(arena),
			freeResident: fs.freeResident.empty(arena), freeReadBack: fs.freeReadBack.empty(arena),
			freeNewResident: fs.freeNewResident.empty(arena), freeRetired: fs.freeRetired.empty(arena),
			freePending: fs.freePending.empty(arena), freeDeltas: fs.freeDeltas.empty(arena),
			freeSpill: fs.freeSpill.empty(arena), freeFoldEdits: fs.freeFoldEdits.empty(arena),
			freeFoldEditsNext: fs.freeFoldEditsNext.empty(arena), freeNonResidentRanges: fs.freeNonResRanges.empty(arena),
		},
		tableFreeLimits: tableFreeLimits{
			freeSetLimit: fs.freeSetLimit, freeResidentBudget: fs.freeResidentBudget,
			freeFoldLimit: options.freeFoldLimit, freeFencedCapacity: fs.freeFencedCap,
			freeImageScratchCapacity: fs.freeImageCap, freeMaxSegments: fs.maxFreeSegments,
			freeDeltaPerPage: fs.deltaPerPage, freeImagePerPage: fs.imagePerPage,
			freeIndexPerPage: fs.indexPerPage,
		},
	}
	if err := finalizeTableResources(collection, options, committer); err != nil {
		ready = true
		_ = collection.closeResources()
		return nil, err
	}
	ready = true
	return collection, nil
}

func finalizeTableResources(collection *Table, options normalizedFileStoreOptions, committer *storeio.Committer) error {
	// Even a schema-free synchronous table supports direct columnar writes.
	// Register its fixed slots before any reader can sample the first root.
	if collection.synchronous() {
		collection.publications = new(filePublications)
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
		block, err := storemem.Allocate(2 * imageArenaBytes)
		if err != nil {
			return err
		}
		collection.materializationBlock = block
		bytes := block.Bytes()
		collection.materializationBefore = bytes[:imageArenaBytes]
		collection.materializationAfter = bytes[imageArenaBytes : 2*imageArenaBytes]
	}
	return committer.SetCallbacks(collection.promoteDurableState, collection.poisonPersistence)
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
