package durable

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// sizeTransactions accounts for a single-document write independently of
// the maximum batch. Both share the exact-index staging allowance.
func (o *normalizedFileStoreOptions) sizeTransactions() error {
	overflowPayload := o.MaxPageSize - storeio.PageHeaderSize - storeio.PageTrailerSize - storeio.OverflowPagePayloadHeaderSize
	if overflowPayload <= 0 {
		return fmt.Errorf("vibedb: table overflow page has no payload")
	}
	singleDocumentOverflowPages := 1 +
		(o.MaxDocumentBytes-1)/overflowPayload
	batchOverflowPages := fileStoreBatchOverflowPages(
		o.MaxBatchDocuments, o.MaxDocumentBytes,
		o.MaxBatchBytes, overflowPayload,
	)
	batchOverflowBytes := fileStoreBatchOverflowExtentBytes(
		o.MaxBatchDocuments, o.MaxKeyBytes, o.InlineValueBytes,
		o.MaxDocumentBytes, o.MaxBatchBytes, o.PageSize, o.MaxPageSize,
	)
	singleDocumentOverflowBytes := fileStoreBatchOverflowExtentBytes(
		1, o.MaxKeyBytes, o.InlineValueBytes, o.MaxDocumentBytes,
		o.MaxBatchBytes, o.PageSize, o.MaxPageSize,
	)
	// Derive Put/Delete from the exact same overflow, tree, retirement, and
	// free-fold inputs as Update, changing only the admitted document count to
	// one. Keeping both calculations together prevents a new batch consumer
	// from silently disappearing from the single-document worst-case bound.
	singleDocumentOptions := o.Options
	singleDocumentOptions.MaxBatchDocuments = 1
	singleDocumentFreeFoldLimit := batchFreeFoldLimit(
		singleDocumentOptions, len(o.indexes),
	)
	singleDocumentMetadataPageLimit := batchMetadataPages(
		singleDocumentOptions, len(o.indexes),
	)
	freeFoldLimit := batchFreeFoldLimit(o.Options, len(o.indexes))
	metadataPageLimit := batchMetadataPages(o.Options, len(o.indexes))
	// Buffer indexes are uint16 today and the configured device ceiling is
	// 32,768. Reject the transaction geometry before int addition or byte
	// multiplication can wrap on adversarial maximum-document options.
	largestMetadataPageLimit := max(
		metadataPageLimit, singleDocumentMetadataPageLimit,
	)
	if metadataPageLimit < 0 || singleDocumentMetadataPageLimit < 0 ||
		largestMetadataPageLimit >= 32768 ||
		batchOverflowPages >= 32768-largestMetadataPageLimit {
		return fmt.Errorf("vibedb: table MaxBatchDocuments or maximum document requires too many transaction pages")
	}
	docMaxTransactionPages := batchOverflowPages + metadataPageLimit
	docSingleDocumentPages :=
		singleDocumentOverflowPages + singleDocumentMetadataPageLimit
	// Dirty admission accounts for the bytes actually retained in cache. The
	// persisted checkpoint namespace is deliberately separate: routing parents
	// can occupy wider physical extent classes without retaining those padded
	// bytes in resident frames.
	batchOtherLargePages := o.MaxBatchDocuments
	singleDocumentOtherLargePages := 1
	if len(o.indexes) != 0 {
		batchOtherLargePages = fileStoreSaturatingAdd(batchOtherLargePages, 1)
		singleDocumentOtherLargePages = fileStoreSaturatingAdd(
			singleDocumentOtherLargePages, 1,
		)
	}
	docMaxTransactionBytes := fileStoreTransactionResidentClassBytes(
		docMaxTransactionPages, batchOverflowPages, batchOtherLargePages,
		o.PageSize, o.MaxPageSize, batchOverflowBytes,
	)
	docSingleDocumentBytes := fileStoreTransactionResidentClassBytes(
		docSingleDocumentPages, singleDocumentOverflowPages,
		singleDocumentOtherLargePages, o.PageSize, o.MaxPageSize,
		singleDocumentOverflowBytes,
	)
	exactIndexPages, exactIndexBytes := o.exactStageBudget(docMaxTransactionPages)
	maxTransactionPages := fileStoreSaturatingAdd(
		docMaxTransactionPages, exactIndexPages,
	)
	singleDocumentTransactionPages := fileStoreSaturatingAdd(
		docSingleDocumentPages, exactIndexPages,
	)
	compiledPackedPages := 0
	if len(o.indexes) != 0 {
		compiledPackedPages = 1
	}
	maxTransactionBytes := docMaxTransactionBytes + exactIndexBytes
	singleDocumentTransactionBytes := docSingleDocumentBytes + exactIndexBytes
	maximumOtherPages := fileStoreSaturatingAdd(
		fileStoreSaturatingAdd(o.MaxBatchDocuments, compiledPackedPages),
		exactIndexPages,
	)
	maxTransactionPhysicalBytes := fileStoreTransactionExtentClassBytes(
		maxTransactionPages,
		batchOverflowPages, maximumOtherPages,
		4*min(o.MaxBatchDocuments, filePrimaryPendingParentLimit),
		o.PageSize, o.MaxPageSize, batchOverflowBytes,
	)
	singleDocumentMaximumOtherPages := fileStoreSaturatingAdd(
		fileStoreSaturatingAdd(1, compiledPackedPages), exactIndexPages,
	)
	singleDocumentTransactionPhysicalBytes := fileStoreTransactionExtentClassBytes(
		singleDocumentTransactionPages,
		singleDocumentOverflowPages, singleDocumentMaximumOtherPages,
		4*min(1, filePrimaryPendingParentLimit),
		o.PageSize, o.MaxPageSize, singleDocumentOverflowBytes,
	)
	o.maxTransactionPages = maxTransactionPages
	o.maxTransactionBytes = maxTransactionBytes
	o.maxTransactionPhysicalBytes = maxTransactionPhysicalBytes
	o.singleDocumentTransactionPages = singleDocumentTransactionPages
	o.singleDocumentTransactionBytes = singleDocumentTransactionBytes
	o.singleDocumentTransactionPhysicalBytes = singleDocumentTransactionPhysicalBytes
	o.singleDocumentFreeFoldLimit = singleDocumentFreeFoldLimit
	o.freeFoldLimit = freeFoldLimit
	o.exactIndexPages = exactIndexPages
	return nil
}

func (o *normalizedFileStoreOptions) exactStageBudget(docMaxTransactionPages int) (int, uint64) {
	// Exact-index maintenance stages, in the same transaction as the document
	// mutation or checkpoint, the dirty term leaves the fold re-encoded plus
	// each physical index's ordered catalog pages and one
	// PagePrimaryExactRoot. Since the spanned-leaf format the dirty set is
	// variable — a window's touched terms name it — so the reservation is a
	// static allowance (fileStoreExactStagePages) covering every leaf a
	// bounded overlay window or a full re-cut of a multi-hundred-thousand-row
	// index can dirty, plus one catalog page per index and the root. A fold
	// whose dirty set ever exceeds the allowance fails its transaction closed
	// with ErrTooManyPages rather than corrupting; quiet windows stage only
	// the root and catalogs regardless of index size. Zero for an unindexed
	// table, so the unindexed mutation reserves exactly what it did
	// before.
	exactIndexPages := 0
	exactIndexBytes := uint64(0)
	if len(o.indexes) != 0 {
		allowance := int(o.ResidentBytes / int64(4*o.MaxPageSize))
		allowance = min(
			max(allowance, fileStoreExactStagePagesMin),
			fileStoreExactStagePagesMax,
		)
		// Online index creation inherits the already allocated commit-buffer
		// pool. Admit it with the largest dirty-leaf window that fits that
		// fixed pool (never below the supported minimum) instead of requiring
		// the unindexed table to have pre-sized for the maximum 256-leaf
		// window. A fold exceeding the admitted window still fails closed at
		// transaction staging; the common bounded window scales to the arena
		// actually owned by this table.
		if o.BufferCount != 0 {
			available := o.BufferCount - docMaxTransactionPages -
				len(o.indexes) - 2 // catalogs, exact root, alternate root
			if available >= fileStoreExactStagePagesMin {
				allowance = min(allowance, available)
			}
		}
		exactIndexPages = allowance + len(o.indexes) + 1
		exactIndexBytes = uint64(exactIndexPages) * uint64(o.MaxPageSize)
	}
	return exactIndexPages, exactIndexBytes
}

func (o *normalizedFileStoreOptions) sizeOverlay() {
	exactIndexBytes := uint64(o.exactIndexPages) * uint64(o.MaxPageSize)
	// The VCS1 overlay is bounded independently of MaxBatchDocuments. Its
	// runtime dirty-bucket limit is the largest prefix of the fixed 1,024-bucket
	// directory that fits the table's descriptor, retirement, and resident
	// byte budgets. That fold stages one maximum-size leaf per bucket, up to four
	// distinct rooted parent pages per bucket, the catalog root,
	// and the configured free-log fold reserve. The exact-index allowance is
	// shared with the ordinary batch geometry but must coexist with this wider
	// primary cut.
	//
	// Previously MaxBatchDocuments=1 sized the committer for only the point
	// transaction (about 141 descriptors in the competitive configuration).
	// Mature churn could then reach syncFreeLogFor after staging the primary
	// graph and run out of descriptors while writing its reusable extents. This
	// explicit overlay geometry makes the pressure fold a first-class bounded
	// transaction instead of relying on spare buffers.
	const primaryOverlayParentLevels = 4
	const primaryOverlayPagesPerBucket = primaryOverlayParentLevels + 1
	primaryOverlayFixedMetadataPages :=
		1 + o.freeFoldLimit + storeio.FreeLogMaxIndexPages +
			storeio.FreeLogMaxDeltaPages
	primaryOverlayFixedPages :=
		primaryOverlayFixedMetadataPages + o.exactIndexPages
	primaryOverlayFixedBytes :=
		uint64(primaryOverlayFixedMetadataPages)*uint64(o.PageSize) +
			exactIndexBytes
	primaryOverlayParentBytes :=
		uint64(primaryOverlayParentLevels) * uint64(o.PageSize)
	primaryOverlayPhysicalFixedBytes :=
		uint64(primaryOverlayFixedMetadataPages-1)*uint64(o.PageSize) +
			uint64(storeio.GlobalTabletCatalogRootBytes) + exactIndexBytes
	primaryOverlayPhysicalParentBytes := uint64(
		storeio.SegmentedTabletRouterAnchorPageBytes +
			storeio.GlobalTabletCatalogTabletBytes +
			2*storeio.GlobalTabletCatalogNodeBytes,
	)
	primaryOverlayTargetBytes := uint64(primaryUnifiedOverlayTargetBytes(
		o.PageSize, o.MaxKeyBytes, o.InlineValueBytes,
	))
	primaryOverlayBucketLimit := primaryUnifiedOverlayBuckets
	if o.OpaqueValues {
		primaryOverlayTargetBytes = 0
		primaryOverlayBucketLimit = 0
	}
	limitByPages := func(pageLimit int) {
		if pageLimit <= primaryOverlayFixedPages {
			primaryOverlayBucketLimit = 0
			return
		}
		primaryOverlayBucketLimit = min(
			primaryOverlayBucketLimit,
			(pageLimit-primaryOverlayFixedPages)/primaryOverlayPagesPerBucket,
		)
	}
	if o.BufferCount != 0 {
		// One descriptor remains for the alternate root.
		limitByPages(o.BufferCount - 1)
	}
	// NewCommitter retains QueueSlots*MaxPagesPerBatch descriptors. Apply its
	// exact arena bound here so widening the overlay cannot turn a previously
	// valid explicit BufferCount/QueueSlots pair into a construction-time error.
	limitByPages(storeio.MaxCommitDescriptors / fileVisibilitySlots(o.QueueSlots))
	limitByPages(o.MaxRetiredExtents)
	// Resident admission is byte-exact at runtime. The fixed share covers free
	// log/exact scratch and the overlay arena; every first dirty bucket then
	// reserves four parent pages plus either its certified routed extent or one
	// conservative MaxPageSize extent. This lets a 64 MiB table represent
	// many compact 4/8/32 KiB leaves without pretending 1,024 leaves are all
	// 64 KiB, while shape-changing paths remain fully covered.
	primaryOverlayDirtyBytes := uint64(0)
	minimumDirtyBytes := uint64(o.PageSize) + primaryOverlayParentBytes
	// The preferred arena is not an admission cliff. Preserve room for one
	// complete dirty bucket, the fixed fold state, and the ordinary point-write
	// transaction, then take the largest page-aligned arena up to the preferred
	// window. This keeps small valid ResidentBytes configurations functional
	// while 64 MiB production configurations retain the full fast window.
	if o.ResidentBytes >= 0 {
		resident := uint64(o.ResidentBytes)
		reservedWithoutArena := max(
			primaryOverlayFixedBytes+uint64(o.MaxPageSize)+minimumDirtyBytes,
			o.maxTransactionBytes+uint64(o.MaxPageSize),
		)
		if resident <= reservedWithoutArena {
			primaryOverlayTargetBytes = 0
		} else {
			spare := resident - reservedWithoutArena
			// The rows that wait may take a quarter of the memory. The pages
			// that they go to need the rest.
			primaryOverlayTargetBytes = min(
				primaryOverlayTargetBytes, max(primaryUnifiedOverlaySmall, resident/4/uint64(o.PageSize)*uint64(o.PageSize)),
			)
			// Indexed stores share the cache between the exact-index fold and
			// the buffered primary window. Giving the overlay every spare byte
			// can leave fewer zones than even the fixed fold reservation and
			// force a checkpoint on every write. Split the slack between the
			// overlay and dirty extents, retaining the minimum usable arena.
			if o.exactIndexPages != 0 && spare > 64<<10 {
				spare = max(spare/2, 64<<10)
			}
			primaryOverlayTargetBytes = min(
				primaryOverlayTargetBytes, spare/uint64(o.PageSize)*uint64(o.PageSize),
			)
		}
	}
	residentFixed := primaryOverlayFixedBytes + primaryOverlayTargetBytes +
		uint64(o.MaxPageSize)
	if o.ResidentBytes < 0 || primaryOverlayTargetBytes < 64<<10 ||
		primaryOverlayBucketLimit == 0 ||
		uint64(o.ResidentBytes) <= residentFixed ||
		o.maxTransactionBytes+primaryOverlayTargetBytes+
			uint64(o.MaxPageSize) > uint64(o.ResidentBytes) {
		primaryOverlayBucketLimit = 0
	} else {
		available := uint64(o.ResidentBytes) - residentFixed
		worst := uint64(primaryOverlayBucketLimit) *
			(uint64(o.MaxPageSize) + primaryOverlayParentBytes)
		primaryOverlayDirtyBytes = min(available, worst)
		// The collision-free volatile namespace starts after the largest
		// checkpoint image and then stores its own extent. Keep both within the
		// same configured byte envelope. This is independent of resident
		// admission: it accounts only for physical class widening of parents.
		physicalBudget := uint64(o.ResidentBytes)
		if physicalBudget > o.singleDocumentTransactionPhysicalBytes {
			physicalBudget -= o.singleDocumentTransactionPhysicalBytes
		} else {
			physicalBudget = 0
		}
		parentExtentDelta := primaryOverlayPhysicalParentBytes -
			primaryOverlayParentBytes
		primaryOverlayDirtyBytes = fileStoreOverlayPhysicalDirtyBytes(
			primaryOverlayDirtyBytes, physicalBudget,
			primaryOverlayPhysicalFixedBytes, minimumDirtyBytes,
			parentExtentDelta, primaryOverlayBucketLimit, o.PageSize,
		)
		if primaryOverlayDirtyBytes < minimumDirtyBytes {
			primaryOverlayBucketLimit = 0
			primaryOverlayDirtyBytes = 0
		}
	}
	if primaryOverlayBucketLimit == 0 {
		// Overlay admission is one coherent geometry. Never retain an arena or
		// construct concurrent scratch when descriptor/retirement/resident limits
		// have disabled the dirty-bucket window.
		primaryOverlayTargetBytes = 0
		primaryOverlayDirtyBytes = 0
		primaryOverlayParentBytes = 0
	}
	primaryOverlayMetadataPages :=
		primaryOverlayParentLevels*primaryOverlayBucketLimit +
			primaryOverlayFixedMetadataPages
	primaryOverlayTransactionPages :=
		primaryOverlayBucketLimit + primaryOverlayMetadataPages +
			o.exactIndexPages
	primaryOverlayTransactionBytes := primaryOverlayFixedBytes +
		primaryOverlayDirtyBytes
	if primaryOverlayBucketLimit != 0 {
		o.maxTransactionPages = max(
			o.maxTransactionPages, primaryOverlayTransactionPages,
		)
		o.maxTransactionBytes = max(
			o.maxTransactionBytes, primaryOverlayTransactionBytes,
		)
		// The resident dirty ceiling already covers each leaf and four PageSize
		// parents. Persisted parents use wider extent classes, so add only that
		// per-bucket delta. No transaction can dirty more buckets than fit its
		// minimum resident leaf+parent charge. This persisted-offset ceiling is
		// intentionally not a cache admission charge: physical padding/alignment
		// is never retained as dirty resident memory.
		physicalDirtyBuckets := min(
			uint64(primaryOverlayBucketLimit),
			primaryOverlayDirtyBytes/minimumDirtyBytes,
		)
		primaryOverlayPhysicalBytes := primaryOverlayPhysicalFixedBytes +
			primaryOverlayDirtyBytes + physicalDirtyBuckets*(primaryOverlayPhysicalParentBytes-primaryOverlayParentBytes)
		o.maxTransactionPhysicalBytes = max(
			o.maxTransactionPhysicalBytes, primaryOverlayPhysicalBytes,
		)
	}
	o.primaryUnifiedOverlayBytes = int(primaryOverlayTargetBytes)
	o.primaryUnifiedOverlayBuckets = primaryOverlayBucketLimit
	o.primaryUnifiedOverlayDirtyBytes = primaryOverlayDirtyBytes
	o.primaryUnifiedOverlayParentBytes = uint32(primaryOverlayParentBytes)
}

func (o *normalizedFileStoreOptions) validateCapacity() error {
	if o.MaxRetiredExtents < o.maxTransactionPages {
		return fmt.Errorf("vibedb: table MaxRetiredExtents must retain one worst-case transaction")
	}
	if o.BufferCount == 0 {
		o.BufferCount = defaultBufferCount(o.maxTransactionPages, o.MaxPageSize)
	}
	if o.BufferCount <= o.maxTransactionPages || o.BufferCount > maxTableBuffers {
		return fmt.Errorf("vibedb: table BufferCount must exceed worst-case %d-page transaction", o.maxTransactionPages)
	}
	if o.ResidentBytes < 0 || uint64(o.ResidentBytes) < o.maxTransactionBytes {
		return &ResidentCapacityError{Required: o.maxTransactionBytes, Configured: o.ResidentBytes}
	}
	if o.PhysicalCapacityBytes != 0 {
		initial, initialErr := initialTablePhysicalFileEnd(*o)
		if initialErr != nil {
			return initialErr
		}
		if initial > o.PhysicalCapacityBytes {
			return fmt.Errorf(
				"%w: initial table needs=%d ceiling=%d",
				ErrPhysicalCapacity, initial, o.PhysicalCapacityBytes,
			)
		}
	}
	return nil
}
