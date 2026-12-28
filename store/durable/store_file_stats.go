package durable

import "sync/atomic"

// tableTelemetry groups cold atomic counters and latency histograms.
// All fields are pointer-free so the GC skips this entire region.
type tableTelemetry struct {
	// snapshotFullScanCalls counts calls at every public complete-table scan
	// entry point. The historical field name is retained inside the table so
	// this instrumentation remains an isolated, mechanically small qualification
	// aid. Point reads and mutation routing never touch it.
	snapshotFullScanCalls         atomic.Uint64
	automaticCheckpoints          atomic.Uint64
	retirementPressureCheckpoints atomic.Uint64
	overlayTelemetry
	concurrentTelemetry
	materializationTelemetry
	journalTelemetry
	structuralTelemetry
	reclaimTelemetry
}

type overlayTelemetry struct {
	// primaryExactStructuralRebuilds counts exact preparations that fell
	// back to a full structural index rebuild. Steady insert/delete batches
	// and splits must not move it: the bucket diff publishes only changed
	// pairs and folds them with the bounded dirty fold.
	primaryExactStructuralRebuilds        atomic.Uint64
	primaryOverlayFolds                   atomic.Uint64
	primaryOverlayMaterializationAttempts atomic.Uint64
	primaryOverlayMaterializations        atomic.Uint64
	primaryOverlayMaterializationFailures atomic.Uint64
	primaryOverlayFoldNS                  atomicStatsHistogram
	primaryOverlayPressureFolds           atomic.Uint64
	primaryExactRAMFolds                  atomic.Uint64 // exact overlays folded without touching rows or the file
	primaryOverlaySnapshotFolds           atomic.Uint64
	primaryOverlayBarrierFolds            atomic.Uint64
	primaryOverlayCheckpointFolds         atomic.Uint64
	primaryCompactColumnPatchAttempts     atomic.Uint64
	primaryCompactColumnPatches           atomic.Uint64
}

type concurrentTelemetry struct {
	concurrentPrimaryScalarPatchAttempts atomic.Uint64
	concurrentPrimaryScalarPatches       atomic.Uint64
	concurrentPrimaryReplaces            atomic.Uint64
	concurrentPrimaryFallbacks           atomic.Uint64
	concurrentPrimaryPublishGroups       atomic.Uint64
	concurrentPrimaryLargestPublishGroup atomic.Uint64
	concurrentPrimaryStripeWaitNS        atomicStatsHistogram
	concurrentPrimaryPublishGroupSize    atomicStatsHistogram
}

type materializationTelemetry struct {
	materializationAttempts      atomic.Uint64
	materializationUpdates       atomic.Uint64
	materializationFallbacks     atomic.Uint64
	materializationSnapshotSkips atomic.Uint64
	materializationBusySkips     atomic.Uint64
}

type journalTelemetry struct {
	// journalAcks counts frame-deferred mutations made durable by a single journal
	// append plus one sync, the redo lane's fast acknowledgement. chainAcks counts
	// mutations whose durability instead came from a committer root fence — the
	// snapshot-contended chain path and every forced or explicit checkpoint. The
	// split is how a bench distinguishes the bounded-append lane from the
	// full-publication lane at the store level.
	journalAcks atomic.Uint64
	chainAcks   atomic.Uint64
	// journalSyncs counts shared journal syncs a group-commit leader issued;
	// journalLargestGroup is the most records one such sync covered. JournalAcks
	// divided by JournalSyncs is the average group size provided by journal
	// group commit.
	journalSyncs              atomic.Uint64
	journalGroupRecords       atomicStatsHistogram
	journalGroupMutations     atomicStatsHistogram
	journalGroupBytes         atomicStatsHistogram
	journalGroupSyncNS        atomicStatsHistogram
	journalStrictSyncs        atomic.Uint64
	journalStrictRecords      atomic.Uint64
	journalStrictMutations    atomic.Uint64
	journalStrictBytes        atomic.Uint64
	journalStrictSyncNS       atomicStatsHistogram
	journalDeltaCheckpoints   atomic.Uint64
	journalDeltaRecords       atomic.Uint64
	journalDeltaBytes         atomic.Uint64
	journalDeltaBatchRecords  atomicStatsHistogram
	journalDeltaBatchBytes    atomicStatsHistogram
	journalDeltaSyncNS        atomicStatsHistogram
	journalDeltaFullFallbacks atomic.Uint64
	journalLargestGroup       atomic.Uint32
}

type structuralTelemetry struct {
	primaryLeafSplitRequired atomic.Uint64
	primaryEmptyLeaves       atomic.Uint64
	// Structural-transaction accounting for split and empty-leaf reclaim. The
	// *MaxNS fields are the observed high-water bounded-transaction latency so a
	// harness can gate p-max without a full histogram allocation.
	// primaryBalancedTopologyCuts counts batch topologies that replaced the
	// canonical cuts with equal-weight cuts.
	primaryLeafSplits               atomic.Uint64
	primaryBalancedTopologyCuts     atomic.Uint64
	primaryEmptyReclaims            atomic.Uint64
	primaryLeafMerges               atomic.Uint64
	primaryMacroSplits              atomic.Uint64
	primaryTabletRoutingRebuilds    atomic.Uint64
	primaryCatalogLeafSplits        atomic.Uint64
	primaryCatalogBranchSplits      atomic.Uint64
	primaryMacroSplitRequired       atomic.Uint64
	primarySplitMaxNS               atomic.Uint64
	primaryEmptyReclaimMaxNS        atomic.Uint64
	primaryStructuralRoutingStaged  atomic.Uint64
	primaryStructuralRoutingRetired atomic.Uint64
	// primaryTailRetiredRouterBytes tracks immutable resident-router roots that
	// an already admitted reader may still hold. The existing reader fence clears
	// this charge when the last such reader is gone, even if no page ref needed
	// deferred retirement.
	primaryTailRetiredRouterBytes atomic.Uint64
	primaryTailCurrentChargeBytes atomic.Uint64
	primaryTailPeakChargeBytes    atomic.Uint64
}

type reclaimTelemetry struct {
	// Hole punching is a foreground, post-durability space optimization. The
	// source cursors, physical-generation guard, and disabled flag are
	// writer-owned; atomic counters keep the optional filesystem results
	// independently observable and cheap to sample.
	holePunchRanges        atomic.Uint64
	holePunchBytes         atomic.Uint64
	holePunchSkippedRanges atomic.Uint64
	holePunchUnsupported   atomic.Uint64
	holePunchErrors        atomic.Uint64
	// walBackedRetiredBaseline is the reclaimer's cumulative retired bytes
	// at this member's last WAL-backed checkpoint; see walBackedBudgetExceeded.
	walBackedRetiredBaseline atomic.Uint64
	// neverDurableReclaimedBytes is the cumulative length of retired extents
	// extractNeverDurableRetirements handed straight back to the allocator.
	// Their writes never reached the device, so no root fences them and they
	// are not superseded space; walBackedSupersededBytes subtracts them.
	neverDurableReclaimedBytes atomic.Uint64
}

// Stats is a point-in-time resource and I/O accounting snapshot.
// Every byte and queue counter corresponds to a configured finite budget.
type Stats struct {
	CacheStats
	CommitStats

	// PrimaryOverlayFolds counts device-silent materializations of the bounded
	// compact VCS1 row overlay. These publish a physical root in memory but perform no
	// device checkpoint; a later journal delta, explicit Flush, or Close supplies
	// the crash-safety boundary.
	PrimaryOverlayFolds uint64
	// PrimaryOverlayMaterializationAttempts counts every non-empty VCS1
	// overlay fold attempt, including a bounded-capacity decline that drains a
	// prior staged cut and retries. PrimaryOverlayMaterializations counts the
	// successful physical attempts. PrimaryOverlayMaterializationFailures counts
	// logical wrapper calls that ultimately failed; a handled capacity decline can
	// therefore make Attempts exceed Materializations+Failures. FoldNS measures
	// successful logical foreground calls, including any drain-and-retry latency.
	PrimaryOverlayMaterializationAttempts uint64
	PrimaryOverlayMaterializations        uint64
	PrimaryOverlayMaterializationFailures uint64
	PrimaryOverlayFoldNS                  StatsHistogram
	// PrimaryOverlay*Folds classify successful logical materializations by the
	// foreground boundary that requested them. PrimaryOverlayFolds is the sum of
	// Pressure, Snapshot, and Barrier; physical Checkpoint folds are separate.
	PrimaryOverlayPressureFolds   uint64
	PrimaryOverlaySnapshotFolds   uint64
	PrimaryOverlayBarrierFolds    uint64
	PrimaryOverlayCheckpointFolds uint64
	// PrimaryOverlay* debt fields expose the current bounded fold input without
	// scanning records: retained arena bytes/records, dirty leaf buckets, and the
	// conservative physical bytes reserved for their next materialization.
	// Records can remain retained after a fold while an old reader pins them;
	// DirtyBuckets and ReservedFoldBytes describe only generations newer than the
	// folded base.
	PrimaryOverlayArenaBytes        uint64
	PrimaryOverlayRetainedRecords   uint64
	PrimaryOverlayDirtyBuckets      uint64
	PrimaryOverlayReservedFoldBytes uint64
	PrimaryOverlayDirtyBucketLimit  uint64
	PrimaryOverlayDirtyByteLimit    uint64
	// PrimaryCompactColumnPatchAttempts counts exact compact-stripe replacement
	// qualifications, including safe declines to the complete planner.
	PrimaryCompactColumnPatchAttempts uint64
	// PrimaryCompactColumnPatches counts exact compact-stripe replacements that
	// replanned only the changed scalar column instead of rebuilding every row.
	PrimaryCompactColumnPatches uint64
	// ConcurrentPrimaryScalarPatchAttempts counts existing compact-row
	// replacements checked against the canonical span certificate produced by
	// concurrent admission.
	ConcurrentPrimaryScalarPatchAttempts uint64
	// ConcurrentPrimaryScalarPatches counts those attempts that published an
	// exact or one-scalar certificate for compact-fold reuse.
	ConcurrentPrimaryScalarPatches uint64
	// ConcurrentPrimaryReplaces counts existing inline rows published through
	// the shared-writer, bucket-striped buffered lane. It advances only after the
	// complete overlay/router/state publication, so qualification can detect a
	// benchmark that silently fell back to the exclusive mutation path.
	ConcurrentPrimaryReplaces uint64
	// ConcurrentPrimaryFallbacks counts successful mutations from a concurrent
	// pressure cohort that were elected to take the exclusive fold/retry path.
	ConcurrentPrimaryFallbacks uint64
	// ConcurrentPrimaryPublishGroups counts non-empty mutation groups made
	// visible by the concurrent publisher.
	ConcurrentPrimaryPublishGroups uint64
	// ConcurrentPrimaryLargestPublishGroup is the largest successful prefix
	// made visible by one concurrent publisher group.
	ConcurrentPrimaryLargestPublishGroup uint64
	// ConcurrentPrimaryStripeWaitNS measures only contended bucket-stripe waits;
	// uncontended acquisitions take no clock read. PublishGroupSize records every
	// successful group and therefore has the same Count as PublishGroups.
	ConcurrentPrimaryStripeWaitNS     StatsHistogram
	ConcurrentPrimaryPublishGroupSize StatsHistogram
	// DeviceBytes counts payload bytes handed to the durability device since
	// open, including opportunistic pre-writes. Divided by CommittedBatches it
	// is write amplification per generation. FileEnd cannot answer that
	// question: copy-on-write reuses retired extents, so the file stops growing
	// while amplification does not.
	DeviceBytes uint64
	MaterializationStats

	// JournalAcks counts frame-deferred mutations acknowledged through a single
	// recovery-journal append plus one sync, with the root publication deferred to
	// the next checkpoint. ChainAcks counts mutations whose durability instead
	// came from a committer root fence: the snapshot-contended chain path and
	// every forced or explicit checkpoint. Both are zero unless a recovery journal
	// is configured.
	JournalAcks uint64
	ChainAcks   uint64
	// JournalSyncs counts the shared journal syncs the buffered-journal
	// group-commit leader issued, and JournalLargestGroup the most records a
	// single such sync covered. JournalAcks/JournalSyncs is the average
	// group-commit fan-out: 1 for a lone writer, higher as concurrent callers
	// share one fence. Both are zero unless a recovery journal is configured.
	JournalSyncs uint64
	JournalStats

	JournalDeltaRecords       uint64
	JournalDeltaBytes         uint64
	JournalDeltaFullFallbacks uint64
	SyncStats
	StructuralStats
	SnapshotStats
	ReclaimStats

	DocumentCount uint64
	FileEnd       uint64
	TinStats

	LargestCommitGroup  uint32
	JournalLargestGroup uint32
	// Backend reports the durable write engine.
	Backend Backend
	// Durability reports acknowledgement and reader-visibility semantics.
	Durability DurabilityMode
	// CheckpointStrength reports the configured Flush/Close persistence class.
	CheckpointStrength CheckpointStrength
	// ReadBackend reports the active speculative-read engine. Demand misses
	// remain correct through positional reads regardless of this value.
	ReadBackend Backend
	// DirectReads reports actual O_DIRECT cache-miss reads, not merely a
	// requested try-direct policy.
	DirectReads bool
	// DirectWrites reports actual O_DIRECT durable writes. It is independent
	// from DirectReads and the selected portable or io_uring commit backend.
	DirectWrites bool
}

// CacheStats reports cache capacity, residency, reads and prefetch activity.
type CacheStats struct {
	CapacityBytes uint64
	// PhysicalCapacityBytes is the immutable sealed main-file ceiling. Zero
	// denotes elastic allocation. PhysicalHighWaterBytes is the strictly
	// allocated and synced prefix currently available to rooted transactions.
	PhysicalCapacityBytes  uint64
	PhysicalHighWaterBytes uint64
	ResidentBytes          uint64
	// PrimaryTailSplitCurrentChargeBytes reports the bounded live lineage
	// metadata plus immutable router images deferred for readers. PeakChargeBytes
	// is the high-water charged reservation: current dirty frame-arena bytes,
	// retained router history, and an in-flight tail admission's planning
	// scratch and frame/router/fold bounds. Neither metric is process RSS.
	PrimaryTailSplitCurrentChargeBytes uint64
	PrimaryTailSplitPeakChargeBytes    uint64
	// ReservedBytes is the cache arena actually owned by resident extents.
	// It can exceed ResidentBytes when an exact on-disk extent occupies the
	// next buddy size class in RAM, but never exceeds CapacityBytes.
	ReservedBytes uint64
	// CommitCapacityBytes is the small fixed root/journal/patch arena owned by
	// the durability device. Immutable data-page staging is already included
	// in the cache capacity above.
	CommitCapacityBytes uint64
	PinnedPages         uint64
	DirtyBytes          uint64
	// SnapshotFullScanCalls counts valid calls to the complete-table
	// Snapshot.RangeRaw*, Table.RangeRawCurrent* entry points since this
	// table was opened. It advances once at public entry, before cursor
	// construction or callback delivery, so a stopped or failed full scan remains
	// observable. Point reads do not change it.
	SnapshotFullScanCalls uint64
	PageReads             uint64
	ReadBytes             uint64
	CacheHits             uint64
	CacheMisses           uint64
	CoalescedReads        uint64
	ReadErrors            uint64
	PrefetchHits          uint64
	Evictions             uint64
	PrefetchQueued        uint64
	PrefetchDropped       uint64
	// PrefetchQueueDepth samples references waiting for either read engine.
	PrefetchQueueDepth uint64
	// AsyncReadBatches counts successful native submissions.
	AsyncReadBatches uint64
	// ReadQueueDepth is the configured native submission bound.
	ReadQueueDepth uint32
	// LargestReadBatch is the native submission high-water.
	LargestReadBatch uint32
}

// CommitStats counts published generations, queued commits and write batches.
type CommitStats struct {
	PublishedGeneration uint64
	DurableGeneration   uint64
	CommitQueueDepth    uint64
	DeviceCommits       uint64
	CommittedBatches    uint64
	// SupersededRootWrites/Bytes count buffered alternate-superblock staging
	// buffers returned before checkpoint because only a newer root can be
	// selected.
	SupersededRootWrites uint64
	SupersededRootBytes  uint64
	// TailWitnessWrites/Bytes count unreachable pages still submitted because
	// they alone extended the file through the published FileEnd.
	TailWitnessWrites uint64
	TailWitnessBytes  uint64
	// PrewrittenPageWrites/Bytes count sealed buffered pages written without a
	// barrier or root publication while the checkpoint worker was idle.
	PrewrittenPageWrites uint64
	PrewrittenPageBytes  uint64
	// AutomaticCheckpoints counts unrequested persistence boundaries forced by
	// bounded staging pressure. Device-silent row-overlay materializations are
	// accounted separately by PrimaryOverlayFolds.
	AutomaticCheckpoints uint64
	// RetirementPressureCheckpoints counts retirement-capacity events that
	// forced an otherwise-unrequested checkpoint before retry.
	RetirementPressureCheckpoints uint64
}

// MaterializationStats accounts for journal and target writes during materialization.
type MaterializationStats struct {
	MaterializedBatches           uint64
	MaterializationJournalBytes   uint64
	MaterializationTargetBytes    uint64
	MaterializationFullWriteBytes uint64
	MaterializationBarriers       uint64
	MaterializationAttempts       uint64
	MaterializationUpdates        uint64
	MaterializationFallbacks      uint64
	MaterializationSnapshotSkips  uint64
	MaterializationBusySkips      uint64
	MaterializationScratchBytes   uint64
}

// JournalStats reports grouped, strict and delta journal activity.
type JournalStats struct {
	// JournalGroup* histograms describe each successful shared buffered-journal
	// fence by redo records, logical mutations, padded bytes, and sync latency.
	// A batch is one record but can contain several logical mutations.
	JournalGroupRecords   StatsHistogram
	JournalGroupMutations StatsHistogram
	JournalGroupBytes     StatsHistogram
	JournalGroupSyncNS    StatsHistogram
	// JournalStrict* accounts for the synchronous journal-before-publish lane,
	// which cannot share the buffered lane's post-publication fence. Syncs counts
	// successful fences; Records/Mutations/Bytes count the records those fences
	// made durable.
	JournalStrictSyncs     uint64
	JournalStrictRecords   uint64
	JournalStrictMutations uint64
	JournalStrictBytes     uint64
	JournalStrictSyncNS    StatsHistogram
	// JournalDelta* accounts for ordinary buffered-visible journal checkpoints.
	// Checkpoints counts explicit Flush fences. Records is the number of logical
	// overlay mutations appended (including an unsynced pressure carry), Bytes
	// their sector-padded journal traffic, and FullFallbacks counts attempted
	// delta paths that deliberately fell back to the full COW/root path.
	JournalDeltaCheckpoints uint64
	// JournalDeltaBatch* describes every successfully appended checkpoint/carry
	// batch. JournalDeltaSyncNS describes successful explicit delta fences.
	JournalDeltaBatchRecords StatsHistogram
	JournalDeltaBatchBytes   StatsHistogram
	JournalDeltaSyncNS       StatsHistogram
}

// SyncStats counts durability barriers by device and journal role.
type SyncStats struct {
	// DeviceDataBarrierSyncs, DeviceRootSyncs, MaterializationBarrierSyncs,
	// MaterializationRootSyncs, JournalRecordSyncs, and JournalHeaderSyncs
	// count every durable sync this Store's Device and recovery journal
	// issued since open, by role. On Darwin power-safe stores the barrier
	// roles are F_BARRIERFSYNC and the root and journal roles F_FULLFSYNC; on
	// Linux every role is fsync (fdatasync at filesystem strength). Group
	// certificate and marker syncs are reported by CheckpointGroupStats.
	DeviceDataBarrierSyncs      uint64
	DeviceRootSyncs             uint64
	MaterializationBarrierSyncs uint64
	MaterializationRootSyncs    uint64
	JournalRecordSyncs          uint64
	JournalHeaderSyncs          uint64
}

// StructuralStats tracks primary routing changes and mutation scratch.
type StructuralStats struct {
	// PrimaryLeafSplitRequired counts inserts rejected before publication
	// because the selected wide leaf needs the deferred structural split.
	PrimaryLeafSplitRequired uint64
	// PrimaryEmptyLeaves counts routed leaves currently empty (made empty and
	// not yet refilled or reclaimed). The counter is rebuilt from zero on Open.
	PrimaryEmptyLeaves uint64
	// PrimaryLeafSplits, PrimaryEmptyReclaims, and PrimaryLeafMerges count the
	// bounded structural transactions performed this session.
	PrimaryLeafSplits    uint64
	PrimaryEmptyReclaims uint64
	PrimaryLeafMerges    uint64
	// PrimaryMacroSplits counts bounded sibling-tablet publications performed
	// after exhausting one tablet's 4096 stable local identities.
	PrimaryMacroSplits uint64
	// PrimaryTabletRoutingRebuilds counts bounded whole-tablet routing rewrites
	// used when all stable anchor IDs exist but dense repacking still has room.
	PrimaryTabletRoutingRebuilds uint64
	// PrimaryCatalog*Splits count recursive node splits that let sibling-tablet
	// publication continue past one catalog leaf or branch fanout.
	PrimaryCatalogLeafSplits   uint64
	PrimaryCatalogBranchSplits uint64
	// PrimaryMacroSplitRequired counts sibling publications that could not
	// proceed because the tablet identity namespace or catalog node is full.
	PrimaryMacroSplitRequired uint64
	// PrimarySplitMaxNS and PrimaryEmptyReclaimMaxNS report the high-water
	// bounded-transaction latency in nanoseconds for each structural kind.
	PrimarySplitMaxNS        uint64
	PrimaryEmptyReclaimMaxNS uint64
	// PrimaryStructuralRouting*Bytes count exact anchor+locator+tablet-root
	// physical bytes staged and retired by successful structural publications.
	// Leaf and catalog-path bytes are intentionally excluded so this isolates
	// the routing rewrite geometry that localized anchor COW changes.
	PrimaryStructuralRoutingStagedBytes  uint64
	PrimaryStructuralRoutingRetiredBytes uint64
	// PrimaryMutationScratchBytes is the retained leaf-promotion and raw
	// segmented-root writer scratch plus the bounded unified-fold replacement
	// vector and compact-column planner workspace. It is allocated only for
	// PrimaryRoot stores and reflects any capacity learned by completed folds.
	PrimaryMutationScratchBytes uint64
	// ConcurrentPrimaryScratchBytes is the retained stripe directory, publisher
	// handoff, and fixed writer-private canonicalization context pool for the
	// eligible concurrent replacement lane. It is zero for ineligible stores.
	ConcurrentPrimaryScratchBytes uint64
}

// SnapshotStats reports the active snapshot leases and their generation lag.
type SnapshotStats struct {
	SnapshotCapacity             uint64
	ActiveSnapshots              uint64
	OldestSnapshotGeneration     uint64
	OldestSnapshotAgeGenerations uint64
}

// ReclaimStats reports reusable extents, retired space and hole punching.
type ReclaimStats struct {
	RetiredExtentCapacity uint64
	// WriterScratchCapacityBytes covers the fixed transaction, free-log and
	// leaf workspaces sharing the extent block, including alignment padding.
	// External bytes are reserved outside the heap and may be nonresident.
	WriterScratchCapacityBytes uint64
	WriterScratchExternalBytes uint64
	// ReusableCapacityBytes is the fixed pointer-free extent arena. Common
	// Unix platforms keep it outside the Go heap.
	ReusableCapacityBytes uint64
	// ReusableExternalBytes is the portion of ReusableCapacityBytes outside
	// the Go heap on this platform.
	ReusableExternalBytes uint64
	// ReusableIndexBytes is the fixed caller-backed first-fit hierarchy.
	// ReusableIndexExternalBytes is the portion outside the Go heap.
	ReusableIndexBytes         uint64
	ReusableIndexExternalBytes uint64
	// RetiredIntervalIndexBytes is the bounded large-fragmentation overlap
	// index. Its mmap-backed arena is reserved at open without touching its
	// node pages; they become resident only if fragmentation first crosses the
	// linear threshold.
	RetiredIntervalIndexBytes         uint64
	RetiredIntervalIndexExternalBytes uint64
	// RetiredExtentArenaBytes is the fixed generation-ordered retirement
	// table. Durable stores keep it pointer-free and outside the Go heap on
	// platforms where the shared metadata block is mmap-backed.
	RetiredExtentArenaBytes         uint64
	RetiredExtentArenaExternalBytes uint64
	// FreeScratchCapacityBytes is the one fixed pointer-free arena used to
	// plan free-image folds. FreeScratchExternalBytes is the portion outside
	// the Go heap on this platform.
	FreeScratchCapacityBytes uint64
	FreeScratchExternalBytes uint64
	// FreeScratchLiveBytes is the portion occupied by the current fold's
	// fenced/image/range/order slices. It returns to zero or a small retained
	// plan without fragmenting the general heap.
	FreeScratchLiveBytes uint64
	// HolePunchRanges/Bytes count successful filesystem deallocations.
	// HolePunchSkippedRanges counts deferred candidate observations, not unique
	// extents; the same safe range may be observed again after a cap or platform
	// failure. Unsupported and Errors each disable the optional optimization for
	// the process after their first occurrence; active readers instead narrow the
	// generation-safe prefix.
	HolePunchRanges        uint64
	HolePunchBytes         uint64
	HolePunchSkippedRanges uint64
	HolePunchUnsupported   uint64
	HolePunchErrors        uint64
	PendingRetiredExtents  uint64
	PendingRetiredBytes    uint64
	ReusableExtents        uint64
	ReusableBytes          uint64
}

// TinStats counts full-text sidecar saves and compactions.
type TinStats struct {
	// TinSidecarSaves/Errors count completed and failed off-path writes of
	// the full-text sidecar. It is a rebuildable accelerator: a failure leaves
	// the previous sidecar (or none) and a reopen rebuilds, so it is reported
	// here like hole punching rather than as a persistence failure.
	TinSidecarSaves      uint64
	TinSidecarSaveErrors uint64
	// TinCompactions/Errors count completed and failed background
	// compactions of full-text builds onto scratch bases, reported the
	// same way: a failure leaves the build it would have folded in service.
	TinCompactions      uint64
	TinCompactionErrors uint64
}
