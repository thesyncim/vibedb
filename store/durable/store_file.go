package durable

import (
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibedb/pkg/storeio"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/holepunch"
	"github.com/thesyncim/vibekit/nodemem"
)

type fileStoreState struct {
	root    storeio.StateRoot
	fileEnd uint64
	// freeHead is the newest delta page of the free log, or the zero reference
	// when the durable free set is empty. The inline root's cumulative free
	// delta reaches it directly, so the whole free set is replaceable without
	// rewriting a directory.
	freeHead storeio.PageRef
}

// primaryTailSplitLeaf is one reader-visible volatile descendant of the
// original physical leaf held by primaryTailSplitLineage. localFloor is an
// owned tablet-local fence; volatile is the newest complete row image for
// this identity. zone is retained for the physical anchor rewrite at fold.
type primaryTailSplitLeaf struct {
	localID    uint16
	localFloor []byte
	volatile   storeio.PageRef
	zone       storeio.BucketZone
}

// primaryTailSplitLineage keeps one original physical parent while the right
// edge of its leaf range is split in volatile generations. The descriptor is
// writer-owned and is replaced only by a decided primary batch publication.
type primaryTailSplitLineage struct {
	source               filePrimaryPendingParent
	tabletID             uint32
	leaves               []primaryTailSplitLeaf
	chargedBytes         uint64
	peakChargedBytes     uint64
	routerRetainedBytes  uint64
	routerWorstCaseBytes uint64
	peakRouterBytes      uint64
}

// collectionClosePhase is the last teardown boundary completed under writer.
// Close advances monotonically so a retry resumes after the exact resource
// that blocked it instead of rerunning persistence against a half-detached
// engine.
type collectionClosePhase uint8

const (
	closePhaseOpen collectionClosePhase = iota
	closePhasePersistence
	closePhaseReadEpochs
	closePhaseLeases
	closePhaseJournal
	closePhaseCommitter
	closePhasePageCache
	closePhaseFiles
	closePhaseBlocks
	closePhaseUnlocked
)

// tableHotRead groups read-mostly atomic roots, routers, attached indexes,
// and reader-epoch metadata read on point lookups and scans without taking
// the table write mutex. It is value-embedded at the start of Table and
// isolated from tableWriteLane by a full 64-byte cache-line pad.
type tableHotRead struct {
	// state and visibleState are the newest published physical roots. On the
	// packed buffered lane logicalCut may lead those roots while mutations live
	// only in the resident overlay. Readers sample the physical pointer and cut
	// as one logical view; synchronous commits still cannot leak before their
	// visibility fence.
	state        atomic.Pointer[fileStoreState]
	visibleState atomic.Pointer[fileStoreState]
	durableState atomic.Pointer[fileStoreState]
	// logicalCut is the allocation-free publication token for the narrow
	// journal-delta buffered overlay lane. Its low 48 bits are the logical
	// generation and its high 16 bits are the signed document-count delta from
	// state/visibleState's physical root. The overlay and resident router are
	// initialized first; one Store here is the reader-visible commit point.
	logicalCut atomic.Uint64
	// writerCut is the newest cut. It leads logicalCut only while rows are
	// held; see HoldAcks.
	writerCut atomic.Uint64
	// primaryRouter is swapped wholesale by a structural split or empty reclaim
	// transaction and mutated in place by ordinary COW UpdateLeaf. Lock-free
	// point reads load it once; an atomic pointer keeps that swap race-free.
	primaryRouter atomic.Pointer[storeio.ResidentPrimaryRouter]
	// lciDir caches a lazily built LCI1 learned-CDF directory over the current
	// primaryRouter generation when it holds >= 64 fixed-width/shared-prefix leaves.
	lciDir        atomic.Pointer[leafDirLCI]
	lciBuilding   atomic.Bool
	attachedBSI   atomic.Pointer[attachedIndexSlot]
	attachedBP128 atomic.Pointer[attachedIndexSlot]
	publications  *filePublications
	// journal is the bounded redo log paired eagerly with DurabilitySync and
	// explicit RecoveryJournal stores, and lazily on the first valid ordinary
	// buffered-visible mutation. It is owned by the serialized writer exactly like
	// the committer and appended and synced under c.writer. RecoveryJournal selects
	// per-mutation durable acknowledgement for buffered-visible; without it, Flush
	// may append one complete VCS1 delta batch after a physical root has named
	// the lazy journal. Full checkpoints fold and recycle the log.
	// syncCounters is shared by the Device and the journal; it counts every
	// durable sync either issues, by role, for Stats.
	// journalID mirrors the root identity so recovery cannot pair a stray file;
	// journalPowerSafe selects the barrier strength from CheckpointStrength.
	// syncDeferral is shared by the Device and the journal; DeferSyncs and
	// ResumeSyncs switch it for an explicitly crash-unsafe bulk load.
	imageSplit atomic.Pointer[storeio.ImageSplit]
	// journalFailure is the sticky poison set when a journal append or sync fails.
	// A journal fsync-class error is terminal — the platform may drop the very
	// dirty pages a retry would need — so like the committer's own poisoning it is
	// die-don't-retry: every later mutation, checkpoint, and Close is rejected
	// until the table is reopened and recovers through replay.
	journalFailure atomic.Pointer[journalFailureBox]
	// journalDeltaGeneration is the newest ordinary buffered-visible generation
	// made crash-safe by a checkpoint batch in the recovery journal. It is a
	// logical durability watermark: allocator/recycle decisions continue to use
	// the committer's physical root generation, while DurableGeneration reports
	// the maximum of the two. It advances only after the journal sync succeeds.
	journalDeltaGeneration atomic.Uint64
	// journalDeltaAppendedGeneration is the newest complete ordinary-buffered
	// overlay suffix appended to the journal. It may be newer than
	// journalDeltaGeneration when non-aligned overlay pressure carries a suffix
	// before a device-silent fold. A later explicit Flush syncs every append
	// through this watermark with one fence, then advances the durable watermark.
	journalDeltaAppendedGeneration atomic.Uint64
	// exactRootRecoveryFloor is the minimum generation named by every complete
	// exact-root checkpoint bank still selectable for this member. Zero means the
	// ordinary committer/readers floor is in force. It is installed before an
	// exact-root opener exposes allocator state and is consulted by every free,
	// pressure, epoch, and hole-punch path.
	exactRootRecoveryFloor atomic.Uint64
	// exactRootProtectedFileEnd is the maximum FileEnd named by every complete
	// exact-root checkpoint bank still selectable for this member. Zero while
	// exactRootRecoveryFloor is non-zero fails closed (disables tail trim and
	// ftruncate). ftruncate must never shrink the backing file below this bound.
	exactRootProtectedFileEnd atomic.Uint64
	// nonColumnarGen caches the committed physical generation most recently
	// proven to begin with a non-empty VCS1 compact leaf (no prior VCLF leaf),
	// avoiding re-validating leaf 0's compact alphabet on every VCS1 FromFile
	// query's columnar auto-detect probe.
	nonColumnarGen atomic.Uint64
	// snapshotOrder is a process-local, lazily assigned identity used to
	// acquire several tables' snapshot gates in one global order. Names
	// are catalog-local and cannot provide that order when the same handles are
	// exposed through different catalogs.
	snapshotOrder atomic.Uint64
	autoSidecar   atomic.Pointer[SidecarBundle]
	// checkpointGroup is the exclusive replicated-apply owner, when present.
	// The pointer is published only while the group owns this table and its
	// transaction log. Public mutation/checkpoint entry points reject while it
	// is non-nil; the group uses the existing private stage/publish primitives.
	checkpointGroup atomic.Pointer[CheckpointGroup]
	// residentShare/residentGrant are the node page-cache share grant backing
	// ResidentBytes, released after the cache closes.
	residentShare                 *nodemem.Share
	residentGrant                 int64
	rcuUnindexedSnapshotReady     atomic.Bool
	primaryPendingParentsNonEmpty atomic.Bool
	// packedLogicalCutDisabled is set for good when a table that was opened
	// for concurrent buffered writers gets an index: those writers do not
	// maintain one. A table with syncPointCuts keeps its cuts.
	packedLogicalCutDisabled atomic.Bool
	journalReady             atomic.Bool
	autoSidecarLoaded        atomic.Bool
	// checkpointGroupRetired is the terminal local fence left by a gracefully
	// closed group. The persistent format-0 certificate makes resuming generic
	// mutation on this handle unsafe. Resource Close remains permitted.
	checkpointGroupRetired atomic.Bool
	onlineIndexBuild       atomic.Bool
	// onlineCompactionFlight excludes both a second migration and checkpoint
	// group activation throughout the unlocked scan/install/retirement lifecycle.
	onlineCompactionFlight atomic.Bool
	primaryExactReady      atomic.Bool
	// primaryUnifiedSeen is writer-owned lazy route metadata. Until the first
	// compact VCS1 leaf is observed, ordinary stores preserve their established
	// capacity-before-acquire mutation order; afterwards VCS1 routes may try
	// the allocation-free overlay before reserving structural COW capacity.
	primaryUnifiedSeen bool
	rcuEpochs          primaryRCUEpochs
	// warming is shared by WarmKey calls, for Close to wait for them.
	warming sync.RWMutex
}

// tableWriteLane groups the table write mutex, overlay publisher, journal,
// active mutation staging, hole-punch cursors, free-log state, and reusable
// writer-owned scratch. Value-embedded after a 64-byte pad so writer updates
// never invalidate cache lines holding tableHotRead.
type tableWriteLane struct {
	// writer is the table-wide mutation gate. Ordinary mutation,
	// checkpoint, structural, and lifecycle paths retain its exclusive side;
	// the narrow buffered inline-row overlay lane takes the shared side so its
	// fallible replacement, insert, resurrection, and tombstone staging can
	// overlap across independent leaf buckets. Converting
	// the existing gate, rather than adding a second checkpoint lock, makes every
	// established writer.Lock site automatically fence the concurrent lane.
	writer sync.RWMutex
	// primaryOverlayPublish retains the unified overlay's single-producer
	// contract while allowing validation, canonicalization, routing, and leaf
	// inspection to run in parallel. Contended staged requests are flat-combined
	// into consecutive generations under one reader fence; structural writers
	// remain excluded by writer.
	primaryOverlayPublish primaryConcurrentPublisher
	// primaryConcurrentPressure elects one overflowed publisher request to take
	// the exclusive fold/fallback path. The remaining pressure cohort retries the
	// concurrent lane after that fold instead of stampeding writer.Lock.
	primaryConcurrentPressure sync.Mutex
	mutationWait              sync.WaitGroup
	snapshotGate              sync.RWMutex
	visibilityMu              sync.Mutex
	tableLifecycle
	tableJournalState
	tableFoldState
	tablePunchState
	tableMutationScratch
	tableOverflowScratch
	tableTopologyScratch
	tableFreeLog
	tableBatchScratch

	writerLocked bool
	closed       bool
	closeDone    bool
	closePhase   collectionClosePhase
	// primaryTailFallbackOnce suppresses one retry of the volatile-tail lane
	// after its bounded admission declines, so the checkpoint-group pressure
	// retry can use the established structural path instead of repeating the
	// same reservation failure on an empty pending set.
	primaryTailFallbackOnce bool
	// absorbOverlayOnCOW folds pending overlay bucket(s) into the copy-on-write
	// leaf image so a full overlay window does not checkpoint before the
	// compressed leaf is published dirty.
	absorbOverlayOnCOW bool
	absorbTouchedOnly  bool
}

type tableLifecycle struct {
	// onlineMigrationDirty/Observer are installed and removed under writer.
	// Reservation publications temporarily suppress the observer under the same
	// exclusion, so migration-owned high-water roots do not self-dirty while no
	// serving publication can pass unobserved.
	onlineMigrationDirty    *storeio.GenerationMigrationDirtySet
	onlineMigrationObserver func(uint64, []byte) error
	onlineCompactionWait    sync.WaitGroup
	durabilityWait          sync.WaitGroup
	// closeErr is the terminal result of a completed Close, or a sticky
	// persistence error already discovered while retryable cleanup (active
	// readers or writer unlock) still prevents completion. writer protects it.
	closeErr error
	// Only the writer consumes this unused tail. Readers may keep published
	// entries alive beyond the lifetime of a physical generation.
	unpublishedStates         []fileStoreState
	pendingHead, pendingCount int
	// physicalHighWater is the complete page-aligned main-file prefix whose
	// physical allocation has been strictly proved and synced. It is writer
	// protected and remains zero for elastic tables.
	physicalHighWater uint64
}

type tableJournalState struct {
	journalID [16]byte
	// journalGroup is the buffered-journal lane's flat-combining sync sequencer.
	// A caller appends its redo record under writer, releases writer, and blocks
	// on this group's fence; one leader shares one journal sync across every
	// caller whose record it covers. See store_file_journal_group.go.
	journalGroup   journalCommitGroup
	heldTicket     uint64
	heldGeneration uint64
	// journalDeltaDescs is fixed writer-owned, pointer-free framing scratch for
	// one cheap checkpoint. Storing uint32 offsets into the overlay arena rather
	// than []byte slices eliminates 65,536 permanently pinned GC pointers per
	// buffered-visible table; RecoveryBatchEntry slices are reconstructed
	// transiently only during flush. Only the ordinary buffered delta lane
	// retains it; stores that cannot emit an overlay delta leave the slice nil.
	journalDeltaDescs []journalDeltaDesc
	// walBackedSupersededBeforeUpdate and walBackedSupersededPerUpdate are
	// owned by the WAL-backed group update path (under the group mutex): the
	// superseded bytes when the current update began, and a decaying peak of
	// superseded bytes added per update.
	walBackedSupersededBeforeUpdate uint64
	walBackedSupersededPerUpdate    uint64
	journalPowerSafe                bool
	// journalReplaying suppresses journal appends while Open re-applies recovered
	// records through the ordinary mutation path: those records are already
	// durable, and the recycle that follows replay discards them regardless.
	journalReplaying bool
	// replayTxnWatermark carries the active committed kind-4 decision identity
	// while replayRecoveryJournalResolvedKeepLocked applies it, so any
	// subsequent checkpoint retains the same durable watermark proof.
	replayTxnWatermark storeio.TxnWatermark
	// txnWatermark tracks the highest committed multi-table transaction decision
	// published on this table under c.writer, including zero-alloc packed-cut
	// overlay publications whose in-memory fileStoreState is not replaced.
	txnWatermark storeio.TxnWatermark
	// journalBypass is set by DeferSyncs and cleared by ResumeSyncs, both under
	// c.writer. While it is set the journal-backed synchronous lane appends no
	// recovery record and reserves no journal room; see journalBypassed.
	journalBypass bool
	// redoOwned marks a journal bypass opened by BeginRedoOwned: the caller
	// owns the redo, and every checkpoint keeps its barriers.
	redoOwned bool
	// primaryUniqueReplayValidated is a record-local Open-only certificate: the
	// complete final image of one oversized atomic journal batch has already
	// passed unique validation. Its sequential point applications still maintain
	// exact postings, but skip admission against transient intermediate images.
	primaryUniqueReplayValidated bool
	// holdAcks is set between HoldAcks and TakeAck. heldTicket covers every
	// held write and heldGeneration is the newest one's until a sync shows it.
	// writer guards all three.
	holdAcks bool
	// replayingPartialFold is set while Open replays a journal over a root with
	// StateOptionPartialFold. A root in between is as incomplete.
	replayingPartialFold bool
	// ingestDeferFlush skips the per-generation flush of ingest publications
	// inside a redo-owned window, and structuralCountDelta carries a stager's
	// document-count change into commitPrimaryStructural.
	ingestDeferFlush  bool
	prewrittenFileEnd uint64
}

type tableFoldState struct {
	// primaryUnifiedReplacementScratch is the exclusive writer's bounded fold
	// workspace. A compact VCS1 leaf has at most 256 stable slots regardless of how
	// many raw generations the overlay retains, so this final-state vector is
	// leaf-bounded rather than generation-window-bounded.
	primaryUnifiedReplacementScratch []storeio.CommonPrimaryUnifiedReplacement
	// primaryNativeFoldContexts is a fixed, construction-time foreground codec
	// pool. Its goroutines exist only while an exclusive checkpoint is actively
	// precomputing compact VCS1 leaf images; transaction allocation, staging,
	// retirement, parent rewrites, and publication remain on the writer goroutine.
	primaryNativeFoldContexts []primaryNativeFoldContext
	// primaryNativeFoldPrecomputeHook is a deterministic package-test seam called
	// after a worker has sealed one qualified all-Put leaf image. It may be called
	// concurrently; package tests must synchronize their hook body. Production
	// leaves it nil.
	primaryNativeFoldPrecomputeHook func(storeio.BucketID)
	// primaryNativeFoldAcquire is a narrow package-test seam for the one
	// schedule-dependent cache condition: several simultaneous leases may return
	// ErrPageCachePinned where serial acquisition succeeds. Production leaves it
	// nil. A test override may likewise be called concurrently.
	primaryNativeFoldAcquire func(storeio.PageRef) (storeio.PageLease, error)
	tailOverflowScanCursor   int
	primaryUnderfilledKeys   [primaryLeafMergeBudgetPerFold][]byte
	primaryUnderfilledCount  int
	primaryEmptyKeys         [primaryLeafEmptyReclaimBudgetPerFold][]byte
	primaryEmptyCount        int
	observedFileSize         uint64
	lastFlushReclaimGen      uint64
	pendingSplitFence        uint64
	// primaryNextTabletID is the writer-owned monotonic identity high-water.
	// Open reconstructs it from the authenticated resident graph; structural
	// publication advances it only after the sibling tablet is durable.
	primaryNextTabletID        uint32
	primaryNextCatalogLeafID   uint32
	primaryNextCatalogBranchID uint32
	primaryStructuralActive    bool
	deferTopologyRecycle       bool
	orderSplitHeader           bool
	// runsFlushing keeps every root of a flush of runs in memory until
	// the last one, because only that one holds all rows of its generation.
	runsFlushing bool
}

type tablePunchState struct {
	holePunchScheduler holepunch.Scheduler
	// The writer binds discovery to the table and consults its live reclaimer.
	appendPendingPunch holepunch.AppendPendingFunc
	// Tests may replace the platform helper per table. Nil selects the
	// production Linux/Darwin implementation (or the unsupported no-op).
	holePunch func(*os.File, uint64, uint64) (bool, error)
	// holePunchCandidateFenced is a deterministic package-test seam invoked after
	// bounded candidate discovery completes but before either reader-admission
	// fence is released. Production leaves it nil.
	holePunchCandidateFenced func()
}

type tableMutationScratch struct {
	// writeTransaction and the point-mutation scratch below are protected by
	// writer, so no transaction can overlap a Reset.
	writeTransaction           storeio.WriteTransaction
	materializationBlock       *storemem.Block
	materializationBefore      []byte
	materializationAfter       []byte
	structuralCountDelta       int64
	primaryUnifiedIndexScratch []vibejson.IndexEntry
	primaryUnifiedCanonical    []byte
	primaryUnifiedCanonicalWS  storeio.CanonicalWorkspace
	primaryRootScratch         []byte
	primaryParentBudget        int
	primaryTailSplit           *primaryTailSplitLineage
	indexedTailScratch         *indexedTailScratch
	foldProbe                  foldBaseProbe
	ramSplitLeafScratch        []storeio.SegmentedTabletRouterLeaf
	runKeyScratch              []byte
	waitingLeaves              []primaryWaitingLeaf // reused by the writer
	runCuts                    []runCut             // reusable
	primaryVolatileRetired     []storeio.PageRef
	// Single-page handoff to the cache while the writer holds the lock.
	primaryUnreachable    [1]storeio.PageRef
	primaryVolatileEpochs primaryVolatileEpochs
}

type tableOverflowScratch struct {
	// overflowChainScratch and overflowOffsetScratch stage one out-of-line value's
	// overflow-extent chain during a mutation transaction: the reserved transaction
	// pages and each piece's start offset in the value. They are writer-private and
	// reused per Put so a steady-state overflow write allocates nothing here.
	overflowChainScratch  []storeio.TransactionPage
	overflowOffsetScratch []int
	// overflowRetireScratch enumerates a superseded value's overflow-extent chain
	// for retirement when a Put replaces or a Delete removes an out-of-line value.
	overflowRetireScratch []storeio.PageRef
	// overflowPageScratch stages one out-of-line value's reusable MaxPageSize
	// encode buffer admitted through AdmitBufferedDirty. overflowValueScratch
	// reassembles a chain's value when the exact index derives its terms or tail
	// reclaim relocates the chain. Both are writer-private and reused, so a
	// steady-state buffered overflow Put allocates nothing here.
	overflowPageScratch     []byte
	overflowValueScratch    []byte
	overflowCompressScratch []byte
	overflowPreparedScratch []storeio.OverflowPreparedPiece
	// overflowCarryScratch holds the stored bytes of the volatile chain a
	// checkpoint carries into durable extents (restagePrimaryOverflowChain).
	overflowCarryScratch []byte
	// batchOverflow* hold every out-of-line value of the batch being planned in
	// its stored form: planPrimaryBatchOverflow compresses each piece once into
	// batchOverflowArena and admitPrimaryBatchOverflow encodes from there. They
	// are writer-private and reused across batches.
	batchOverflowArena     []byte
	batchOverflowArenaUsed int
	batchOverflowPieces    []storeio.OverflowPreparedPiece
	batchOverflowOffsets   []int
	batchOverflowChains    []primaryBatchOverflowChain
	// primaryMutationAdmitted tracks every buffered-dirty frame one
	// single-document deferred-canonical mutation admits before its point of no
	// return: the minted overflow-chain extents, then the rewritten leaf. A
	// fallible step after the first admission (collecting the superseded chain,
	// the retired-extent capacity check, the exact-index prepare, the sync-lane
	// journal fence) must hand these frames back to the cache on error, or a
	// retryable failure would leak up to a whole MaxDocumentBytes chain of
	// unreachable dirty frames per attempt until Close. Writer-lock owned and
	// reused per mutation, so the steady-state cost is zero allocations — the
	// single-document mirror of batchPrimaryAdmitted.
	primaryMutationAdmitted []storeio.PageRef
	// primaryPendingOverflowRetire holds the durable overflow-extent chains a
	// buffered Put or Delete superseded since the last checkpoint. Their pages are
	// on device (a prior checkpoint minted them), so unlike a superseded volatile
	// chain they cannot simply be dropped: the next materialize retires them
	// against the checkpoint base through the ordinary reclaim accounting. Writer-
	// lock owned; drained and truncated by materializePrimaryParentsLocked.
	primaryPendingOverflowRetire []storeio.PageRef
	// primaryCheckpointVolatileOverflow accumulates the extents of every volatile
	// overflow chain a materialize re-minted durable, so their memory-only frames
	// are dropped once the checkpoint publishes -- the overflow analogue of a
	// superseded volatile leaf. Writer-lock owned; reused each materialize.
	primaryCheckpointVolatileOverflow []storeio.PageRef
	// primaryCheckpointBase is the last buffered primary checkpoint materialize
	// published, held only while it is newer than durableState. A materialize
	// derives its whole base -- the parent graph it re-checkpoints, the FileEnd it
	// allocates past, and the generation it stamps on the extents it retires --
	// from the previous checkpoint. checkpointBufferedLocked keeps durableState
	// current by flushing after it materializes, but Snapshot() and a
	// snapshot-contended mutation materialize with no flush, so durableState is
	// left behind. Without this field the next materialize would re-derive from the
	// stale durableState: re-retire that base's root a second time (the
	// "overlapping retired extent" the reclaimer rejects), allocate past its stale
	// FileEnd over the un-flushed checkpoint's pages, and rebuild from its stale
	// root, silently reverting the intervening materialize. Advancing this base in
	// memory instead of forcing a device flush keeps the buffered cut off the
	// steady-state persistence path; the crash-recovery fence is unaffected because
	// it keys off the committer's on-disk FallbackGeneration, not this pointer, so
	// every un-flushed checkpoint's extents stay fenced from reuse until a real
	// flush advances the durable floor. Writer-lock owned; a flush advancing
	// durableState past it clears it lazily in the next materialize.
	primaryCheckpointBase *fileStoreState
}

type tableTopologyScratch struct {
	// structuralRows is reused row scratch for leaf re-encoding. Its
	// records borrow the source leaf page and are valid only while that page is
	// leased inside the structural transaction.
	structuralRows    []storeio.CommonPrimaryLeafRecord
	batchSplitScratch *primaryBatchSplitScratch
	// topologyUnionKeys, topologyCuts, topologyAdditions, and topologyStarts are
	// writer-lock-owned scratch reused by planPrimaryBatchTopologyCuts to avoid
	// per-split heap allocations.
	topologyUnionKeys [][]byte
	topologyCuts      [][]byte
	topologyAdditions [][]byte
	topologyStarts    []int
	// topologyWeights and topologyBalancedCuts are the same kind of scratch for
	// balancePrimaryBatchTopologyCuts.
	topologyWeights      []uint64
	topologyBalancedCuts [][]byte
	// schemaIndexScratch is the writer-only IndexEntry arena reused to build the
	// per-document index that schema enforcement validates. It is only touched
	// when the table carries a declared schema, so the common (schemaless)
	// hot path never allocates it.
	schemaIndexScratch []vibejson.IndexEntry
}

type tableFreeLog struct {
	freeExtentIndex  storeio.FreeExtentIndex
	freeScratchBlock *storemem.Block
	// inlineFree is writer-only durable free-log lineage. Snapshots never need
	// it, so keeping its fixed record arena off fileStoreState avoids copying a
	// multi-kilobyte value into every tiny published state object.
	inlineFree     storeio.InlineFreeDelta
	nextInlineFree storeio.InlineFreeDelta
	freeDirtyCount int
	// freeReplayFolds counts folds taken only to keep the chain replayable.
	freeReplayFolds  uint64
	freeFenced       []storeio.FreeExtent
	freeImageScratch []storeio.FreeExtent
	freeAllocMark    []uint32
	freeNonResident  int
	freeAllocStamp   uint32
	freeFoldRequired bool
	freeLoaded       bool
	// freeImageScratchInUse is a writer-owned assertion spanning the complete
	// fold plan/stage call. The post-flush hole-punch hook may borrow the same
	// fixed arena only after this marker clears.
	freeImageScratchInUse bool
}

type tableBatchScratch struct {
	// batch is the reusable private staging workspace. Every public Update gets
	// a fresh WriteBatch owner wrapper around it.
	batch *writeBatchWorkspace
	// Ordered-primary batch scratch. One Update over the primary graph resolves
	// every mutation, rewrites one frame per touched leaf, and publishes them all
	// under one generation; these are reset per Update and reused so a batch's
	// steady-state cost is the frames it publishes, not the slices it plans with.
	// batchPrimaryLeafArena holds the finalized image of every touched leaf at
	// once (they must coexist until the single admit-all step).
	// batchOldRawArena holds decoded old documents captured during the leaf
	// merge so exact overlay prep does not re-read them through the graph.
	batchPrimaryLeaves       []primaryBatchLeaf
	batchJournalEntries      []storeio.RecoveryBatchEntry
	batchJournalPlan         storeio.RecoveryBatchPlan // Valid only for the current writer-owned entries.
	batchPrimaryAdmitted     []storeio.PageRef
	batchPrimaryPrevVolatile []storeio.PageRef
	// batchPrimaryOverflowVolatile and batchPrimaryOverflowDurable are the old
	// out-of-line chains superseded by the current batch. The former are
	// memory-only frames retired under the publication reader fence; the latter
	// remain on device and join the next checkpoint's durable retirement set.
	// Both slices are writer-owned, reset for every plan, and retain their
	// high-water storage so a warmed mixed overflow batch allocates no metadata.
	batchPrimaryOverflowVolatile []storeio.PageRef
	batchPrimaryOverflowDurable  []storeio.PageRef
	batchPrimaryLeafArena        []byte
	batchPrimaryReplacements     []storeio.CommonPrimaryUnifiedReplacement
	batchPrimaryChanges          []storeio.CompactPrimaryChange
	batchWaitingChanges          []storeio.CompactPrimaryChange
	batchOverlayMutations        []primaryUnifiedOverlayBatchMutation
	batchPrimarySplitKey         []byte
	// batchPrimaryStripe is the parsed base leaf of buildPrimaryBatchLeaf.
	batchPrimaryStripe              storeio.CompactPrimaryStripeView
	batchOverlayFilledEmpty         []storeio.ResidentPrimaryRoute
	absorbOverlayStructuralVolatile storeio.PageRef
	// The overflow pre-plan lays every new chain below the rewritten leaves and
	// records the exact visible high-water marks. These are published only after
	// all chains, leaves, exact-index records, and the WAL fence have succeeded.
	batchPrimaryOverflowFileEnd uint64
	batchPrimaryNextLogicalID   uint64
	batchPrimaryOverflowPages   int
	batchPrimaryOverflowDirty   uint64
	batchPrimaryFileEnd         uint64
	// batchPrimaryOverflowQuanta counts the batch's overflow pages that are
	// one allocation quantum long, for fold placement admission.
	batchPrimaryOverflowQuanta    int
	absorbOverlayStructuralBucket storeio.BucketID
	batchOverlayPlanned           bool
	// absorbOverlayOnStructural is set by batch topology when the only pending
	// overlay belongs to the leaf being split. The structural commit applies
	// those rows into the replacement leaves and marks the overlay folded
	// instead of checkpoint-folding an intermediate leaf first.
	absorbOverlayOnStructural            bool
	absorbOverlayStructuralSingle        bool
	absorbOverlayStructuralPendingParent bool
}

// tableIndexes groups secondary, exact-index, full-text, and sidecar build
// metadata and their writer-owned fold scratch.
type tableIndexes struct {
	// tinMu serializes generation-pinned full-text builds; tinBuilds caches
	// them bounded by generation, each entry holding one build reference.
	// A snapshot that exposed a build holds its own reference until it
	// closes, so eviction never invalidates a live reader; tinBases owns the
	// base files the builds read, each closed by its last reference.
	tinMu                sync.Mutex
	tinBuilds            map[uint64]*tinSnapshotBuild
	tinBases             tinBaseFiles
	tinSidecarLoaded     bool
	tinFullBuilds        uint64
	tinIncrementalBuilds uint64
	tinPersistedLoads    uint64
	tinInstalls          uint64
	tinCompactions       uint64
	tinLayeredDeclines   uint64          // layered derivations declined for size
	tinUseClock          uint64          // orders tinBuilds by recency of use
	tinCompactor         tinCompactor    // layered builds onto scratch bases, off the query path
	tinSaver             tinSidecarSaver // durable builds to tinSidecarPath, off the query path
	autoSidecarMu        sync.Mutex
	autoSidecarPath      string
	autoSidecarRetired   []*SidecarBundle
	primaryEpochRetired  []retiredPrimaryExactEpoch
	// exactTermLinkScratch/exactTileLinkScratch are writer-owned staging for
	// one mutation's prepared overlay chain heads (fallible prepare,
	// infallible link at publish).
	exactTermLinkScratch []primaryExactLink
	exactTileLinkScratch []primaryExactLink
	exactPackWire        []byte
	quietExactScratch    []primaryExactResident
	foldLeafBuilder      storeio.IndexTermLeafBuilder
	// fold* slices are the streamed checkpoint fold's writer-owned scratch:
	// the resolved changed-tile set, per-index entry ordering, and per-term
	// overlay tiles. Transient within one fold call.
	foldChangedTiles []primaryExactProbeTile
	foldEntryScratch []uint32
	foldTileScratch  []primaryExactProbeTile
	// foldPlanScratch/foldRunScratch/foldDirtyRunScratch are the dirty-leaf
	// fold's classification scratch: one plan per touched (index, term), the
	// rule-1 run decomposition of the current leaf set, and the dirty-run
	// marks. Transient within one per-index fold pass.
	foldPlanScratch     []primaryExactFoldPlan
	foldRunScratch      []int
	foldDirtyRunScratch []bool
	// structuralExactReencoded and structuralExactRemoved accumulate, within one
	// bounded structural transaction, the exact-index contribution of every leaf
	// the transaction re-encodes plus the buckets it removes outright, so the
	// affected postings are rebuilt atomically with the tablet (see
	// structuralRepairPostingsHook). They are writer-owned scratch reset at the
	// start of each structural transaction.
	structuralExactReencoded map[storeio.BucketID]*structuralBucketContribution
	structuralExactRemoved   []storeio.BucketID
	// structuralExactOld holds the pre-transaction contribution of every
	// affected bucket whose old leaf image the stager had in hand, so the
	// structural commit can publish overlay records solely for changed
	// (term, tile) pairs and fold them with the bounded dirty fold instead
	// of re-resolving the whole index. structuralExactOldReady reports the
	// capture is complete for the transaction's affected set; when false
	// (pressure fallback, empty-leaf reclaim, or a future stager that does
	// not capture) the commit keeps the full structural rebuild.
	structuralExactOld      map[storeio.BucketID]*structuralBucketContribution
	structuralExactOldReady bool
	structuralScratch       *structuralPostingScratch
	structuralExactStream   *exactStreamScratch
	// exactIndexPlan caches the compiled static prefix trie and shared-prefix
	// canonical-term DAG for c.options.indexes at exactIndexPlanHash.
	// Compiled once per index epoch and invalidated on index add/drop/alter.
	exactIndexPlan      *ExactIndexPlan
	exactIndexPlanHash  uint64
	exactIndexPlanReady bool
	exactTrieScratch    *ExactTermScratch
	// foldParentScratch collects parent-page offsets when fold placement
	// admission counts the distinct parents of a window near its limit.
	foldParentScratch []uint64
}

// Table is a bounded-residency, page-oriented document or opaque-value
// store. The caller must keep the file open through Close.
// Structural mutations use copy-on-write and a checksummed double root.
// Reads use explicit Snapshot leases and caller-owned copy-out buffers.
type Table struct {

	// Published read state and the resources acquired at open.
	tableHotRead
	cache *storeio.PageCache
	// typedTuples decodes, and unless derived from the table schema encodes,
	// this table's binary rows.
	typedTuples atomic.Pointer[TypedTupleSchema]
	// overlayWindow is the bounded, generation-stamped mutable row
	// window for compact VCS1 inline puts and tombstones. Its byte arena is carved out of
	// Options.ResidentBytes; PageCache owns the remainder. A window that fills
	// while snapshots read it is replaced; see foldOverlayLocked.
	overlayWindow atomic.Pointer[primaryUnifiedOverlay]
	// overlaySpare is an empty window that waits for the next replacement.
	overlaySpare *primaryUnifiedOverlay
	// overflowDir is a fixed-size lock-free cache of immutable overflow chain
	// span directories (2 KiB constant memory at any table scale).
	overflowDir [columnarOverflowDirSlots]atomic.Pointer[columnarOverflowDirEntry]
	overflowMem atomic.Pointer[overflowMemory]
	// wideCache bounds memory retained by decoded wide-leaf columns and
	// uncompressed restart-anchor key blocks attached to overflowDir entries.
	wideCache wideColumnarCache
	tableResources

	// Cache-line pad isolating read-mostly fields from write-lane mutations.
	_ [64]byte

	// Writer-owned state and reusable buffers.
	tableWriteLane
	// mutationCombiner is a short, bounded arrival lane for synchronous
	// unindexed primary mutations. It shares one journal barrier across a
	// contended group and hands the group to the existing atomic Update path.
	mutationCombiner  *primaryMutationCombiner
	fieldDeltas       atomic.Pointer[fieldDeltaCombiner]
	pendingVisible    []*fileStoreState
	journal           *storeio.RecoveryJournal
	holePunchDisabled bool
	freeDirtyAll      bool
	tableRetirement
	tableLeafBuffers
	tableFreeSegments
	tableFreeLimits

	// Cache-line pad isolating write-lane churn from index metadata.
	_ [64]byte

	// Secondary, exact, full-text, and sidecar index metadata.
	tableIndexes
	tinSidecarPath string
	// primaryEpoch is the resident exact-index epoch: the immutable fold base
	// (encoded term leaves plus flat live table) under the generation-stamped
	// overlay. Non-nil only for an indexed ordered-primary table. The
	// pointer is swapped whole under
	// the writer/snapshotGate discipline at fold points; between folds the
	// exclusive writer appends overlay records inside the publish fence.
	// Retired epochs wait on the generation-keyed pending list until the
	// reclaim floor passes them, then recycle through the pool so steady-state
	// fold cycles reuse overlay storage instead of allocating it.
	primaryEpoch     *primaryExactEpoch
	primaryEpochPool []*primaryExactEpoch

	// Cache-line pad isolating index metadata from cold telemetry counters.
	_ [64]byte

	// Cold pointer-free telemetry counters and histograms.
	tableTelemetry
	// Pointer-free LZ4 compressor tail outside the GC scan prefix.
	// The writer reuses this workspace across exact index folds. Keep the
	// pointer-free LZ4 compressor outside the GC scan prefix.
	exactPackEncoder storeio.PrimaryExactPackEncoder
}

type tableResources struct {
	// readEpochs is the direct-read fast path's reader registry. A point read
	// claims one epoch slot instead of a snapshot-gate round trip plus a
	// mutex-guarded generation lease; long-lived Snapshots keep their leases.
	// Writer-side decisions that consult reader presence must combine both
	// tables (anyActiveReaders) inside a reader fence.
	readEpochs    *storeio.ReadEpochs
	leases        *storeio.GenerationLeases
	storeID       [16]byte
	file          *os.File
	readFile      *os.File
	writeFile     *os.File
	readMapMu     sync.RWMutex
	readMap       atomic.Pointer[storeio.MmapReadWindow]
	readMapClosed bool
	committer     *storeio.Committer
	reclaimer     *storeio.ExtentReclaimer
	pageValidator *fileStorePageValidator
	syncCounters  *storeio.SyncCounters
	syncDeferral  *storeio.SyncDeferral
	// primaryConcurrentStripes serialize the shared size/accounting state of one
	// routed leaf. The full BucketID is mixed before selecting a stripe, so leaves
	// inside one tablet do not collapse onto one writer token.
	primaryConcurrentStripes *[primaryConcurrentStripeCount]primaryConcurrentStripe
	// primaryConcurrentContexts is a fixed-count pool of writer-private JSON
	// tape/canonicalization workspaces. It is nil for tables that cannot use
	// the concurrent overlay lane.
	primaryConcurrentContexts *primaryConcurrentContextPool
	// uniqueState is the storage of writerUniqueState.
	uniqueState *fileStoreState
	options     normalizedFileStoreOptions
	directRead  bool
	directWrite bool
	// Set at construction, before any readers can observe the first root.
	syncPointCuts bool
}

type tableRetirement struct {
	retireScratch []storeio.FreeExtent
	// retireRefScratch mirrors exact PageRefs opportunistically for cache
	// cleanup. retireScratch remains the authoritative durable/reclaimer list
	// and may coalesce adjacent refs; this list never affects correctness when
	// its fixed capacity is exhausted.
	retireRefScratch   []storeio.PageRef
	reusable           []storeio.FreeExtent
	reuseJournal       []storeio.ReuseEdit
	reusableBlock      *storemem.Block
	freeExtentMaxima   []uint64
	freeReclaimed      []storeio.FreeExtent
	retirementAbsorbed []storeio.FreeExtent
}

type tableLeafBuffers struct {
	primaryLeafScratch []byte
	// primaryLeafMutationScratch is the second writer-owned leaf buffer plus
	// row/render workspace used when the structural mutation bridge opens a compressed
	// leaf for mutation. It must be distinct from primaryLeafScratch because
	// the decoded view remains the source while that buffer receives the
	// mutated image.
	primaryLeafMutationScratch *storeio.PrimaryLeafMutationScratch
	primaryUnifiedBuilder      *storeio.UnifiedPrimaryLeafBuilder
	// Writer and temporary fold lanes share one table-bound renderer.
	renderTypedDocument   func(dst, row []byte) ([]byte, error)
	primaryStripeScratch  storeio.CompactPrimaryStripeView
	primaryPendingParents []filePrimaryPendingParent
	batchPrimaryMutations []primaryBatchMutation
	batchOldRawArena      []byte
}

type tableFreeSegments struct {
	freeSegments    []storeio.FreeSegment
	freeNewSegments []storeio.FreeSegment
	freeIndexPages  []storeio.PageRef
	freeNewIndex    []storeio.PageRef
	freeDeltaPages  []storeio.PageRef
	freeNewDelta    []storeio.PageRef
	freeDirty       []bool
	freeResident    []bool
	freeNewResident []bool
	freeReadBack    []bool
	freeRetired     []bool
	// freeNamed marks the segments the unfolded delta chain names, which an
	// open must read to replay it. It is tracked even while freeDirtyAll is
	// set, and bounds the chain by what an open may load (freeReplayDemand).
	freeNamed      []bool
	freeFoldRanges [][2]int
	freeFoldOrder  []freeFoldSlot
	// freeFoldEdits are the allocations the last fold made from the free set
	// after it had cut its segment pages, so they postdate those pages. A
	// page read back from disk is combined with them before anything trusts
	// it. freeFoldEditsNext collects the edits of a fold being staged.
	freeFoldEdits     []storeio.FreeDelta
	freeFoldEditsNext []storeio.FreeDelta
	// freeNonResidentRanges is commit-time scratch naming the offset ranges
	// the last fold left on disk only.
	freeNonResidentRanges [][2]uint64
	freePending           []storeio.FreeDelta
	freeDeltas            []storeio.FreeDelta
	freeSpill             []storeio.FreeDelta
}

type tableFreeLimits struct {
	freeSetLimit             int
	freeResidentBudget       int
	freeFoldLimit            int
	freeFencedCapacity       int
	freeImageScratchCapacity int
	freeMaxSegments          int
	freeDeltaPerPage         int
	freeImagePerPage         int
	freeIndexPerPage         int
}
