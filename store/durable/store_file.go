package durable

import (
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
	vibejson "github.com/thesyncim/vibejson"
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

// Table is a bounded-residency, page-oriented document or opaque-value
// store. It owns no caller file lifetime: file must remain open through Close.
// Structural mutations are copy-on-write and automatically persisted through
// a checksummed double root. Reads use explicit Snapshot leases and caller-owned
// copy-out buffers.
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
	lciDir       atomic.Pointer[leafDirLCI]
	lciBuilding  atomic.Bool
	attachedVRS1 atomic.Pointer[TableVRS1Index]
	vrs1Build    sync.Mutex
	// rowChanges is set while attachedVRS1 follows this table's writes.
	rowChanges         atomic.Pointer[rowChangeLog]
	sameRowsGeneration atomic.Uint64
	attachedBSI        atomic.Pointer[attachedIndexSlot]
	attachedBP128      atomic.Pointer[attachedIndexSlot]
	columnarCuts       atomic.Pointer[columnarPublications]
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
	// proven to begin with a non-empty VCS1 compact leaf (no prior VCSB leaf),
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
	closeHooks      atomic.Pointer[[]func([16]byte)]
	// residentShare/residentGrant are the node page-cache share grant backing
	// ResidentBytes, released after the cache closes.
	residentShare                 *nodemem.Share
	residentGrant                 int64
	rcuUnindexedSnapshotReady     atomic.Bool
	primaryPendingParentsNonEmpty atomic.Bool
	// packedLogicalCutDisabled is a one-way certificate. A table built
	// without indexes owns the fixed concurrent contexts for its lifetime, but
	// a successful online index cutover permanently removes it from the packed
	// publication lane. Keeping that state separate avoids charging every later
	// indexed read for a cut load and recheck.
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
}

// tableWriteLane groups the table write mutex, overlay publisher, journal,
// active mutation staging, hole-punch cursors, free-log state, and reusable
// writer-owned scratch. Value-embedded after a 64-byte pad so writer updates
// never invalidate cache lines holding tableHotRead.
type tableWriteLane struct {
	writerLocked bool
	// physicalHighWater is the complete page-aligned main-file prefix whose
	// physical allocation has been strictly proved and synced. It is writer
	// protected and remains zero for elastic tables.
	physicalHighWater uint64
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
	// onlineMigrationDirty/Observer are installed and removed under writer.
	// Reservation publications temporarily suppress the observer under the same
	// exclusion, so migration-owned high-water roots do not self-dirty while no
	// serving publication can pass unobserved.
	onlineMigrationDirty    *storeio.GenerationMigrationDirtySet
	onlineMigrationObserver func(uint64, []byte) error
	onlineCompactionWait    sync.WaitGroup
	durabilityWait          sync.WaitGroup
	snapshotGate            sync.RWMutex
	closed                  bool
	closeDone               bool
	closePhase              collectionClosePhase
	// closeErr is the terminal result of a completed Close, or a sticky
	// persistence error already discovered while retryable cleanup (active
	// readers or writer unlock) still prevents completion. writer protects it.
	closeErr error
	// Only the writer consumes this unused tail. Readers may keep published
	// entries alive beyond the lifetime of a physical generation.
	unpublishedStates         []fileStoreState
	visibilityMu              sync.Mutex
	pendingHead, pendingCount int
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
	journalID                [16]byte
	journalPowerSafe         bool
	// journalReplaying suppresses journal appends while Open re-applies recovered
	// records through the ordinary mutation path: those records are already
	// durable, and the recycle that follows replay discards them regardless.
	journalReplaying bool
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
	// journalGroup is the buffered-journal lane's flat-combining sync sequencer.
	// A caller appends its redo record under writer, releases writer, and blocks
	// on this group's fence; one leader shares one journal sync across every
	// caller whose record it covers. See store_file_journal_group.go.
	journalGroup journalCommitGroup
	// holdAcks is set between HoldAcks and TakeAck. heldTicket covers every
	// held write and heldGeneration is the newest one's until a sync shows it.
	// writer guards all three.
	holdAcks       bool
	heldTicket     uint64
	heldGeneration uint64
	// journalDeltaDescs is fixed writer-owned, pointer-free framing scratch for
	// one cheap checkpoint. Storing uint32 offsets into the overlay arena rather
	// than []byte slices eliminates 65,536 permanently pinned GC pointers per
	// buffered-visible table; RecoveryBatchEntry slices are reconstructed
	// transiently only during flush. Only the ordinary buffered delta lane
	// retains it; stores that cannot emit an overlay delta leave the slice nil.
	journalDeltaDescs []journalDeltaDesc
	// writeTransaction and the point-mutation scratch below are protected by
	// writer, so no transaction can overlap a Reset.
	writeTransaction        storeio.WriteTransaction
	tailOverflowScanCursor  int
	primaryUnderfilledKeys  [primaryLeafMergeBudgetPerFold][]byte
	primaryUnderfilledCount int
	primaryEmptyKeys        [primaryLeafEmptyReclaimBudgetPerFold][]byte
	primaryEmptyCount       int
	observedFileSize        uint64
	lastFlushReclaimGen     uint64
	primaryStructuralActive bool
	deferTopologyRecycle    bool
	// replayingPartialFold is set while Open replays a journal over a root with
	// StateOptionPartialFold. A root in between is as incomplete.
	replayingPartialFold bool
	// ramSplitFlushing keeps every root of a flush of RAM splits in memory until
	// the last one, because only that one holds all rows of its generation.
	ramSplitFlushing  bool
	orderSplitHeader  bool
	pendingSplitFence uint64
	// primaryNextTabletID is the writer-owned monotonic identity high-water.
	// Open reconstructs it from the authenticated resident graph; structural
	// publication advances it only after the sibling tablet is durable.
	primaryNextTabletID        uint32
	primaryNextCatalogLeafID   uint32
	primaryNextCatalogBranchID uint32
	holePunchReusableCursor    uint64
	holePunchPendingCursor     storeio.PunchableExtentCursor
	holePunchAbsorbedCursor    uint64
	holePunchCandidateSource   uint8
	holePunchGeneration        uint64
	holePunchConsecutiveErrors uint32
	holePunchBackoffUntil      time.Time
	holePunchCompletionVictim  uint32
	holePunchCompletions       [fileStoreHolePunchCompletionSlots]storeio.FreeExtent
	holePunchPartials          [fileStoreHolePunchSourceCount]fileStoreHolePunchPartial
	// Tests may replace the platform helper per table. Nil selects the
	// production Linux/Darwin implementation (or the unsupported no-op).
	holePunch func(*os.File, uint64, uint64) (bool, error)
	// holePunchCandidateFenced is a deterministic package-test seam invoked after
	// bounded candidate discovery completes but before either reader-admission
	// fence is released. Production leaves it nil.
	holePunchCandidateFenced func()
	freeExtentIndex          storeio.FreeExtentIndex
	freeScratchBlock         *storemem.Block
	materializationBlock     *storemem.Block
	materializationBefore    []byte
	materializationAfter     []byte
	// ingest is IngestSorted's reusable workspace. ingestDeferFlush skips the
	// per-generation flush of ingest publications inside a redo-owned window,
	// and structuralCountDelta carries a stager's document-count change into
	// commitPrimaryStructural.
	ingest                     *ingestWorkspace
	ingestDeferFlush           bool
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
	// primaryTailFallbackOnce suppresses one retry of the volatile-tail lane
	// after its bounded admission declines, so the checkpoint-group pressure
	// retry can use the established structural path instead of repeating the
	// same reservation failure on an empty pending set.
	primaryTailFallbackOnce bool
	primaryVolatileRetired  []storeio.PageRef
	primaryVolatileEpochs   primaryVolatileEpochs
	// overflowChainScratch and overflowOffsetScratch stage one out-of-line value's
	// overflow-extent chain during a mutation transaction: the reserved transaction
	// pages and each piece's start offset in the value. They are writer-private and
	// reused per Put so a steady-state overflow write allocates nothing here.
	overflowChainScratch  []storeio.TransactionPage
	overflowOffsetScratch []int
	// overflowRetireScratch enumerates a superseded value's overflow-extent chain
	// for retirement when a Put replaces or a Delete removes an out-of-line value.
	overflowRetireScratch []storeio.PageRef
	// overflowRefScratch and overflowPageScratch stage one out-of-line value's
	// VOLATILE overflow chain on the deferred-canonical lane: the freshly minted
	// extent identities and one reusable MaxPageSize encode buffer admitted through
	// AdmitBufferedDirty. overflowValueScratch reassembles a chain's value when
	// the exact index derives its terms or tail reclaim relocates the chain.
	// All three are writer-private and reused, so a steady-state buffered overflow
	// Put allocates nothing here.
	overflowRefScratch      []storeio.PageRef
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
	// inlineFree is writer-only durable free-log lineage. Snapshots never need
	// it, so keeping its fixed record arena off fileStoreState avoids copying a
	// multi-kilobyte value into every tiny published state object.
	inlineFree storeio.InlineFreeDelta
	// walBackedSupersededBeforeUpdate and walBackedSupersededPerUpdate are
	// owned by the WAL-backed group update path (under the group mutex): the
	// superseded bytes when the current update began, and a decaying peak of
	// superseded bytes added per update.
	walBackedSupersededBeforeUpdate uint64
	walBackedSupersededPerUpdate    uint64
	nextInlineFree                  storeio.InlineFreeDelta
	freeDirtyCount                  int
	// freeReplayFolds counts folds taken only to keep the chain replayable.
	freeReplayFolds  uint64
	freeFenced       []storeio.FreeExtent
	freeImageScratch []storeio.FreeExtent
	freeAllocMark    []uint32
	freeAllocStamp   uint32
	freeFoldRequired bool
	freeLoaded       bool
	freeNonResident  int
	// freeImageScratchInUse is a writer-owned assertion spanning the complete
	// fold plan/stage call. The post-flush hole-punch hook may borrow the same
	// fixed arena only after this marker clears.
	freeImageScratchInUse bool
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
	batchPrimaryStripe      storeio.CompactPrimaryStripeView
	batchOverlayFilledEmpty []storeio.ResidentPrimaryRoute
	batchOverlayPlanned     bool
	// absorbOverlayOnStructural is set by batch topology when the only pending
	// overlay belongs to the leaf being split. The structural commit applies
	// those rows into the replacement leaves and marks the overlay folded
	// instead of checkpoint-folding an intermediate leaf first.
	absorbOverlayOnStructural            bool
	absorbOverlayStructuralSingle        bool
	absorbOverlayStructuralBucket        storeio.BucketID
	absorbOverlayStructuralPendingParent bool
	absorbOverlayStructuralVolatile      storeio.PageRef
	// absorbOverlayOnCOW folds pending overlay bucket(s) into the copy-on-write
	// leaf image so a full overlay window does not checkpoint before the
	// compressed leaf is published dirty.
	absorbOverlayOnCOW bool
	absorbTouchedOnly  bool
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
	batchPrimaryOverflowQuanta int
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
	// the resolved changed-tile set, per-index entry ordering, per-term
	// overlay tiles, the flat term/posting builder inputs, and the base-key
	// arena with its rebind offsets. All transient within one fold call
	// (AppendIndexTermLeaf copies everything), so reuse is safe and keeps
	// the steady-state fold free of resolve-side allocation.
	foldChangedTiles   []primaryExactProbeTile
	foldEntryScratch   []uint32
	foldTileScratch    []primaryExactProbeTile
	foldTermScratch    []storeio.IndexTermLeafTerm
	foldPostingScratch []storeio.IndexTermLeafPosting
	foldKeyArena       []byte
	foldKeyOffsets     []int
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

// tableTelemetry groups cold atomic counters and latency histograms.
// All fields are pointer-free so the GC skips this entire region.
type tableTelemetry struct {
	// snapshotFullScanCalls counts calls at every public complete-table scan
	// entry point. The historical field name is retained inside the table so
	// this instrumentation remains an isolated, mechanically small qualification
	// aid. Point reads and mutation routing never touch it.
	snapshotFullScanCalls atomic.Uint64
	automaticCheckpoints  atomic.Uint64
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
	concurrentPrimaryScalarPatchAttempts  atomic.Uint64
	concurrentPrimaryScalarPatches        atomic.Uint64
	concurrentPrimaryReplaces             atomic.Uint64
	concurrentPrimaryFallbacks            atomic.Uint64
	concurrentPrimaryPublishGroups        atomic.Uint64
	concurrentPrimaryLargestPublishGroup  atomic.Uint64
	concurrentPrimaryStripeWaitNS         atomicStatsHistogram
	concurrentPrimaryPublishGroupSize     atomicStatsHistogram
	retirementPressureCheckpoints         atomic.Uint64
	materializationAttempts               atomic.Uint64
	materializationUpdates                atomic.Uint64
	materializationFallbacks              atomic.Uint64
	materializationSnapshotSkips          atomic.Uint64
	materializationBusySkips              atomic.Uint64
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
	journalLargestGroup       atomic.Uint32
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
	primaryLeafSplitRequired  atomic.Uint64
	primaryEmptyLeaves        atomic.Uint64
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
	// Hole punching is a foreground, post-durability space optimization. The
	// source cursors, physical-generation guard, and disabled flag are
	// writer-owned; atomic counters keep the optional filesystem results
	// independently observable and cheap to sample.
	holePunchRanges        atomic.Uint64
	holePunchBytes         atomic.Uint64
	holePunchSkippedRanges atomic.Uint64
	holePunchUnsupported   atomic.Uint64
	holePunchErrors        atomic.Uint64
	// primaryTailRetiredRouterBytes tracks immutable resident-router roots that
	// an already admitted reader may still hold. The existing reader fence clears
	// this charge when the last such reader is gone, even if no page ref needed
	// deferred retirement.
	primaryTailRetiredRouterBytes atomic.Uint64
	primaryTailCurrentChargeBytes atomic.Uint64
	primaryTailPeakChargeBytes    atomic.Uint64
	// walBackedRetiredBaseline is the reclaimer's cumulative retired bytes
	// at this member's last WAL-backed checkpoint; see walBackedBudgetExceeded.
	walBackedRetiredBaseline atomic.Uint64
	// neverDurableReclaimedBytes is the cumulative length of retired extents
	// extractNeverDurableRetirements handed straight back to the allocator.
	// Their writes never reached the device, so no root fences them and they
	// are not superseded space; walBackedSupersededBytes subtracts them.
	neverDurableReclaimedBytes atomic.Uint64
}

type Table struct {
	// Read-mostly hot lane (embedded fields + Open-immutable handles used in
	// package-internal Table composite literals).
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
	directRead                bool
	directWrite               bool
	// Set at construction, before any readers can observe the first root.
	syncPointCuts bool
	// uniqueState is the storage of writerUniqueState.
	uniqueState *fileStoreState
	options     normalizedFileStoreOptions

	// Cache-line pad isolating read-mostly fields from write-lane mutations.
	_ [64]byte

	// Write lane (embedded write/free-log/scratch fields + literal fields).
	tableWriteLane
	// mutationCombiner is a short, bounded arrival lane for synchronous
	// unindexed primary mutations. It shares one journal barrier across a
	// contended group and hands the group to the existing atomic Update path.
	mutationCombiner     *primaryMutationCombiner
	pendingVisible       []*fileStoreState
	journal              *storeio.RecoveryJournal
	holePunchDisabled    bool
	holePunchBaseBackoff time.Duration
	holePunchNowFn       func() time.Time
	retireScratch        []storeio.FreeExtent
	// retireRefScratch mirrors exact PageRefs opportunistically for cache
	// cleanup. retireScratch remains the authoritative durable/reclaimer list
	// and may coalesce adjacent refs; this list never affects correctness when
	// its fixed capacity is exhausted.
	retireRefScratch   []storeio.PageRef
	reusable           []storeio.FreeExtent
	reuseJournal       []storeio.ReuseEdit
	reusableBlock      *storemem.Block
	freeExtentMaxima   []uint64
	primaryLeafScratch []byte
	// primaryLeafMutationScratch is the second writer-owned leaf buffer plus
	// row/render workspace used when the structural mutation bridge opens a compressed
	// leaf for mutation. It must be distinct from primaryLeafScratch because
	// the decoded view remains the source while that buffer receives the
	// mutated image.
	primaryLeafMutationScratch *storeio.PrimaryLeafMutationScratch
	primaryUnifiedBuilder      *storeio.UnifiedPrimaryLeafBuilder
	primaryPendingParents      []filePrimaryPendingParent
	freeSegments               []storeio.FreeSegment
	freeNewSegments            []storeio.FreeSegment
	freeIndexPages             []storeio.PageRef
	freeNewIndex               []storeio.PageRef
	freeDeltaPages             []storeio.PageRef
	freeNewDelta               []storeio.PageRef
	freeDirty                  []bool
	freeResident               []bool
	freeNewResident            []bool
	freeReadBack               []bool
	freeRetired                []bool
	freeDirtyAll               bool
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
	freeNonResidentRanges    [][2]uint64
	freePending              []storeio.FreeDelta
	freeDeltas               []storeio.FreeDelta
	freeSpill                []storeio.FreeDelta
	freeReclaimed            []storeio.FreeExtent
	retirementAbsorbed       []storeio.FreeExtent
	freeSetLimit             int
	freeResidentBudget       int
	freeFoldLimit            int
	freeFencedCapacity       int
	freeImageScratchCapacity int
	freeMaxSegments          int
	freeDeltaPerPage         int
	freeImagePerPage         int
	freeIndexPerPage         int
	batchPrimaryMutations    []primaryBatchMutation
	batchOldRawArena         []byte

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

// Stats is a point-in-time resource and I/O accounting snapshot.
// Every byte and queue counter corresponds to a configured finite budget.
type Stats struct {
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

	PageReads       uint64
	ReadBytes       uint64
	CacheHits       uint64
	CacheMisses     uint64
	CoalescedReads  uint64
	ReadErrors      uint64
	PrefetchHits    uint64
	Evictions       uint64
	PrefetchQueued  uint64
	PrefetchDropped uint64
	// PrefetchQueueDepth samples references waiting for either read engine.
	PrefetchQueueDepth uint64
	// ReadQueueDepth is the configured native submission bound.
	ReadQueueDepth uint32
	// AsyncReadBatches counts successful native submissions.
	AsyncReadBatches uint64
	// LargestReadBatch is the native submission high-water.
	LargestReadBatch uint32

	PublishedGeneration uint64
	DurableGeneration   uint64
	CommitQueueDepth    uint64
	DeviceCommits       uint64
	CommittedBatches    uint64
	LargestCommitGroup  uint32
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
	// RetirementPressureCheckpoints counts retirement-capacity events that
	// forced an otherwise-unrequested checkpoint before retry.
	RetirementPressureCheckpoints uint64
	// DeviceBytes counts payload bytes handed to the durability device since
	// open, including opportunistic pre-writes. Divided by CommittedBatches it
	// is write amplification per generation. FileEnd cannot answer that
	// question: copy-on-write reuses retired extents, so the file stops growing
	// while amplification does not.
	DeviceBytes                   uint64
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
	JournalSyncs        uint64
	JournalLargestGroup uint32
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
	JournalDeltaCheckpoints   uint64
	JournalDeltaRecords       uint64
	JournalDeltaBytes         uint64
	JournalDeltaFullFallbacks uint64
	// JournalDeltaBatch* describes every successfully appended checkpoint/carry
	// batch. JournalDeltaSyncNS describes successful explicit delta fences.
	JournalDeltaBatchRecords StatsHistogram
	JournalDeltaBatchBytes   StatsHistogram
	JournalDeltaSyncNS       StatsHistogram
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

	SnapshotCapacity             uint64
	ActiveSnapshots              uint64
	OldestSnapshotGeneration     uint64
	OldestSnapshotAgeGenerations uint64
	RetiredExtentCapacity        uint64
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
	DocumentCount          uint64
	FileEnd                uint64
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
