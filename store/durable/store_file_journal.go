package durable

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tablename"
)

// The recovery journal serves two buffered-visible contracts without changing
// reads. With Options.RecoveryJournal, each mutation appends and syncs its redo
// before acknowledgement. Without that option, acknowledgements stay volatile
// and an explicit Flush appends one ordered batch covering the bounded VCS1
// overlay, then syncs it. Both forms recover through the ordinary mutation path;
// a physical checkpoint eventually folds the records into the root and recycles
// the journal. DurabilitySync uses the per-mutation form unconditionally.

// recoveryJournalCheckpointRecords is how many ordinary records the
// preallocated journal holds before a further append reports full and forces a
// checkpoint. It is the journal's checkpoint cadence, chosen to match the
// buffered dirty-cache cadence within an order of magnitude while bounding
// crash-recovery replay to a few thousand records. An ordinary record is
// MaxKeyBytes plus at most ordinaryValueBytes, so a store with small values
// keeps many more than this many acknowledgements between checkpoints, and one
// with longer inline values fewer.
const recoveryJournalCheckpointRecords = 2048

// recoveryJournalMinCapacityBytes and recoveryJournalMaxCapacityBytes clamp the
// derived capacity so a tiny-value store still reserves a useful window and a
// large-value store cannot reserve an unbounded file or an unbounded replay.
const (
	recoveryJournalMinCapacityBytes = uint64(512) << 10
	// Compact full-value delta redo keeps the ordinary buffered journal fully
	// preallocated with a deterministic 2.5 MiB disk reservation.
	// The Flush guard considers at most 512 KiB of estimated future carry; it does
	// not promise every overlay fits. That leaves the same two-MiB append window
	// used by the qualified CP64 lane, so the smaller file does not increase its
	// physical-drain cadence. Any larger exact window takes the existing bounded
	// physical fallback rather than extending this file.
	recoveryJournalCompactDeltaCapacityBytes = uint64(5) << 19
	recoveryJournalCompactFutureReserveBytes = uint64(512) << 10
	recoveryJournalMaxCapacityBytes          = storeio.RecoveryJournalMaxCapacityBytes
)

// journalFailureBox carries the sticky journal poison behind an atomic pointer.
type journalFailureBox struct{ err error }

func recoveryJournalAcknowledgementFailure(cause error) error {
	return fmt.Errorf(
		"vibedb: recovery journal acknowledgement failed, reopen required: %w",
		cause,
	)
}

// poisonJournal records a terminal journal failure and rolls the reader view
// to the committer's poison rules, then returns the sticky error. It is
// idempotent: the first failure wins so later callers report the original
// cause. It requires no table lock: the failure box is a first-wins
// CompareAndSwap, and poisonPersistence serializes against every publication
// under snapshotGate and visibilityMu on its own. That is what lets the
// group-commit leader poison from journalGroupAwait after releasing the writer
// (its sync deliberately runs outside c.writer), while the deposit and
// before-publish paths call it with the writer held.
func (c *Table) poisonJournal(cause error) error {
	if cause == nil {
		return nil
	}
	c.journalFailure.CompareAndSwap(nil, &journalFailureBox{
		err: recoveryJournalAcknowledgementFailure(cause),
	})
	// Roll the reader view exactly as an automatic-persistence failure does. The
	// journal is buffered-only, so this preserves the last admitted immutable view
	// while every later mutation is rejected by PersistenceError.
	c.poisonPersistence(cause)
	return c.journalFailure.Load().err
}

// poisonJournalCommitOutcomeUnknown is the journal-sync counterpart of the
// committer's post-root-fence classification. Callers use it only after a
// complete redo record has been appended and the following durability barrier
// fails: the record may have reached stable storage despite the barrier's
// error, so only reopen/replay can determine whether the mutation committed.
//
// A record append can report a short/error result after its complete
// checksummed body reached the page cache because sector padding is not part of
// the authenticated record. Append and following-sync failures are therefore
// both outcome-unknown. Recycle failures are also treated as unknown by their
// TxnLog/table lifecycle callers because the alternate header may have
// published despite the error.
func journalCommitOutcomeUnknown(cause error) error {
	if cause == nil {
		return nil
	}
	if !errors.Is(cause, ErrCommitOutcomeUnknown) {
		cause = fmt.Errorf("%w: %w", ErrCommitOutcomeUnknown, cause)
	}
	return cause
}

func (c *Table) poisonJournalCommitOutcomeUnknown(cause error) error {
	return c.poisonJournal(journalCommitOutcomeUnknown(cause))
}

// poisonJournalCommitOutcomeUnknownForFence returns both diagnostic channels
// needed by group commit. sticky is the table-wide first poison. fence is
// always this failed sync's independently classified error, even when an
// earlier concurrent append failure won the sticky CompareAndSwap.
func (c *Table) poisonJournalCommitOutcomeUnknownForFence(
	cause error,
) (sticky, fence error) {
	classified := journalCommitOutcomeUnknown(cause)
	sticky = c.poisonJournal(classified)
	if errors.Is(sticky, classified) {
		return sticky, sticky
	}
	return sticky, recoveryJournalAcknowledgementFailure(classified)
}

// ErrStoreDirectIOUnsupported reports that ReadDirectRequire or
// WriteDirectRequire was configured on a platform or filesystem that cannot
// honor direct Store page I/O.
var ErrStoreDirectIOUnsupported = storeio.ErrDirectIOUnsupported

// ErrTableInDoubt reports that a standalone open found an uncovered
// kind-4 conditional batch in the live journal window. The file participates
// in a database transaction and must be opened through its database directory;
// once the table checkpoints past the record the refusal clears.
var ErrTableInDoubt = errors.New(
	"vibedb: table holds an undecided database transaction; open its database directory",
)

// ErrConditionalPrepareUnsupportedJournal reports a defensive refusal when
// conditional prepare is reached without a supported open journal lane. The
// coordinator refuses ordinary buffered delta before prepare.
var ErrConditionalPrepareUnsupportedJournal = errors.New(
	"vibedb: conditional prepare requires a supported recovery journal",
)

// ErrTransactionMarkerEpochMismatch reports that a kind-4 record's MarkerEpoch
// disagrees with the decision log's current epoch in either direction. A
// recycled log never coexists with live old-epoch records.
var ErrTransactionMarkerEpochMismatch = errors.New(
	"vibedb: conditional journal record epoch disagrees with the decision log",
)

// ErrTransactionTableBinding reports a committed decision whose marker
// or target tuple does not exactly bind the conditional record recovered.
var ErrTransactionTableBinding = errors.New(
	"vibedb: transaction decision participant binding mismatch",
)

// recoveryJournalFaultHook, when non-nil, is invoked with each journal this
// table creates or opens. The exhaustive store-level crash sweep sets it to
// install a FaultJournal over the journal's raw writes; production leaves it nil.
var recoveryJournalFaultHook func(*storeio.RecoveryJournal)

// recoveryJournalPostSyncHook, when non-nil, is invoked on the journal-backed
// synchronous lane immediately after a redo record has been appended and synced
// durable but BEFORE the mutation is applied to memory and published. It exists
// only so the synced-but-unpublished crash-window test can capture the on-disk
// store and journal at exactly that instant — the record is durable, the store
// root still predates it, and no in-memory publish has happened — and prove that
// a crash there replays the record on reopen. Production leaves it nil.
var recoveryJournalPostSyncHook func()

// recoveryJournalDeltaPreSyncHook and recoveryJournalDeltaPostSyncHook bracket
// the ordinary buffered-visible checkpoint fence for crash tests.
// recoveryJournalDeltaCarryHook runs after a pressure suffix has been appended
// without syncing and before its device-silent fold. The pre-sync hook runs
// after every suffix needed by the target has been appended and before Sync;
// the post-sync hook runs after Sync succeeds but before the logical durable
// watermark advances. Production leaves all three nil.
var (
	recoveryJournalDeltaCarryHook    func(target uint64)
	recoveryJournalDeltaPreSyncHook  func(target uint64)
	recoveryJournalDeltaPostSyncHook func(target uint64)
	// recoveryJournalReplayBatchEntryHook is a deterministic second-crash test
	// seam. It runs after one decoded batch entry has been applied but before the
	// next entry. Production leaves it nil.
	recoveryJournalReplayBatchEntryHook func(
		*Table, storeio.RecoveryRecord, int,
	) error
)

// journalEnabled reports whether this table has an open recovery journal.
// RecoveryJournal selects per-mutation durable acknowledgement. Ordinary
// buffered-visible stores mint this sibling only on their first valid mutation;
// their immutable/create-from-bulk footprint is therefore just the primary
// file. The synchronous lane is journal-backed unconditionally. A synchronous
// store whose root names no journal (created async-visible, reopened sync) has
// none and stays on the committer fence (chainFenceSync).
func (c *Table) journalEnabled() bool {
	return c != nil && c.journal != nil
}

// journalConfigured reports whether a newly created buffered table needs
// the recovery-journal sibling immediately. Ordinary buffered-visible stores
// defer it until their first valid mutation; explicit per-mutation recovery
// cannot defer because Put/Update acknowledge through the journal itself.
func (c *Table) journalConfigured() bool {
	return c.options.Durability == DurabilityBufferedVisible &&
		c.options.RecoveryJournal
}

// bufferedJournalAckLane is the opt-in buffered mode that appends and syncs a
// redo record for every acknowledged mutation. Merely having a paired journal
// no longer selects this path: a mutated ordinary buffered-visible store also
// has one, but keeps mutation acknowledgements volatile and writes it only from
// Flush after a physical root has named the lazy identity.
func (c *Table) bufferedJournalAckLane() bool {
	return c.buffered() && c.options.RecoveryJournal &&
		c.journalEnabled()
}

// bufferedJournalDeltaLane is the ordinary buffered-visible checkpoint lane.
// It never runs during recovery replay: Open must physically fold and recycle
// the records it is currently consuming.
func (c *Table) bufferedJournalDeltaLane() bool {
	if !c.buffered() || c.options.RecoveryJournal ||
		!c.journalEnabled() || c.journalReplaying {
		return false
	}
	durable := c.durableState.Load()
	return durable != nil && c.journalID != ([16]byte{}) &&
		durable.root.JournalID == c.journalID
}

// ensureOrdinaryBufferedRecoveryJournalLocked mints the bounded delta journal
// on the first valid ordinary-buffered mutation. The caller holds writer. The
// current durable root does not name the new identity yet, so
// bufferedJournalDeltaLane remains false until a foreground physical checkpoint
// publishes it. This unpublished state is deliberate: a crash may leave an
// ignored orphan sibling, but can never make recovery depend on an unrooted log.
func (c *Table) ensureOrdinaryBufferedRecoveryJournalLocked() error {
	if !c.buffered() || c.options.RecoveryJournal || c.journalEnabled() {
		return nil
	}
	durable := c.durableState.Load()
	if durable == nil {
		return ErrClosed
	}
	var journalID [16]byte
	if _, err := rand.Read(journalID[:]); err != nil {
		return fmt.Errorf("vibedb: mint recovery journal identity: %w", err)
	}
	path, err := c.journalSiblingPath()
	if err != nil {
		return err
	}
	header := recoveryJournalHeaderFor(
		c.storeID, journalID, uint32(c.options.PageSize),
		c.options.MaxKeyBytes, c.options.InlineValueBytes,
		c.options.MaxDocumentBytes, durable.root.Generation,
		c.options.primaryUnifiedOverlayBytes,
		c.options.SealedRecoveryJournalBytes, c.options.PortableSealedCapacity,
	)
	if err := createSiblingRecoveryJournal(c.file.Name(), header); err != nil {
		return err
	}
	if err := c.openRecoveryJournalLocked(
		journalID, durable.root.Generation,
	); err != nil {
		// The durable root does not reference this identity, so removing a sibling
		// that could not be opened is safe and keeps a failed first mutation from
		// permanently charging the immutable footprint.
		_ = os.Remove(path)
		return err
	}
	return nil
}

// ensureOrdinaryBufferedRecoveryJournal serializes the one-time journal mint
// before an eligible packed mutation takes writer.RLock. Keeping initialization
// outside the shared section preserves the concurrent fast path for that first
// mutation while still publishing the journal pointer under writer's memory
// ordering.
func (c *Table) ensureOrdinaryBufferedRecoveryJournal() error {
	if c.journalReady.Load() {
		return nil
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	return c.ensureOrdinaryBufferedRecoveryJournalLocked()
}

// journalDeltaDesc is a pointer-free descriptor for one overlay publication
// referencing primaryUnifiedOverlay.arena. Retaining []journalDeltaDesc instead
// of []storeio.RecoveryBatchEntry eliminates 65,536 permanently pinned GC
// pointers per ordinary buffered-visible table.
type journalDeltaDesc struct {
	keyOff uint32
	keyLen uint32
	valOff uint32
	valLen uint32
	kind   uint16
}

// journalDeltaRecords is how many records a delta batch describes without an
// allocation.
const journalDeltaRecords = 32768

// journalDeltaStackBatchCap is the stack-allocated RecoveryBatchEntry window
// used to reconstruct slices transiently during delta journal flushes without
// retaining pointer-bearing scratch on Table.
const journalDeltaStackBatchCap = 128

// newBufferedJournalDeltaDescScratch retains the complete pointer-free framing
// window only for stores that can emit ordinary buffered overlay deltas. The
// returned slice intentionally has full length and capacity; callers reset it
// to length zero while preserving an allocation-free append ceiling.
func newBufferedJournalDeltaDescScratch(
	options normalizedFileStoreOptions,
) []journalDeltaDesc {
	if !bufferedJournalDeltaEntryScratchEnabled(options) {
		return nil
	}
	return make([]journalDeltaDesc, journalDeltaRecords)
}

func materializeJournalDeltaEntries(
	dst []storeio.RecoveryBatchEntry,
	arena []byte,
	descs []journalDeltaDesc,
) []storeio.RecoveryBatchEntry {
	if cap(dst) < len(descs) {
		dst = make([]storeio.RecoveryBatchEntry, len(descs))
	} else {
		dst = dst[:len(descs)]
	}
	for i, desc := range descs {
		keyEnd := desc.keyOff + desc.keyLen
		entry := storeio.RecoveryBatchEntry{
			Kind: desc.kind,
			Key:  arena[desc.keyOff:keyEnd:keyEnd],
		}
		if desc.valLen != 0 {
			valEnd := desc.valOff + desc.valLen
			entry.Value = arena[desc.valOff:valEnd:valEnd]
		}
		dst[i] = entry
	}
	return dst
}

func bufferedJournalDeltaEntryScratchEnabled(
	options normalizedFileStoreOptions,
) bool {
	return options.Durability == DurabilityBufferedVisible &&
		!options.RecoveryJournal &&
		options.primaryUnifiedOverlayBytes != 0
}

// recoveryJournalSuffix names a store file's paired recovery journal, which
// lives beside the store file and is resolved by path on reopen. It is exported
// through RecoveryJournalPath so a caller that publishes a store file by renaming
// it (a SQL table's atomic temp-to-final publish, say) can relocate the journal
// with it; leaving the journal behind makes a journaled root unopenable.
const recoveryJournalSuffix = tablename.JournalSuffix

// RecoveryJournalPath returns the recovery-journal sibling path for a store file
// at storePath. Synchronous stores, explicit RecoveryJournal stores, and mutated
// ordinary buffered-visible stores write their journal here. Open resolves a
// root-referenced sibling here, so an external move of a mutable store file must
// move this sibling with it when it exists.
func RecoveryJournalPath(storePath string) string {
	return storePath + recoveryJournalSuffix
}

// journalSiblingPath returns the store file's paired journal path.
func (c *Table) journalSiblingPath() (string, error) {
	name := c.file.Name()
	if name == "" {
		return "", fmt.Errorf("vibedb: recovery journal requires a named store file")
	}
	return RecoveryJournalPath(name), nil
}

// recoveryJournalCapacityBytesFor derives the preallocated record-region size
// from the store's admission bounds and the checkpoint-record cadence, clamped
// and sector-aligned. It is a free function so both Create and CreateFromPrimary
// size an identical journal.
//
// The cadence-derived size uses an ordinary record (MaxKeyBytes plus at most
// ordinaryValueBytes) so a small-value store keeps thousands of acknowledgements
// between checkpoints. An out-of-line value's redo record instead carries the
// whole document (up to MaxDocumentBytes) so replay can re-run the Put and
// re-derive its overflow chain. That single record can exceed the inline cadence
// budget entirely, so the capacity is widened — never shrunk — to hold at least
// one worst-case overflow record plus a checkpoint's slack. It is not sized as
// recoveryJournalCheckpointRecords overflow records: one must fit, the
// journal recycles at the next.
func recoveryJournalCapacityBytesFor(
	maxKeyBytes, inlineValueBytes, maxDocumentBytes, deltaOverlayBytes int,
) uint64 {
	const sectorSize = storeio.RecoveryJournalMinSectorSize
	if deltaOverlayBytes > 0 {
		// The dirty window adapts independently to resident/physical geometry.
		// The journal contract does not: it is one fixed two-MiB append window
		// plus its 512-KiB future reserve. Exact append planning still falls back
		// physically when the current overlay does not fit.
		return recoveryJournalCompactDeltaCapacityBytes
	}
	recordUpper := storeio.RecoveryRecordPaddedSize(
		sectorSize, maxKeyBytes, inlineValueBytes,
	)
	ordinary := storeio.RecoveryRecordPaddedSize(
		sectorSize, maxKeyBytes, min(inlineValueBytes, ordinaryValueBytes),
	)
	capacity := uint64(ordinary) * recoveryJournalCheckpointRecords
	if capacity < recoveryJournalMinCapacityBytes {
		capacity = recoveryJournalMinCapacityBytes
	}
	if capacity > recoveryJournalMaxCapacityBytes {
		capacity = recoveryJournalMaxCapacityBytes
	}
	if maxDocumentBytes > inlineValueBytes {
		worstOverflow := uint64(storeio.RecoveryRecordPaddedSize(
			sectorSize, maxKeyBytes, maxDocumentBytes,
		))
		// One worst-case overflow record plus one inline cadence window of slack, so
		// a checkpoint that folds pending mutations still has room to append the
		// record that forced it.
		need := worstOverflow + uint64(recordUpper)
		if capacity < need {
			capacity = need
		}
	}
	return (capacity + sectorSize - 1) / sectorSize * sectorSize
}

// recoveryJournalInitialDocumentBytes keeps the synchronous journal's initial
// reservation proportional to its ordinary inline acknowledgement cadence.
// A larger configured document is an admission bound, not evidence that every
// store will write one; the sync lane grows its crash-safe preallocation before
// the first such record reaches the point of no return. Buffered per-mutation
// group commit retains its construction-time worst-document reservation because
// its journal Sync may run outside the table writer while later records
// are admitted.
func recoveryJournalInitialDocumentBytes(
	durability DurabilityMode,
	inlineValueBytes, maxDocumentBytes int,
) int {
	if durability == DurabilitySync {
		return inlineValueBytes
	}
	return maxDocumentBytes
}

// growJournalForRecordLocked grows an ordinary mutable acknowledgement journal
// only for a single record that cannot fit even when empty. Ordinary capacity
// pressure still takes the established checkpoint/recycle path, preserving the
// bounded replay and fold cadence instead of letting small records expand the
// journal to its cap. Sealed journals reject growth themselves. The caller holds
// writer and has not reached the mutation's point of no return.
func (c *Table) growJournalForRecordLocked(recordBytes int) error {
	if !c.syncJournalLane() && !c.bufferedJournalAckLane() || recordBytes <= 0 ||
		uint64(recordBytes) <= c.journal.MaxCapacity() {
		return nil
	}
	header := c.journal.Header()
	inline := storeio.RecoveryRecordPaddedSize(
		header.SectorSize,
		c.options.MaxKeyBytes,
		c.options.InlineValueBytes,
	)
	if inline <= 0 || uint64(recordBytes) > recoveryJournalMaxCapacityBytes {
		return storeio.ErrRecoveryJournalFull
	}
	cursor := c.journal.Cursor()
	if cursor != 0 {
		// Preserve the existing checkpoint/recycle cadence. The caller folds the
		// live prefix first, then retries growth for this one oversized record in
		// an empty journal instead of retaining prefix+record amplification.
		return nil
	}
	minimum := uint64(recordBytes)
	if uint64(inline) <= recoveryJournalMaxCapacityBytes-minimum {
		minimum += uint64(inline)
	}
	return c.journal.GrowCapacity(minimum, c.journalPowerSafe)
}

// journalWindowRowsPerLeaf is how many waiting rows make the rewrite of a leaf
// cheap next to their records in the journal.
const journalWindowRowsPerLeaf = 512

// growJournalWindowLocked lets more rows wait in a full journal instead of a
// checkpoint, for a table whose rows are spread over so many leaves that the
// checkpoint would rewrite one for every few rows. The journal keeps its new size
// until the table closes. It never outgrows the rows that can wait. A record that
// even an empty journal can't take is left to growJournalForRecordLocked.
func (c *Table) growJournalWindowLocked(recordBytes int) (grown bool, err error) {
	header, overlay := c.journal.Header(), c.overlay()
	limit := recoveryJournalMaxCapacityBytes
	if !header.AdaptiveCapacity || header.SealedCapacity || header.MaxCapacity >= limit ||
		recordBytes <= 0 || uint64(recordBytes) > header.MaxCapacity || c.journal.WindowEnded() ||
		!overlay.hasPending() || !c.canFoldInPartsLocked() ||
		overlay.count.Load() >= journalWindowRowsPerLeaf*overlay.bucketCount.Load() {
		return false, nil
	}
	return true, c.journal.RaiseAdaptiveMax(min(limit, 4*header.MaxCapacity), c.journalPowerSafe)
}

// nominalRecoveryJournalCapacityLocked computes the table's steady-state
// preallocated journal capacity. Temporary outlier growth above this size is
// shrunk back on clean checkpoint/recycle.
func (c *Table) nominalRecoveryJournalCapacityLocked() uint64 {
	if c == nil || c.journal == nil {
		return 0
	}
	header := c.journal.Header()
	if header.SealedCapacity || c.options.SealedRecoveryJournalBytes != 0 {
		return header.Capacity
	}
	deltaOverlayBytes := 0
	if c.buffered() && !c.options.RecoveryJournal {
		deltaOverlayBytes = c.options.primaryUnifiedOverlayBytes
	}
	return recoveryJournalCapacityBytesFor(
		c.options.MaxKeyBytes,
		c.options.InlineValueBytes,
		recoveryJournalInitialDocumentBytes(
			c.options.Durability,
			c.options.InlineValueBytes,
			c.options.MaxDocumentBytes,
		),
		deltaOverlayBytes,
	)
}

// shrinkRecoveryJournalIfGrownLocked truncates an empty, non-sealed journal
// back to its nominal initial capacity after a clean checkpoint/recycle folds
// an outlier record that previously required GrowCapacity.
func (c *Table) shrinkRecoveryJournalIfGrownLocked() error {
	if c == nil || !c.journalEnabled() || c.journalReplaying ||
		c.journal.Cursor() != 0 {
		return nil
	}
	header := c.journal.Header()
	if header.SealedCapacity || header.RecycleCount == ^uint64(0) || (header.AdaptiveCapacity && header.ImageProof != [32]byte{}) {
		return nil
	}
	nominalMax := c.nominalRecoveryJournalCapacityLocked()
	if header.AdaptiveCapacity && header.Capacity <= nominalMax {
		// Within its nominal adaptive ceiling, Recycle already applies
		// hysteresis halving; avoid a redundant second header write, sync,
		// truncate, and dataSync that would immediately thrash back to 64 KiB.
		return nil
	}
	nominal := nominalMax
	if header.AdaptiveCapacity && header.InitialCapacity != 0 {
		nominal = header.InitialCapacity
	}
	if nominal == 0 || header.Capacity <= nominal {
		return nil
	}
	return c.journal.ShrinkCapacity(nominal, c.journalPowerSafe)
}

// recoveryJournalHeaderFor builds the header identity and geometry for a store
// paired at baseGeneration.
func recoveryJournalHeaderFor(
	storeID, journalID [16]byte,
	pageSize uint32,
	maxKeyBytes, inlineValueBytes, maxDocumentBytes int,
	baseGeneration uint64, deltaOverlayBytes int,
	sealedCapacityBytes uint64, portableCapacity bool,
) storeio.RecoveryJournalHeader {
	header := storeio.RecoveryJournalHeader{
		Format:         storeio.RecoveryJournalFormat,
		StoreID:        storeID,
		JournalID:      journalID,
		PageSize:       pageSize,
		SectorSize:     storeio.RecoveryJournalMinSectorSize,
		BaseGeneration: baseGeneration,
		BaseSequence:   0,
		Capacity: recoveryJournalCapacityBytesFor(
			maxKeyBytes, inlineValueBytes, maxDocumentBytes,
			deltaOverlayBytes,
		),
	}
	if sealedCapacityBytes != 0 {
		header.Capacity = sealedCapacityBytes
		header.SealedCapacity = true
		header.PortableCapacity = portableCapacity
	} else if deltaOverlayBytes == 0 {
		header.SectorSize = storeio.RecoveryJournalPackedAlignment
		// Unsealed synchronous and per-mutation acknowledgement journals start
		// compact (64 KiB) and grow geometrically on demand up to their nominal
		// cadence capacity, cutting small-table .rjournal bloat by ~31.5x.
		// Ordinary buffered delta journals (deltaOverlayBytes > 0) are minted
		// lazily only on mutation and rely on zero-sync unsynced carries across
		// their fixed 2.5 MiB window, so they keep eager preallocation.
		header.AdaptiveCapacity = true
		header.MaxCapacity = header.Capacity
		header.InitialCapacity = min(
			header.MaxCapacity,
			storeio.RecoveryJournalAdaptiveInitialCapacityBytes,
		)
		header.Capacity = header.InitialCapacity
	}
	return header
}

// createSiblingRecoveryJournal preallocates and syncs a fresh journal file
// beside storePath, closes it, then durably links its directory entry before a
// root may publish the journal identity. A one-shot builder
// (CreateFromPrimary) uses this to mint the journal a later Open will pair,
// replay, and own.
func createSiblingRecoveryJournal(
	storePath string, header storeio.RecoveryJournalHeader,
) error {
	if storePath == "" {
		return fmt.Errorf("vibedb: recovery journal requires a named store file")
	}
	storeInfo, err := os.Stat(storePath)
	if err != nil {
		return fmt.Errorf("vibedb: stat recovery journal store file: %w", err)
	}
	path := storePath + ".rjournal"
	file, err := os.OpenFile(
		path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, storeInfo.Mode().Perm(),
	)
	if err != nil {
		return fmt.Errorf("vibedb: create recovery journal file: %w", err)
	}
	journal, err := storeio.CreateRecoveryJournal(file, header)
	if err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return fmt.Errorf("vibedb: create recovery journal: %w", err)
	}
	if err := journal.Close(); err != nil {
		return fmt.Errorf("vibedb: close recovery journal: %w", err)
	}
	if err := syncRecoveryJournalParent(path); err != nil {
		return fmt.Errorf(
			"vibedb: persist recovery journal directory entry: %w", err,
		)
	}
	return nil
}

// openRecoveryJournalLocked opens and pairs the sibling journal named by a
// recovered root. A referenced-but-absent journal fails closed: the store may
// have acknowledged mutations only the journal records. The caller must hold the
// writer and must not yet have made the table reachable.
func (c *Table) openRecoveryJournalLocked(
	journalID [16]byte, rootGeneration uint64,
) error {
	path, err := c.journalSiblingPath()
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return storeio.ErrRecoveryJournalMissing
		}
		return fmt.Errorf("vibedb: open recovery journal file: %w", err)
	}
	journal, err := storeio.OpenRecoveryJournalWithOptions(
		file,
		storeio.RecoveryJournalOpenOptions{
			SealedCapacityBytes:   c.options.SealedRecoveryJournalBytes,
			AllowPortableCapacity: c.options.PortableSealedCapacity,
			Pairing: &storeio.RecoveryJournalPairing{
				StoreID: c.storeID, JournalID: journalID,
				PageSize:       uint32(c.options.PageSize),
				RootGeneration: rootGeneration,
			},
		},
	)
	if err != nil {
		_ = file.Close()
		return err
	}
	c.journalID = journalID
	c.journalPowerSafe = c.options.CheckpointStrength != CheckpointFilesystem
	journal.SetAdaptiveGrowthPowerSafe(c.journalPowerSafe)
	journal.UseAdaptiveWorkingCapacity()
	journal.SetSyncCounters(c.syncCounters)
	journal.SetSyncDeferral(c.syncDeferral)
	c.journal = journal
	c.journalReady.Store(true)
	c.journalDeltaGeneration.Store(rootGeneration)
	c.journalDeltaAppendedGeneration.Store(rootGeneration)
	c.initJournalGroupLocked()
	if recoveryJournalFaultHook != nil {
		recoveryJournalFaultHook(journal)
	}
	return nil
}

// recoveryJournalDeltaReplayStart returns the first entry not already covered
// by the recovered physical root. Delta batches contain exactly one entry for
// every consecutive generation ending at rec.Generation. Replay itself can
// checkpoint under bounded staging pressure while deliberately retaining the
// journal; after a second crash, skipping this durable prefix prevents an
// already-published point generation from being applied twice.
