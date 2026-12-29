package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func publicReaderLeaseError(err error) error {
	if errors.Is(err, storeio.ErrGenerationLeasesClosed) {
		return ErrClosed
	}
	return err
}

const defaultFileVisibilitySlots = 64

func fileVisibilitySlots(configured int) int {
	if configured == 0 {
		return defaultFileVisibilitySlots
	}
	slots := 1
	for slots < configured {
		slots <<= 1
	}
	return slots
}

func (c *Table) synchronous() bool {
	return c.options.Durability == DurabilitySync
}

func (c *Table) buffered() bool {
	return c.options.Durability == DurabilityBufferedVisible
}

// syncJournalLane reports whether this table acknowledges DurabilitySync
// mutations through the recovery journal. It is true only for a synchronous
// store whose journal is open, which is exactly a primary-layout synchronous
// store (the journal has a mutation lane only there and is minted
// unconditionally for it). On this lane the redo record is appended and synced
// BEFORE the mutation is applied and published, so visibility strictly follows
// durability and no reader observes an un-durable acknowledged mutation.
func (c *Table) syncJournalLane() bool {
	return c.synchronous() && c.journalEnabled()
}

// journalBypassed reports whether the journal-backed synchronous lane is
// between DeferSyncs and ResumeSyncs. Its redo records exist only to be
// replayed after a crash, and a crash while barriers are deferred leaves a file
// set nobody may trust, so the lane appends no record of any kind and reserves
// no journal room: mutations publish into canonical frames exactly as before
// and reach the file at the next checkpoint. The journal window therefore stays
// empty for the whole bypass, every checkpoint still recycles it to the durable
// generation, and ResumeSyncs folds the bypassed mutations into a root before
// any later mutation may append (endJournalBypass). The caller holds c.writer.
func (c *Table) journalBypassed() bool {
	return c.journalBypass && c.syncJournalLane()
}

// chainFenceSync reports whether a synchronous table still acknowledges
// through the committer's root fence (publish, then wait) rather than the
// journal. One configuration reaches it today: a store created async-visible
// and reopened DurabilitySync carries no journal to open, so its sync lane
// falls back to the fence. It is the only configuration that transiently holds
// a visible generation ahead of its durable one, so it is precisely the set
// the fail-closed read path still has to guard.
func (c *Table) chainFenceSync() bool {
	return c.synchronous() && !c.journalEnabled()
}

// deferredCanonicalLane reports whether mutations are applied to canonical
// in-memory frames and published with the durable root deferred to a
// checkpoint, rather than through a per-mutation committer generation.
// Buffered-visible always uses it; the journal-backed synchronous lane joins
// it, differing only in that it makes each acknowledgement durable with a
// journal append plus sync before the frame is published.
func (c *Table) deferredCanonicalLane() bool {
	return c.buffered() || c.syncJournalLane()
}

// canonicalFramePathEligible reports whether this mutation takes the canonical
// copy-on-write frame path rather than the committer full-generation path.
// Buffered-visible steps aside for the committer path while any reader is
// observable — a snapshot's lease or a direct point read's epoch slot, both
// consulted through anyActiveReaders — because it needs no per-mutation
// durability and can afford that path's fence. The journal-backed sync lane
// cannot: its committer runs in manual-checkpoint mode with no per-generation
// root fence to wait on, and it must acknowledge through the journal, so it
// stays on the copy-on-write canonical path even under an active reader (the
// old bytes are retained by the copy-on-write, and the retired frame's reclaim
// is deferred until every reader releases). This is a lane heuristic, not a
// veto: the canonical publish sites re-check reader presence under a raised
// reader fence, so a reader that arrives after this sample is still honored.
func (c *Table) canonicalFramePathEligible() bool {
	return c.deferredCanonicalLane() &&
		(!c.anyActiveReaders() || c.syncJournalLane())
}

// On 64-bit Go, 58 pointer-free 280-byte states (16,240 B) pack tightly into
// the 16 KiB allocation class (99.1% fill), cutting slab allocations by 3.4x
// vs 17-entry slabs. Never recycle a slot while a reader may hold it.
const fileStateSlabEntries = 58

// nextFileState carves an immutable publication from a small pointer-free
// slab. The writer consumes each address once. A snapshot can retain an old
// root indefinitely, so neither the tail reclaimer nor a later fold may
// overwrite it, even after the physical pages have been recycled.
func (c *Table) nextFileState(
	root storeio.StateRoot, fileEnd uint64, freeHead storeio.PageRef,
) *fileStoreState {
	if len(c.unpublishedStates) == 0 {
		c.unpublishedStates = make([]fileStoreState, fileStateSlabEntries)
	}
	next := &c.unpublishedStates[0]
	c.unpublishedStates = c.unpublishedStates[1:]
	*next = fileStoreState{root: root, fileEnd: fileEnd, freeHead: freeHead}
	return next
}

func (c *Table) initializeFileState(state *fileStoreState) {
	if state != nil {
		c.txnWatermark = state.root.TxnWatermark
	}
	c.state.Store(state)
	c.durableState.Store(state)
	c.visibleState.Store(state)
	c.resetPackedLogicalCut(state)
}

// publishFileState records the writer's applied state after the committer has
// accepted its generation. The fixed ring is bounded by the same queue that
// bounds unpublished durability work, so recording a generation allocates
// nothing.
func (c *Table) publishFileState(state *fileStoreState) {
	c.checkRowChanges(state.root.Generation)
	c.installFileState(state)
	// The physical pointer (including visibleState on the packed lane) is the
	// first half of a fold/structural publication. Resetting the packed cut last
	// closes the old-physical/new-reset race via readers' state-cut-state retry.
	if fileLogicalCutBeforeResetHook != nil {
		fileLogicalCutBeforeResetHook(state)
	}
	c.resetPackedLogicalCut(state)
}

// installFileState makes state the table's physical state and leaves the
// logical cut as it is.
func (c *Table) installFileState(state *fileStoreState) {
	c.state.Store(state)
	c.visibilityMu.Lock()
	if c.committer.Failure() != nil {
		c.visibilityMu.Unlock()
		return
	}
	c.recordPendingFileStateLocked(
		state, c.committer.DurableGeneration(),
	)
	c.visibilityMu.Unlock()
}

// recordPendingFileStateLocked installs state in the fixed visibility ring
// before considering a durability promotion. That order is load-bearing when
// a grouped commit skips logical generations: a durable watermark may already
// cover the state being published, and the promotion scan must be able to
// select the just-recorded pointer in the same critical section.
//
// The caller holds visibilityMu.
func (c *Table) recordPendingFileStateLocked(
	state *fileStoreState, durableGeneration uint64,
) {
	// Index by publication, since a single grouped write can advance by an
	// entire ring of generations.
	ring := c.pendingVisible
	mask := len(ring) - 1
	for c.pendingCount > 0 {
		// A state at the same generation replaces the last one. The root of a
		// checkpoint's part takes a generation below that of the newest rows,
		// and the states in between only showed rows over the root before it.
		last := (c.pendingHead + c.pendingCount - 1) & mask
		if ring[last].root.Generation < state.root.Generation {
			break
		}
		ring[last] = nil
		c.pendingCount--
	}
	if c.pendingCount == len(ring) {
		// The barrier callback may be waiting on visibilityMu. Preserve
		// its eligible prefix before reusing a slot. Buffered overlays
		// can otherwise lap the ring between physical checkpoints.
		c.promoteDurableStateIfAdvancedLocked(durableGeneration)
		if c.pendingCount == len(ring) {
			c.pendingHead = (c.pendingHead + 1) & mask
			c.pendingCount--
		}
	}
	ring[(c.pendingHead+c.pendingCount)&mask] = state
	c.pendingCount++
	// The journal-backed synchronous lane appended and synced its redo record
	// before this publish, so the state is already durable and may become
	// visible now. Only the chain-fence sync lane must withhold visibility until
	// its root fence lands (promoteDurableStateLocked).
	if !c.chainFenceSync() {
		c.visibleState.Store(state)
	}
	c.promoteDurableStateIfAdvancedLocked(durableGeneration)
}

// promoteDurableStateIfAdvancedLocked avoids checking the queue
// while the physical durable watermark is unchanged. In buffered-visible and
// journal-backed synchronous operation that is almost every mutation between
// physical checkpoints (the competitive shape configures 1,024 visibility
// slots). No pending publication can become newly eligible without the
// watermark advancing, so retaining the ring verbatim is equivalent.
//
// The caller holds visibilityMu. The result is true when the scan ran; it is
// exposed for the focused invariant tests and is otherwise intentionally
// ignored.
func (c *Table) promoteDurableStateIfAdvancedLocked(
	generation uint64,
) bool {
	current := c.durableState.Load()
	if current != nil && generation <= current.root.Generation {
		return false
	}
	c.promoteDurableStateLocked(generation)
	return true
}

// promoteDurableState is called by the persistence worker after the final
// root barrier. Group commit can skip logical generations, so it selects the
// newest recorded state at or below the durable generation instead of assuming
// an exact predecessor.
func (c *Table) promoteDurableState(generation uint64) {
	c.snapshotGate.Lock()
	c.visibilityMu.Lock()
	c.promoteDurableStateLocked(generation)
	c.visibilityMu.Unlock()
	if c.cache != nil && c.options.MaterializationDamageGranule != 0 {
		// Canonical replacements remain pinned dirty until this exact fence.
		// Clearing them in the callback makes consecutive asynchronous updates
		// eligible without requiring an explicit Flush between mutations.
		c.cache.MarkDurable(generation)
	}
	c.snapshotGate.Unlock()
	c.kickTinSidecarSaver()
}

func (c *Table) promoteDurableStateLocked(generation uint64) {
	current := c.durableState.Load()
	var candidate *fileStoreState
	for c.pendingCount > 0 {
		next := c.pendingVisible[c.pendingHead]
		if next.root.Generation > generation {
			break
		}
		candidate = next
		c.pendingVisible[c.pendingHead] = nil
		c.pendingHead = (c.pendingHead + 1) & (len(c.pendingVisible) - 1)
		c.pendingCount--
	}
	if candidate == nil ||
		current != nil && candidate.root.Generation <= current.root.Generation {
		return
	}
	c.durableState.Store(candidate)
	// Only the chain-fence sync lane ties visibility to durability here; the
	// journal-backed sync lane already advanced visibleState at publish (its
	// record was durable then), and moving it back to the lagging checkpoint
	// root would regress reads.
	if c.chainFenceSync() {
		c.visibleState.Store(candidate)
	}
}

// poisonPersistence rolls an automatically persisted asynchronous reader view
// back to the last confirmed root. Buffered-visible generations are different:
// their acknowledgement contract explicitly permits volatile state, and every
// page they reference remains owned by the failed committer/cache until Close,
// so reads may keep serving the already-acknowledged view. The committer
// remains sticky-failed in either case, rejecting every later mutation,
// checkpoint, and Close until the table is reopened.
func (c *Table) poisonPersistence(_ error) {
	if log := c.rowChanges.Load(); log != nil {
		c.dropRowChanges(log)
	}
	c.snapshotGate.Lock()
	c.visibilityMu.Lock()
	// An asynchronous canonical replacement may have changed bytes addressed
	// by the last durable root before its journal/root sequence failed. Only
	// reopen recovery can repair/select that image, so reject reads instead of
	// pretending the retained root pointer is safe to serve live.
	if c.buffered() || c.journalEnabled() {
		// Preserve the last admitted immutable view. Both buffered-visible and
		// the journal-backed sync lane publish only copy-on-write frames, so a
		// failed checkpoint cannot have modified any page reachable from the
		// retained view, and on the sync lane every visible generation is also
		// journal-durable.
	} else if !c.synchronous() &&
		c.options.MaterializationDamageGranule != 0 {
		c.visibleState.Store(nil)
	} else if durable := c.durableState.Load(); durable != nil {
		c.visibleState.Store(durable)
	}
	clear(c.pendingVisible)
	c.pendingHead, c.pendingCount = 0, 0
	c.visibilityMu.Unlock()
	c.snapshotGate.Unlock()
}

// joinCatalogCommitOutcomeUnknown joins a multi-table decision append or sync
// failure into this table's sticky persistence-failure slot as
// ErrCommitOutcomeUnknown. A failed positional append may still have written a
// complete checksummed body, and a failed sync may still have persisted it, so
// every table registered with the decision log must refuse
// further writes until reopen resolves the atomic all-or-nothing outcome.
// T4's TxnLog coordinator is the only caller; pre-append prepare failures must
// never reach this hook.
func (c *Table) joinCatalogCommitOutcomeUnknown(cause error) error {
	if c == nil {
		return nil
	}
	return c.poisonJournalCommitOutcomeUnknown(cause)
}

// PersistenceError reports the sticky I/O failure that stopped this
// table's writer. A non-nil result requires Close and Open before any
// further mutation; errors.Is may match ErrCommitOutcomeUnknown when recovery
// must determine the last committed generation.
func (c *Table) PersistenceError() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	committerFailure := c.committer.Failure()
	if box := c.journalFailure.Load(); box != nil {
		if committerFailure != nil {
			return errors.Join(committerFailure, box.err)
		}
		return box.err
	}
	return committerFailure
}

// readerFileState is called while snapshotGate prevents the failure callback
// from changing the visible pointer underneath the decision. A raw committer
// failure is observable before that callback can acquire the gate, so the
// automatically persisted modes fail closed instead of briefly serving a
// volatile generation. Buffered-visible mode deliberately retains that
// acknowledged immutable view; canonical materialization always requires
// reopen recovery after failure.
func (c *Table) readerFileState() (*fileStoreState, error) {
	state := c.visibleState.Load()
	failure := c.PersistenceError()
	if failure != nil {
		// A journal-backed table (buffered-visible, or the synchronous lane
		// whose records are synced before visibility) never holds a visible
		// generation the journal has not already made durable, so it retains its
		// last admitted view. A journal-less synchronous failure always fails
		// closed: its resident router may already name the rejected COW generation
		// even after visibleState rolls back. An unjournaled asynchronous
		// table also fails closed when its visible state leads the durable
		// state or canonical materialization made recovery mandatory.
		if !c.buffered() && !c.journalEnabled() &&
			(c.chainFenceSync() ||
				c.options.MaterializationDamageGranule != 0 ||
				state != c.durableState.Load()) {
			return nil, failure
		}
	}
	if state == nil {
		if failure != nil {
			return nil, failure
		}
		return nil, ErrClosed
	}
	return state, nil
}

// readerFileStateNoError supplies the safe side of the same decision to
// observation methods without an error result. A failed canonical table
// reports no live state until reopen; copy-on-write reports its last confirmed
// durable state even before the poison callback finishes.
func (c *Table) readerFileStateNoError() *fileStoreState {
	if c == nil {
		return nil
	}
	if c.committer != nil && c.committer.Failure() != nil {
		if c.buffered() || c.journalEnabled() {
			return c.visibleState.Load()
		}
		if c.options.MaterializationDamageGranule != 0 {
			return nil
		}
		return c.durableState.Load()
	}
	return c.visibleState.Load()
}

// Two rotating records plus one for a retained snapshot or durable base.
type columnarPublications struct {
	roots [3]fileStoreState
	// Writer-only eviction hints. These references never pin a cache frame.
	retained [8]storeio.PageRef
}

// A direct columnar batch can be the first columnar operation on an
// otherwise ordinary table. Load the slot registry AFTER sampling the state
// pointer, before reading any field. Registration precedes first publication.
func (c *Table) reusableColumnarState(state *fileStoreState) bool {
	slots := c.columnarCuts.Load()
	return slots != nil && (state == &slots.roots[0] || state == &slots.roots[1] || state == &slots.roots[2])
}

// A durability callback owns every record still in the publication ring.
// The caller holds visibilityMu. Only the live interval is authoritative.
func (c *Table) pendingColumnarState(candidate *fileStoreState) bool {
	for i := range c.pendingCount {
		if c.pendingVisible[(c.pendingHead+i)&(len(c.pendingVisible)-1)] == candidate {
			return true
		}
	}
	return false
}

// The writer holds the snapshot gate, reader fence and visibility mutex.
// Leases name the checkpoint whose pages a state reads. Direct readers may be validating a
// generation hint, so any active epoch still excludes all reusable records.
// drained is the result of the structural writer's fenced registry scan.
func (c *Table) columnarStateLocked(value fileStoreState, drained bool) *fileStoreState {
	if drained || !c.anyActiveReadEpochs() {
		slots := c.columnarCuts.Load()
		if slots == nil {
			slots = new(columnarPublications)
			c.columnarCuts.Store(slots)
		}
		for i := range slots.roots {
			next := &slots.roots[i]
			if next == c.state.Load() || next == c.visibleState.Load() || next == c.durableState.Load() || next == c.primaryCheckpointBase || c.pendingColumnarState(next) {
				continue
			}
			if !drained && c.leases.Pins(next.retentionGeneration()) {
				continue
			}
			*next = value
			return next
		}
	}
	return c.nextFileState(value.root, value.fileEnd, value.freeHead)
}

// publishColumnarCut installs a synced single-table redo generation. Only
// a subsequent physical fold can submit a root to the committer. Keep this
// intermediate view out of the physical durability queue, just as for a
// packed row overlay. The writer holds snapshotGate and the epoch fence.
func (c *Table) publishColumnarCut(value fileStoreState) {
	c.checkRowChanges(value.root.Generation)
	c.visibilityMu.Lock()
	next := c.columnarStateLocked(value, false)
	c.pageValidator.update(next)
	c.state.Store(next)
	if c.committer.Failure() == nil {
		c.visibleState.Store(next)
	}
	c.visibilityMu.Unlock()
}
