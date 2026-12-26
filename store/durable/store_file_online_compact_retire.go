package durable

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// errOnlineMigrationRetirementUnresolved reports a retirement intent this
// process could not settle. Only a reopen, which reads the durable root, can
// tell whether its batch landed.
var errOnlineMigrationRetirementUnresolved = errors.New(
	"vibedb: online compaction retirement batch outcome unknown; reopen to resolve it",
)

// onlineRetirementDrainLimit bounds how many consecutive publications that
// retire nothing may fail to shrink the pending retired-extent table before
// retirement stops and reports what pins it.
const onlineRetirementDrainLimit = 4

// onlineRetirementFaultHook lets tests fail a retirement publication at
// "record" (after the intent is durable), "publish" (instead of the root), or
// "adopt" (after the root is durable, before the manifest adopts the batch).
var onlineRetirementFaultHook func(point string) error

func onlineRetirementFault(point string) error {
	if hook := onlineRetirementFaultHook; hook != nil {
		return hook(point)
	}
	return nil
}

type onlineRetirementStep uint8

const (
	onlineRetirementBatch onlineRetirementStep = iota + 1
	onlineRetirementDrain
	onlineRetirementCleared
)

// retirePublishedOnlineMigration retires an installed migration's list in
// batches the pending retired-extent table can take, then frees the list's
// own staging extents and the manifest in the publication that clears the
// manifest locator. When the table has no room for another batch, a
// publication that retires nothing advances the recovery floor so the
// pending set drains into the free set; if that stops shrinking it, readers
// pin it and retirement returns an error that a later CompactOnline resumes
// from.
func (c *Table) retirePublishedOnlineMigration() error {
	stalled := 0
	lastPending := uint64(math.MaxUint64)
	for {
		step, pending, err := c.stepOnlineMigrationRetirement()
		if err != nil {
			return err
		}
		switch step {
		case onlineRetirementCleared:
			return nil
		case onlineRetirementBatch:
			stalled, lastPending = 0, math.MaxUint64
		case onlineRetirementDrain:
			if pending < lastPending {
				stalled = 0
			} else if stalled++; stalled >= onlineRetirementDrainLimit {
				stats := c.reclaimer.Stats()
				return fmt.Errorf(
					"%w: online compaction retirement cannot drain the retired-extent table "+
						"(%d of %d pending); close snapshots or raise Options.MaxRetiredExtents, "+
						"then call CompactOnline again to resume the retirement",
					storeio.ErrRetiredExtentCapacity, stats.Pending, stats.Capacity,
				)
			}
			lastPending = pending
		}
	}
}

// onlineRetirementBatchLimit is how many list entries the next retirement
// publication may retire. Retirement lets the pending retired-extent table
// reach a quarter of its capacity, counting what is already pending, so the
// rest stays free for ordinary transactions and for the free-log fold of the
// retirement root itself, including after a crash restores the pending set
// before anything has drained it. The retirement scratch bounds it too.
func (c *Table) onlineRetirementBatchLimit() int {
	foldReserve := storeio.FreeLogMaxChainPages + storeio.FreeLogMaxIndexPages +
		c.options.freeFoldLimit
	stats := c.reclaimer.Stats()
	share := max(stats.Capacity/4, 1)
	if stats.Pending >= share {
		return 0
	}
	limit := min(int(share-stats.Pending), cap(c.retireScratch)-foldReserve)
	if onlineRetirementBatchCap > 0 {
		limit = min(limit, onlineRetirementBatchCap)
	}
	return limit
}

// onlineRetirementBatchCap, when positive, lets tests force small batches so
// a modest store needs many of them.
var onlineRetirementBatchCap int

// stepOnlineMigrationRetirement makes one retirement publication and reports
// what it did and how many retired extents are pending afterwards.
func (c *Table) stepOnlineMigrationRetirement() (onlineRetirementStep, uint64, error) {
	c.writer.Lock()
	defer c.writer.Unlock()
	state, err := c.settleOnlineMigrationBaseLocked()
	if err != nil {
		return 0, 0, err
	}
	if state.root.MigrationManifestOffset == 0 {
		return onlineRetirementCleared, 0, nil
	}
	manifestStore, err := storeio.OpenGenerationMigrationManifestStore(
		c.file, int64(state.root.MigrationManifestOffset),
	)
	if err != nil {
		return 0, 0, err
	}
	manifest, err := manifestStore.Load()
	if err != nil {
		return 0, 0, err
	}
	installed, err := onlineMigrationInstalled(state.root, manifest)
	if err != nil {
		return 0, 0, err
	}
	if !(manifest.Phase == storeio.GenerationMigrationPublished && installed) &&
		!(manifest.Phase == storeio.GenerationMigrationAbandoned && manifest.RetirementListWritten()) {
		return 0, 0, storeio.ErrPublicationConflict
	}
	if manifest.RetirementIntentGeneration != 0 {
		return 0, 0, errOnlineMigrationRetirementUnresolved
	}
	if !manifest.RetirementListWritten() {
		return 0, 0, fmt.Errorf("%w: published migration has no retirement list",
			storeio.ErrGenerationMigrationManifestCorrupt)
	}
	if err := c.refreshReusableFor(state, c.options.singleDocumentTransactionPages, c.options.freeFoldLimit); err != nil {
		return 0, 0, err
	}
	scratch := make([]byte, c.options.PageSize)
	if manifest.RetirementDone() {
		// The list's staging extents and the manifest are the last things the
		// migration owns. They are freed by the publication that clears the
		// manifest locator, so that root is the commit point: before it the
		// migration is still there to finish, after it nothing remains.
		owned, err := storeio.AppendGenerationMigrationListExtents(nil, c.file, manifest, scratch)
		if err != nil {
			return 0, 0, err
		}
		owned = append(owned, onlineMigrationManifestExtent(state))
		if owned, err = storeio.NormalizeGenerationMigrationRetirements(owned, uint32(c.options.PageSize)); err != nil {
			return 0, 0, err
		}
		if room, err := c.drainForOnlineRetirementLocked(func() bool {
			return c.onlineRetirementFits(len(owned))
		}); err != nil || !room {
			return onlineRetirementDrain, c.reclaimer.Stats().Pending, err
		}
		state = c.state.Load()
		if err := c.publishOnlineMigrationRetirementLocked(state, owned, true, nil); err != nil {
			return 0, 0, err
		}
		// Now that the manifest locator is cleared and all pre-compaction
		// source extents plus migration list extents are freed, run bounded
		// tail reclamation for a published compaction so apparent file size
		// does not stay permanently inflated at ~2x. Skip on abandonment since
		// CompactOnline immediately starts the next attempt or exits.
		if manifest.Phase == storeio.GenerationMigrationPublished {
			c.reclaimTrailingSpaceLocked()
		}
		return onlineRetirementCleared, c.reclaimer.Stats().Pending, nil
	}
	// Ordinary writes keep their own retirements pending until the recovery
	// floor passes them. When that leaves no room, roots that retire nothing
	// advance the floor so the table drains, under this same writer hold so
	// no write can refill it before the batch.
	if room, err := c.drainForOnlineRetirementLocked(func() bool {
		return c.onlineRetirementBatchLimit() > 0
	}); err != nil || !room {
		return onlineRetirementDrain, c.reclaimer.Stats().Pending, err
	}
	state = c.state.Load()
	limit := c.onlineRetirementBatchLimit()
	batch, next, err := storeio.AppendGenerationMigrationRetirementBatch(
		make([]storeio.FreeExtent, 0, limit), c.file, manifest, manifest.RetirementCursor, limit, scratch,
	)
	if err != nil {
		return 0, 0, err
	}
	intent := &onlineRetirementIntent{
		store: manifestStore, cursor: next,
		ordinal: manifest.RetirementOrdinal + uint64(len(batch)),
	}
	before := c.reclaimer.Stats().Pending
	if err := c.publishOnlineMigrationRetirementLocked(state, batch, false, intent); err != nil {
		return 0, 0, err
	}
	// Hand the table back before releasing the writer: the batch's extents
	// stay pending until the recovery floor passes its root, so a few roots
	// that retire nothing move them into the free set. Ordinary writes
	// between steps then find the table as retirement found it.
	for range onlineRetirementDrainLimit {
		if c.reclaimer.Stats().Pending <= before {
			break
		}
		state = c.state.Load()
		if err := c.refreshReusableFor(state, c.options.singleDocumentTransactionPages, c.options.freeFoldLimit); err != nil {
			return 0, 0, err
		}
		if err := c.publishOnlineMigrationRetirementLocked(state, nil, false, nil); err != nil {
			return 0, 0, err
		}
	}
	return onlineRetirementBatch, c.reclaimer.Stats().Pending, nil
}

// drainForOnlineRetirementLocked publishes roots that retire nothing, at most
// onlineRetirementDrainLimit of them, until fits reports room in the pending
// retired-extent table. Each root advances the recovery floor, so extents
// ordinary writes retired move on into the free set. The caller holds the
// writer, so nothing refills the table before the caller's own root.
func (c *Table) drainForOnlineRetirementLocked(fits func() bool) (bool, error) {
	for drains := 0; !fits(); drains++ {
		if drains == onlineRetirementDrainLimit {
			return false, nil
		}
		if err := c.publishOnlineMigrationRetirementLocked(c.state.Load(), nil, false, nil); err != nil {
			return false, err
		}
		if err := c.refreshReusableFor(c.state.Load(), c.options.singleDocumentTransactionPages, c.options.freeFoldLimit); err != nil {
			return false, err
		}
	}
	return true, nil
}

// onlineRetirementFits reports whether one root retiring n extents fits the
// pending table and the retirement scratch beside its own free-log fold.
func (c *Table) onlineRetirementFits(n int) bool {
	foldReserve := storeio.FreeLogMaxChainPages + storeio.FreeLogMaxIndexPages + c.options.freeFoldLimit
	stats := c.reclaimer.Stats()
	return n+foldReserve <= cap(c.retireScratch) &&
		stats.Pending+uint64(n+foldReserve) <= stats.Capacity
}

func onlineMigrationManifestExtent(state *fileStoreState) storeio.FreeExtent {
	return storeio.FreeExtent{
		Offset: state.root.MigrationManifestOffset,
		Length: uint64(2 * storeio.GenerationMigrationManifestBytes),
	}
}

// onlineRetirementIntent is the manifest progress one retirement batch
// reaches once its root is durable.
type onlineRetirementIntent struct {
	store   *storeio.GenerationMigrationManifestStore
	cursor  storeio.GenerationMigrationRetirementCursor
	ordinal uint64
}

// onlineAbandonForceList makes abandonment always go through an abandon
// list, so tests reach that path on small stores.
var onlineAbandonForceList bool

// abandonOnlineMigration frees every staging extent of a migration whose
// target was never installed, with its manifest. Nothing in those extents is
// reachable. When they fit one root, that root frees them and clears the
// manifest locator. Otherwise the manifest moves to Abandoned, the extents
// are written as a retirement list of their own, and the ordinary retirement
// batches free them, so abandonment never needs more of the pending
// retired-extent table than a batch does.
func (c *Table) abandonOnlineMigration() error {
	list, owned, done, err := c.abandonOnlineMigrationDirectly()
	if err != nil || done {
		return err
	}
	if !list {
		if err := c.writeOnlineAbandonList(owned); err != nil {
			return err
		}
	}
	return c.retirePublishedOnlineMigration()
}

// abandonOnlineMigrationDirectly frees the migration in one root when it
// can. Otherwise it leaves the manifest Abandoned and reports whether the
// abandon list is already written, and if not, what it must name.
func (c *Table) abandonOnlineMigrationDirectly() (listWritten bool, owned []storeio.FreeExtent, done bool, err error) {
	c.writer.Lock()
	defer c.writer.Unlock()
	state, err := c.settleOnlineMigrationBaseLocked()
	if err != nil {
		return false, nil, false, err
	}
	if state.root.MigrationManifestOffset == 0 {
		return false, nil, true, nil
	}
	manifestStore, err := storeio.OpenGenerationMigrationManifestStore(
		c.file, int64(state.root.MigrationManifestOffset),
	)
	if err != nil {
		return false, nil, false, err
	}
	manifest, err := manifestStore.Load()
	if err != nil {
		return false, nil, false, err
	}
	// An installed target is live: its staging extents are reachable from
	// the root, and only retirement of the source may follow. The install
	// marker, which every root after the install carries, decides this.
	if installed, err := onlineMigrationInstalled(state.root, manifest); err != nil || installed {
		if err == nil {
			err = storeio.ErrPublicationConflict
		}
		return false, nil, false, err
	}
	if manifest.Phase == storeio.GenerationMigrationAbandoned && manifest.RetirementListWritten() {
		return true, nil, false, nil
	}
	// Every staging extent the chain names; a growth whose root never
	// published allocated nothing (open links one whose root did).
	owned, err = storeio.AppendGenerationMigrationStagingRetirements(
		nil, c.file, manifest, make([]byte, c.options.PageSize), state.root.Generation,
	)
	if err != nil {
		return false, nil, false, err
	}
	// Staging extents are reserved back to back at the file end, so they
	// usually coalesce into a few extents here.
	if owned, err = storeio.NormalizeGenerationMigrationRetirements(owned, uint32(c.options.PageSize)); err != nil {
		return false, nil, false, err
	}
	if err := c.refreshReusableFor(state, c.options.singleDocumentTransactionPages, c.options.freeFoldLimit); err != nil {
		return false, nil, false, err
	}
	if !onlineAbandonForceList || len(owned) == 0 {
		direct := append(owned, onlineMigrationManifestExtent(state))
		room, err := c.drainForOnlineRetirementLocked(func() bool {
			return c.onlineRetirementFits(len(direct))
		})
		if err != nil {
			return false, nil, false, err
		}
		if room {
			return false, nil, true, c.publishOnlineMigrationRetirementLocked(c.state.Load(), direct, true, nil)
		}
		owned = direct[:len(direct)-1]
		if len(owned) == 0 {
			return false, nil, false, fmt.Errorf("%w: abandoning an online compaction needs one retired-extent slot",
				storeio.ErrRetiredExtentCapacity)
		}
	}
	if manifest.Phase != storeio.GenerationMigrationAbandoned {
		abandoned := manifest
		abandoned.Phase = storeio.GenerationMigrationAbandoned
		abandoned.PendingExtentOffset, abandoned.PendingExtentBytes = 0, 0
		abandoned.PendingFirstLogicalID, abandoned.PendingLogicalIDCount = 0, 0
		abandoned.RetirementList = storeio.GenerationMigrationRetirementListHead{}
		abandoned.RetirementCursor = storeio.GenerationMigrationRetirementCursor{}
		if err := manifestStore.Advance(abandoned); err != nil {
			return false, nil, false, c.poisonOnlineMigration("abandon manifest", err)
		}
	}
	return false, owned, false, nil
}

// writeOnlineAbandonList writes the abandon list into staging extents of
// its own and records it. A crash before the record leaves the manifest
// Abandoned without a list; the next attempt names the partial list's
// extents too and starts over.
func (c *Table) writeOnlineAbandonList(owned []storeio.FreeExtent) error {
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	state := c.state.Load()
	if state == nil || state.root.MigrationManifestOffset == 0 {
		return storeio.ErrPublicationConflict
	}
	manifestStore, err := storeio.OpenGenerationMigrationManifestStore(
		c.file, int64(state.root.MigrationManifestOffset),
	)
	if err != nil {
		return err
	}
	manifest, err := manifestStore.Load()
	if err != nil {
		return err
	}
	pageSize := uint32(c.options.PageSize)
	listSink, err := storeio.NewGenerationMigrationChainedSink(
		c.file, c.storeID, manifest.TargetGeneration, pageSize, 4<<20, 1,
		make([]byte, pageSize),
		func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
			return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
		},
	)
	if err != nil {
		return err
	}
	head, err := storeio.WriteGenerationMigrationRetirementList(
		listSink, manifest.MigrationID, pageSize, manifest.TargetFileEnd, owned,
	)
	if err != nil {
		return err
	}
	if err := listSink.Sync(); err != nil {
		return err
	}
	listed, err := manifestStore.Load()
	if err != nil {
		return err
	}
	listed.RetirementList = head
	listed.RetirementCursor = storeio.GenerationMigrationRetirementCursor{Page: head.Tail}
	return c.poisonOnlineMigration("abandon list manifest", manifestStore.Advance(listed))
}

// publishOnlineMigrationRetirementLocked publishes one root that retires
// extents through the ordinary free-log grammar, and clears the manifest
// locator when clearManifest is set. extents may be empty: such a root only
// advances the recovery floor so earlier retirements can drain.
//
// With an intent, the intent is recorded in the manifest before the root and
// adopted after the root is durable, both under the writer hold, so nothing
// else publishes in between. If recording, publishing, or adopting fails the
// outcome is unknown in this process: the table takes a sticky failure,
// so no root can reach the intent's generation before a reopen resolves the
// intent against the root it selects.
func (c *Table) publishOnlineMigrationRetirementLocked(
	state *fileStoreState, extents []storeio.FreeExtent, clearManifest bool,
	intent *onlineRetirementIntent,
) (err error) {
	if len(extents) > cap(c.retireScratch) || clearManifest && state.root.MigrationManifestOffset == 0 {
		return storeio.ErrRetiredExtentCapacity
	}
	c.retireScratch = c.retireScratch[:0]
	for _, extent := range extents {
		extent.RetiredGeneration = state.root.Generation
		c.retireScratch = append(c.retireScratch, extent)
	}
	generation := state.root.Generation + 1
	tx, err := c.beginWriteTransaction(c.options.singleDocumentTransactionPages, storeio.WriteTransactionOptions{
		StoreID: c.storeID, Generation: generation,
		PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
		NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
		ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
		ReusablePromoter: c.reusableExtentPromoter(),
	})
	if err != nil {
		return err
	}
	// Once the root is published the transaction is the committer's; a later
	// durability or adopt error must not also try to abort it.
	reserved, published := false, false
	defer func() {
		if err != nil && !published {
			if reserved {
				_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return err
	}
	descriptor, err := emptyMigrationPublicationDescriptor()
	if err != nil {
		return err
	}
	if err = tx.SetPublicationDescriptor(descriptor); err != nil {
		return err
	}
	next := &fileStoreState{root: state.root, fileEnd: tx.FileEnd(), freeHead: freeLog.head}
	next.root.Generation = generation
	next.root.NextLogicalID = tx.NextLogicalID()
	if clearManifest {
		next.root.MigrationManifestOffset = 0
		next.root.MigrationInstalledGeneration = 0
	}
	nextInline := *freeLog.inline
	if err = c.reserveFileRetirements(); err != nil {
		return err
	}
	reserved = true
	if intent != nil {
		err = intent.store.RecordRetirementIntent(generation, intent.cursor, intent.ordinal)
		if err == nil {
			err = onlineRetirementFault("record")
		}
		if err != nil {
			// The intent may be durable despite the error.
			return c.poisonJournal(fmt.Errorf(
				"vibedb: record online compaction retirement intent: %w", err,
			))
		}
	}
	if intent != nil {
		err = onlineRetirementFault("publish")
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err == nil {
		err = tx.PublishInline(next.root, nextInline)
	}
	if err == nil {
		c.primaryRouter.Load().AdvanceGeneration(generation)
		c.pageValidator.update(next)
		c.declareSameRows(next.root.Generation)
		c.publishFileState(next)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if err != nil {
		if intent != nil {
			// The root may have reached the disk before the error.
			err = c.poisonJournal(fmt.Errorf(
				"vibedb: publish online compaction retirement: %w", err,
			))
		}
		return err
	}
	reserved, published = false, true
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	if c.deferredCanonicalLane() {
		err = c.flushPublishedPhysicalLocked()
	} else {
		err = c.waitPublished(generation)
	}
	if err != nil {
		if intent != nil {
			return c.poisonJournal(fmt.Errorf(
				"vibedb: make online compaction retirement durable: %w", err,
			))
		}
		return err
	}
	if intent != nil {
		err := onlineRetirementFault("adopt")
		if err == nil {
			err = intent.store.AdoptRetirementIntent()
		}
		if err != nil {
			return c.poisonJournal(fmt.Errorf(
				"vibedb: adopt online compaction retirement intent: %w", err,
			))
		}
	}
	return nil
}

// resolveOnlineMigrationRetirementIntentLocked settles a retirement intent at
// open, before journal replay or any allocation, against the selected root
// and its durable free set.
func (c *Table) resolveOnlineMigrationRetirementIntentLocked(
	state *fileStoreState, manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
) error {
	if manifest.RetirementIntentGeneration == 0 {
		return nil
	}
	free, err := c.replayDurableFreeSet(state)
	if err != nil {
		return err
	}
	return manifestStore.ResolveRetirementIntent(
		state.root.Generation, make([]byte, c.options.PageSize),
		func(extent storeio.FreeExtent) bool { return freeExtentsCover(free, extent) },
	)
}

// replayDurableFreeSet reads the whole durable free set of state, fenced
// extents included, sorted by offset.
func (c *Table) replayDurableFreeSet(state *fileStoreState) ([]storeio.FreeExtent, error) {
	limit := int(state.fileEnd/uint64(c.options.PageSize)) + 1
	inline := c.inlineFree
	extents, _, err := storeio.ReplayInlineFreeLog(
		c.cache, &inline, fileStoreFreeLogBounds(state),
		make([]storeio.FreeExtent, 0, limit), limit, math.MaxInt32,
	)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(extents, func(a, b storeio.FreeExtent) int {
		return cmp.Compare(a.Offset, b.Offset)
	})
	return extents, nil
}

// freeExtentsCover reports whether extent lies inside one extent of the
// offset-sorted set. The free set coalesces neighbours, so containment, not
// equality, is the test.
func freeExtentsCover(sorted []storeio.FreeExtent, extent storeio.FreeExtent) bool {
	low, high := 0, len(sorted)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if sorted[middle].Offset+sorted[middle].Length <= extent.Offset {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low < len(sorted) && sorted[low].Offset <= extent.Offset &&
		extent.Offset+extent.Length <= sorted[low].Offset+sorted[low].Length
}
