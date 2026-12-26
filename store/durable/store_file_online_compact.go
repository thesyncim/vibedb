package durable

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// onlineCompactionCatchupMaxLeaves and onlineCompactionCatchupMaxKeys
	// bound how many non-topology foreground dirty leaves/keys an online
	// compaction attempt will patch directly into its staged primary graph
	// before falling back to ErrGenerationMigrationStarved.
	onlineCompactionCatchupMaxLeaves = 16
	onlineCompactionCatchupMaxKeys   = 64
)

// onlineCompactionAfterStageBuildHook is a package-test seam invoked right
// after buildOnlineCompactionGenerationStage finishes and before the final
// writer lock is acquired, letting tests deterministically inject concurrent
// foreground mutations during online compaction. Production leaves it nil.
var onlineCompactionAfterStageBuildHook func()

type OnlineCompactionReport struct {
	Documents, Attempts                     uint64
	SourceFileEnd, InstalledFileEnd         uint64
	StagingAllocatedBytes, StagingUsedBytes uint64
	StagingExtentCount, DeviceBytes         uint64
}

type onlineCompactionBuild struct {
	primary   storeio.PageRef
	exact     storeio.PageRef
	catalog   storeio.StagedPageCatalog
	router    *storeio.ResidentPrimaryRouter
	epoch     *primaryExactEpoch
	documents uint64
	columnar  bool
	// retirement is the durable list of what the install makes free.
	retirement storeio.GenerationMigrationRetirementListHead
}

// onlineMigrationInstalled reports whether root installed manifest's target.
// The install root sets root.MigrationInstalledGeneration and every later
// root carries it until the root that clears the manifest locator, so the
// answer survives any number of later writes. A manifest phase that
// disagrees with the marker is corruption: Published is written only after
// the install root is durable, and only Ready or Published can have one.
func onlineMigrationInstalled(
	root storeio.StateRoot, manifest storeio.GenerationMigrationManifest,
) (bool, error) {
	if root.MigrationInstalledGeneration == 0 {
		if manifest.Phase == storeio.GenerationMigrationPublished {
			return false, fmt.Errorf("%w: published migration without an installed target",
				storeio.ErrGenerationMigrationManifestCorrupt)
		}
		return false, nil
	}
	if !(manifest.Phase == storeio.GenerationMigrationReady || manifest.Phase == storeio.GenerationMigrationPublished) ||
		root.MigrationInstalledGeneration != manifest.CapturedSequence+1 {
		return false, fmt.Errorf("%w: install marker %d against phase %d captured at %d",
			storeio.ErrGenerationMigrationManifestCorrupt, root.MigrationInstalledGeneration,
			manifest.Phase, manifest.CapturedSequence)
	}
	return true, nil
}

// reconcileOnlineMigrationOnOpenLocked settles every migration state a
// crash or a sticky failure can leave, before journal replay or any
// allocation, so that nothing reachable from here makes the store refuse to
// open:
//
//   - A pending staging growth is linked when the selected root published its
//     reservation, and otherwise abandons the migration. A growth intent is
//     recorded only against a durable root under the writer, so the selected
//     root is either that root or the reservation root after it.
//   - A Ready manifest becomes Published when the root carries the install
//     marker, and Abandoned when it does not: the install never became
//     durable, and nothing may later mistake a newer root for it.
//   - A retirement intent is adopted or discarded against the root's free set.
func (c *Table) reconcileOnlineMigrationOnOpenLocked(state *fileStoreState) error {
	if state == nil || state.root.MigrationManifestOffset == 0 {
		return nil
	}
	manifestStore, err := storeio.OpenGenerationMigrationManifestStore(
		c.file, int64(state.root.MigrationManifestOffset),
	)
	if err != nil {
		return err
	}
	if err := storeio.ResolveGenerationMigrationPendingExtent(
		c.file, manifestStore, uint32(c.options.PageSize),
		state.fileEnd, state.root.NextLogicalID,
	); err != nil {
		return err
	}
	manifest, err := manifestStore.Load()
	if err != nil {
		return err
	}
	installed, err := onlineMigrationInstalled(state.root, manifest)
	if err != nil {
		return err
	}
	if manifest.Phase == storeio.GenerationMigrationReady {
		next := manifest
		if installed {
			next.Phase = storeio.GenerationMigrationPublished
		} else {
			next.Phase = storeio.GenerationMigrationAbandoned
			next.RetirementList = storeio.GenerationMigrationRetirementListHead{}
			next.RetirementCursor = storeio.GenerationMigrationRetirementCursor{}
		}
		if err := manifestStore.Advance(next); err != nil {
			return err
		}
		if manifest, err = manifestStore.Load(); err != nil {
			return err
		}
	}
	return c.resolveOnlineMigrationRetirementIntentLocked(state, manifestStore, manifest)
}

// settleOnlineMigrationBaseLocked refuses a table with a sticky
// persistence failure and makes the current root durable, so a migration
// step records nothing in its manifest against high waters a crash could
// still take back. On the deferred lanes the structural flush checkpoints;
// on async-visible and the chain-fence sync lane it waits for the committer.
// The caller holds writer.
func (c *Table) settleOnlineMigrationBaseLocked() (*fileStoreState, error) {
	if c.closed {
		return nil, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return nil, failure
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return nil, err
	}
	if err := c.flushPendingForStructural(); err != nil {
		return nil, err
	}
	state := c.state.Load()
	if state == nil {
		return nil, ErrClosed
	}
	if !c.deferredCanonicalLane() {
		if err := c.waitPublished(state.root.Generation); err != nil {
			return nil, err
		}
	}
	return state, nil
}

// poisonOnlineMigration makes a migration failure whose durable outcome this
// process cannot know sticky. Only a reopen, which reads the root and the
// manifest that survived, settles it.
func (c *Table) poisonOnlineMigration(what string, err error) error {
	if err == nil {
		return nil
	}
	return c.poisonJournal(fmt.Errorf("vibedb: online compaction %s: %w", what, err))
}

func emptyMigrationPublicationDescriptor() ([]byte, error) {
	return storeio.EncodePublicationDescriptor(make([]byte, 4096), nil)
}

// beginOnlineGenerationMigrationLocked installs a crash-discoverable locator
// for the two authenticated manifest slots and creates the initial source cut.
// The caller owns writer exclusively.
func (c *Table) beginOnlineGenerationMigrationLocked() (*storeio.GenerationMigrationManifestStore, storeio.GenerationMigrationManifest, error) {
	if c == nil || c.closed || c.file == nil {
		return nil, storeio.GenerationMigrationManifest{}, ErrClosed
	}
	state, err := c.settleOnlineMigrationBaseLocked()
	if err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	if state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil, storeio.GenerationMigrationManifest{}, storeio.ErrInvalidWrite
	}
	if state.root.MigrationManifestOffset != 0 {
		manifestStore, err := storeio.OpenGenerationMigrationManifestStore(
			c.file, int64(state.root.MigrationManifestOffset),
		)
		if err != nil {
			return nil, storeio.GenerationMigrationManifest{}, err
		}
		manifest, err := manifestStore.Load()
		return manifestStore, manifest, err
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return nil, storeio.GenerationMigrationManifest{}, storeio.ErrGenerationOrder
	}
	tx, err := c.beginWriteTransaction(1, storeio.WriteTransactionOptions{
		StoreID: c.storeID, Generation: generation,
		PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
		NextLogicalID: state.root.NextLogicalID,
	})
	if err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	abort := true
	defer func() {
		if abort {
			_ = tx.Abort()
		}
	}()
	pageSize := uint64(c.options.PageSize)
	manifestBytes := uint64(2 * storeio.GenerationMigrationManifestBytes)
	manifestBytes = (manifestBytes + pageSize - 1) &^ (pageSize - 1)
	reservation, err := tx.ReserveUnrootedGeneration(manifestBytes, 1)
	if err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	descriptor, err := emptyMigrationPublicationDescriptor()
	if err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	if err := tx.SetPublicationDescriptor(descriptor); err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	nextState := &fileStoreState{root: state.root, fileEnd: tx.FileEnd(), freeHead: state.freeHead}
	nextState.root.Generation = generation
	nextState.root.NextLogicalID = tx.NextLogicalID()
	nextState.root.MigrationManifestOffset = reservation.Offset
	// The manifest is durable before the root that names it, so every root
	// with a locator has a manifest to open. If that root never lands, the
	// manifest bytes lie past the file end and the next begin overwrites them.
	manifestStore, err := storeio.OpenGenerationMigrationManifestStore(c.file, int64(reservation.Offset))
	if err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	var migrationID [16]byte
	for migrationID == ([16]byte{}) {
		if _, err := rand.Read(migrationID[:]); err != nil {
			return nil, storeio.GenerationMigrationManifest{}, err
		}
	}
	if err := manifestStore.Create(storeio.GenerationMigrationManifest{
		StoreID: c.storeID, MigrationID: migrationID,
		Phase:                storeio.GenerationMigrationCopying,
		SourceGeneration:     nextState.root.Generation,
		TargetGeneration:     nextState.root.Generation + 1,
		SourceFileEnd:        nextState.fileEnd,
		SourceNextLogicalID:  nextState.root.NextLogicalID,
		SourcePrimaryRoot:    nextState.root.PrimaryRoot,
		SourceExactIndexRoot: nextState.root.ExactIndexRoot,
		SourceCatalogHead:    nextState.root.PageCatalogHead,
		SourceCatalogBytes:   nextState.root.PageCatalogBytes,
		SourceIndexCount:     nextState.root.IndexCount,
	}); err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err := tx.PublishInline(nextState.root, c.inlineFree); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	abort = false
	c.primaryRouter.Load().AdvanceGeneration(generation)
	c.pageValidator.update(nextState)
	c.declareSameRows(nextState.root.Generation)
	c.publishFileState(nextState)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if c.deferredCanonicalLane() {
		err = c.flushPublishedPhysicalLocked()
	} else {
		err = c.waitPublished(generation)
	}
	if err != nil {
		return nil, storeio.GenerationMigrationManifest{}, err
	}
	manifest, err := manifestStore.Load()
	return manifestStore, manifest, err
}

// publishOnlineMigrationReservationLocked advances only allocator high waters.
// The manifest intent is already durable and writer exclusion prevents an
// unrelated publication from entering between that intent and this root.
func (c *Table) publishOnlineMigrationReservationLocked(
	bytes, logicalIDs uint64,
) (storeio.UnrootedGenerationReservation, uint64, error) {
	var reservation storeio.UnrootedGenerationReservation
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return reservation, 0, err
	}
	state := c.state.Load()
	if state == nil || state.root.MigrationManifestOffset == 0 {
		return reservation, 0, storeio.ErrInvalidWrite
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return reservation, 0, storeio.ErrGenerationOrder
	}
	tx, err := c.beginWriteTransaction(1, storeio.WriteTransactionOptions{
		StoreID: c.storeID, Generation: generation,
		PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
		NextLogicalID: state.root.NextLogicalID,
	})
	if err != nil {
		return reservation, 0, err
	}
	abort := true
	defer func() {
		if abort {
			_ = tx.Abort()
		}
	}()
	reservation, err = tx.ReserveUnrootedGeneration(bytes, logicalIDs)
	if err != nil {
		return reservation, 0, err
	}
	// Recovery rejects a root whose allocator high-water exceeds the apparent
	// file size. Materialize the sparse high-water before publishing it; data
	// pages remain unreachable until the final conditional install.
	if err := c.file.Truncate(int64(tx.FileEnd())); err != nil {
		return reservation, 0, err
	}
	descriptor, err := emptyMigrationPublicationDescriptor()
	if err != nil {
		return reservation, 0, err
	}
	if err := tx.SetPublicationDescriptor(descriptor); err != nil {
		return reservation, 0, err
	}
	nextState := &fileStoreState{root: state.root, fileEnd: tx.FileEnd(), freeHead: state.freeHead}
	nextState.root.Generation = generation
	nextState.root.NextLogicalID = tx.NextLogicalID()
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err := tx.PublishInline(nextState.root, c.inlineFree); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return reservation, 0, err
	}
	abort = false
	c.primaryRouter.Load().AdvanceGeneration(generation)
	c.pageValidator.update(nextState)
	c.declareSameRows(nextState.root.Generation)
	c.publishFileState(nextState)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if c.deferredCanonicalLane() {
		err = c.flushPublishedPhysicalLocked()
	} else {
		err = c.waitPublished(generation)
	}
	return reservation, nextState.fileEnd, err
}

func (c *Table) growOnlineMigrationStaging(
	manifestStore *storeio.GenerationMigrationManifestStore,
	minimumDataBytes, minimumLogicalIDs uint64,
) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
	c.writer.Lock()
	defer c.writer.Unlock()
	return c.growOnlineMigrationStagingLocked(manifestStore, minimumDataBytes, minimumLogicalIDs)
}

func (c *Table) growOnlineMigrationStagingLocked(
	manifestStore *storeio.GenerationMigrationManifestStore,
	minimumDataBytes, minimumLogicalIDs uint64,
) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
	var reservation storeio.UnrootedGenerationReservation
	// Foreground publications can accumulate between staging grows. Make
	// them durable while the observer is still attached, before the growth
	// intent names the high waters: the intent must name a durable root, or
	// a crash could select an older one that matches neither the intent nor
	// its reservation.
	state, err := c.settleOnlineMigrationBaseLocked()
	if err != nil {
		return reservation, storeio.GenerationMigrationManifest{}, err
	}
	if c.onlineMigrationObserver != nil {
		if err := c.committer.SetPublicationObserver(nil); err != nil {
			return reservation, storeio.GenerationMigrationManifest{}, err
		}
		defer func() {
			_ = c.committer.SetPublicationObserver(c.onlineMigrationObserver)
		}()
	}
	pageSize := uint64(c.options.PageSize)
	dataBytes := max(minimumDataBytes, uint64(c.options.MaxPageSize))
	dataBytes = (dataBytes + pageSize - 1) &^ (pageSize - 1)
	reservation, manifest, err := storeio.AppendGenerationMigrationStagingExtent(
		c.file, manifestStore, state.fileEnd, state.root.NextLogicalID,
		uint32(c.options.PageSize), dataBytes, minimumLogicalIDs,
		c.publishOnlineMigrationReservationLocked,
	)
	if err != nil && manifest.PendingExtentBytes != 0 {
		// The growth's intent may be durable and its allocator root may be
		// too. Only the high waters at the next open decide which, so nothing
		// may allocate before then.
		err = c.poisonOnlineMigration("staging growth", err)
	}
	return reservation, manifest, err
}

// CompactOnline rewrites the live primary graph into bounded same-file staging
// extents while reads continue. Publications are observed from before the
// snapshot cut. A bounded retry loop converges after ordinary foreground bursts
// while preserving typed starvation/backpressure under a continuously dirty
// table.
func (c *Table) CompactOnline() (OnlineCompactionReport, error) {
	var total OnlineCompactionReport
	if c == nil {
		return total, ErrClosed
	}
	if err := resourceguard.CheckDiskWatermark(); err != nil {
		return total, err
	}
	if !c.onlineCompactionFlight.CompareAndSwap(false, true) {
		return total, storeio.ErrQueueFull
	}
	defer c.onlineCompactionFlight.Store(false)
	// The flight is reserved before taking writer. Group activation checks the
	// same token while holding writer; whichever wins excludes the other for
	// the complete unlocked scan, install, and retirement lifecycle.
	c.writer.Lock()
	if c.closed {
		c.writer.Unlock()
		return total, ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		c.writer.Unlock()
		return total, err
	}
	if failure := c.PersistenceError(); failure != nil {
		c.writer.Unlock()
		return total, failure
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		c.writer.Unlock()
		return total, err
	}
	c.onlineCompactionWait.Add(1)
	defer c.onlineCompactionWait.Done()
	var current fileStoreState
	if state := c.state.Load(); state != nil {
		current = *state
	}
	c.writer.Unlock()
	if state := &current; state.root.MigrationManifestOffset != 0 {
		manifestStore, err := storeio.OpenGenerationMigrationManifestStore(
			c.file, int64(state.root.MigrationManifestOffset),
		)
		if err != nil {
			return total, err
		}
		manifest, err := manifestStore.Load()
		if err != nil {
			return total, err
		}
		installed, err := onlineMigrationInstalled(state.root, manifest)
		if err != nil {
			return total, err
		}
		if installed {
			if manifest.Phase != storeio.GenerationMigrationPublished {
				// Open settles Ready, and an attempt that installs advances
				// it under its own writer hold, so this only finishes an
				// advance whose failure left the table sticky.
				manifest.Phase = storeio.GenerationMigrationPublished
				if err := manifestStore.Advance(manifest); err != nil {
					return total, c.poisonOnlineMigration("published manifest", err)
				}
			}
			total.SourceFileEnd = manifest.SourceFileEnd
			total.InstalledFileEnd = state.fileEnd
			total.StagingAllocatedBytes = manifest.StagingAllocatedBytes
			total.StagingUsedBytes = manifest.StagingUsedBytes
			total.StagingExtentCount = manifest.StagingExtentCount
			return total, c.retirePublishedOnlineMigration()
		}
		// A migration whose target root was never installed is abandoned.
		// Its authenticated extent chain makes whole-reservation cleanup
		// exact; begin a fresh source cut after clearing it.
		if err := c.abandonOnlineMigration(); err != nil {
			return total, err
		}
	}
	deviceBefore := c.Stats().DeviceBytes
	for attempt := uint64(1); attempt <= 4; attempt++ {
		report, err := c.compactOnlineAttempt()
		if total.SourceFileEnd == 0 {
			total.SourceFileEnd = report.SourceFileEnd
		}
		total.Attempts = attempt
		if err == nil {
			report.Attempts = attempt
			if total.SourceFileEnd != 0 {
				report.SourceFileEnd = total.SourceFileEnd
			}
			if cleanupErr := c.retirePublishedOnlineMigration(); cleanupErr != nil {
				return report, cleanupErr
			}
			c.snapshotGate.RLock()
			if after := c.state.Load(); after != nil {
				report.InstalledFileEnd = after.fileEnd
			}
			c.snapshotGate.RUnlock()
			report.DeviceBytes = report.StagingAllocatedBytes + c.Stats().DeviceBytes - deviceBefore
			return report, nil
		}
		if !errors.Is(err, storeio.ErrGenerationMigrationStarved) &&
			!errors.Is(err, storeio.ErrPublicationConflict) {
			return report, err
		}
		if abandonErr := c.abandonOnlineMigration(); abandonErr != nil {
			return report, errors.Join(err, abandonErr)
		}
	}
	return total, storeio.ErrGenerationMigrationStarved
}

func (c *Table) compactOnlineAttempt() (OnlineCompactionReport, error) {
	var report OnlineCompactionReport
	if c == nil {
		return report, ErrClosed
	}
	c.writer.Lock()
	if c.onlineMigrationDirty != nil {
		c.writer.Unlock()
		return report, storeio.ErrQueueFull
	}
	manifestStore, manifest, err := c.beginOnlineGenerationMigrationLocked()
	if err != nil {
		c.writer.Unlock()
		return report, err
	}
	report.SourceFileEnd = manifest.SourceFileEnd
	dirty, err := storeio.NewGenerationMigrationDirtySet(4096)
	if err != nil {
		c.writer.Unlock()
		return report, err
	}
	keyObserver := dirty.ObservePublication(func(key []byte) (uint64, bool) {
		router := c.primaryRouter.Load()
		if router == nil {
			return 0, false
		}
		route, ok := router.Route(key)
		return route.Ref.LogicalID, ok
	})
	observer := func(generation uint64, descriptor []byte) error {
		if len(descriptor) == 0 {
			return dirty.MarkTopology(generation)
		}
		view, err := storeio.OpenPublicationDescriptor(descriptor)
		if err != nil {
			return err
		}
		if _, ok, err := view.Next(); err != nil {
			return err
		} else if !ok {
			// Empty descriptors are reserved for topology/allocator publications.
			// Migration-owned allocator cuts detach this observer explicitly, so
			// any empty descriptor observed here must conservatively invalidate.
			return dirty.MarkTopology(generation)
		}
		return keyObserver(generation, descriptor)
	}
	c.onlineMigrationDirty, c.onlineMigrationObserver = dirty, observer
	if err := c.committer.SetPublicationObserver(observer); err != nil {
		c.onlineMigrationDirty, c.onlineMigrationObserver = nil, nil
		c.writer.Unlock()
		return report, err
	}
	snapshot, err := c.pinSnapshotLocked()
	var sourceLeafRefs []storeio.ResidentPrimaryRoute
	if err == nil {
		if srcRouter := c.primaryRouter.Load(); srcRouter != nil {
			sourceLeafRefs = make([]storeio.ResidentPrimaryRoute, 0, srcRouter.Len())
			for rank := range srcRouter.Len() {
				if route, ok := srcRouter.RouteAtRank(rank); ok {
					sourceLeafRefs = append(sourceLeafRefs, route)
				}
			}
		}
	}
	c.writer.Unlock()
	if err != nil {
		c.clearOnlineMigrationObserver()
		return report, err
	}
	snapshotClosed := false
	closeSnapshot := func() error {
		if snapshotClosed {
			return nil
		}
		snapshotClosed = true
		return snapshot.Close()
	}
	defer func() { _ = closeSnapshot() }()
	writerHeld := false
	growFn := func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
		if writerHeld {
			return c.growOnlineMigrationStagingLocked(manifestStore, bytes, logicalIDs)
		}
		return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
	}
	build, sink, err := c.buildOnlineCompactionGenerationStage(snapshot, manifestStore, manifest, growFn)
	if err != nil {
		closeErr := closeSnapshot()
		c.clearOnlineMigrationObserver()
		return report, fmt.Errorf("online compaction build: %w", errors.Join(err, closeErr))
	}
	report.Documents, report.Attempts = build.documents, 1
	if onlineCompactionAfterStageBuildHook != nil {
		onlineCompactionAfterStageBuildHook()
	}

	c.writer.Lock()
	writerHeld = true
	defer c.writer.Unlock()
	// A packed/overlay mutation may have advanced the logical root without a
	// physical committer publication while the scan ran. Materialize it while
	// the observer is still attached so the attempt observes every mutation,
	// and make the root durable so the Ready manifest names a captured
	// generation no crash can take back.
	if _, err := c.settleOnlineMigrationBaseLocked(); err != nil {
		return report, fmt.Errorf("online compaction final structural flush state=%d published=%d: %w",
			c.state.Load().root.Generation, c.committer.PublishedGeneration(), err)
	}
	if err := c.committer.SetPublicationObserver(nil); err != nil {
		return report, err
	}
	c.onlineMigrationDirty, c.onlineMigrationObserver = nil, nil
	ids, _, topology := dirty.Drain(make([]uint64, 0, dirty.Capacity()))
	current := c.state.Load()
	if current == nil {
		return report, ErrClosed
	}
	var superseded []storeio.FreeExtent
	reconciled := false
	if len(ids) != 0 || topology {
		canCatchup := len(c.options.indexes) == 0 &&
			len(c.options.skipIndexes) == 0 &&
			!build.columnar &&
			len(sourceLeafRefs) > 0 &&
			current.root.PageCatalogHead == manifest.SourceCatalogHead
		if !canCatchup {
			return report, storeio.ErrGenerationMigrationStarved
		}
		dirtyKeys, diffOK, diffErr := c.diffOnlineCompactionChangedLeavesLocked(sourceLeafRefs)
		if closeErr := closeSnapshot(); closeErr != nil {
			return report, closeErr
		}
		if diffErr != nil {
			return report, diffErr
		}
		if !diffOK {
			return report, storeio.ErrGenerationMigrationStarved
		}
		if len(dirtyKeys) > 0 {
			var caughtUp bool
			superseded, caughtUp, err = c.catchupOnlineCompactionDirtyLeavesLocked(
				current, manifest, sink, &build, dirtyKeys,
			)
			if err != nil {
				return report, err
			}
			if !caughtUp {
				return report, storeio.ErrGenerationMigrationStarved
			}
		}
		current = c.state.Load()
		if current == nil {
			return report, ErrClosed
		}
		if build.documents != current.root.DocumentCount {
			return report, storeio.ErrGenerationMigrationStarved
		}
		report.Documents = build.documents
		reconciled = true
	} else {
		if closeErr := closeSnapshot(); closeErr != nil {
			return report, closeErr
		}
	}
	if err := sink.Sync(); err != nil {
		return report, err
	}
	current = c.state.Load()
	if current == nil {
		return report, ErrClosed
	}
	if !reconciled {
		readyCheck, loadErr := manifestStore.Load()
		if loadErr != nil {
			return report, loadErr
		}
		if current.root.PrimaryRoot != readyCheck.SourcePrimaryRoot ||
			current.root.ExactIndexRoot != readyCheck.SourceExactIndexRoot ||
			current.root.PageCatalogHead != readyCheck.SourceCatalogHead {
			return report, storeio.ErrGenerationMigrationStarved
		}
	}
	build.retirement, err = c.stageOnlineCompactionRetirementListForState(
		manifestStore, manifest, current, sink, build, superseded, growFn,
	)
	if err != nil {
		return report, err
	}
	current = c.state.Load()
	if current == nil {
		return report, ErrClosed
	}
	generation := current.root.Generation + 1
	tx, err := c.beginWriteTransaction(1, storeio.WriteTransactionOptions{
		StoreID: c.storeID, Generation: generation,
		PageSize: uint32(c.options.PageSize), FileEnd: current.fileEnd,
		NextLogicalID: current.root.NextLogicalID,
	})
	if err != nil {
		return report, err
	}
	abort := true
	defer func() {
		if abort {
			_ = tx.Abort()
		}
	}()
	target := current.root
	target.Generation = generation
	target.MigrationInstalledGeneration = generation
	target.PrimaryRoot = build.primary
	target.ExactIndexRoot = build.exact
	if build.catalog.Head != (storeio.PageRef{}) {
		target.PageCatalogHead = build.catalog.Head
		target.PageCatalogDigest = build.catalog.Digest
		target.PageCatalogBytes = build.catalog.Bytes
	}
	descriptor, err := emptyMigrationPublicationDescriptor()
	if err != nil {
		return report, err
	}
	ready, err := manifestStore.Load()
	if err != nil {
		return report, err
	}
	if !reconciled {
		// The retirement list names the source cut's pages. The dirty observer
		// already refuses an install after any publication since the cut; this
		// makes the list's premise explicit.
		if current.root.PrimaryRoot != ready.SourcePrimaryRoot ||
			current.root.ExactIndexRoot != ready.SourceExactIndexRoot ||
			current.root.PageCatalogHead != ready.SourceCatalogHead {
			return report, storeio.ErrGenerationMigrationStarved
		}
	}
	ready.Phase = storeio.GenerationMigrationReady
	ready.CapturedSequence = current.root.Generation
	ready.AppliedSequence = ready.CapturedSequence
	ready.TargetPrimaryRoot = build.primary
	ready.TargetExactIndexRoot = build.exact
	ready.TargetCatalogHead = build.catalog.Head
	ready.RetirementList = build.retirement
	ready.RetirementCursor = storeio.GenerationMigrationRetirementCursor{Page: build.retirement.Tail}
	// From the Ready advance on, every failure is sticky: the advance or the
	// install root may have landed despite its error, and only a reopen,
	// which reads the install marker, settles the phase.
	if err := manifestStore.Advance(ready); err != nil {
		return report, c.poisonOnlineMigration("ready manifest", err)
	}

	nextState := &fileStoreState{root: target, fileEnd: current.fileEnd, freeHead: current.freeHead}
	if build.epoch != nil {
		c.primaryEpochRetired = slices.Grow(c.primaryEpochRetired, 1)
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err := storeio.PublishStagedStateConditional(tx, current.root, target, c.inlineFree, descriptor); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return report, c.poisonOnlineMigration("conditional install", fmt.Errorf(
			"expected=%d published=%d: %w", current.root.Generation, c.committer.PublishedGeneration(), err))
	}
	abort = false
	build.router.AdvanceGeneration(generation)
	c.primaryRouter.Store(build.router)
	if build.epoch != nil {
		old := c.primaryEpoch
		c.primaryEpoch = build.epoch
		if old != nil {
			c.primaryEpochRetired = append(c.primaryEpochRetired, retiredPrimaryExactEpoch{epoch: old, gen: generation})
		}
	}
	c.pageValidator.update(nextState)
	c.declareSameRows(nextState.root.Generation)
	c.publishFileState(nextState)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	// Make the target superblock durable on disk BEFORE marking the migration
	// manifest Published. Otherwise a power loss between manifest sync and
	// superblock durability would leave a Published manifest paired with the
	// older source superblock on reopen.
	if c.deferredCanonicalLane() {
		err = c.flushPublishedPhysicalLocked()
	} else {
		err = c.waitPublished(generation)
	}
	if err != nil {
		return report, c.poisonOnlineMigration("install durability", err)
	}
	published, err := manifestStore.Load()
	if err != nil {
		return report, c.poisonOnlineMigration("install manifest", err)
	}
	published.Phase = storeio.GenerationMigrationPublished
	if err := manifestStore.Advance(published); err != nil {
		return report, c.poisonOnlineMigration("published manifest", err)
	}
	report.InstalledFileEnd = nextState.fileEnd
	report.StagingAllocatedBytes = published.StagingAllocatedBytes
	report.StagingUsedBytes = published.StagingUsedBytes
	report.StagingExtentCount = published.StagingExtentCount
	return report, nil
}

func (c *Table) clearOnlineMigrationObserver() {
	c.writer.Lock()
	_ = c.committer.SetPublicationObserver(nil)
	c.onlineMigrationDirty, c.onlineMigrationObserver = nil, nil
	c.writer.Unlock()
}

func (c *Table) buildOnlineCompactionGeneration(
	snapshot *Snapshot,
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
) (onlineCompactionBuild, error) {
	growFn := func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
		return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
	}
	result, sink, err := c.buildOnlineCompactionGenerationStage(snapshot, manifestStore, manifest, growFn)
	if err != nil {
		return result, err
	}
	if err := sink.Sync(); err != nil {
		return result, err
	}
	if result.retirement, err = c.stageOnlineCompactionRetirementList(manifestStore, manifest, sink, result); err != nil {
		return result, err
	}
	return result, nil
}

func (c *Table) buildOnlineCompactionGenerationStage(
	snapshot *Snapshot,
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
	growFn storeio.GenerationMigrationStagingGrowFunc,
) (onlineCompactionBuild, *storeio.GenerationMigrationChainedSink, error) {
	var result onlineCompactionBuild
	sink, err := storeio.NewGenerationMigrationChainedSink(
		c.file, c.storeID, manifest.TargetGeneration,
		uint32(c.options.PageSize), 4<<20, 1,
		make([]byte, max(c.options.MaxPageSize, 512<<10)),
		growFn,
	)
	if err != nil {
		return result, nil, err
	}
	if isCol, err := c.snapshotIsColumnar(snapshot.state); err != nil {
		return result, nil, err
	} else if isCol {
		if len(c.options.indexes) != 0 {
			return result, nil, ErrColumnarLeafMismatch
		}
		result.columnar = true
		result.primary, result.documents, err = c.buildColumnarOnlineCompactionPrimary(snapshot.state, sink)
		if err != nil {
			return result, nil, err
		}
		if c.options.pageCatalog != nil && c.options.pageCatalog.CanonicalSize() != 0 {
			result.catalog, err = storeio.StageCanonicalPageCatalog(sink, c.options.pageCatalog, uint32(c.options.PageSize))
			if err != nil {
				return result, nil, err
			}
		}
		state := c.state.Load()
		result.router, err = storeio.BuildResidentPrimaryRouter(c.cache, result.primary, storeio.GlobalTabletCatalogBounds{
			StoreID: c.storeID, SelectedRootGeneration: state.root.Generation,
			FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
		})
		return result, sink, err
	}
	builder, err := storeio.NewPrimaryValueGraphStreamBuilderOptions(
		sink, c.options.skipIndexes, c.options.OpaqueValues,
	)
	if err != nil {
		return result, nil, err
	}
	readRun := func(ref storeio.PageRef, dst []byte) error {
		_, err := c.file.ReadAt(dst, int64(ref.Offset))
		return err
	}
	var exactBuilder *storeio.GenerationMigrationExactRunBuilder
	var exactRuns *storeio.GenerationMigrationExactRunSet
	live := make(map[uint32]uint64)
	if len(c.options.indexes) != 0 {
		exactRuns, err = storeio.NewGenerationMigrationExactRunSet(sink, readRun, uint32(c.options.MaxPageSize))
		if err != nil {
			return result, nil, err
		}
		exactBuilder, err = storeio.NewStreamingGenerationMigrationExactRunBuilder(
			sink, uint32(c.options.MaxPageSize), 4096, 1<<20, exactRuns.Add,
		)
		if err != nil {
			return result, nil, err
		}
	}
	type row struct{ keyAt, keyEnd, valueAt, valueEnd int }
	rows := make([]row, 0, min(256, c.options.MaxBatchDocuments))
	arena := make([]byte, 0, min(4<<20, c.options.MaxDocumentBytes+c.options.MaxKeyBytes))
	records := make([]storeio.CommonPrimaryLeafRecord, cap(rows))
	placements := make([]storeio.PrimaryGraphPlacement, cap(rows))
	exactRecords := make([]storeio.PrimaryGraphRecord, cap(rows))
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		records = records[:len(rows)]
		for index, source := range rows {
			key := arena[source.keyAt:source.keyEnd]
			value := arena[source.valueAt:source.valueEnd]
			records[index] = storeio.CommonPrimaryLeafRecord{Key: key}
			if len(value) <= c.options.InlineValueBytes {
				records[index].Value.Inline = value
			} else {
				head, err := c.stagePrimaryOverflowChainToSink(sink, value, manifest.TargetGeneration)
				if err != nil {
					return err
				}
				records[index].Value.Overflow = head
			}
		}
		var windowPlacements []storeio.PrimaryGraphPlacement
		if exactBuilder != nil {
			windowPlacements = placements[:len(rows)]
		}
		if err := builder.StageWindow(records, windowPlacements); err != nil {
			return err
		}
		if exactBuilder != nil {
			windowExact := exactRecords[:len(rows)]
			for index, source := range rows {
				windowExact[index] = storeio.BorrowPrimaryGraphRecord(
					arena[source.keyAt:source.keyEnd], arena[source.valueAt:source.valueEnd],
				)
				placement := windowPlacements[index]
				tile := uint32(placement.Bucket)<<2 | uint32(placement.Slot>>6)
				live[tile] |= uint64(1) << uint(placement.Slot&63)
			}
			if err := stagePrimaryExactRunWindow(exactBuilder, windowExact, windowPlacements, c.options.indexes); err != nil {
				return err
			}
		}
		result.documents += uint64(len(rows))
		rows, arena = rows[:0], arena[:0]
		return nil
	}
	_, err = snapshot.RangeRawBuffer(nil, func(key, value []byte) error {
		if len(rows) != 0 && (len(rows) == cap(rows) || len(arena)+len(key)+len(value) > 4<<20) {
			if err := flush(); err != nil {
				return err
			}
		}
		keyAt := len(arena)
		arena = append(arena, key...)
		keyEnd := len(arena)
		valueAt := len(arena)
		arena = append(arena, value...)
		rows = append(rows, row{keyAt, keyEnd, valueAt, len(arena)})
		return nil
	})
	if err != nil {
		return result, nil, err
	}
	if err := flush(); err != nil {
		return result, nil, err
	}
	if result.documents == 0 {
		return result, nil, storeio.ErrInvalidWrite
	}
	result.primary, err = builder.Finish()
	if err != nil {
		return result, nil, err
	}
	if exactBuilder != nil {
		if _, err := exactBuilder.Finish(); err != nil {
			return result, nil, err
		}
		merged, err := exactRuns.Finish()
		if err != nil {
			return result, nil, err
		}
		if merged.Pages == 0 {
			rootPage, err := sink.AllocatePage(storeio.PagePrimaryExactRoot, uint32(c.options.PageSize), 0)
			if err != nil {
				return result, nil, err
			}
			if _, err := storeio.EncodePrimaryExactRootPage(
				rootPage.Bytes(), sink.StoreIdentity(), sink.BuildGeneration(),
				rootPage.Ref().LogicalID, make([]storeio.PrimaryExactRootEntry, len(c.options.indexes)),
			); err != nil {
				return result, nil, err
			}
			if err := rootPage.Stage(); err != nil {
				return result, nil, err
			}
			result.exact = rootPage.Ref()
		} else {
			var liveTileMask [storeio.TermPostingTileChunks]uint64
			result.exact, err = buildPrimaryExactIndexesFromMergedRun(
				sink, readRun, merged, uint32(len(c.options.indexes)),
				uint32(c.options.PageSize), uint32(c.options.MaxPageSize),
				func(tile uint32) *[storeio.TermPostingTileChunks]uint64 {
					bits, ok := live[tile]
					if !ok {
						return nil
					}
					liveTileMask[0] = bits
					return &liveTileMask
				},
			)
			if err != nil {
				return result, nil, err
			}
		}
	}
	if c.options.pageCatalog != nil && c.options.pageCatalog.CanonicalSize() != 0 {
		result.catalog, err = storeio.StageCanonicalPageCatalog(sink, c.options.pageCatalog, uint32(c.options.PageSize))
		if err != nil {
			return result, nil, err
		}
	}
	state := c.state.Load()
	result.router, err = storeio.BuildResidentPrimaryRouter(c.cache, result.primary, storeio.GlobalTabletCatalogBounds{
		StoreID: c.storeID, SelectedRootGeneration: state.root.Generation,
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
	})
	if err != nil {
		return result, nil, err
	}
	if result.exact != (storeio.PageRef{}) {
		target := &fileStoreState{root: state.root, fileEnd: state.fileEnd, freeHead: state.freeHead}
		target.root.Generation++
		target.root.PrimaryRoot = result.primary
		target.root.ExactIndexRoot = result.exact
		result.epoch, err = c.buildPrimaryExactEpoch(target, result.router)
	}
	return result, sink, err
}

// diffOnlineCompactionChangedLeavesLocked compares the compaction's pinned
// source leaf routes against the current settled resident router. When leaf
// topology (count and bucket IDs) is unchanged and at most
// onlineCompactionCatchupMaxLeaves leaves changed, it diffs those leaves and
// returns the exact set of inserted, updated, or deleted keys (up to
// onlineCompactionCatchupMaxKeys). Any topology change or excess churn
// declines cleanly with ok=false.
func (c *Table) diffOnlineCompactionChangedLeavesLocked(
	sourceLeafRefs []storeio.ResidentPrimaryRoute,
) (dirtyKeys [][]byte, ok bool, err error) {
	curRouter := c.primaryRouter.Load()
	if curRouter == nil || curRouter.Len() != len(sourceLeafRefs) {
		return nil, false, nil
	}
	type leafPair struct {
		src storeio.ResidentPrimaryRoute
		cur storeio.ResidentPrimaryRoute
	}
	var changedStack [onlineCompactionCatchupMaxLeaves]leafPair
	changed := changedStack[:0]
	for rank, srcRoute := range sourceLeafRefs {
		curRoute, exists := curRouter.RouteAtRank(rank)
		if !exists || curRoute.Bucket != srcRoute.Bucket {
			return nil, false, nil
		}
		if curRoute.Ref != srcRoute.Ref {
			if len(changed) >= onlineCompactionCatchupMaxLeaves {
				return nil, false, nil
			}
			changed = append(changed, leafPair{src: srcRoute, cur: curRoute})
		}
	}
	if len(changed) == 0 {
		return nil, true, nil
	}
	var keyArena []byte
	var keySpans [onlineCompactionCatchupMaxKeys]struct{ off, end int }
	dirtyCount := 0
	srcScratch := storeio.NewPrimaryLeafMutationScratch(c.options.MaxPageSize)
	for _, pair := range changed {
		srcLease, acqErr := c.cache.Acquire(pair.src.Ref)
		if acqErr != nil {
			return nil, false, acqErr
		}
		curLease, acqErr := c.cache.Acquire(pair.cur.Ref)
		if acqErr != nil {
			srcLease.Release()
			return nil, false, acqErr
		}
		if storeio.PrimaryLeafClassPayload(srcLease.Payload()) != storeio.CommonPrimaryLeafCompact ||
			storeio.PrimaryLeafClassPayload(curLease.Payload()) != storeio.CommonPrimaryLeafCompact {
			curLease.Release()
			srcLease.Release()
			return nil, false, nil
		}
		srcStripe, srcOK := storeio.AdmittedCachedCompactPrimaryStripe(srcLease.Header(), srcLease.Payload(), c.storeID, pair.src.Bucket)
		curStripe, curOK := storeio.AdmittedCachedCompactPrimaryStripe(curLease.Header(), curLease.Payload(), c.storeID, pair.cur.Bucket)
		if !srcOK || !curOK {
			curLease.Release()
			srcLease.Release()
			return nil, false, nil
		}
		srcRecs, renderErr := srcStripe.RenderRecordsWithScratch(srcScratch)
		if renderErr != nil {
			curLease.Release()
			srcLease.Release()
			return nil, false, renderErr
		}
		curRecs, renderErr := curStripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		if renderErr != nil {
			curLease.Release()
			srcLease.Release()
			return nil, false, renderErr
		}
		si, ci := 0, 0
		for si < len(srcRecs) || ci < len(curRecs) {
			cmp := 0
			switch {
			case si >= len(srcRecs):
				cmp = 1
			case ci >= len(curRecs):
				cmp = -1
			default:
				cmp = bytes.Compare(srcRecs[si].Key, curRecs[ci].Key)
			}
			var changedKey []byte
			switch {
			case cmp < 0:
				changedKey = srcRecs[si].Key
				si++
			case cmp > 0:
				changedKey = curRecs[ci].Key
				ci++
			default:
				sr, cr := srcRecs[si], curRecs[ci]
				si++
				ci++
				same := sr.Value.IsOverflow() == cr.Value.IsOverflow() &&
					((sr.Value.IsOverflow() && sr.Value.Overflow == cr.Value.Overflow) ||
						(!sr.Value.IsOverflow() && bytes.Equal(sr.Value.Inline, cr.Value.Inline)))
				if same {
					continue
				}
				changedKey = cr.Key
			}
			if dirtyCount >= onlineCompactionCatchupMaxKeys {
				curLease.Release()
				srcLease.Release()
				return nil, false, nil
			}
			off := len(keyArena)
			keyArena = append(keyArena, changedKey...)
			keySpans[dirtyCount] = struct{ off, end int }{off: off, end: len(keyArena)}
			dirtyCount++
		}
		curLease.Release()
		srcLease.Release()
	}
	if dirtyCount > 0 {
		dirtyKeys = make([][]byte, dirtyCount)
		for i := range dirtyCount {
			span := keySpans[i]
			dirtyKeys[i] = keyArena[span.off:span.end:span.end]
		}
	}
	return dirtyKeys, true, nil
}

// catchupOnlineCompactionDirtyLeavesLocked patches a bounded set of
// non-topology foreground key mutations directly into the staged compaction
// graph while writer is held. It returns (superseded, true, nil) when every
// dirty key fits without splitting/merging leaves; otherwise it declines
// cleanly with ok=false so the caller falls back to retry/starvation.
func (c *Table) catchupOnlineCompactionDirtyLeavesLocked(
	current *fileStoreState,
	manifest storeio.GenerationMigrationManifest,
	sink *storeio.GenerationMigrationChainedSink,
	build *onlineCompactionBuild,
	dirtyKeys [][]byte,
) (superseded []storeio.FreeExtent, ok bool, err error) {
	if current == nil || sink == nil || build == nil || build.router == nil || len(dirtyKeys) == 0 {
		return nil, false, nil
	}
	type dirtyMutation struct {
		bucket storeio.BucketID
		key    []byte
		value  []byte
		found  bool
	}
	var mutStack [onlineCompactionCatchupMaxKeys]dirtyMutation
	mutsAll := mutStack[:0]
	if len(dirtyKeys) > len(mutStack) {
		mutsAll = make([]dirtyMutation, 0, len(dirtyKeys))
	}
	for _, key := range dirtyKeys {
		val, found, lookupErr := c.resolvePrimaryGraphPageWalkAdmitted(nil, current, key, nil)
		if lookupErr != nil {
			return nil, false, lookupErr
		}
		route, routed := build.router.Route(key)
		if !routed {
			return nil, false, nil
		}
		mutsAll = append(mutsAll, dirtyMutation{
			bucket: route.Bucket, key: key, value: val, found: found,
		})
	}
	slices.SortFunc(mutsAll, func(a, b dirtyMutation) int {
		if a.bucket < b.bucket {
			return -1
		}
		if a.bucket > b.bucket {
			return 1
		}
		return bytes.Compare(a.key, b.key)
	})
	var updated []storeio.CommonPrimaryLeafRecord
	gen := manifest.TargetGeneration
	for start := 0; start < len(mutsAll); {
		bucket := mutsAll[start].bucket
		end := start + 1
		for end < len(mutsAll) && mutsAll[end].bucket == bucket {
			end++
		}
		muts := mutsAll[start:end]
		start = end
		_, targetFloor, foundFloor := build.router.ResolveBucketFloor(bucket)
		if !foundFloor {
			return nil, false, nil
		}
		routeKey := targetFloor
		if len(routeKey) == 0 {
			routeKey = muts[0].key
		}
		targetRoute, routed := build.router.Route(routeKey)
		if !routed || targetRoute.Bucket != bucket {
			return nil, false, nil
		}
		curState := c.state.Load()
		stagedState := &fileStoreState{
			root:     curState.root,
			fileEnd:  curState.fileEnd,
			freeHead: curState.freeHead,
		}
		stagedState.root.PrimaryRoot = build.primary
		var path filePrimaryMutationPath
		if pathErr := c.acquirePrimaryRoutingPath(&path, stagedState, routeKey, targetRoute); pathErr != nil {
			return nil, false, pathErr
		}
		if storeio.PrimaryLeafClassPayload(path.leafLease.Payload()) != storeio.CommonPrimaryLeafCompact {
			path.Release()
			return nil, false, nil
		}
		stripe, stripeOK := storeio.AdmittedCachedCompactPrimaryStripe(
			path.leafLease.Header(), path.leafLease.Payload(), c.storeID, bucket,
		)
		if !stripeOK {
			path.Release()
			return nil, false, nil
		}
		records, renderErr := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		if renderErr != nil {
			path.Release()
			return nil, false, renderErr
		}
		leafBounds := c.primaryLeafBounds(stagedState)
		updated = slices.Grow(updated[:0], len(records)+len(muts))[:0]
		ri, mi := 0, 0
		for ri < len(records) || mi < len(muts) {
			cmp := 0
			switch {
			case ri >= len(records):
				cmp = 1
			case mi >= len(muts):
				cmp = -1
			default:
				cmp = bytes.Compare(records[ri].Key, muts[mi].key)
			}
			if cmp < 0 {
				updated = append(updated, records[ri])
				ri++
				continue
			}
			m := muts[mi]
			mi++
			if cmp == 0 {
				oldRec := records[ri]
				ri++
				if oldRec.Value.IsOverflow() {
					exts, ovErr := c.collectPrimaryOverflowExtents(nil, oldRec.Value.Overflow, leafBounds)
					if ovErr != nil {
						path.Release()
						return nil, false, ovErr
					}
					for _, ref := range exts {
						superseded = append(superseded, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
					}
				}
				if !m.found {
					if build.documents == 0 {
						path.Release()
						return nil, false, nil
					}
					build.documents--
					continue
				}
			} else {
				if !m.found {
					continue
				}
				build.documents++
			}
			rec := storeio.CommonPrimaryLeafRecord{Key: m.key}
			if len(m.value) <= c.options.InlineValueBytes {
				rec.Value.Inline = m.value
			} else {
				head, ovErr := c.stagePrimaryOverflowChainToSink(sink, m.value, gen)
				if ovErr != nil {
					path.Release()
					return nil, false, ovErr
				}
				rec.Value.Overflow = head
			}
			updated = append(updated, rec)
		}
		if len(updated) == 0 {
			path.Release()
			return nil, false, nil
		}
		if primarySlotGeometryMaintained(current.root) && len(updated) > storeio.CommonPrimaryLeafWideSlots {
			path.Release()
			return nil, false, nil
		}
		// build.primary is a brand-new unrooted generation with no pinned
		// index postings yet; assign fresh dense slots when within 256-slot
		// geometry and clear slot markers on wider unindexed stripes.
		if len(updated) <= storeio.CommonPrimaryLeafWideSlots {
			for i := range updated {
				updated[i].Slot = uint8(i)
			}
		} else {
			for i := range updated {
				updated[i].Slot = 0
			}
		}
		leafHeader := stripe.Header()
		leafHeader.Generation = gen
		image, encErr := storeio.EncodeBestCompactPrimaryStripe(
			c.primaryLeafScratch, leafHeader, c.storeID,
			updated, c.primaryUnifiedBuilder,
		)
		if encErr != nil {
			path.Release()
			if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
				return nil, false, nil
			}
			return nil, false, encErr
		}
		if path.directLeaf && uint32(len(image)) > storeio.DirectPrimaryLeafMaxBytes {
			path.Release()
			return nil, false, nil
		}
		leafPage, allocErr := sink.AllocatePage(
			storeio.PagePrimaryLeaf, uint32(len(image)), path.leafRoute.Ref.LogicalID,
		)
		if allocErr != nil {
			path.Release()
			return nil, false, allocErr
		}
		copy(leafPage.Bytes(), image)
		if stageErr := leafPage.Stage(); stageErr != nil {
			path.Release()
			return nil, false, stageErr
		}
		nextLeaf := leafPage.Ref()
		superseded = append(superseded, storeio.FreeExtent{
			Offset: path.leafRoute.Ref.Offset, Length: uint64(path.leafRoute.Ref.Length),
		})
		if path.directLeaf {
			build.primary = nextLeaf
			path.Release()
		} else {
			anchorPage, allocErr := sink.AllocatePage(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				path.anchorRoute.Ref.LogicalID,
			)
			if allocErr != nil {
				path.Release()
				return nil, false, allocErr
			}
			cow, cowErr := path.tablet.RewriteHandleSameGeneration(
				c.primaryRootScratch,
				anchorPage.Bytes(),
				gen, path.leafRoute, nextLeaf,
				path.leafRoute.Zone, anchorPage.Ref(), &path.anchor,
			)
			if cowErr != nil {
				path.Release()
				return nil, false, cowErr
			}
			if stageErr := anchorPage.Stage(); stageErr != nil {
				path.Release()
				return nil, false, stageErr
			}

			tabletPage, allocErr := sink.AllocatePage(
				storeio.PageTabletRoute,
				storeio.GlobalTabletCatalogTabletBytes,
				path.tabletRoute.Ref.LogicalID,
			)
			if allocErr != nil {
				path.Release()
				return nil, false, allocErr
			}
			locator, locOK := path.tablet.LocatorRef()
			if !locOK {
				path.Release()
				return nil, false, storeio.ErrGlobalTabletCatalogCorrupt
			}
			bounds := storeio.GlobalTabletCatalogBounds{
				StoreID:                c.storeID,
				SelectedRootGeneration: curState.root.Generation,
				FileEnd:                max(curState.fileEnd, sink.BuildFileEnd()),
				NextLogicalID:          max(curState.root.NextLogicalID, sink.BuildNextLogicalID()),
			}
			if _, encErr := storeio.EncodeGlobalTabletCatalogTabletRoot(
				tabletPage.Bytes(),
				storeio.PageHeader{
					StoreID: c.storeID, Generation: gen,
					LogicalID: tabletPage.Ref().LogicalID,
					PageSize:  storeio.GlobalTabletCatalogTabletBytes,
					PayloadLength: storeio.GlobalTabletCatalogRootHeader +
						storeio.SegmentedTabletRouterRootBytes,
					Kind: storeio.PageTabletRoute,
				},
				bounds, locator, cow.Root,
			); encErr != nil {
				path.Release()
				return nil, false, encErr
			}
			if stageErr := tabletPage.Stage(); stageErr != nil {
				path.Release()
				return nil, false, stageErr
			}

			catalogPage, allocErr := sink.AllocatePage(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				path.catalogLease.Header().LogicalID,
			)
			if allocErr != nil {
				path.Release()
				return nil, false, allocErr
			}
			bounds.FileEnd = max(bounds.FileEnd, sink.BuildFileEnd())
			bounds.NextLogicalID = max(bounds.NextLogicalID, sink.BuildNextLogicalID())
			if _, rwErr := path.catalog.RewriteHandleSameGeneration(
				catalogPage.Bytes(), gen, bounds,
				path.tabletRoute.ID, tabletPage.Ref(),
			); rwErr != nil {
				path.Release()
				return nil, false, rwErr
			}
			if stageErr := catalogPage.Stage(); stageErr != nil {
				path.Release()
				return nil, false, stageErr
			}

			childID := path.catalogRoute.ID
			childRef := catalogPage.Ref()
			if path.hasBranch {
				branchPage, allocErr := sink.AllocatePage(
					storeio.PagePrimaryCatalog,
					storeio.GlobalTabletCatalogNodeBytes,
					path.branchLease.Header().LogicalID,
				)
				if allocErr != nil {
					path.Release()
					return nil, false, allocErr
				}
				bounds.FileEnd = max(bounds.FileEnd, sink.BuildFileEnd())
				bounds.NextLogicalID = max(bounds.NextLogicalID, sink.BuildNextLogicalID())
				if _, rwErr := path.branch.RewriteHandleSameGeneration(
					branchPage.Bytes(), gen, bounds,
					path.catalogRoute.ID, catalogPage.Ref(),
				); rwErr != nil {
					path.Release()
					return nil, false, rwErr
				}
				if stageErr := branchPage.Stage(); stageErr != nil {
					path.Release()
					return nil, false, stageErr
				}
				childID = path.rootRoute.ID
				childRef = branchPage.Ref()
				superseded = append(superseded, storeio.FreeExtent{
					Offset: path.branchRef.Offset, Length: uint64(path.branchRef.Length),
				})
			}

			rootPage, allocErr := sink.AllocatePage(
				storeio.PagePrimaryCatalog,
				build.primary.Length,
				build.primary.LogicalID,
			)
			if allocErr != nil {
				path.Release()
				return nil, false, allocErr
			}
			bounds.FileEnd = max(bounds.FileEnd, sink.BuildFileEnd())
			bounds.NextLogicalID = max(bounds.NextLogicalID, sink.BuildNextLogicalID())
			if _, rwErr := path.root.RewriteHandleSameGeneration(
				rootPage.Bytes(), gen, bounds, childID, childRef,
			); rwErr != nil {
				path.Release()
				return nil, false, rwErr
			}
			if stageErr := rootPage.Stage(); stageErr != nil {
				path.Release()
				return nil, false, stageErr
			}
			for _, ref := range [...]storeio.PageRef{
				path.anchorRoute.Ref,
				path.tabletRoute.Ref,
				path.catalogRef,
				build.primary,
			} {
				superseded = append(superseded, storeio.FreeExtent{
					Offset: ref.Offset, Length: uint64(ref.Length),
				})
			}
			build.primary = rootPage.Ref()
			path.Release()
		}
		curState = c.state.Load()
		rebuiltRouter, routerErr := storeio.BuildResidentPrimaryRouter(
			c.cache, build.primary, storeio.GlobalTabletCatalogBounds{
				StoreID:                c.storeID,
				SelectedRootGeneration: curState.root.Generation,
				FileEnd:                curState.fileEnd,
				NextLogicalID:          curState.root.NextLogicalID,
			},
		)
		if routerErr != nil {
			return nil, false, routerErr
		}
		build.router = rebuiltRouter
	}
	return superseded, true, nil
}

// stageOnlineCompactionRetirementList collects everything the install will
// make free and writes it as the migration's retirement list. It runs while
// the build's snapshot still pins the source cut, so every source page it
// reads is intact, and after the target sink is synced, so the target's
// staging extents are final. The list goes into staging extents of its own.
func (c *Table) stageOnlineCompactionRetirementList(
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
	sink *storeio.GenerationMigrationChainedSink,
	build onlineCompactionBuild,
) (storeio.GenerationMigrationRetirementListHead, error) {
	sourceState := &fileStoreState{
		root: storeio.StateRoot{
			StoreID:          manifest.StoreID,
			Generation:       manifest.SourceGeneration,
			NextLogicalID:    manifest.SourceNextLogicalID,
			PrimaryRoot:      manifest.SourcePrimaryRoot,
			ExactIndexRoot:   manifest.SourceExactIndexRoot,
			PageCatalogHead:  manifest.SourceCatalogHead,
			PageCatalogBytes: manifest.SourceCatalogBytes,
			IndexCount:       manifest.SourceIndexCount,
		},
		fileEnd: manifest.SourceFileEnd,
	}
	return c.stageOnlineCompactionRetirementListForState(
		manifestStore, manifest, sourceState, sink, build, nil,
		func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
			return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
		},
	)
}

func (c *Table) stageOnlineCompactionRetirementListForState(
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
	source *fileStoreState,
	sink *storeio.GenerationMigrationChainedSink,
	build onlineCompactionBuild,
	extraRetired []storeio.FreeExtent,
	growFn storeio.GenerationMigrationStagingGrowFunc,
) (storeio.GenerationMigrationRetirementListHead, error) {
	var head storeio.GenerationMigrationRetirementListHead
	pageSize := uint32(c.options.PageSize)
	retired := slices.Clone(sink.UnreachableExtents())
	retired = append(retired, extraRetired...)
	visit := func(ref storeio.PageRef) error {
		retired = append(retired, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
		return nil
	}
	if err := storeio.VisitPrimaryGraphRefs(c.cache, source.root.PrimaryRoot, storeio.GlobalTabletCatalogBounds{
		StoreID: manifest.StoreID, SelectedRootGeneration: source.root.Generation,
		FileEnd: source.fileEnd, NextLogicalID: source.root.NextLogicalID,
	}, visit); err != nil {
		return head, fmt.Errorf("online compaction retirement list: source primary graph: %w", err)
	}
	if source.root.ExactIndexRoot != (storeio.PageRef{}) {
		if err := storeio.VisitPrimaryExactIndexRefs(c.cache, source.root.ExactIndexRoot, storeio.PrimaryExactIndexBounds{
			StoreID: manifest.StoreID, Generation: source.root.Generation,
			FileEnd: source.fileEnd, NextLogicalID: source.root.NextLogicalID,
			AllocationQuantum: pageSize, MaxPageSize: uint32(c.options.MaxPageSize),
			IndexCount: source.root.IndexCount,
		}, visit); err != nil {
			return head, fmt.Errorf("online compaction retirement list: source exact index: %w", err)
		}
	}
	if build.catalog.Head != (storeio.PageRef{}) {
		catalogManifest := manifest
		catalogManifest.SourceCatalogHead = source.root.PageCatalogHead
		catalogManifest.SourceCatalogBytes = source.root.PageCatalogBytes
		extent, ok, err := storeio.GenerationMigrationSourceCatalogExtent(catalogManifest, pageSize)
		if err != nil {
			return head, err
		}
		if ok {
			retired = append(retired, extent)
		}
	}
	staged, err := manifestStore.Load()
	if err != nil {
		return head, err
	}
	pageScratch := make([]byte, pageSize)
	retired, err = storeio.AppendGenerationMigrationChainLinks(retired, c.file, staged, pageScratch)
	if err != nil {
		return head, err
	}
	retired, err = storeio.NormalizeGenerationMigrationRetirements(retired, pageSize)
	if err != nil {
		return head, err
	}
	listSink, err := storeio.NewGenerationMigrationChainedSink(
		c.file, c.storeID, manifest.TargetGeneration, pageSize, 4<<20, 1,
		pageScratch, growFn,
	)
	if err != nil {
		return head, err
	}
	head, err = storeio.WriteGenerationMigrationRetirementList(
		listSink, manifest.MigrationID, pageSize, staged.TargetFileEnd, retired,
	)
	if err != nil {
		return head, err
	}
	return head, listSink.Sync()
}
