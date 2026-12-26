package durable

import (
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
	observerCleared := false
	clearObserver := func() error {
		if observerCleared {
			return nil
		}
		observerCleared = true
		c.onlineMigrationDirty, c.onlineMigrationObserver = nil, nil
		return c.committer.SetPublicationObserver(nil)
	}
	defer func() {
		_ = clearObserver()
	}()
	// A packed/overlay mutation may have advanced the logical root without a
	// physical committer publication while the scan ran. Materialize it while
	// the observer is still attached so the attempt observes every mutation,
	// and make the root durable so the Ready manifest names a captured
	// generation no crash can take back.
	if _, err := c.settleOnlineMigrationBaseLocked(); err != nil {
		var stateGen uint64
		if s := c.state.Load(); s != nil {
			stateGen = s.root.Generation
		}
		return report, fmt.Errorf("online compaction final structural flush state=%d published=%d: %w",
			stateGen, c.committer.PublishedGeneration(), err)
	}
	if err := clearObserver(); err != nil {
		return report, err
	}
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
