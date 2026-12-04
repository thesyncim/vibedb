package durable

import (
	"crypto/rand"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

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
func (c *Collection) reconcileOnlineMigrationOnOpenLocked(state *fileStoreState) error {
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

// settleOnlineMigrationBaseLocked refuses a collection with a sticky
// persistence failure and makes the current root durable, so a migration
// step records nothing in its manifest against high waters a crash could
// still take back. On the deferred lanes the structural flush checkpoints;
// on async-visible and the chain-fence sync lane it waits for the committer.
// The caller holds writer.
func (c *Collection) settleOnlineMigrationBaseLocked() (*fileStoreState, error) {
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
func (c *Collection) poisonOnlineMigration(what string, err error) error {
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
func (c *Collection) beginOnlineGenerationMigrationLocked() (*storeio.GenerationMigrationManifestStore, storeio.GenerationMigrationManifest, error) {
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
func (c *Collection) publishOnlineMigrationReservationLocked(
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

func (c *Collection) growOnlineMigrationStaging(
	manifestStore *storeio.GenerationMigrationManifestStore,
	minimumDataBytes, minimumLogicalIDs uint64,
) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
	var reservation storeio.UnrootedGenerationReservation
	c.writer.Lock()
	defer c.writer.Unlock()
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
// collection.
func (c *Collection) CompactOnline() (OnlineCompactionReport, error) {
	var total OnlineCompactionReport
	if c == nil {
		return total, ErrClosed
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
	c.onlineCompactionWait.Add(1)
	defer c.onlineCompactionWait.Done()
	c.writer.Unlock()
	if state := c.state.Load(); state != nil && state.root.MigrationManifestOffset != 0 {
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
				// advance whose failure left the collection sticky.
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

func (c *Collection) compactOnlineAttempt() (OnlineCompactionReport, error) {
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
	c.writer.Unlock()
	if err != nil {
		c.clearOnlineMigrationObserver()
		return report, err
	}
	build, err := c.buildOnlineCompactionGeneration(snapshot, manifestStore, manifest)
	closeErr := snapshot.Close()
	if err != nil || closeErr != nil {
		c.clearOnlineMigrationObserver()
		return report, fmt.Errorf("online compaction build: %w", errors.Join(err, closeErr))
	}
	report.Documents, report.Attempts = build.documents, 1

	c.writer.Lock()
	defer c.writer.Unlock()
	// A packed/overlay mutation may have advanced the logical root without a
	// physical committer publication while the scan ran. Materialize it while
	// the observer is still attached so the attempt is invalidated, and make
	// the root durable so the Ready manifest names a captured generation no
	// crash can take back.
	if _, err := c.settleOnlineMigrationBaseLocked(); err != nil {
		return report, fmt.Errorf("online compaction final structural flush state=%d published=%d: %w",
			c.state.Load().root.Generation, c.committer.PublishedGeneration(), err)
	}
	if err := c.committer.SetPublicationObserver(nil); err != nil {
		return report, err
	}
	c.onlineMigrationDirty, c.onlineMigrationObserver = nil, nil
	ids, _, topology := dirty.Drain(make([]uint64, 0, dirty.Capacity()))
	if len(ids) != 0 || topology {
		return report, storeio.ErrGenerationMigrationStarved
	}
	current := c.state.Load()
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
	// The retirement list names the source cut's pages. The dirty observer
	// already refuses an install after any publication since the cut; this
	// makes the list's premise explicit.
	if current.root.PrimaryRoot != ready.SourcePrimaryRoot ||
		current.root.ExactIndexRoot != ready.SourceExactIndexRoot ||
		current.root.PageCatalogHead != ready.SourceCatalogHead {
		return report, storeio.ErrGenerationMigrationStarved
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

func (c *Collection) clearOnlineMigrationObserver() {
	c.writer.Lock()
	_ = c.committer.SetPublicationObserver(nil)
	c.onlineMigrationDirty, c.onlineMigrationObserver = nil, nil
	c.writer.Unlock()
}

func (c *Collection) buildOnlineCompactionGeneration(
	snapshot *Snapshot,
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
) (onlineCompactionBuild, error) {
	var result onlineCompactionBuild
	sink, err := storeio.NewGenerationMigrationChainedSink(
		c.file, c.storeID, manifest.TargetGeneration,
		uint32(c.options.PageSize), 4<<20, 1,
		make([]byte, max(c.options.MaxPageSize, 512<<10)),
		func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
			return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
		},
	)
	if err != nil {
		return result, err
	}
	if isCol, err := c.snapshotIsColumnar(snapshot.state); err != nil {
		return result, err
	} else if isCol {
		if len(c.options.indexes) != 0 {
			return result, ErrColumnarLeafMismatch
		}
		result.primary, result.documents, err = c.buildColumnarOnlineCompactionPrimary(snapshot.state, sink)
		if err != nil {
			return result, err
		}
		if c.options.pageCatalog != nil && c.options.pageCatalog.CanonicalSize() != 0 {
			result.catalog, err = storeio.StageCanonicalPageCatalog(sink, c.options.pageCatalog, uint32(c.options.PageSize))
			if err != nil {
				return result, err
			}
		}
		if err := sink.Sync(); err != nil {
			return result, err
		}
		if result.retirement, err = c.stageOnlineCompactionRetirementList(manifestStore, manifest, sink, result); err != nil {
			return result, err
		}
		state := c.state.Load()
		result.router, err = storeio.BuildResidentPrimaryRouter(c.cache, result.primary, storeio.GlobalTabletCatalogBounds{
			StoreID: c.storeID, SelectedRootGeneration: state.root.Generation,
			FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
		})
		return result, err
	}
	builder, err := storeio.NewPrimaryValueGraphStreamBuilderOptions(
		sink, c.options.skipIndexes, c.options.OpaqueValues,
	)
	if err != nil {
		return result, err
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
			return result, err
		}
		exactBuilder, err = storeio.NewStreamingGenerationMigrationExactRunBuilder(
			sink, uint32(c.options.MaxPageSize), 4096, 1<<20, exactRuns.Add,
		)
		if err != nil {
			return result, err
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
		return result, err
	}
	if err := flush(); err != nil {
		return result, err
	}
	if result.documents == 0 {
		return result, storeio.ErrInvalidWrite
	}
	result.primary, err = builder.Finish()
	if err != nil {
		return result, err
	}
	if exactBuilder != nil {
		if _, err := exactBuilder.Finish(); err != nil {
			return result, err
		}
		merged, err := exactRuns.Finish()
		if err != nil {
			return result, err
		}
		if merged.Pages == 0 {
			rootPage, err := sink.AllocatePage(storeio.PagePrimaryExactRoot, uint32(c.options.PageSize), 0)
			if err != nil {
				return result, err
			}
			if _, err := storeio.EncodePrimaryExactRootPage(
				rootPage.Bytes(), sink.StoreIdentity(), sink.BuildGeneration(),
				rootPage.Ref().LogicalID, make([]storeio.PrimaryExactRootEntry, len(c.options.indexes)),
			); err != nil {
				return result, err
			}
			if err := rootPage.Stage(); err != nil {
				return result, err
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
				return result, err
			}
		}
	}
	if c.options.pageCatalog != nil && c.options.pageCatalog.CanonicalSize() != 0 {
		result.catalog, err = storeio.StageCanonicalPageCatalog(sink, c.options.pageCatalog, uint32(c.options.PageSize))
		if err != nil {
			return result, err
		}
	}
	if err := sink.Sync(); err != nil {
		return result, err
	}
	if result.retirement, err = c.stageOnlineCompactionRetirementList(manifestStore, manifest, sink, result); err != nil {
		return result, err
	}
	state := c.state.Load()
	result.router, err = storeio.BuildResidentPrimaryRouter(c.cache, result.primary, storeio.GlobalTabletCatalogBounds{
		StoreID: c.storeID, SelectedRootGeneration: state.root.Generation,
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
	})
	if err != nil {
		return result, err
	}
	if result.exact != (storeio.PageRef{}) {
		target := &fileStoreState{root: state.root, fileEnd: state.fileEnd, freeHead: state.freeHead}
		target.root.Generation++
		target.root.PrimaryRoot = result.primary
		target.root.ExactIndexRoot = result.exact
		result.epoch, err = c.buildPrimaryExactEpoch(target, result.router)
	}
	return result, err
}

// stageOnlineCompactionRetirementList collects everything the install will
// make free and writes it as the migration's retirement list. It runs while
// the build's snapshot still pins the source cut, so every source page it
// reads is intact, and after the target sink is synced, so the target's
// staging extents are final. The list goes into staging extents of its own.
func (c *Collection) stageOnlineCompactionRetirementList(
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
	sink *storeio.GenerationMigrationChainedSink,
	build onlineCompactionBuild,
) (storeio.GenerationMigrationRetirementListHead, error) {
	var head storeio.GenerationMigrationRetirementListHead
	pageSize := uint32(c.options.PageSize)
	retired := slices.Clone(sink.UnreachableExtents())
	visit := func(ref storeio.PageRef) error {
		retired = append(retired, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
		return nil
	}
	if err := storeio.VisitPrimaryGraphRefs(c.cache, manifest.SourcePrimaryRoot, storeio.GlobalTabletCatalogBounds{
		StoreID: manifest.StoreID, SelectedRootGeneration: manifest.SourceGeneration,
		FileEnd: manifest.SourceFileEnd, NextLogicalID: manifest.SourceNextLogicalID,
	}, visit); err != nil {
		return head, fmt.Errorf("online compaction retirement list: source primary graph: %w", err)
	}
	if manifest.SourceExactIndexRoot != (storeio.PageRef{}) {
		if err := storeio.VisitPrimaryExactIndexRefs(c.cache, manifest.SourceExactIndexRoot, storeio.PrimaryExactIndexBounds{
			StoreID: manifest.StoreID, Generation: manifest.SourceGeneration,
			FileEnd: manifest.SourceFileEnd, NextLogicalID: manifest.SourceNextLogicalID,
			AllocationQuantum: pageSize, MaxPageSize: uint32(c.options.MaxPageSize),
			IndexCount: manifest.SourceIndexCount,
		}, visit); err != nil {
			return head, fmt.Errorf("online compaction retirement list: source exact index: %w", err)
		}
	}
	if build.catalog.Head != (storeio.PageRef{}) {
		extent, ok, err := storeio.GenerationMigrationSourceCatalogExtent(manifest, pageSize)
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
	retired, err = storeio.AppendGenerationMigrationChainLinks(retired, c.file, staged, make([]byte, pageSize))
	if err != nil {
		return head, err
	}
	retired, err = storeio.NormalizeGenerationMigrationRetirements(retired, pageSize)
	if err != nil {
		return head, err
	}
	listSink, err := storeio.NewGenerationMigrationChainedSink(
		c.file, c.storeID, manifest.TargetGeneration, pageSize, 4<<20, 1,
		make([]byte, pageSize),
		func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
			return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
		},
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
