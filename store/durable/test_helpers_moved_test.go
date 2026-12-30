package durable

import (
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibetin/tin"
	"os"
)

// fileStoreTransactionExtentBytes converts a descriptor ceiling into a
// physical-byte ceiling by assigning the widest independently possible extent
// classes first. Maximum extents cover overflow, primary leaves, and exact
// pages. One global catalog root is 64 KiB. Each independently dirty primary
// bucket can then own four 8 KiB routing parents. Remaining free-log and state
// metadata are PageSize. Sharing or reusable placement can only reduce the
// resulting append span.
func fileStoreTransactionExtentBytes(
	totalPages, maximumExtentPages, routingParentPages, pageSize, maxPageSize int,
) uint64 {
	remaining := max(0, totalPages)
	take := func(want int) int {
		got := min(max(0, want), remaining)
		remaining -= got
		return got
	}
	root := take(1)
	maximum := take(maximumExtentPages)
	routing := take(routingParentPages)
	bytes := fileStoreSaturatingByteProduct(maximum, maxPageSize)
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(root, storeio.GlobalTabletCatalogRootBytes))
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(routing, storeio.GlobalTabletCatalogNodeBytes))
	return fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(remaining, pageSize))
}

// fileStoreTransactionResidentBytes charges maximum-size dirty frames only for
// page classes that can actually retain that width; every other descriptor is
// a base-page metadata frame. Unlike persisted extent accounting, this excludes
// alignment and routing-parent padding that never enters the resident cache.
func fileStoreTransactionResidentBytes(
	totalPages, maximumPages, pageSize, maxPageSize int,
) uint64 {
	maximum := min(max(0, maximumPages), max(0, totalPages))
	return fileStoreSaturatingByteAdd(
		fileStoreSaturatingByteProduct(maximum, maxPageSize),
		fileStoreSaturatingByteProduct(
			max(0, totalPages-maximum), pageSize,
		),
	)
}

// projectOverlayPointFields projects ONLY whereKey and projKeys directly from
// a compact/canonical JSON object stored in the unified row overlay in one
// single pass, never rendering or re-parsing untouched fields.
//
// Pure-value scalars (Missing, Null, Bool, Int64) are decoded by value with
// zero aliasing and zero copying. String/Raw slices are copied into a
// per-scratch reusable buffer before returning so callers never alias
// overlay.arena past epoch Exit.
func projectOverlayPointFields(
	doc []byte,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
	sc *PointFieldScratch,
) (whereVal PointFieldValue, whereFound, allValueOnly, supported bool) {
	whereVal, whereFound, spans, supported := projectOverlayPointFieldsWithSpans(
		doc, 0, whereKey, projKeys, dst, sc,
	)
	if !supported {
		return PointFieldValue{}, false, false, false
	}
	allValueOnly = true
	if whereFound && whereKey != "" && (whereVal.Kind == PointFieldString || whereVal.Kind == PointFieldRaw) {
		allValueOnly = false
	}
	if allValueOnly && whereFound {
		for i := range projKeys {
			if dst[i].Kind == PointFieldString || dst[i].Kind == PointFieldRaw {
				allValueOnly = false
				break
			}
		}
	}
	_ = spans
	return whereVal, whereFound, allValueOnly, true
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

func sortDedupeColumnarKeys(keys [][]byte) ([][]byte, columnarOrder) {
	if columnarKeysSorted(keys) {
		return keys, columnarOrder{}
	}
	var scratch columnarSortScratch
	return sortDedupeColumnarKeysWithScratch(keys, &scratch)
}

// clearExactRootRecoveryFloor returns a table to its ordinary local
// committer/readers fence. This is only used when an exact-root owner is
// explicitly detached; ordinary opens never clear a selected floor.
func (c *Table) clearExactRootRecoveryFloor() {
	if c != nil {
		c.exactRootRecoveryFloor.Store(0)
		c.exactRootProtectedFileEnd.Store(0)
	}
}

func (t *u32MaskTable) initStack(buf []u32MaskSlot) {
	clear(buf)
	t.slots = buf
	t.count = 0
}

// waitAutoSidecarIdle waits for any currently queued/running async refresh to
// settle (used by tests verifying asynchronous Flush refresh).
func (c *Table) waitAutoSidecarIdle() {
	if c == nil {
		return
	}
	v, ok := autoSidecarWorkers.Load(c)
	if !ok {
		return
	}
	w := v.(*autoSidecarWorker)
	w.mu.Lock()
	for w.started && !w.closing && (w.dirty || w.running) {
		w.idle.Wait()
	}
	w.mu.Unlock()
}

func (c *Table) ensurePrimaryExactHydrated() error {
	if c == nil || c.primaryExactReady.Load() {
		return nil
	}
	c.snapshotGate.RLock()
	epoch := c.primaryEpoch
	c.snapshotGate.RUnlock()
	if epoch == nil || epoch.hydrated.Load() {
		c.primaryExactReady.Store(true)
		return nil
	}
	return epoch.ensureHydrated(c)
}

func (c *Table) currentResidentGrant() int64 {
	if c == nil {
		return 0
	}
	residentHoldersMu.Lock()
	grant := c.residentGrant
	residentHoldersMu.Unlock()
	return grant
}

// openTinSnapshotBuild opens a streaming "vdbT" sidecar file without
// hydrating any posting lists into Go heap, verifying both the sidecar
// metadata CRC32C and every embedded "tinF" stream's full-file CRC32C. The
// caller owns the returned *os.File; openTinBase hands it to the
// reference-counted build.
func openTinSnapshotBuild(
	path string,
	expectedStoreID [16]byte,
	expectedPaths []tinDefSpec,
) (*tinSnapshotBuild, *os.File, error) {
	return openTinSnapshotBuildWithOptions(path, expectedStoreID, expectedPaths, tin.OpenSealedOptions{})
}

// punchFileStoreExtent performs at most one successful deallocation operation
// for one durable free identity.
func (c *Table) punchFileStoreExtent(extent storeio.FreeExtent) bool {
	if c == nil || c.holePunchDisabled {
		return false
	}
	c.holePunchScheduler.SetPunchFunc(c.holePunch)
	return c.holePunchScheduler.PunchExtent(c.file, extent)
}

func (c *Table) takePrimaryMutationGroup() []*primaryMutationRequest {
	group, _ := c.drainPrimaryMutationGroupLocked(nil)
	return group
}

// planFreeFoldWithRepack preserves the cheap incremental plan when its carried
// and rebuilt slots fit the segment index, and falls back to one compact
// whole-image repartition when skew makes that layout exceed the format bound.
//
// A half-capacity free set can still occupy nearly every index slot: some
// segments may be full while many others contain one extent. If the full
// segments split, carrying the tiny segments verbatim can overflow the index
// even though repacking the same complete set would use roughly half as many
// pages. The fallback sets dirty-all before rebuilding the image, which makes
// loadDirtySegments read every clean nonresident segment. buildFoldImage also
// re-adds reusable, fenced, and newly retired extents, so compaction cannot
// silently omit space merely because the incremental plan had carried it.
func (c *Table) planFreeFoldWithRepack(
	live []storeio.FreeExtent, bounds storeio.FreeLogBounds,
	state *fileStoreState,
) (freeFoldPlan, []storeio.FreeExtent, error) {
	return c.planFreeFoldWithRepackFor(
		live, bounds, state, c.freeFoldLimit,
	)
}

// bufferedJournalDeltaPhysicalDrainNeeded is the boolean form used by callers
// and tests that do not need to distinguish finite staging from journal room.
func (c *Table) bufferedJournalDeltaPhysicalDrainNeeded(
	pendingBytes int,
) bool {
	return c.bufferedJournalDeltaPhysicalDrainReason(pendingBytes) != 0
}

// refreshReusable brings the in-memory free set up to date before a commit
// begins: it replays the durable log once per open, then folds in whatever the
// reclaimer can now prove no reader and no recovery root can still reach.
func (c *Table) refreshReusable(state *fileStoreState) error {
	return c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.freeFoldLimit,
	)
}

func (c *Table) logicalViewOf(
	state *fileStoreState, cut uint64,
) (fileLogicalView, bool) {
	if state == nil {
		return fileLogicalView{}, true
	}
	if !c.packedLogicalCutEnabled() {
		return state.physicalView(), true
	}
	return state.logicalViewOfPacked(cut)
}

// planBufferedPrimaryOverflowChain assigns one volatile chain's complete
// physical and logical identity without touching the cache. Batch publication
// uses this read-only pass to prove FileEnd/NextLogicalID and dirty-capacity
// bounds for every chain before the first frame is admitted.
func (c *Table) planBufferedPrimaryOverflowChain(
	value []byte, generation, baseOffset, baseLogicalID uint64,
) (head storeio.PageRef, totalBytes uint64, pages int, err error) {
	head, totalBytes, _, pages, err = c.planBufferedPrimaryOverflowChainWithDirty(
		value, generation, baseOffset, baseLogicalID, false,
	)
	return head, totalBytes, pages, err
}
