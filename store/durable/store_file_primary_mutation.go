package durable

import (
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	vibejson "github.com/thesyncim/vibejson"
)

// Leaf capacity is a normal handoff to split planning. Keep both error
// identities and the buffered context without formatting each split.
var (
	errPrimaryLeafCapacity  = errors.Join(ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull)
	errBufferedLeafCapacity = fmt.Errorf("prepare buffered compact primary leaf: %w", errPrimaryLeafCapacity)
)

// filePrimaryPendingParentLimit is the compile-time ceiling for one buffered
// primary fold. Each table selects a runtime prefix of this bound from its
// descriptor and resident-byte budgets; keeping the arrays fixed preserves
// allocation-free fold scratch without forcing small explicit configurations
// to reserve the maximum transaction.
const filePrimaryPendingParentLimit = 1024

// filePrimaryPendingCapacity is also the structural fallback window. A
// table can disable or narrow the row overlay when ResidentBytes is tight;
// that must not take away an atomic batch shape already admitted by the ordinary
// transaction geometry. The runtime window therefore covers the larger of that
// batch and the overlay fold, within the fixed structural scratch ceiling.
func filePrimaryPendingCapacity(options normalizedFileStoreOptions) int {
	structuralWindow := max(
		min(options.MaxBatchDocuments, filePrimaryPendingParentLimit),
		options.primaryUnifiedOverlayBuckets,
	)
	return min(
		options.MaxRetiredExtents,
		max(1, structuralWindow),
	)
}

// primaryLeafPlacementStride is the per-rank spacing of the placement target
// below: a wide leaf extent plus half a narrow one of slack. It must be at least
// the widest leaf extent, since a churn insert promotes a leaf to the wide class
// and distinct ranks' targets must not overlap; the extra half page budgets for
// the anchor/tablet/catalog framing interleaved with the leaves so a target does
// not fall on a neighbour's live page. Undersizing it packs targets so tightly
// that a rank's slot is usually occupied and nearest-fit snaps the leaf onto a
// far free extent, scattering the order the hint is restoring; oversizing it
// spreads leaves wider than they need and grows the file with reclaimable gaps.
// BenchmarkFilePrimaryChurn establishes the spacing tradeoff. Nearest-fit only
// needs the stride monotonic in rank; the value is the knob. Exact measured
// adjacency and file-size results live in docs/performance.md.
const primaryLeafPlacementStride = uint64(storeio.CommonPrimaryLeafWideBytes +
	storeio.CommonPrimaryLeafNarrowBytes/2)

// primaryLeafPlacementHint maps a leaf's stable lexical rank to a target file
// offset, the placement hint a churned leaf's copy-on-write is drawn toward.
//
// A BucketID is tabletID<<localBits | localID, and both tablet and local ids are
// assigned in key order at build time and preserved across every rewrite, so the
// bucket increases monotonically with lexical order — it is the leaf's sorted
// rank. Hinting toward rank*stride rather than the leaf's last physical offset is
// what makes placement a restoring force instead of a random walk: a leaf that
// churned away from its sorted position is pulled back toward it, so the physical
// order converges on the lexical order the adjacency metric rewards. Nearest-fit
// snaps the target to the closest reusable extent, so the stride only needs to be
// monotonic in rank; the DataStart base keeps the hint non-zero, since a zero
// hint disables placement.
func primaryLeafPlacementHint(bucket storeio.BucketID, dataStart uint64) uint64 {
	return dataStart + uint64(bucket)*primaryLeafPlacementStride
}

type filePrimaryMutationPath struct {
	rootLease    storeio.PageLease
	branchLease  storeio.PageLease
	catalogLease storeio.PageLease
	tabletLease  storeio.PageLease
	anchorLease  storeio.PageLease
	leafLease    storeio.PageLease
	// compactSource is the checksum-admitted stripe borrowed by the buffered
	// mutation lane. That lane already owns its cache lease outside this path;
	// retaining the slice here lets an existing-row replacement use the compact
	// column patcher before falling back to the rendered mutation envelope.
	compactSource []byte

	root    storeio.GlobalTabletCatalogNodeView
	branch  storeio.GlobalTabletCatalogNodeView
	catalog storeio.GlobalTabletCatalogNodeView
	tablet  storeio.GlobalTabletCatalogTabletRootView
	anchor  storeio.GlobalTabletCatalogAnchorView
	leaf    storeio.CommonPrimaryLeafView

	rootRoute    storeio.GlobalTabletCatalogNodeRoute
	catalogRoute storeio.GlobalTabletCatalogNodeRoute
	tabletRoute  storeio.GlobalTabletCatalogNodeRoute
	anchorRoute  storeio.GlobalTabletCatalogAnchorRoute
	leafRoute    storeio.SegmentedTabletRouterRoute
	branchRef    storeio.PageRef
	catalogRef   storeio.PageRef
	hasBranch    bool
	directLeaf   bool
}

// filePrimaryPendingParent is the bounded bridge between the mutable resident
// router and the last sealed primary graph. leafRoute and every parent route
// remain the sealed identities until checkpoint; volatileRef is the newest
// reader-visible leaf frame installed in the router.
type filePrimaryPendingParent struct {
	resident storeio.ResidentPrimaryRoute

	rootRoute    storeio.GlobalTabletCatalogNodeRoute
	catalogRoute storeio.GlobalTabletCatalogNodeRoute
	tabletRoute  storeio.GlobalTabletCatalogNodeRoute
	anchorRoute  storeio.GlobalTabletCatalogAnchorRoute
	leafRoute    storeio.SegmentedTabletRouterRoute
	branchRef    storeio.PageRef
	catalogRef   storeio.PageRef
	hasBranch    bool

	volatileRef storeio.PageRef

	checkpointLeaf    storeio.PageRef
	checkpointAnchor  storeio.PageRef
	checkpointTablet  storeio.PageRef
	checkpointCatalog storeio.PageRef
	checkpointBranch  storeio.PageRef
}

func (p *filePrimaryMutationPath) tabletID() uint32 {
	if p == nil || p.directLeaf {
		return 0
	}
	return p.tablet.TabletID()
}

func (p *filePrimaryMutationPath) Release() {
	if p == nil {
		return
	}
	p.leafLease.Release()
	p.anchorLease.Release()
	p.tabletLease.Release()
	p.catalogLease.Release()
	p.branchLease.Release()
	p.rootLease.Release()
}

func (c *Table) acquirePrimaryMutationPath(
	path *filePrimaryMutationPath,
	state *fileStoreState,
	key []byte,
	resident storeio.ResidentPrimaryRoute,
) (err error) {
	return c.acquirePrimaryPath(path, state, key, resident, true)
}

// acquirePrimaryRoutingPath captures the same rooted parent routes and leaf
// lease as acquirePrimaryMutationPath without expanding a compressed leaf.
// The unified row overlay needs these routes only at checkpoint fold time.
func (c *Table) acquirePrimaryRoutingPath(
	path *filePrimaryMutationPath,
	state *fileStoreState,
	key []byte,
	resident storeio.ResidentPrimaryRoute,
) (err error) {
	return c.acquirePrimaryPath(path, state, key, resident, false)
}

func (c *Table) acquirePrimaryPath(
	path *filePrimaryMutationPath,
	state *fileStoreState,
	key []byte,
	resident storeio.ResidentPrimaryRoute,
	admitMutation bool,
) (err error) {
	if c == nil || path == nil || state == nil ||
		state.root.PrimaryRoot == (storeio.PageRef{}) {
		return fmt.Errorf(
			"%w: ordered primary mutation path",
			storeio.ErrGlobalTabletCatalogCorrupt,
		)
	}
	*path = filePrimaryMutationPath{}
	defer func() {
		if err != nil {
			path.Release()
		}
	}()
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		path.directLeaf = true
		path.leafRoute = storeio.SegmentedTabletRouterRoute{
			Bucket: storeio.BucketID(bucketU),
			Ref:    state.root.PrimaryRoot,
			Hash:   storeio.KeyHashBytes(c.storeID, key),
		}
		if path.leafRoute.Ref != resident.Ref ||
			path.leafRoute.Bucket != resident.Bucket {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		path.leafLease, err = c.cache.Acquire(path.leafRoute.Ref)
		if err != nil {
			return err
		}
		if !admitMutation {
			return nil
		}
		path.leaf, err = storeio.AdmittedPrimaryLeafForMutationWithScratch(
			path.leafLease.Page(), c.storeID, path.leafRoute.Bucket,
			storeio.CommonPrimaryLeafBounds{
				FileEnd:           state.fileEnd,
				NextLogicalID:     state.root.NextLogicalID,
				AllocationQuantum: state.root.PageSize,
			},
			c.primaryLeafMutationScratch,
		)
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			if stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				path.leafLease.Header(), path.leafLease.Payload(), c.storeID, path.leafRoute.Bucket,
			); ok {
				return fmt.Errorf(
					"expand compact mutation bucket=%d rows=%d payload=%d: %w",
					path.leafRoute.Bucket, stripe.Len(), stripe.EncodedPayloadBytes(), err,
				)
			}
		}
		return err
	}
	bounds := storeio.GlobalTabletCatalogBounds{
		StoreID: c.storeID, SelectedRootGeneration: state.root.Generation,
		FileEnd:       state.fileEnd,
		NextLogicalID: state.root.NextLogicalID,
	}
	path.rootLease, err = c.cache.Acquire(state.root.PrimaryRoot)
	if err != nil {
		return err
	}
	path.root = storeio.AdmittedGlobalTabletCatalogNode(
		path.rootLease.Page(), bounds,
	)
	if path.root.Level() != storeio.GlobalTabletCatalogRoot {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	path.rootRoute = path.root.Route(key)
	if path.rootRoute.Ref == (storeio.PageRef{}) {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}

	childRoute := path.rootRoute
	if path.root.ChildLevel() == storeio.GlobalTabletCatalogBranch {
		path.hasBranch = true
		path.branchRef = path.rootRoute.Ref
		path.branchLease, err = c.cache.Acquire(path.rootRoute.Ref)
		if err != nil {
			return err
		}
		path.branch = storeio.AdmittedGlobalTabletCatalogNode(
			path.branchLease.Page(), bounds,
		)
		if path.branch.Level() != storeio.GlobalTabletCatalogBranch {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		path.catalogRoute = path.branch.Route(key)
		childRoute = path.catalogRoute
	} else {
		path.catalogRoute = path.rootRoute
	}
	if childRoute.Ref == (storeio.PageRef{}) {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	path.catalogRef = childRoute.Ref
	path.catalogLease, err = c.cache.Acquire(childRoute.Ref)
	if err != nil {
		return err
	}
	path.catalog = storeio.AdmittedGlobalTabletCatalogNode(
		path.catalogLease.Page(), bounds,
	)
	if path.catalog.Level() != storeio.GlobalTabletCatalogLeaf {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	path.tabletRoute = path.catalog.Route(key)
	if path.tabletRoute.Ref == (storeio.PageRef{}) {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	path.tabletLease, err = c.cache.Acquire(path.tabletRoute.Ref)
	if err != nil {
		return err
	}
	path.tablet = storeio.AdmittedGlobalTabletCatalogTabletRoot(
		path.tabletLease.Page(), bounds,
	)
	path.anchorRoute, _ = path.tablet.RouteAnchor(key)
	if path.anchorRoute.Ref == (storeio.PageRef{}) {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	path.anchorLease, err = c.cache.Acquire(path.anchorRoute.Ref)
	if err != nil {
		return err
	}
	path.anchor = storeio.AdmittedGlobalTabletCatalogAnchor(
		path.anchorLease.Page(), &path.tablet, path.anchorRoute.PageID,
	)
	hash := storeio.KeyHashBytes(c.storeID, key)
	path.leafRoute, _ = path.anchor.RouteHashed(hash, key)
	if path.leafRoute.Ref == (storeio.PageRef{}) ||
		path.leafRoute.Ref != resident.Ref ||
		path.leafRoute.Bucket != resident.Bucket {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	path.leafLease, err = c.cache.Acquire(path.leafRoute.Ref)
	if err != nil {
		return err
	}
	if !admitMutation {
		return nil
	}
	path.leaf, err = storeio.AdmittedPrimaryLeafForMutationWithScratch(
		path.leafLease.Page(), c.storeID, path.leafRoute.Bucket,
		storeio.CommonPrimaryLeafBounds{
			FileEnd:           state.fileEnd,
			NextLogicalID:     state.root.NextLogicalID,
			AllocationQuantum: state.root.PageSize,
		},
		c.primaryLeafMutationScratch,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		if stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			path.leafLease.Header(), path.leafLease.Payload(), c.storeID, path.leafRoute.Bucket,
		); ok {
			return fmt.Errorf(
				"expand compact mutation bucket=%d rows=%d payload=%d: %w",
				path.leafRoute.Bucket, stripe.Len(), stripe.EncodedPayloadBytes(), err,
			)
		}
	}
	return err
}

func (c *Table) currentPrimaryResidentRoute(
	state *fileStoreState,
	key []byte,
) (storeio.ResidentPrimaryRoute, error) {
	router := c.primaryRouter.Load()
	if router == nil || !c.routerAt(router, state) {
		return storeio.ResidentPrimaryRoute{},
			storeio.ErrSegmentedTabletRouterCorrupt
	}
	route, ok := router.Route(key)
	if !ok || !c.routerAt(router, state) {
		return storeio.ResidentPrimaryRoute{},
			storeio.ErrSegmentedTabletRouterCorrupt
	}
	return route, nil
}

func (c *Table) primaryPendingParentIndex(
	bucket storeio.BucketID,
) int {
	for index := range c.primaryPendingParents {
		if c.primaryPendingParents[index].leafRoute.Bucket == bucket {
			return index
		}
	}
	return -1
}

func (c *Table) primaryPendingTablet(
	bucket storeio.BucketID,
) bool {
	tabletID, _, ok := storeio.SplitTabletLocalIdentityBucket(
		uint32(bucket),
	)
	if !ok {
		return false
	}
	for index := range c.primaryPendingParents {
		pendingTablet, _, pendingOK :=
			storeio.SplitTabletLocalIdentityBucket(
				uint32(
					c.primaryPendingParents[index].
						leafRoute.Bucket,
				),
			)
		if pendingOK && pendingTablet == tabletID {
			return true
		}
	}
	return false
}

func filePrimaryPendingParentFromPath(
	resident storeio.ResidentPrimaryRoute,
	path *filePrimaryMutationPath,
) filePrimaryPendingParent {
	return filePrimaryPendingParent{
		resident: resident,

		rootRoute:    path.rootRoute,
		catalogRoute: path.catalogRoute,
		tabletRoute:  path.tabletRoute,
		anchorRoute:  path.anchorRoute,
		leafRoute:    path.leafRoute,
		branchRef:    path.branchRef,
		catalogRef:   path.catalogRef,
		hasBranch:    path.hasBranch,
	}
}

// primaryVolatileEpochs divides the retired memory-only references into two
// groups. The first ends at refs and nothing in it was still routed after
// generation before.
// A reader whose physical root is newer than a group's generation was admitted
// after that group left the router, so overlapping readers never keep a group
// longer than the readers that were active when it closed.
type primaryVolatileEpochs struct {
	refs        int
	routerBytes uint64
	before      uint64
}

// clearPrimaryVolatileRetiredLocked releases the memory-only references that
// no active reader can still route to.
func (c *Table) clearPrimaryVolatileRetiredLocked() {
	if len(c.primaryVolatileRetired) == 0 &&
		c.primaryTailRetiredRouterBytes.Load() == 0 {
		return
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	epochs := &c.primaryVolatileEpochs
	current := c.primaryVolatileRetireGeneration()
	if !c.anyActiveReaders() {
		c.releasePrimaryVolatileRetired(len(c.primaryVolatileRetired))
		c.primaryTailRetiredRouterBytes.Store(0)
		*epochs = primaryVolatileEpochs{}
	} else if c.readerSummary(current).minimum > epochs.before {
		c.releasePrimaryVolatileRetired(epochs.refs)
		history := c.primaryTailRetiredRouterBytes.Load()
		history -= min(history, epochs.routerBytes)
		c.primaryTailRetiredRouterBytes.Store(history)
		*epochs = primaryVolatileEpochs{
			refs: len(c.primaryVolatileRetired), routerBytes: history,
			before: current,
		}
	}
	c.refreshPrimaryTailSplitChargeLocked()
	c.endReaderFence()
	c.snapshotGate.Unlock()
}

// releasePrimaryVolatileRetired drops the first count retired references.
func (c *Table) releasePrimaryVolatileRetired(count int) {
	if count == 0 {
		return
	}
	c.cache.MarkUnreachable(c.primaryVolatileRetired[:count])
	kept := copy(c.primaryVolatileRetired, c.primaryVolatileRetired[count:])
	clear(c.primaryVolatileRetired[kept:])
	c.primaryVolatileRetired = c.primaryVolatileRetired[:kept]
}

// primaryVolatileRetireGeneration is the newest physical root a reader that is
// already admitted can hold.
func (c *Table) primaryVolatileRetireGeneration() uint64 {
	if state := c.visibleState.Load(); state != nil {
		return state.root.Generation
	}
	return 0
}

const primaryPendingOverflowRetireShrinkThreshold = 1024

// ensurePrimaryPendingOverflowRetireCapacityLocked lazily grows the durable
// overflow retirement queue up to MaxRetiredExtents before the mutation's
// point of no return so post-publish appends never allocate or fail.
func (c *Table) ensurePrimaryPendingOverflowRetireCapacityLocked(
	required int,
) error {
	if required < 0 || required > c.options.MaxRetiredExtents {
		return fmt.Errorf(
			"%w: buffered primary overflow retirements",
			storeio.ErrRetiredExtentCapacity,
		)
	}
	if cap(c.primaryPendingOverflowRetire) >= required {
		return nil
	}
	nextCap := max(64, cap(c.primaryPendingOverflowRetire)*2)
	if nextCap < required {
		nextCap = required
	}
	if nextCap > c.options.MaxRetiredExtents {
		nextCap = c.options.MaxRetiredExtents
	}
	grown := make([]storeio.PageRef, len(c.primaryPendingOverflowRetire), nextCap)
	copy(grown, c.primaryPendingOverflowRetire)
	c.primaryPendingOverflowRetire = grown
	return nil
}

func (c *Table) clearPrimaryPendingOverflowRetireLocked() {
	clear(c.primaryPendingOverflowRetire)
	if cap(c.primaryPendingOverflowRetire) > primaryPendingOverflowRetireShrinkThreshold {
		c.primaryPendingOverflowRetire = nil
		return
	}
	c.primaryPendingOverflowRetire = c.primaryPendingOverflowRetire[:0]
}

// reservePrimaryVolatileRetiredCapacityLocked reserves the complete number of
// memory-only references a publish will retire. The slice starts at or below the
// bounded fold window so ordinary mutations do not reserve the configured
// maximum, but that window is not the retirement policy: a held reader may
// retain up to MaxRetiredExtents. Callers invoke this before their point of no
// return because retirePrimaryVolatileRefLocked cannot report an allocation or
// capacity error after publication.
func (c *Table) reservePrimaryVolatileRetiredCapacityLocked(
	required int,
) error {
	if required < 0 || required > c.options.MaxRetiredExtents {
		return storeio.ErrRetiredExtentCapacity
	}
	if required <= cap(c.primaryVolatileRetired) {
		return nil
	}
	grown := slices.Grow(
		c.primaryVolatileRetired,
		required-len(c.primaryVolatileRetired),
	)
	// Keep geometric spare capacity for the next bounded reservation, but clamp
	// it to the configured policy so append sites can never turn an allocation
	// optimization into an unbounded retirement table.
	capacity := min(cap(grown), c.options.MaxRetiredExtents)
	c.primaryVolatileRetired = grown[:len(grown):capacity]
	return nil
}

func primaryVolatileRetiredCapacityError(capacity int) error {
	return fmt.Errorf(
		"%w: buffered primary volatile-reference capacity %d",
		storeio.ErrRetiredExtentCapacity, capacity,
	)
}

// retirePrimaryVolatileRefLocked runs while snapshotGate is held and a reader
// fence is raised. A selected route can race from the router to PageCache
// without holding that gate, so an active generation lease or epoch reader
// defers removal instead of turning a cache miss into an impossible read from
// the memory-only virtual extent.
func (c *Table) retirePrimaryVolatileRefLocked(
	ref storeio.PageRef,
) {
	if ref == (storeio.PageRef{}) {
		return
	}
	if !c.anyActiveReaders() {
		c.cache.MarkUnreachable([]storeio.PageRef{ref})
		return
	}
	c.primaryVolatileRetired = append(
		c.primaryVolatileRetired, ref,
	)
}

// unadmitPrimaryMutationFrames discards every buffered-dirty frame the current
// single-document mutation admitted before its point of no return. Nothing has
// published a reference to them yet — the router still routes the old leaf and
// the pending-parent entry was not installed — so no current or future snapshot
// can acquire the refs and the fence-free MarkUnreachable contract holds,
// exactly as it does for unadmitPrimaryBatchLeaves. Without this, an error
// between the first admission and the publish (a retryable
// ErrRetiredExtentCapacity under snapshot pressure, a journal device failure)
// would strand up to a whole overflow chain of frames in the cache's dirty
// accounting with no owner, and each retry would strand another.
func (c *Table) unadmitPrimaryMutationFrames() {
	if len(c.primaryMutationAdmitted) == 0 {
		return
	}
	c.cache.MarkUnreachable(c.primaryMutationAdmitted)
	c.primaryMutationAdmitted = c.primaryMutationAdmitted[:0]
}

// reservePrimaryParents runs under the writer lock before publication.
// Synchronous tables can grow this workspace. Other lanes use
// their preallocated slice capacity as the admission limit as before.
func (c *Table) reservePrimaryParents(n int) bool {
	if n <= cap(c.primaryPendingParents) {
		return true
	}
	if n > c.primaryParentBudget {
		return false
	}
	size := min(c.primaryParentBudget, max(n, 2*cap(c.primaryPendingParents)))
	next := make([]filePrimaryPendingParent, len(c.primaryPendingParents), size)
	copy(next, c.primaryPendingParents)
	c.primaryPendingParents = next
	return true
}

func (c *Table) ensureBufferedPrimaryMutationCapacity(
	resident storeio.ResidentPrimaryRoute,
	valueLen int,
) error {
	if cap(c.primaryPendingParents) == 0 {
		c.primaryPendingParents = make(
			[]filePrimaryPendingParent, 0,
			filePrimaryPendingCapacity(c.options),
		)
	}
	if cap(c.primaryVolatileRetired) == 0 {
		c.primaryVolatileRetired = make(
			[]storeio.PageRef, 0,
			filePrimaryPendingCapacity(c.options),
		)
	}
	c.clearPrimaryVolatileRetiredLocked()
	if c.primaryPendingParentIndex(resident.Bucket) < 0 &&
		!c.reservePrimaryParents(len(c.primaryPendingParents)+1) {
		if err := c.checkpointBufferedLocked(); err != nil {
			return err
		}
		c.automaticCheckpoints.Add(1)
	}
	// Exact-index overlay pressure, same discipline as pending-parent
	// pressure above: when the window's record/entry arenas cannot absorb one
	// more ordinary mutation (≤ 2 term records per index plus one tile
	// record), fold now — the checkpoint empties the overlay — rather than
	// resizing structures concurrent probes are reading. These dimensions
	// are document-independent, so the check is exact; the document-dependent
	// ones (interned term bytes, a rebase group's fan-out) are handled by the
	// prepare-time fold escalation instead.
	if epoch := c.primaryEpoch; epoch != nil {
		need := 2*len(c.options.indexes) + 2
		if epoch.termRecordCap()-epoch.termRecordN < need ||
			epoch.tileRecordCap()-epoch.tileRecordN < 8 ||
			epoch.termEntryCap()-epoch.termEntryN < need ||
			epoch.termEntryCap()-epoch.postingN < need ||
			epoch.tileEntryCap()-epoch.tileEntryN < 8 {
			if err := c.checkpointBufferedLocked(); err != nil {
				return err
			}
			c.automaticCheckpoints.Add(1)
		}
	}
	// The journal-backed sync lane appends its record at the point of no return,
	// after the leaf frame is admitted dirty, so it cannot force a checkpoint
	// there. Fold and recycle a full journal now — before the frame is prepared —
	// sized for the larger of this value and the worst-case inline record, so both
	// an out-of-line value's full-length record and any later inline mutation are
	// guaranteed to fit. This is the sync lane's checkpoint cadence, the journal
	// analogue of pending-parent pressure above.
	if _, err := c.ensureSyncJournalMutationRoomLocked(valueLen); err != nil {
		return err
	}
	// The mutation adds one leaf image and, for an out-of-line value, its chain
	// pages to the buffered window. The checkpoint that folds the window copies
	// every buffered extent while the originals stay dirty, so the window after
	// this mutation must still fit that fold extent by extent (see
	// store_file_fold_placement.go).
	// The leaf is charged as new to the window, with its own parents and no
	// superseded frame: a few zones of slack instead of another walk of the
	// pending parents on every mutation.
	write := primaryFoldWrite{place: 1, unroutedLeaves: 1}
	if !c.primaryOverflowValueIsInline(valueLen) {
		write.place += c.primaryOverflowPageCount(valueLen)
	}
	if _, err := c.ensurePrimaryFoldPlacementLocked(write, true); err != nil {
		return err
	}
	return c.ensureDirtyCapacityFor(
		0,
		c.cache.ReservationBytes(
			storeio.CommonPrimaryLeafWideBytes,
		),
	)
}

// ensureSyncJournalMutationRoomLocked preserves journalBeforePublishLocked's
// point-of-no-return contract for every canonical-frame shape, including the
// unified overlay. A widened overlay can hold more logical replacements than
// the journal can hold sector-padded records, so overlay pressure alone is not
// a sufficient checkpoint cadence. Recycle before prepare/publish while a
// capacity failure is still ordinary bounded backpressure rather than a
// terminal append failure. The bool reports that routing state must be rebound
// after the checkpoint.
func (c *Table) ensureSyncJournalMutationRoomLocked(
	valueLen int,
) (checkpointed bool, err error) {
	if !c.syncJournalLane() || c.journalReplaying {
		// A replayed mutation appends no record, and the journal, which may be
		// full, keeps its records until the replay ends.
		return false, nil
	}
	if c.journalBypass {
		// No record to make room for; keep the bypassed lane's fold cadence
		// with this mutation's leaf image and out-of-line pages as the need.
		need := c.cache.ReservationBytes(storeio.CommonPrimaryLeafWideBytes)
		if valueLen > c.options.InlineValueBytes {
			need += uint64(valueLen) + uint64(c.options.MaxPageSize)
		}
		return c.ensureBypassedFoldHeadroomLocked(need, true)
	}
	valueBytes := max(c.options.InlineValueBytes, valueLen)
	if c.journal.Fits(c.options.MaxKeyBytes, valueBytes) {
		return false, nil
	}
	recordBytes := storeio.RecoveryRecordPaddedSize(
		c.journal.Header().SectorSize,
		c.options.MaxKeyBytes,
		valueBytes,
	)
	if err := c.growJournalForRecordLocked(recordBytes); err != nil {
		return false, err
	}
	if c.journal.Fits(c.options.MaxKeyBytes, valueBytes) {
		return false, nil
	}
	if grown, err := c.growJournalWindowLocked(recordBytes); err != nil {
		return false, err
	} else if grown && c.journal.Fits(c.options.MaxKeyBytes, valueBytes) {
		return false, nil
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return false, err
	}
	c.automaticCheckpoints.Add(1)
	if c.journal.Fits(c.options.MaxKeyBytes, valueBytes) {
		return true, nil
	}
	if err := c.growJournalForRecordLocked(recordBytes); err != nil {
		return true, err
	}
	if !c.journal.Fits(c.options.MaxKeyBytes, valueBytes) {
		return true, storeio.ErrRecoveryJournalFull
	}
	return true, nil
}

// validatePrimarySchema enforces the table's declared schema before a Put
// is admitted, so a schema-violating document never changes a generation or
// grows the file. It reuses the exact primitive the heap builder validates with
// — Schema.ValidateIndex over a per-document vibejson.Index built with the
// table's index options — so a document admitted here is one a rebuild
// would also accept. BuildIndexOptions is itself the validating parser; a
// separate Validate pass would parse schema writes twice before canonicalizing
// them. It runs under the writer lock, so the reused IndexEntry arena is
// writer-private.
func (c *Table) validatePrimarySchema(src []byte) error {
	if c != nil && IsTypedTuple(src) {
		if vrtSchema := c.TypedTupleSchema(); vrtSchema != nil {
			return ValidateTypedTuple(vrtSchema, src)
		}
	}
	schema := c.options.Table.Schema
	if schema == nil {
		return nil
	}
	// The index needs at most one entry per source byte plus the two envelope
	// entries; sizing the arena up front keeps a steady-state schema Put from
	// growing it (mirrors the heap builder's segment scratch).
	if cap(c.schemaIndexScratch) < len(src)+2 {
		// A change of numeric width must not allocate another tape.
		// Round small rows up within a bounded size class.
		n := len(src) + 2
		if n < 1024 {
			n = (n + 63) &^ 63
		}
		c.schemaIndexScratch = make([]vibejson.IndexEntry, 0, n)
	}
	index, err := vibejson.BuildIndexOptions(
		src, c.schemaIndexScratch[:0], c.options.Table.IndexOptions,
	)
	if err != nil {
		return err
	}
	c.schemaIndexScratch = index.Entries
	return schema.ValidateIndex(index)
}

// These writes already sync the recovery journal under writer. Keep the
// physical state immutable until the next fold. Recovery, online index work
// and exceptional operations retain their established publication path.
func (c *Table) useSyncPointCut() bool {
	return c.takesSyncPointCuts() && !c.awaitsParentsLocked()
}

func (c *Table) takesSyncPointCuts() bool {
	return c.syncPointCuts && c.packedLogicalCutEnabled() && c.syncJournalLane() &&
		!c.journalBypass && !c.journalReplaying && !c.onlineIndexBuild.Load()
}

// awaitsParentsLocked reports whether a rewritten leaf still waits for its
// parents.
func (c *Table) awaitsParentsLocked() bool {
	return c.primaryTailSplit != nil || len(c.primaryPendingParents) != 0
}

// Try another journaled mutation on the current logical generation. Any
// pressure, including the need to grow the journal, rejoins the ordinary
// checkpoint path. The borrowed view cannot escape to an installed state.
func (c *Table) mutateOnSyncCut(key, src []byte, canonicalReady, deleting bool) (bool, bool, error) {
	if !c.useSyncPointCut() {
		return false, false, nil
	}
	if valueBytes := max(c.options.InlineValueBytes, len(src)); !c.journal.Fits(c.options.MaxKeyBytes, valueBytes) {
		recordBytes := storeio.RecoveryRecordPaddedSize(c.journal.Header().SectorSize, c.options.MaxKeyBytes, valueBytes)
		if grown, err := c.growJournalWindowLocked(recordBytes); !grown || err != nil ||
			!c.journal.Fits(c.options.MaxKeyBytes, valueBytes) {
			return false, false, err
		}
	}
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil {
		return false, false, storeio.ErrGenerationOrder
	}
	current := view.planningState()
	route, err := c.currentPrimaryResidentRoute(&current, key)
	if err != nil {
		return false, false, err
	}
	lease, err := c.primaryRouter.Load().AcquireLeaf(c.cache, route)
	if err != nil {
		return false, false, err
	}
	defer lease.Release()
	if deleting {
		handled, deleted, _, err := c.tryPrimaryUnifiedOverlayDelete(&current, route, &lease, key)
		return handled, deleted, err
	}
	handled, created, _, err := c.tryPrimaryUnifiedOverlayPut(&current, route, &lease, key, src, canonicalReady)
	return handled, created, err
}
