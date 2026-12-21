package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	vibejson "github.com/thesyncim/vibejson"
)

// Leaf capacity is a normal handoff to split planning. Keep both error
// identities and the buffered context without formatting each split.
var (
	errPrimaryLeafCapacity  = errors.Join(ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull)
	// errUnstampedPutIntoStampedLeaf refuses a point Put into a leaf of
	// versioned rows: the row would lose its version. Versioned rows are
	// written with WriteBatch.PutStamped or Table.PutStamped.
	errUnstampedPutIntoStampedLeaf = fmt.Errorf(
		"%w: unstamped put into a stamped leaf", storeio.ErrPrimaryLeafStampUnsupported,
	)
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
		path.leaf, err = storeio.AdmittedPrimaryLeafForMutationUnstamped(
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
	path.leaf, err = storeio.AdmittedPrimaryLeafForMutationUnstamped(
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
	if router == nil ||
		router.Generation() != state.root.Generation {
		return storeio.ResidentPrimaryRoute{},
			storeio.ErrSegmentedTabletRouterCorrupt
	}
	route, ok := router.Route(key)
	if !ok || router.Generation() != state.root.Generation {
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

func (c *Table) clearPrimaryVolatileRetiredLocked() {
	if len(c.primaryVolatileRetired) == 0 &&
		c.primaryTailRetiredRouterBytes.Load() == 0 {
		return
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if !c.anyActiveReaders() {
		if len(c.primaryVolatileRetired) != 0 {
			c.cache.MarkUnreachable(c.primaryVolatileRetired)
		}
		clear(c.primaryVolatileRetired)
		c.primaryVolatileRetired =
			c.primaryVolatileRetired[:0]
		c.primaryTailRetiredRouterBytes.Store(0)
		c.refreshPrimaryTailSplitChargeLocked()
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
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
			min(epoch.termEntryCap(), epoch.termTableCap()/4)-
				epoch.termEntryN < need ||
			min(epoch.tileEntryCap(), epoch.tileTableCap()/4)-
				epoch.tileEntryN < 8 {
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
	if !c.syncJournalLane() {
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
	return c.syncPointCuts && c.packedLogicalCutEnabled() && c.syncJournalLane() &&
		!c.journalBypass && !c.journalReplaying && !c.onlineIndexBuild.Load() &&
		c.primaryTailSplit == nil && len(c.primaryPendingParents) == 0
}

// Try another journaled mutation on the current logical generation. Any
// pressure, including the need to grow the journal, rejoins the ordinary
// checkpoint path. The borrowed view cannot escape to an installed state.
func (c *Table) mutateOnSyncCut(key, src []byte, canonicalReady, deleting bool) (bool, bool, error) {
	if !c.useSyncPointCut() || !c.journal.Fits(c.options.MaxKeyBytes, max(c.options.InlineValueBytes, len(src))) {
		return false, false, nil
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

func (c *Table) putPrimary(
	key []byte,
	src []byte,
) (created bool, err error) {
	c.writer.Lock()
	var generation uint64
	var journalTarget uint64
	var canonicalCapacityEnsured bool
	defer func() {
		syncWait := generation != 0 && c.synchronous()
		// The buffered-journal lane deposited its redo record under the writer and
		// now shares one journal sync across concurrent callers: release the writer
		// first, then block on the group fence (phase 1 group commit).
		groupWait := journalTarget != 0
		if syncWait || groupWait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if syncWait {
			err = errors.Join(err, c.waitPublished(generation))
		} else if groupWait {
			err = errors.Join(err, c.journalGroupAwait(journalTarget))
		}
		if syncWait || groupWait {
			c.durabilityWait.Done()
		}
	}()
	if ownerErr := c.rejectCheckpointGroupOwner(); ownerErr != nil {
		return false, ownerErr
	}
	if c.closed {
		return false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, failure
	}
	if len(key) == 0 ||
		len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, ErrKeyTooLarge
	}
	if len(src) == 0 ||
		len(src) > c.options.MaxDocumentBytes {
		return false, ErrDocumentTooLarge
	}
	// Single-row planning expects one physical parent per bucket.
	if c.primaryTailSplit != nil {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, err
		}
	}
	// A schemaless primary Put needs the structural index for canonical VCS1
	// bytes anyway. Build it once here: BuildIndex validates the document, and
	// the canonical result then flows unchanged through overlay/COW, exact-index
	// maintenance, and recovery-journal admission. Schema tables retain
	// their existing Validate + option-aware BuildIndexOptions path; sharing that
	// index requires proving the schema's depth/hash options compatible with the
	// canonical builder and is deliberately outside this fast-path change.
	canonicalReady := c.options.Table.Schema == nil
	if canonicalReady {
		src, err = c.canonicalPrimaryMutationValue(src)
		if err != nil {
			return false, err
		}
	} else {
		if err := c.validatePrimarySchema(src); err != nil {
			return false, err
		}
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return false, err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return false, err
	}
retryAfterUnifiedFold:
	// The concurrent packed lane leaves state at the physical fold base. Any
	// exclusive/exceptional mutation must first turn that logical suffix into a
	// physical state so every mature path below can continue to use root fields
	// as its transaction base without learning a second metadata model.
	if c.packedLogicalCutPending() {
		if handled, inserted, err := c.mutateOnSyncCut(key, src, canonicalReady, false); handled || err != nil {
			return inserted, err
		}
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedFold
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, ErrClosed
	}
	// key is borrowed for this call; everything that persists it (leaf frame,
	// recovery-journal record) copies it, so route/stage directly with no scratch.
	keyBytes := key
	resident, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return false, err
	}
	if err := c.validatePrimaryUniquePutCurrent(
		keyBytes, src, resident,
	); err != nil {
		return false, err
	}
	// One sample steers both the capacity ensure and the lane selection below.
	// Sampling reader presence twice let a reader arrive or leave in between,
	// choosing the canonical lane without its capacity ensure and surfacing
	// ErrCheckpointRequired to the caller. canonicalFramePathEligible folds the
	// epoch table into its veto (anyActiveReaders), so an active point read
	// defers the canonical lane exactly as an active lease does; the sync
	// journal lane stays eligible regardless of readers.
	// A value past the inline budget stays on the canonical frame lane: it mints
	// its out-of-line overflow chain as volatile buffered-dirty frames, so unlike
	// the transactional path it writes no device bytes at Put and the checkpoint
	// folds the chain into the durable graph.
	canonicalPath := c.canonicalFramePathEligible()
	// The buffered-journal delta lane may publish an inline overlay record while
	// point readers are active: the record is immutable, reader-visible by
	// generation, and owns no volatile page frame. Only its exceptional COW
	// fallback needs canonicalFramePathEligible's reader/retirement veto.
	overlayPath := canonicalPath || state.root.IndexCount == 0 &&
		(c.bufferedJournalAckLane() || c.bufferedJournalDeltaLane())
	journalCheckpointed := false
	if canonicalPath {
		journalCheckpointed, err =
			c.ensureSyncJournalMutationRoomLocked(len(src))
		if err != nil {
			return false, err
		}
	}
	if canonicalPath && !c.primaryUnifiedSeen &&
		!canonicalCapacityEnsured {
		if err := c.ensureBufferedPrimaryMutationCapacity(
			resident, len(src),
		); err != nil {
			return false, err
		}
		canonicalCapacityEnsured = true
		journalCheckpointed = true
	}
	if journalCheckpointed {
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
	}
	if !overlayPath && c.primaryUnifiedOverlay.hasPending() {
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedFold
	}
	if overlayPath {
		leafLease, acquireErr :=
			c.primaryRouter.Load().AcquireLeaf(c.cache, resident)
		if acquireErr != nil {
			return false, acquireErr
		}
		handled, overlayCreated, pressure, overlayErr :=
			c.tryPrimaryUnifiedOverlayPut(
				state, resident, &leafLease, keyBytes, src,
				canonicalReady,
			)
		if overlayErr != nil {
			leafLease.Release()
			return false, overlayErr
		}
		if handled {
			leafLease.Release()
			created = overlayCreated
			ackGeneration := state.root.Generation + 1
			if c.buffered() {
				target, ackErr := c.journalDepositLocked(
					storeio.RecoveryRecordKindPut,
					ackGeneration, keyBytes, src,
				)
				if ackErr != nil {
					return false, ackErr
				}
				journalTarget = target
			}
			return created, nil
		}
		if pressure || c.primaryUnifiedOverlay.hasPending() {
			leafLease.Release()
			if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
				return false, err
			}
			goto retryAfterUnifiedFold
		}
		if !canonicalPath {
			leafLease.Release()
			goto transactionalPrimaryPut
		}
		// Overlay publication owns no page-cache dirty frame, pending-parent slot,
		// or volatile retirement, so it does not need the structural lane's
		// capacity reservation. Pay that reservation only after the VCS1 fast
		// path declines; the retry rebinds the route if the ensure checkpointed.
		if !canonicalCapacityEnsured {
			leafLease.Release()
			if err := c.ensureBufferedPrimaryMutationCapacity(
				resident, len(src),
			); err != nil {
				return false, err
			}
			canonicalCapacityEnsured = true
			goto retryAfterUnifiedFold
		}
		// Every VCS1 mutation has one byte contract. The inline overlay already
		// canonicalized its accepted value; values that reach this exceptional COW
		// path must do the same before exact-index deltas, journal records, and
		// leaf/overflow images observe them.
		if !canonicalReady {
			src, err = c.canonicalPrimaryMutationValue(src)
			if err != nil {
				leafLease.Release()
				return false, err
			}
			canonicalReady = true
		}
		leaf, workspaceErr := storeio.AdmittedPrimaryLeafForMutationUnstamped(
			leafLease.Page(), c.storeID, resident.Bucket,
			storeio.CommonPrimaryLeafBounds{
				FileEnd:           state.fileEnd,
				NextLogicalID:     state.root.NextLogicalID,
				AllocationQuantum: state.root.PageSize,
			},
			c.primaryLeafMutationScratch,
		)
		if workspaceErr != nil {
			leafLease.Release()
			if errors.Is(workspaceErr, storeio.ErrCommonPrimaryLeafFull) {
				return false, errors.Join(
					ErrPrimaryLeafSplitRequired, workspaceErr,
				)
			}
			return false, workspaceErr
		}
		slot, _, _, found := leaf.LookupRawHashed(
			resident.Hash, keyBytes,
		)
		created = !found
		_, becameEmpty, filledEmpty, mutationErr :=
			c.cowBufferedPrimaryMutation(
				state, keyBytes, src, false, found, slot,
				resident, &leaf, leafLease.Page(),
			)
		leafLease.Release()
		if mutationErr != nil {
			// A split-required signal must leave the tablet's parents durable
			// before the caller acts on it: the split transaction (when routed)
			// or the caller's own retry both need real pages, not pending edits.
			if errors.Is(
				mutationErr, ErrPrimaryLeafSplitRequired,
			) && c.primaryPendingTablet(resident.Bucket) {
				mutationErr = errors.Join(
					mutationErr,
					c.checkpointBufferedLocked(),
				)
			}
			return false, mutationErr
		}
		if becameEmpty && c.primaryRouter.Load().MarkEmpty(resident) {
			c.primaryEmptyLeaves.Add(1)
		}
		if filledEmpty && c.primaryRouter.Load().ClearEmpty(resident) {
			c.removePrimaryEmptyLeaf()
		}
		ackGeneration := state.root.Generation + 1
		// The journal-backed sync lane already appended and synced this record
		// inside cowBufferedPrimaryMutation, before the frame was published, so
		// the outer generation stays zero and this ack never takes the retired
		// committer chain fence. Buffered-visible deposits its redo record here for
		// the shared group sync after the writer is released.
		if c.buffered() {
			target, ackErr := c.journalDepositLocked(
				storeio.RecoveryRecordKindPut, ackGeneration, keyBytes, src,
			)
			if ackErr != nil {
				return created, ackErr
			}
			journalTarget = target
		}
		return created, nil
	}

transactionalPrimaryPut:
	// The transactional lane acquires the rooted mutation path once below. Do
	// not expand the leaf here merely to repeat the same admission and lookup
	// after journal/capacity preparation.
	if !canonicalReady {
		src, err = c.canonicalPrimaryMutationValue(src)
		if err != nil {
			return false, err
		}
		canonicalReady = true
	}
	// The journal-backed sync lane appends this Put's full-value redo record inside
	// cowPrimaryMutation, at a point of no return where it can no longer force a
	// checkpoint. Fold and recycle a journal that cannot hold the record now, using
	// the real value length rather than the inline bound, so an out-of-line value's
	// large record is guaranteed to fit.
	if c.syncJournalLane() && !c.journal.Fits(len(keyBytes), len(src)) {
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(state, keyBytes)
		if err != nil {
			return false, err
		}
	}
	if c.deferredCanonicalLane() && len(c.primaryPendingParents) != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, err
		}
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
	}
	if err := c.ensureDirtyCapacityFor(
		c.options.singleDocumentTransactionPages,
		c.options.singleDocumentTransactionBytes,
	); err != nil {
		return false, err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryMutationPath(
		&path, state, keyBytes, resident,
	); err != nil {
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, errors.Join(ErrPrimaryLeafSplitRequired, err)
		}
		return false, err
	}
	slot, _, _, found := path.leaf.LookupRawHashed(
		path.leafRoute.Hash, keyBytes,
	)
	created = !found
	_, becameEmpty, filledEmpty, err :=
		c.cowPrimaryMutation(
			state, keyBytes, src, false, found, slot,
			resident, &path,
		)
	path.Release()
	if err != nil {
		return false, err
	}
	if becameEmpty && c.primaryRouter.Load().MarkEmpty(resident) {
		c.primaryEmptyLeaves.Add(1)
	}
	if filledEmpty && c.primaryRouter.Load().ClearEmpty(resident) {
		c.removePrimaryEmptyLeaf()
	}
	// A buffered-visible recovery-journal mutation can reach the transactional
	// path while a reader keeps the canonical-frame path fenced off. The
	// transaction has published the new generation, but buffered-visible does
	// not wait on the committer's root fence, so deposit the same post-publish
	// redo record used by the canonical path before acknowledging the caller.
	if c.buffered() {
		target, ackErr := c.journalDepositLocked(
			storeio.RecoveryRecordKindPut,
			state.root.Generation+1, keyBytes, src,
		)
		if ackErr != nil {
			return created, ackErr
		}
		journalTarget = target
	}
	// The journal-backed sync lane made this mutation durable with an append+sync
	// inside cowPrimaryMutation, so it never takes the committer root fence; the
	// outer generation stays zero. Async and buffered-with-reader publish through
	// the committer and record their applied generation here.
	if !c.syncJournalLane() {
		generation = state.root.Generation + 1
	}
	return created, nil
}

func (c *Table) deletePrimary(
	key []byte,
) (deleted bool, err error) {
	c.writer.Lock()
	var generation uint64
	var journalTarget uint64
	defer func() {
		syncWait := generation != 0 && c.synchronous()
		groupWait := journalTarget != 0
		if syncWait || groupWait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if syncWait {
			err = errors.Join(err, c.waitPublished(generation))
		} else if groupWait {
			err = errors.Join(err, c.journalGroupAwait(journalTarget))
		}
		if syncWait || groupWait {
			c.durabilityWait.Done()
		}
	}()
	if ownerErr := c.rejectCheckpointGroupOwner(); ownerErr != nil {
		return false, ownerErr
	}
	if c.closed {
		return false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, failure
	}
	if len(key) == 0 ||
		len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, ErrKeyTooLarge
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return false, err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return false, err
	}
	// Single-row planning expects one physical parent per bucket.
	if c.primaryTailSplit != nil {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, err
		}
	}
retryAfterUnifiedDeleteFold:
	if c.packedLogicalCutPending() {
		if handled, deleted, err := c.mutateOnSyncCut(key, nil, false, true); handled || err != nil {
			return deleted, err
		}
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedDeleteFold
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, nil
	}
	// key is borrowed for this call; stages that persist it copy it.
	keyBytes := key
	resident, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return false, err
	}
	canonicalPath := c.canonicalFramePathEligible()
	overlayPath := canonicalPath || state.root.IndexCount == 0 &&
		(c.bufferedJournalAckLane() || c.bufferedJournalDeltaLane())
	if canonicalPath {
		checkpointed, roomErr := c.ensureSyncJournalMutationRoomLocked(0)
		if roomErr != nil {
			return false, roomErr
		}
		if checkpointed {
			state = c.state.Load()
			if state == nil {
				return false, ErrClosed
			}
			resident, err = c.currentPrimaryResidentRoute(state, keyBytes)
			if err != nil {
				return false, err
			}
		}
	}
	if overlayPath {
		leafLease, acquireErr :=
			c.primaryRouter.Load().AcquireLeaf(c.cache, resident)
		if acquireErr != nil {
			return false, acquireErr
		}
		handled, overlayDeleted, pressure, overlayErr :=
			c.tryPrimaryUnifiedOverlayDelete(
				state, resident, &leafLease, keyBytes,
			)
		leafLease.Release()
		if overlayErr != nil {
			return false, fmt.Errorf("delete unified overlay: %w", overlayErr)
		}
		if handled {
			if overlayDeleted && c.buffered() {
				target, ackErr := c.journalDepositLocked(
					storeio.RecoveryRecordKindDelete,
					state.root.Generation+1, keyBytes, nil,
				)
				if ackErr != nil {
					return true, ackErr
				}
				journalTarget = target
			}
			return overlayDeleted, nil
		}
		if pressure || c.primaryUnifiedOverlay.hasPending() {
			if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
				return false, fmt.Errorf(
					"materialize before unified delete: %w", err,
				)
			}
			goto retryAfterUnifiedDeleteFold
		}
	} else if c.primaryUnifiedOverlay.hasPending() {
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedDeleteFold
	}
	if canonicalPath {
		if err := c.ensureBufferedPrimaryMutationCapacity(
			resident, 0,
		); err != nil {
			return false, err
		}
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
		leafLease, acquireErr :=
			c.primaryRouter.Load().AcquireLeaf(c.cache, resident)
		if acquireErr != nil {
			return false, acquireErr
		}
		leaf, workspaceErr := storeio.AdmittedPrimaryLeafForMutationUnstamped(
			leafLease.Page(), c.storeID, resident.Bucket,
			storeio.CommonPrimaryLeafBounds{
				FileEnd:           state.fileEnd,
				NextLogicalID:     state.root.NextLogicalID,
				AllocationQuantum: state.root.PageSize,
			},
			c.primaryLeafMutationScratch,
		)
		if workspaceErr != nil {
			leafLease.Release()
			if errors.Is(workspaceErr, storeio.ErrCommonPrimaryLeafFull) {
				return false, errors.Join(
					ErrPrimaryLeafSplitRequired, workspaceErr,
				)
			}
			return false, fmt.Errorf(
				"admit unified delete fallback: %w", workspaceErr,
			)
		}
		// A deleted out-of-line value's chain retires on the canonical lane too:
		// cowBufferedPrimaryMutation drops it if still volatile or defers it to the
		// checkpoint if the base already made it durable, so the delete never has to
		// leave the deferred lane for the transactional path.
		slot, _, _, found := leaf.LookupRawHashed(
			resident.Hash, keyBytes,
		)
		if !found {
			leafLease.Release()
			return false, nil
		}
		_, becameEmpty, _, mutationErr :=
			c.cowBufferedPrimaryMutation(
				state, keyBytes, nil, true, true, slot,
				resident, &leaf, leafLease.Page(),
			)
		leafLease.Release()
		if mutationErr != nil {
			if errors.Is(
				mutationErr, ErrPrimaryLeafSplitRequired,
			) && c.primaryPendingTablet(resident.Bucket) {
				mutationErr = errors.Join(
					mutationErr,
					c.checkpointBufferedLocked(),
				)
			}
			return false, mutationErr
		}
		if becameEmpty && c.primaryRouter.Load().MarkEmpty(resident) {
			c.primaryEmptyLeaves.Add(1)
		}
		ackGeneration := state.root.Generation + 1
		// The journal-backed sync lane journaled this delete before publish inside
		// cowBufferedPrimaryMutation, so the outer generation stays zero and it never
		// takes the retired chain fence. Buffered-visible deposits its redo record
		// here for the shared group sync after the writer is released.
		if c.buffered() {
			target, ackErr := c.journalDepositLocked(
				storeio.RecoveryRecordKindDelete, ackGeneration, keyBytes, nil,
			)
			if ackErr != nil {
				return true, ackErr
			}
			journalTarget = target
		}
		return true, nil
	}
	if c.deferredCanonicalLane() && len(c.primaryPendingParents) != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, fmt.Errorf(
				"materialize before transactional delete: %w", err,
			)
		}
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryMutationPath(
		&path, state, keyBytes, resident,
	); err != nil {
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, errors.Join(ErrPrimaryLeafSplitRequired, err)
		}
		return false, fmt.Errorf("acquire transactional delete path: %w", err)
	}
	slot, _, _, found := path.leaf.LookupRawHashed(
		path.leafRoute.Hash, keyBytes,
	)
	if !found {
		path.Release()
		return false, nil
	}
	if err := c.ensureDirtyCapacityFor(
		c.options.singleDocumentTransactionPages,
		c.options.singleDocumentTransactionBytes,
	); err != nil {
		path.Release()
		return false, err
	}
	_, becameEmpty, _, err := c.cowPrimaryMutation(
		state, keyBytes, nil, true, true, slot,
		resident, &path,
	)
	path.Release()
	if err != nil {
		return false, fmt.Errorf("rewrite transactional delete leaf: %w", err)
	}
	if becameEmpty && c.primaryRouter.Load().MarkEmpty(resident) {
		c.primaryEmptyLeaves.Add(1)
	}
	// Match the buffered Put fallback above: a reader-forced transactional delete
	// still needs a post-publish redo record because buffered-visible never waits
	// for the committer's durable-root fence.
	if c.buffered() {
		target, ackErr := c.journalDepositLocked(
			storeio.RecoveryRecordKindDelete,
			state.root.Generation+1, keyBytes, nil,
		)
		if ackErr != nil {
			return true, ackErr
		}
		journalTarget = target
	}
	// The journal-backed sync lane made this delete durable inside
	// cowPrimaryMutation; the outer generation stays zero and never takes the
	// committer fence.
	if !c.syncJournalLane() {
		generation = state.root.Generation + 1
	}
	return true, nil
}

func (c *Table) cowBufferedPrimaryMutation(
	state *fileStoreState,
	key, src []byte,
	deleting, found bool,
	slot uint8,
	resident storeio.ResidentPrimaryRoute,
	leaf *storeio.CommonPrimaryLeafView,
	compactSource []byte,
) (
	nextLeaf storeio.PageRef,
	becameEmpty bool,
	filledEmpty bool,
	err error,
) {
	if state == nil || leaf == nil || !c.deferredCanonicalLane() {
		return storeio.PageRef{}, false, false,
			storeio.ErrInvalidWrite
	}
	if !deleting {
		if err := c.validatePrimaryUniquePut(
			src, found, resident, slot,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.PageRef{}, false, false,
			storeio.ErrGenerationOrder
	}

	pendingIndex := c.primaryPendingParentIndex(resident.Bucket)
	var pending filePrimaryPendingParent
	if pendingIndex < 0 {
		if !c.reservePrimaryParents(len(c.primaryPendingParents) + 1) {
			return storeio.PageRef{}, false, false,
				storeio.ErrCheckpointRequired
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(
			&path, state, key, resident,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		pending = filePrimaryPendingParentFromPath(
			resident, &path,
		)
		path.Release()
	} else {
		pending = c.primaryPendingParents[pendingIndex]
	}

	// The new pages this mutation admits occupy the table's volatile file
	// region above the current FileEnd. The first pending parent reserves the
	// byte-exact worst-case checkpoint append span below it, so a later
	// materialize allocates its durable pages from the checkpoint base's FileEnd
	// without colliding with any volatile page.
	baseOffset := state.fileEnd
	if len(c.primaryPendingParents) == 0 {
		var reserveErr error
		baseOffset, reserveErr = c.primaryVolatileReservationEnd(baseOffset)
		if reserveErr != nil {
			return storeio.PageRef{}, false, false, reserveErr
		}
	}

	// Every frame admitted from here to the publish is tracked so any error
	// return before the point of no return hands it back to the cache; the
	// tracking slice must therefore start empty for this mutation.
	c.primaryMutationAdmitted = c.primaryMutationAdmitted[:0]

	// An oversized value is stored out of line as a VOLATILE overflow chain minted
	// just below the new leaf. The leaf then carries only the chain head, exactly
	// as the transactional path does; the visible FileEnd/NextLogicalID advance to
	// cover the chain so the head and every link validate, and the checkpoint
	// re-mints the chain durable and patches the head in place. No device bytes are
	// written at Put.
	value := storeio.CommonPrimaryLeafValue{Inline: src}
	var overflowBytes uint64
	var overflowPages int
	preparePath := filePrimaryMutationPath{
		leaf: *leaf, compactSource: compactSource,
	}
	leafBounds := c.primaryLeafBounds(state)
	if !deleting && !c.primaryOverflowValueIsInline(len(src)) {
		head, ovBytes, ovPages, mintErr := c.mintBufferedPrimaryOverflowChain(
			src, generation, baseOffset, state.root.NextLogicalID,
		)
		if mintErr != nil {
			// A mid-chain mint failure has already admitted the earlier extents;
			// hand them back so the failed attempt leaves no dirty-capacity residue.
			c.unadmitPrimaryMutationFrames()
			return storeio.PageRef{}, false, false, mintErr
		}
		value = storeio.CommonPrimaryLeafValue{Overflow: head}
		overflowBytes, overflowPages = ovBytes, ovPages
		// The leaf embeds the freshly minted head, so it must be encoded against
		// ceilings that already cover the chain rather than the published state's.
		// The chain ends at the leaf offset, so a FileEnd there and a NextLogicalID
		// past the last extent validate the head and every forward link.
		leafBounds = storeio.CommonPrimaryLeafBounds{
			FileEnd:           baseOffset + overflowBytes,
			NextLogicalID:     state.root.NextLogicalID + uint64(overflowPages),
			AllocationQuantum: state.root.PageSize,
		}
		// leaf is already the writer-owned raw mutation workspace. Rebind its
		// overflow-validation bounds directly; the durable input and output on
		// either side of this bridge remain compact VCS1.
		releaf := storeio.AdmittedCommonPrimaryLeaf(
			leaf.PersistentBytes(), c.storeID, resident.Bucket, leafBounds,
		)
		preparePath.leaf = releaf
	}

	leafImage, leafBytes, _, prepareErr := c.preparePrimaryLeafMutation(
		&preparePath, generation, key, value, deleting, found, slot, leafBounds,
		!primarySlotGeometryMaintained(state.root),
	)
	if prepareErr != nil {
		c.unadmitPrimaryMutationFrames()
		if prepareErr == errPrimaryLeafCapacity {
			return storeio.PageRef{}, false, false, errBufferedLeafCapacity
		}
		return storeio.PageRef{}, false, false, fmt.Errorf(
			"prepare buffered compact primary leaf: %w", prepareErr,
		)
	}
	becameEmpty = deleting && leaf.Len() == 1
	filledEmpty = !deleting && !found && leaf.Len() == 0

	// A replaced or deleted out-of-line value's old chain retires. A chain still
	// volatile (minted since the checkpoint base) drops with the superseded leaf as
	// a memory-only frame set; a chain the checkpoint base already made durable is
	// retired against that base at the next materialize.
	oldOverflowVolatile := false
	c.overflowRetireScratch = c.overflowRetireScratch[:0]
	if found {
		if _, oldValue, ok := leaf.LookupHashed(
			resident.Hash, key,
		); ok && oldValue.IsOverflow() {
			extents, cErr := c.collectPrimaryOverflowExtents(
				c.overflowRetireScratch[:0], oldValue.Overflow,
				c.primaryLeafBounds(state),
			)
			if cErr != nil {
				c.unadmitPrimaryMutationFrames()
				return storeio.PageRef{}, false, false, cErr
			}
			c.overflowRetireScratch = extents
			base := c.primaryCheckpointBaseState()
			oldOverflowVolatile = base != nil &&
				oldValue.Overflow.Offset >= base.fileEnd
			if !oldOverflowVolatile {
				if capErr := c.ensurePrimaryPendingOverflowRetireCapacityLocked(
					len(c.primaryPendingOverflowRetire) + len(extents),
				); capErr != nil {
					// This is a retryable pressure error — the caller checkpoints and
					// retries — so the minted chain must be handed back or every retry
					// would strand another chain's worth of dirty frames.
					c.unadmitPrimaryMutationFrames()
					return storeio.PageRef{}, false, false, capErr
				}
			}
		}
	}

	leafOffset := baseOffset + overflowBytes
	if leafOffset > math.MaxUint64-uint64(leafBytes) {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false,
			storeio.ErrInvalidWrite
	}
	nextLeaf = storeio.PageRef{
		Offset: leafOffset, LogicalID: resident.Ref.LogicalID,
		Generation: generation, Length: uint32(leafBytes),
		Kind: storeio.PagePrimaryLeaf,
	}
	if !c.primaryRouter.Load().CanUpdateLeaf(
		resident, nextLeaf, generation,
	) {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false,
			storeio.ErrSegmentedTabletRouterCorrupt
	}
	if err := c.cache.AdmitBufferedDirty(
		nextLeaf, leafImage, math.MaxUint64,
	); err != nil {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, fmt.Errorf(
			"admit buffered compact primary leaf: %w", err,
		)
	}
	c.primaryMutationAdmitted = append(c.primaryMutationAdmitted, nextLeaf)

	nextRoot := state.root
	nextRoot.Generation = generation
	nextRoot.NextLogicalID = state.root.NextLogicalID + uint64(overflowPages)
	if deleting {
		nextRoot.DocumentCount--
	} else if !found {
		nextRoot.DocumentCount++
	}
	nextState := &fileStoreState{
		root: nextRoot, fileEnd: leafOffset + uint64(leafBytes),
		freeHead: state.freeHead,
	}

	// Prepare this mutation's exact-index overlay records
	// as a fallible step: the point-of-no-return install below only links
	// prepared chain heads, so it cannot fail and leave a journaled mutation
	// with a stale index. The durable posting pages are not written now — a
	// buffered leaf frame is volatile until checkpoint, and the checkpoint
	// fold resolves the overlay into durable pages then. On recovery the
	// journaled Put/Delete replays through this same path, so the records
	// regenerate and the fold rebuilds the index identically.
	preparedExact, err := c.preparePrimaryExactBufferedMutation(
		leafImage, resident,
		generation, c.primaryLeafBounds(nextState),
	)
	if err != nil {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, fmt.Errorf(
			"prepare buffered compact exact index: %w", err,
		)
	}
	volatileRetirements := 0
	if pending.volatileRef != (storeio.PageRef{}) {
		volatileRetirements++
	}
	if oldOverflowVolatile {
		for _, ref := range c.overflowRetireScratch {
			if ref != (storeio.PageRef{}) {
				volatileRetirements++
			}
		}
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + volatileRetirements,
	); err != nil {
		// The leaf and any new overflow chain are still unreferenced, so return
		// them before surfacing bounded retirement pressure. This reservation is
		// the last fallible step before the journal fence and router publish.
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}

	// Point of no return: every fallible prepare step above has succeeded, the
	// dirty frame is admitted, and nothing is reader-visible or committed to the
	// pending-parent set yet. The journal-backed sync lane appends and syncs its
	// redo record here, so a reader never observes this mutation before it is
	// durable; a sync failure poisons and publishes nothing. Buffered-visible is
	// a no-op here and journals after publishing.
	if err := c.journalBeforePublishLocked(
		deleting, generation, key, src,
	); err != nil {
		// The fence failed with nothing published, so the admitted frames are
		// still unreferenced and must not survive as unowned dirty capacity,
		// and the prepared overlay records return to their bump allocator.
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, err
	}
	// Point of no return passed: the frames are about to be published, so the
	// tracking slice is retired without unadmitting.
	c.primaryMutationAdmitted = c.primaryMutationAdmitted[:0]

	previousVolatile := pending.volatileRef
	pending.volatileRef = nextLeaf
	if pendingIndex < 0 {
		c.primaryPendingParents = append(
			c.primaryPendingParents, pending,
		)
	} else {
		c.primaryPendingParents[pendingIndex] = pending
	}

	c.snapshotGate.Lock()
	c.beginReaderFence()
	c.primaryRouter.Load().UpdateLeaf(
		resident, nextLeaf, generation,
	)
	c.installPrimaryExactResidentLocked(preparedExact)
	c.pageValidator.update(nextState)
	c.publishFileState(nextState)
	c.retirePrimaryVolatileRefLocked(previousVolatile)
	if oldOverflowVolatile {
		for _, ref := range c.overflowRetireScratch {
			c.retirePrimaryVolatileRefLocked(ref)
		}
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if !oldOverflowVolatile && len(c.overflowRetireScratch) != 0 {
		c.primaryPendingOverflowRetire = append(
			c.primaryPendingOverflowRetire, c.overflowRetireScratch...,
		)
	}
	return nextLeaf, becameEmpty, filledEmpty, nil
}

func (c *Table) cowPrimaryMutation(
	state *fileStoreState,
	key, src []byte,
	deleting, found bool,
	slot uint8,
	resident storeio.ResidentPrimaryRoute,
	path *filePrimaryMutationPath,
) (
	nextLeaf storeio.PageRef,
	becameEmpty bool,
	filledEmpty bool,
	err error,
) {
	if !deleting {
		if err := c.validatePrimaryUniquePut(
			src, found, resident, slot,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.PageRef{}, false, false,
			storeio.ErrGenerationOrder
	}
	// The transaction opens before the leaf is encoded so an out-of-line overflow
	// chain can be minted inside it and its head threaded into the leaf image:
	// leaf and overflow extents then publish atomically in one generation, with no
	// window in which the value is allocated but unreachable.
	if err := c.refreshReusableFor(
		state,
		c.options.singleDocumentTransactionPages,
		c.options.singleDocumentFreeFoldLimit,
	); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	tx, err := c.beginWriteTransaction(
		c.options.singleDocumentTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize:         uint32(c.options.PageSize),
			FileEnd:          state.fileEnd,
			NextLogicalID:    state.root.NextLogicalID,
			Reusable:         c.reusable,
			ReuseJournal:     c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(
					state.root.Generation,
				)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]

	// A value past the inline budget is stored out of line. The chain is minted in
	// this transaction, so the leaf must be encoded against the transaction's
	// advanced FileEnd/NextLogicalID for the freshly minted head reference to
	// validate; the mutation leaf view is re-admitted against those bounds.
	value := storeio.CommonPrimaryLeafValue{Inline: src}
	leafBounds := c.primaryLeafBounds(state)
	if !deleting && !c.primaryOverflowValueIsInline(len(src)) {
		firstRef, ovErr := c.stagePrimaryOverflowChain(tx, src, generation)
		if ovErr != nil {
			return storeio.PageRef{}, false, false, ovErr
		}
		value = storeio.CommonPrimaryLeafValue{Overflow: firstRef}
		leafBounds = c.primaryMutationLeafBounds(tx)
		releaf, admitErr := storeio.AdmittedPrimaryLeafForMutationUnstamped(
			path.leafLease.Page(), c.storeID, path.leafRoute.Bucket, leafBounds, nil,
		)
		if admitErr != nil {
			return storeio.PageRef{}, false, false, admitErr
		}
		path.leaf = releaf
	}
	// Retire the superseded value's overflow chain, if the replaced or deleted key
	// held one, through the ordinary retirement accounting.
	if found {
		if _, oldValue, ok := path.leaf.LookupHashed(
			path.leafRoute.Hash, key,
		); ok && oldValue.IsOverflow() {
			extents, cErr := c.collectPrimaryOverflowExtents(
				c.overflowRetireScratch[:0], oldValue.Overflow,
				c.primaryLeafBounds(state),
			)
			if cErr != nil {
				return storeio.PageRef{}, false, false, cErr
			}
			c.overflowRetireScratch = extents
			for _, ref := range extents {
				if err := c.appendPrimaryRetirement(state, ref); err != nil {
					return storeio.PageRef{}, false, false, err
				}
			}
		}
	}
	leafImage, leafBytes, _, prepareErr := c.preparePrimaryLeafMutation(
		path, generation, key, value, deleting, found, slot, leafBounds,
		!primarySlotGeometryMaintained(state.root),
	)
	if prepareErr != nil {
		return storeio.PageRef{}, false, false, prepareErr
	}
	becameEmpty = deleting && path.leaf.Len() == 1
	filledEmpty = !deleting && !found && path.leaf.Len() == 0
	// Fold-first lane: apply delta writes for the common
	// slot-stable shapes and fold only the dirty leaves; a slot-reassigning
	// rewrite re-derives the whole bucket from the staged leaf image against
	// the same bounds it was encoded under. Either way the fresh epoch is
	// prepared here and staged durably by this same transaction, so the
	// index and the graph publish in one atomic generation.
	preparedExact, prepareExactErr := c.preparePrimaryExactLeaf(
		leafImage, resident,
		generation, leafBounds,
	)
	if prepareExactErr != nil {
		return storeio.PageRef{}, false, false, prepareExactErr
	}

	// Draw the rewritten leaf toward its sorted-rank target so churn pulls leaves
	// back into lexical order instead of scattering them to the file tail and
	// destroying scan locality (see primaryLeafPlacementHint). The parent COW
	// pages below stay near their own retired offsets, which is enough for the
	// handful of them a point mutation touches.
	layout, layoutErr := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if layoutErr != nil {
		return storeio.PageRef{}, false, false, layoutErr
	}
	leafPage, err := tx.AllocateNear(
		storeio.PagePrimaryLeaf, uint32(leafBytes),
		path.leafRoute.Ref.LogicalID,
		primaryLeafPlacementHint(path.leafRoute.Bucket, layout.DataStart),
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
	}
	copy(leafPage.Bytes(), leafImage)
	if err := leafPage.Stage(); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	nextLeaf = leafPage.Ref()

	var nextPrimaryRoot storeio.PageRef
	promotedDirectLeaf := false
	if path.directLeaf {
		if nextLeaf.Length <= storeio.DirectPrimaryLeafMaxBytes {
			nextPrimaryRoot = nextLeaf
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, []storeio.SegmentedTabletRouterLeaf{{
					LocalID: 0, Ref: nextLeaf,
				}},
			)
			if promoteErr != nil {
				return storeio.PageRef{}, false, false, promoteErr
			}
			nextPrimaryRoot = promotedRoot
			promotedDirectLeaf = true
		}
		if !c.primaryRouter.Load().CanUpdateLeaf(
			resident, nextLeaf, generation,
		) {
			return storeio.PageRef{}, false, false,
				storeio.ErrSegmentedTabletRouterCorrupt
		}
		if err := c.appendPrimaryRetirement(
			state, path.leafRoute.Ref,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
	} else {
		anchorPage, err := tx.AllocateNear(
			storeio.PagePrimaryAnchor,
			storeio.SegmentedTabletRouterAnchorPageBytes,
			path.anchorRoute.Ref.LogicalID, path.anchorRoute.Ref.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		cow, err := path.tablet.RewriteHandle(
			c.primaryRootScratch,
			anchorPage.Bytes(),
			generation, path.leafRoute, nextLeaf,
			path.leafRoute.Zone, anchorPage.Ref(), &path.anchor,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := anchorPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}

		tabletPage, err := tx.AllocateNear(
			storeio.PageTabletRoute,
			storeio.GlobalTabletCatalogTabletBytes,
			path.tabletRoute.Ref.LogicalID, path.tabletRoute.Ref.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		locator, ok := path.tablet.LocatorRef()
		if !ok {
			return storeio.PageRef{}, false, false,
				storeio.ErrGlobalTabletCatalogCorrupt
		}
		bounds := c.primaryMutationBounds(tx)
		if _, err := storeio.EncodeGlobalTabletCatalogTabletRoot(
			tabletPage.Bytes(),
			storeio.PageHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: tabletPage.Ref().LogicalID,
				PageSize:  storeio.GlobalTabletCatalogTabletBytes,
				PayloadLength: storeio.GlobalTabletCatalogRootHeader +
					storeio.SegmentedTabletRouterRootBytes,
				Kind: storeio.PageTabletRoute,
			},
			bounds, locator, cow.Root,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := tabletPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}

		catalogPage, err := tx.AllocateNear(
			storeio.PagePrimaryCatalog,
			storeio.GlobalTabletCatalogNodeBytes,
			path.catalogLease.Header().LogicalID, path.catalogRef.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		bounds = c.primaryMutationBounds(tx)
		if _, err := path.catalog.RewriteHandle(
			catalogPage.Bytes(), generation, bounds,
			path.tabletRoute.ID, tabletPage.Ref(),
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := catalogPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}

		childID := path.catalogRoute.ID
		childRef := catalogPage.Ref()
		if path.hasBranch {
			branchPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				path.branchLease.Header().LogicalID, path.branchRef.Offset,
			)
			if allocateErr != nil {
				return storeio.PageRef{}, false, false, allocateErr
			}
			bounds = c.primaryMutationBounds(tx)
			if _, rewriteErr := path.branch.RewriteHandle(
				branchPage.Bytes(), generation, bounds,
				path.catalogRoute.ID, catalogPage.Ref(),
			); rewriteErr != nil {
				return storeio.PageRef{}, false, false, rewriteErr
			}
			if stageErr := branchPage.Stage(); stageErr != nil {
				return storeio.PageRef{}, false, false, stageErr
			}
			childID = path.rootRoute.ID
			childRef = branchPage.Ref()
		}

		rootPage, err := tx.AllocateNear(
			storeio.PagePrimaryCatalog,
			state.root.PrimaryRoot.Length,
			state.root.PrimaryRoot.LogicalID, state.root.PrimaryRoot.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		bounds = c.primaryMutationBounds(tx)
		if _, err := path.root.RewriteHandle(
			rootPage.Bytes(), generation, bounds, childID, childRef,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := rootPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if !c.primaryRouter.Load().CanUpdateLeaf(
			resident, nextLeaf, generation,
		) {
			return storeio.PageRef{}, false, false,
				storeio.ErrSegmentedTabletRouterCorrupt
		}
		for _, ref := range [...]storeio.PageRef{
			path.leafRoute.Ref,
			path.anchorRoute.Ref,
			path.tabletRoute.Ref,
			path.catalogRef,
		} {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return storeio.PageRef{}, false, false, err
			}
		}
		if path.hasBranch {
			if err := c.appendPrimaryRetirement(
				state, path.branchRef,
			); err != nil {
				return storeio.PageRef{}, false, false, err
			}
		}
		if err := c.appendPrimaryRetirement(
			state, state.root.PrimaryRoot,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		nextPrimaryRoot = rootPage.Ref()
	}
	// Stage the maintained exact-index pages inside this transaction and retire
	// the superseded ones, so the posting index and the graph publish in one
	// atomic generation with no new commit-window shape.
	var exactRoot storeio.PageRef
	if preparedExact.active {
		exactRoot, err = c.stagePrimaryExactPagesLocked(
			tx, state, generation, preparedExact.epoch.exact,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
	}
	freeLog, err := c.syncFreeLogFor(
		tx, state, c.options.singleDocumentFreeFoldLimit,
	)
	if err != nil {
		return storeio.PageRef{}, false, false,
			fmt.Errorf("vibedb: persist reusable extents: %w", err)
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, state, generation, nextPrimaryRoot,
		freeLog.head, freeLog.inline,
		func() uint64 {
			if deleting {
				return state.root.DocumentCount - 1
			}
			if !found {
				return state.root.DocumentCount + 1
			}
			return state.root.DocumentCount
		}(),
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
	}
	if preparedExact.active {
		nextState.root.ExactIndexRoot = exactRoot
	}
	if err := c.reserveFileRetirements(); err != nil {
		return storeio.PageRef{}, false, false,
			fmt.Errorf("vibedb: reserve retired extents: %w", err)
	}
	retirementReserved = true
	// The journal-backed sync lane reaches this transactional path only for an
	// out-of-line value (or the retirement of one), which mints page identities
	// the canonical frame lane cannot. Append and sync its redo record at the
	// point of no return — after every fallible prepare and before publish — so no
	// reader observes the mutation before it is durable, exactly as the canonical
	// lane does. It is a no-op for async and buffered-with-reader.
	if err := c.journalBeforePublishLocked(
		deleting, generation, key, src,
	); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	if err := c.publishStagedPrimaryMutation(
		tx, nextState, nextInline, freeLog,
		resident, nextLeaf, preparedExact,
	); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	abort = false
	if promotedDirectLeaf && c.primaryNextCatalogLeafID == 0 {
		c.primaryNextCatalogLeafID = 1
	}
	return nextLeaf, becameEmpty, filledEmpty, nil
}

// primaryCheckpointBaseState returns the state the next materialize will derive
// its checkpoint from — the durable state, or a newer flush-less cut recorded in
// primaryCheckpointBase — without the clearing side effect materialize applies.
// A page whose offset is at or above this base's FileEnd is volatile (minted by a
// buffered mutation since the base and never written to device); one below it is
// durable. It is the discriminator for retiring a superseded overflow chain.
func (c *Table) primaryCheckpointBaseState() *fileStoreState {
	base := c.durableState.Load()
	if cp := c.primaryCheckpointBase; cp != nil &&
		(base == nil || cp.root.Generation > base.root.Generation) {
		base = cp
	}
	return base
}

type primaryMaterializationReason uint8

const (
	primaryMaterializationCheckpoint primaryMaterializationReason = iota
	primaryMaterializationPressure
	primaryMaterializationSnapshot
	primaryMaterializationBarrier
	// primaryMaterializationStructural is the device-silent fold that precedes
	// a structural transaction on a deviceSilentStructuralLane table. Like a
	// snapshot fold it makes no root durable, so it needs no group fence.
	primaryMaterializationStructural
)

func (c *Table) materializePrimaryParentsLocked(
	reason primaryMaterializationReason,
) (err error) {
	// A snapshot materialization publishes no root: the manual-checkpoint
	// committer syncs nothing and writes no header at publication, the fold
	// keeps the visible generation, and extent reuse stays behind
	// effectiveRecoveryFloor. Its new pages land in extents the durable root
	// does not reference, so recovery from the certified cut never reads them
	// and returns them to the free set. It therefore cannot persist a
	// checkpoint group's uncertified suffix and needs no group fence. Every
	// transition that can make a root durable (committer flush, member
	// checkpoint, dirty or retirement pressure, the buffered-journal carry)
	// keeps checkpointGroupPhysicalFence, so a fold that escalates, as it does
	// once uncertified folds fill the fixed committer, still surfaces
	// ErrCheckpointGroupPressure to the group owner.
	if reason != primaryMaterializationSnapshot && reason != primaryMaterializationStructural {
		if err := c.checkpointGroupPhysicalFence(); err != nil {
			return err
		}
	}
	c.primaryUnderfilledCount = 0
	overlayPending := c.primaryUnifiedOverlay.hasPending()
	if overlayPending {
		started := time.Now()
		defer func() {
			if err != nil {
				c.primaryOverlayMaterializationFailures.Add(1)
				return
			}
			c.primaryOverlayFoldNS.observe(uint64(time.Since(started)))
			switch reason {
			case primaryMaterializationCheckpoint:
				c.primaryOverlayCheckpointFolds.Add(1)
			case primaryMaterializationPressure:
				c.primaryOverlayPressureFolds.Add(1)
				c.primaryOverlayFolds.Add(1)
			case primaryMaterializationSnapshot:
				c.primaryOverlaySnapshotFolds.Add(1)
				c.primaryOverlayFolds.Add(1)
			case primaryMaterializationBarrier, primaryMaterializationStructural:
				c.primaryOverlayBarrierFolds.Add(1)
				c.primaryOverlayFolds.Add(1)
			}
		}()
	}
	err = c.materializePrimaryParentsOnceLocked()
	if !c.deferredCanonicalLane() {
		return err
	}
	switch {
	case errors.Is(err, storeio.ErrCheckpointRequired):
	case errors.Is(err, storeio.ErrPageCachePinned) &&
		c.committer.PublishedGeneration() > c.committer.DurableGeneration():
		// A device-silent cut (an overlay-pressure, snapshot or barrier fold)
		// keeps its pages dirty at its generation until a flush, and those
		// frames can hold the zones this fold needs. Flushing them is the one
		// relief that does not change the window.
	default:
		return err
	}
	// A deferred cut is intentionally device-silent, but each published cut
	// still occupies one entry in the fixed committer and keeps its frames
	// dirty. Snapshot-heavy workloads and long repacks can exhaust those
	// entries, or the cache zones the next fold needs, before an application
	// Flush. The failed materialization has published nothing and its
	// transaction has already unwound here, so drain the previously published
	// cuts and retry the unchanged VCS1 overlay against the newly durable base.
	// The internal sentinel is bounded backpressure, not a user-visible
	// mutation failure.
	if err := c.flushBufferedPublishedLocked(); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	return c.materializePrimaryParentsOnceLocked()
}

// materializePrimaryOverlayPressureLocked drains a full/non-admissible VCS1
// overlay without accidentally discarding a volatile generation interval. The
// ordinary buffered delta lane first carries a complete suffix into the journal
// without syncing; only then may a device-silent fold recycle the overlay. If
// the suffix is incomplete or the bounded journal is full, use the physical
// checkpoint path instead. Other durability lanes retain their existing
// device-silent materialization behavior.
func (c *Table) materializePrimaryOverlayPressureLocked() error {
	if !c.bufferedJournalDeltaLane() {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationPressure); err != nil {
			return err
		}
		return nil
	}
	handled, err := c.carryBufferedJournalDeltaBeforeFoldLocked()
	if err != nil {
		return err
	}
	if handled {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationPressure); err != nil {
			return err
		}
		return nil
	}
	c.journalDeltaFullFallbacks.Add(1)
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	return nil
}

func (c *Table) materializePrimaryParentsOnceLocked() (err error) {
	overlayPending := c.primaryUnifiedOverlay.hasPending()
	if len(c.primaryPendingParents) == 0 &&
		!overlayPending && c.primaryTailSplit == nil {
		return nil
	}
	if overlayPending {
		c.primaryOverlayMaterializationAttempts.Add(1)
		defer func() {
			if err == nil {
				c.primaryOverlayMaterializations.Add(1)
			}
		}()
	}
	logical, logicalOK := c.writerLogicalView()
	if !logicalOK || logical.state == nil {
		return storeio.ErrGenerationOrder
	}
	// The packed lane deliberately leaves state at the physical fold base.
	// Materialization is an exceptional path, so derive one private logical view
	// for the existing planner rather than allocating a state per ordinary write.
	visibleValue := *logical.state
	visibleValue.root.Generation = logical.generation
	visibleValue.root.DocumentCount = logical.documentCount
	visible := &visibleValue
	if c.primaryUnifiedOverlay.hasPending() {
		if err := c.preparePrimaryUnifiedOverlayParentsLocked(
			visible,
		); err != nil {
			return err
		}
	}
	if len(c.primaryPendingParents) == 0 && c.primaryTailSplit == nil {
		return nil
	}
	c.clearPrimaryVolatileRetiredLocked()
	pendingRetirements := 0
	if c.primaryTailSplit != nil {
		pendingRetirements = len(c.primaryTailSplit.leaves)
	} else {
		for index := range c.primaryPendingParents {
			if c.primaryPendingParents[index].volatileRef != (storeio.PageRef{}) {
				pendingRetirements++
			}
		}
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + pendingRetirements,
	); err != nil {
		// An active reader may keep the existing entries pinned, but the configured
		// maximum is still the hard bound. Reserve before staging so every later
		// retirePrimaryVolatileRefLocked call is infallible and publication remains
		// failure-atomic.
		return c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}
	// The base is the previous primary checkpoint, not necessarily the durable
	// one. A flush-less materialize (Snapshot, snapshot-contended mutation) leaves
	// durableState behind but records its published cut in primaryCheckpointBase;
	// deriving the next checkpoint from that in-memory cut is what keeps repeated
	// buffered materializes between flushes from re-retiring the durable root and
	// rebuilding from a stale graph. Once a flush advances durableState past the
	// recorded cut, the stale pointer is dropped and the durable state resumes as
	// the base. See primaryCheckpointBase.
	base := c.durableState.Load()
	if cp := c.primaryCheckpointBase; cp != nil {
		if base == nil || cp.root.Generation > base.root.Generation {
			base = cp
		} else {
			c.primaryCheckpointBase = nil
		}
	}
	if base == nil || visible == nil ||
		visible.root.Generation <= base.root.Generation ||
		visible.root.Generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	generation := visible.root.Generation
	for index := range c.primaryPendingParents {
		pending := &c.primaryPendingParents[index]
		pending.checkpointLeaf = storeio.PageRef{}
		pending.checkpointAnchor = storeio.PageRef{}
		pending.checkpointTablet = storeio.PageRef{}
		pending.checkpointCatalog = storeio.PageRef{}
		pending.checkpointBranch = storeio.PageRef{}
	}

	if err := c.refreshReusableFor(
		base,
		c.options.maxTransactionPages,
		c.options.freeFoldLimit,
	); err != nil {
		return err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize:         uint32(c.options.PageSize),
			FileEnd:          base.fileEnd,
			NextLogicalID:    base.root.NextLogicalID,
			Reusable:         c.reusable,
			ReuseJournal:     c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(
					base.root.Generation,
				)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]
	c.primaryCheckpointVolatileOverflow =
		c.primaryCheckpointVolatileOverflow[:0]
	var tailFold []primaryTailSplitFoldLeaf

	layout, layoutErr := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if layoutErr != nil {
		return layoutErr
	}

	if c.primaryTailSplit != nil {
		var pair [2]primaryTailSplitFoldLeaf
		tailFold, err = c.stagePrimaryTailSplitCheckpointLocked(
			tx, base, visible, generation, pair[:0],
		)
		if err != nil {
			return err
		}
	} else {
		// Allocate the checkpointed leaves in ascending lexical rank so consecutive
		// ranks claim consecutive reusable extents. The nearest-fit placement below
		// only preserves order if the requests arrive in order: an out-of-order high
		// rank would otherwise take a low reusable slot a lower rank wanted. The
		// subsequent parent loops group by page reference and are order independent,
		// so this reordering is confined to placement quality.
		slices.SortFunc(c.primaryPendingParents, func(a, b filePrimaryPendingParent) int {
			switch {
			case a.leafRoute.Bucket < b.leafRoute.Bucket:
				return -1
			case a.leafRoute.Bucket > b.leafRoute.Bucket:
				return 1
			default:
				return 0
			}
		})

		// Native compact VCS1 work is CPU-only until a sealed image exists. Run that
		// qualification and encoding in small foreground waves, then consume every
		// result in the same lexical order as before. AllocateNear, Stage, retirement,
		// parent rewrites, and publication therefore remain strictly serial.
		nativeContexts := c.primaryNativeFoldActiveContexts(
			len(c.primaryPendingParents),
		)
		if nativeContexts != 0 {
			// Results borrow the overlay arena. Drop their live slice prefixes after
			// workers have stopped, including every error/abort path.
			defer c.resetPrimaryNativeFoldResults(nativeContexts)
		}
		nativeWorkersRunning := false
		if nativeContexts > 1 {
			c.startPrimaryNativeFoldWorkers(nativeContexts)
			nativeWorkersRunning = true
			defer func() {
				if nativeWorkersRunning {
					c.stopPrimaryNativeFoldWorkers(nativeContexts)
				}
			}()
		}
		waveWidth := max(1, nativeContexts)
		for index := range c.primaryPendingParents {
			waveIndex := index % waveWidth
			if nativeContexts != 0 && waveIndex == 0 {
				waveCount := min(
					waveWidth, len(c.primaryPendingParents)-index,
				)
				c.preparePrimaryNativeFoldWave(
					index, waveCount, base, generation,
				)
			}
			pending := &c.primaryPendingParents[index]
			var prepared *primaryNativeFoldContext
			if nativeContexts != 0 {
				prepared = &c.primaryNativeFoldContexts[waveIndex]
				if prepared.retrySerial {
					// Every worker in this wave has joined and released its lease.
					// Retry the native certificate once on the coordinator so a
					// transient parallel cache pin cannot select a different extent
					// or force the expensive full planner nondeterministically.
					c.preparePrimaryNativeFold(
						prepared, pending, base, generation,
					)
				}
				if prepared.err != nil {
					return prepared.err
				}
				if prepared.native {
					page, allocateErr := tx.AllocateNear(
						storeio.PagePrimaryLeaf,
						uint32(len(prepared.image)),
						pending.volatileRef.LogicalID,
						primaryLeafPlacementHint(
							pending.leafRoute.Bucket, layout.DataStart,
						),
					)
					if allocateErr == nil {
						copy(page.Bytes(), prepared.image)
						allocateErr = page.Stage()
					}
					if allocateErr != nil {
						return allocateErr
					}
					pending.checkpointLeaf = page.Ref()
					if appendErr := c.appendPrimaryRetirement(
						base, pending.leafRoute.Ref,
					); appendErr != nil {
						return appendErr
					}
					continue
				}
			}
			lease, acquireErr := c.cache.Acquire(
				pending.volatileRef,
			)
			if acquireErr != nil {
				return acquireErr
			}
			header := lease.Header()
			if storeio.PrimaryLeafClassPayload(lease.Payload()) ==
				storeio.CommonPrimaryLeafCompact {
				stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
					header, lease.Payload(), c.storeID, pending.leafRoute.Bucket,
				)
				if !ok {
					pageBytes := len(lease.Page())
					lease.Release()
					return fmt.Errorf(
						"%w: checkpoint compact bucket=%d ref=%+v header=%+v bytes=%d",
						storeio.ErrCommonPrimaryLeafCorrupt,
						pending.leafRoute.Bucket, pending.volatileRef,
						header, pageBytes,
					)
				}
				records, renderErr :=
					stripe.RenderRecordsWithScratch(
						c.primaryLeafMutationScratch,
					)
				if renderErr != nil {
					renderErr = fmt.Errorf(
						"render compact checkpoint bucket=%d rows=%d: %w",
						pending.leafRoute.Bucket, stripe.Len(), renderErr,
					)
				}
				if renderErr == nil && c.primaryUnifiedOverlay.pendingBucket(
					pending.leafRoute.Bucket,
				) {
					records, renderErr = c.primaryUnifiedOverlay.applyBucket(
						records, pending.leafRoute.Bucket, generation,
					)
					if renderErr != nil {
						renderErr = fmt.Errorf(
							"apply compact checkpoint overlay bucket=%d base_rows=%d: %w",
							pending.leafRoute.Bucket, stripe.Len(), renderErr,
						)
					} else if !primarySlotGeometryMaintained(visible.root) &&
						stripe.Len() >= storeio.CommonPrimaryLeafWideSlots {
						// Overlay inserts on an unindexed >=256-row leaf carry
						// overlay-local 8-bit slots that are independent of
						// base posting slots. Clear slots before re-encoding so
						// a folded <=256-row unindexed leaf uses canonical rank
						// slots without duplicate-slot collisions.
						for row := range records {
							records[row].Slot = 0
						}
					}
				}
				if renderErr == nil {
					for row := range records {
						head := records[row].Value.Overflow
						if !records[row].Value.IsOverflow() || head.Offset < base.fileEnd {
							continue
						}
						records[row].Value.Overflow, renderErr =
							c.restagePrimaryOverflowChain(
								tx, head, c.primaryLeafBounds(visible), generation,
							)
						if renderErr != nil {
							break
						}
					}
				}
				leafHeader := stripe.Header()
				leafHeader.Generation = generation
				var image []byte
				if renderErr == nil {
					image, renderErr =
						storeio.EncodeBestCompactPrimaryStripe(
							c.primaryLeafScratch, leafHeader, c.storeID,
							records, c.primaryUnifiedBuilder,
						)
					if renderErr != nil {
						renderErr = fmt.Errorf(
							"encode compact checkpoint bucket=%d rows=%d: %w",
							pending.leafRoute.Bucket, len(records), renderErr,
						)
					}
				}
				var page storeio.TransactionPage
				if renderErr == nil {
					page, renderErr = tx.AllocateNear(
						storeio.PagePrimaryLeaf, uint32(len(image)),
						pending.volatileRef.LogicalID,
						primaryLeafPlacementHint(
							pending.leafRoute.Bucket,
							layout.DataStart,
						),
					)
				}
				if renderErr == nil {
					copy(page.Bytes(), image)
					renderErr = page.Stage()
				}
				if renderErr == nil && len(records) == 0 && stripe.Len() > 0 &&
					c.primaryEmptyCount < primaryLeafEmptyReclaimBudgetPerFold {
					slot := c.primaryEmptyCount
					if key, ok := stripe.AppendKey(c.primaryEmptyKeys[slot][:0], 0); ok && len(key) > 0 {
						c.primaryEmptyKeys[slot] = key
						c.primaryEmptyCount++
					}
				} else if renderErr == nil && len(records) > 0 && len(records) < stripe.Len() &&
					c.primaryUnderfilledCount < primaryLeafMergeBudgetPerFold {
					if hdr, _, hdrErr := storeio.OpenPage(image); hdrErr == nil &&
						primaryLeafIsUnderfilled(len(records), int(hdr.PayloadLength), len(image)) {
						c.recordUnderfilledPrimaryLeafLocked(records[0].Key)
					}
				}
				lease.Release()
				if renderErr != nil {
					return renderErr
				}
				pending.checkpointLeaf = page.Ref()
				if appendErr := c.appendPrimaryRetirement(
					base, pending.leafRoute.Ref,
				); appendErr != nil {
					return appendErr
				}
				continue
			}
			// Draw the checkpointed leaf toward its sorted-rank target rather than its
			// last physical offset, so churn pulls each leaf back into lexical order
			// instead of scattering it. See primaryLeafPlacementHint.
			page, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryLeaf, header.PageSize,
				pending.volatileRef.LogicalID,
				primaryLeafPlacementHint(pending.leafRoute.Bucket, layout.DataStart),
			)
			if allocateErr != nil {
				lease.Release()
				return allocateErr
			}
			header.Generation = generation
			var initErr error
			if storeio.PrimaryLeafClassPayload(lease.Payload()) == storeio.CommonPrimaryLeafColumnar {
				initErr = storeio.RestampColumnarPrimaryLeafPage(
					page.Bytes(), lease.Page(), generation, pending.leafRoute.Bucket,
				)
			} else {
				var payload []byte
				payload, initErr = storeio.InitPage(
					page.Bytes(), header,
				)
				if initErr == nil {
					copy(payload, lease.Payload())
					// A leaf carrying a volatile overflow head must have its chain minted
					// durable in this checkpoint transaction and its head patched to the
					// durable one in place before the leaf seals; a head the base already
					// made durable is carried forward untouched. Reading the volatile chain
					// resolves against the visible bounds it was minted under.
					view := storeio.AdmittedCommonPrimaryLeaf(
						lease.Page(), c.storeID, pending.leafRoute.Bucket,
						c.primaryLeafBounds(visible),
					)
					if view.HasOverflowRows() {
						initErr = view.RewriteOverflowRefs(
							payload, func(head storeio.PageRef) (storeio.PageRef, error) {
								if head.Offset < base.fileEnd {
									return head, nil
								}
								// The volatile chain is superseded by the durable one minted
								// here; restaging records its extents so their memory-only
								// frames drop once this checkpoint publishes.
								return c.restagePrimaryOverflowChain(
									tx, head, c.primaryLeafBounds(visible), generation,
								)
							},
						)
					}
					if initErr == nil {
						_, initErr = storeio.SealPage(page.Bytes())
					}
				}
			}
			lease.Release()
			if initErr != nil {
				return initErr
			}
			if stageErr := page.Stage(); stageErr != nil {
				return stageErr
			}
			pending.checkpointLeaf = page.Ref()
			if appendErr := c.appendPrimaryRetirement(
				base, pending.leafRoute.Ref,
			); appendErr != nil {
				return appendErr
			}
		}
		if nativeWorkersRunning {
			c.stopPrimaryNativeFoldWorkers(nativeContexts)
			nativeWorkersRunning = false
		}
	}

	// Retire the durable overflow chains that buffered Puts and Deletes superseded
	// since the base. Their pages predate this checkpoint, so they retire against
	// the base generation through the same reclaim accounting as the graph pages
	// above; the just-minted durable re-materializations above are unaffected.
	for _, ref := range c.primaryPendingOverflowRetire {
		if appendErr := c.appendPrimaryRetirement(base, ref); appendErr != nil {
			return appendErr
		}
	}

	var nextPrimaryRoot storeio.PageRef
	promotedDirectLeaf := false
	if base.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		if len(c.primaryPendingParents) != 1 ||
			c.primaryPendingParents[0].checkpointLeaf == (storeio.PageRef{}) {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		leafRef := c.primaryPendingParents[0].checkpointLeaf
		if leafRef.Length <= storeio.DirectPrimaryLeafMaxBytes {
			nextPrimaryRoot = leafRef
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, []storeio.SegmentedTabletRouterLeaf{{
					LocalID: 0, Ref: leafRef,
				}},
			)
			if promoteErr != nil {
				return promoteErr
			}
			nextPrimaryRoot = promotedRoot
			promotedDirectLeaf = true
		}
		goto stageCheckpointExactAndState
	}

	{
		bounds := func() storeio.GlobalTabletCatalogBounds {
			return storeio.GlobalTabletCatalogBounds{
				StoreID:                c.storeID,
				SelectedRootGeneration: generation,
				FileEnd:                tx.FileEnd(),
				NextLogicalID:          tx.NextLogicalID(),
			}
		}
		var anchorRewrites [filePrimaryPendingParentLimit]storeio.GlobalTabletCatalogAnchorHandleRewrite
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if pending.checkpointAnchor != (storeio.PageRef{}) {
				continue
			}
			tabletLease, acquireErr := c.cache.Acquire(
				pending.tabletRoute.Ref,
			)
			if acquireErr != nil {
				return acquireErr
			}
			tablet := storeio.AdmittedGlobalTabletCatalogTabletRoot(
				tabletLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			anchorLease, anchorErr := c.cache.Acquire(
				pending.anchorRoute.Ref,
			)
			if anchorErr != nil {
				tabletLease.Release()
				return anchorErr
			}
			anchor := storeio.AdmittedGlobalTabletCatalogAnchor(
				anchorLease.Page(), &tablet,
				pending.anchorRoute.PageID,
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.anchorRoute.Ref !=
					pending.anchorRoute.Ref {
					continue
				}
				anchorRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogAnchorHandleRewrite{
						Route: other.leafRoute,
						Ref:   other.checkpointLeaf,
					}
				rewriteCount++
			}
			anchorPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				pending.anchorRoute.Ref.LogicalID, pending.anchorRoute.Ref.Offset,
			)
			if allocateErr == nil {
				_, allocateErr = tablet.RewriteAnchorHandles(
					anchorPage.Bytes(), generation,
					anchorRewrites[:rewriteCount],
					anchorPage.Ref(), &anchor,
				)
			}
			anchorLease.Release()
			tabletLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := anchorPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.anchorRoute.Ref ==
					pending.anchorRoute.Ref {
					other.checkpointAnchor = anchorPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.anchorRoute.Ref,
			); appendErr != nil {
				return appendErr
			}
		}

		var rootRewrites [storeio.SegmentedTabletRouterMaxPages]storeio.GlobalTabletCatalogAnchorRefRewrite
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if pending.checkpointTablet != (storeio.PageRef{}) {
				continue
			}
			tabletLease, acquireErr := c.cache.Acquire(
				pending.tabletRoute.Ref,
			)
			if acquireErr != nil {
				return acquireErr
			}
			tablet := storeio.AdmittedGlobalTabletCatalogTabletRoot(
				tabletLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.tabletRoute.Ref !=
					pending.tabletRoute.Ref {
					continue
				}
				duplicate := false
				for prior := 0; prior < rewriteCount; prior++ {
					if rootRewrites[prior].PageID ==
						other.anchorRoute.PageID {
						duplicate = true
						break
					}
				}
				if duplicate {
					continue
				}
				rootRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogAnchorRefRewrite{
						PageID: other.anchorRoute.PageID,
						Ref:    other.checkpointAnchor,
					}
				rewriteCount++
			}
			tabletPage, allocateErr := tx.AllocateNear(
				storeio.PageTabletRoute,
				storeio.GlobalTabletCatalogTabletBytes,
				pending.tabletRoute.Ref.LogicalID, pending.tabletRoute.Ref.Offset,
			)
			var rawRoot []byte
			if allocateErr == nil {
				rawRoot, allocateErr = tablet.RewriteAnchorRefs(
					c.primaryRootScratch, generation,
					rootRewrites[:rewriteCount],
				)
			}
			locator, locatorOK := tablet.LocatorRef()
			if allocateErr == nil && !locatorOK {
				allocateErr = storeio.ErrGlobalTabletCatalogCorrupt
			}
			if allocateErr == nil {
				_, allocateErr =
					storeio.EncodeGlobalTabletCatalogTabletRoot(
						tabletPage.Bytes(),
						storeio.PageHeader{
							StoreID:    c.storeID,
							Generation: generation,
							LogicalID:  tabletPage.Ref().LogicalID,
							PageSize: storeio.
								GlobalTabletCatalogTabletBytes,
							PayloadLength: storeio.
								GlobalTabletCatalogRootHeader +
								storeio.
									SegmentedTabletRouterRootBytes,
							Kind: storeio.PageTabletRoute,
						},
						bounds(), locator, rawRoot,
					)
			}
			tabletLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := tabletPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.tabletRoute.Ref ==
					pending.tabletRoute.Ref {
					other.checkpointTablet = tabletPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.tabletRoute.Ref,
			); appendErr != nil {
				return appendErr
			}
		}

		var nodeRewrites [filePrimaryPendingParentLimit]storeio.GlobalTabletCatalogNodeHandleRewrite
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if pending.checkpointCatalog != (storeio.PageRef{}) {
				continue
			}
			catalogLease, acquireErr := c.cache.Acquire(
				pending.catalogRef,
			)
			if acquireErr != nil {
				return acquireErr
			}
			catalog := storeio.AdmittedGlobalTabletCatalogNode(
				catalogLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.catalogRef != pending.catalogRef {
					continue
				}
				duplicate := false
				for prior := 0; prior < rewriteCount; prior++ {
					if nodeRewrites[prior].ID ==
						other.tabletRoute.ID {
						duplicate = true
						break
					}
				}
				if duplicate {
					continue
				}
				nodeRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogNodeHandleRewrite{
						ID:  other.tabletRoute.ID,
						Ref: other.checkpointTablet,
					}
				rewriteCount++
			}
			catalogPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				pending.catalogRef.LogicalID, pending.catalogRef.Offset,
			)
			if allocateErr == nil {
				_, allocateErr = catalog.RewriteHandles(
					catalogPage.Bytes(), generation, bounds(),
					nodeRewrites[:rewriteCount],
				)
			}
			catalogLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := catalogPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.catalogRef == pending.catalogRef {
					other.checkpointCatalog = catalogPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.catalogRef,
			); appendErr != nil {
				return appendErr
			}
		}

		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if !pending.hasBranch ||
				pending.checkpointBranch != (storeio.PageRef{}) {
				continue
			}
			branchLease, acquireErr := c.cache.Acquire(
				pending.branchRef,
			)
			if acquireErr != nil {
				return acquireErr
			}
			branch := storeio.AdmittedGlobalTabletCatalogNode(
				branchLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.branchRef != pending.branchRef {
					continue
				}
				duplicate := false
				for prior := 0; prior < rewriteCount; prior++ {
					if nodeRewrites[prior].ID ==
						other.catalogRoute.ID {
						duplicate = true
						break
					}
				}
				if duplicate {
					continue
				}
				nodeRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogNodeHandleRewrite{
						ID:  other.catalogRoute.ID,
						Ref: other.checkpointCatalog,
					}
				rewriteCount++
			}
			branchPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				pending.branchRef.LogicalID, pending.branchRef.Offset,
			)
			if allocateErr == nil {
				_, allocateErr = branch.RewriteHandles(
					branchPage.Bytes(), generation, bounds(),
					nodeRewrites[:rewriteCount],
				)
			}
			branchLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := branchPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.branchRef == pending.branchRef {
					other.checkpointBranch = branchPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.branchRef,
			); appendErr != nil {
				return appendErr
			}
		}

		rootLease, err := c.cache.Acquire(base.root.PrimaryRoot)
		if err != nil {
			return err
		}
		root := storeio.AdmittedGlobalTabletCatalogNode(
			rootLease.Page(),
			storeio.GlobalTabletCatalogBounds{
				StoreID:                c.storeID,
				SelectedRootGeneration: base.root.Generation,
				FileEnd:                base.fileEnd,
				NextLogicalID:          base.root.NextLogicalID,
			},
		)
		rewriteCount := 0
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			id := pending.catalogRoute.ID
			ref := pending.checkpointCatalog
			if pending.hasBranch {
				id = pending.rootRoute.ID
				ref = pending.checkpointBranch
			}
			duplicate := false
			for prior := 0; prior < rewriteCount; prior++ {
				if nodeRewrites[prior].ID == id {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			nodeRewrites[rewriteCount] =
				storeio.GlobalTabletCatalogNodeHandleRewrite{
					ID: id, Ref: ref,
				}
			rewriteCount++
		}
		rootPage, err := tx.AllocateNear(
			storeio.PagePrimaryCatalog,
			base.root.PrimaryRoot.Length,
			base.root.PrimaryRoot.LogicalID, base.root.PrimaryRoot.Offset,
		)
		if err == nil {
			_, err = root.RewriteHandles(
				rootPage.Bytes(), generation, bounds(),
				nodeRewrites[:rewriteCount],
			)
		}
		rootLease.Release()
		if err != nil {
			return err
		}
		if err := rootPage.Stage(); err != nil {
			return err
		}
		if err := c.appendPrimaryRetirement(
			base, base.root.PrimaryRoot,
		); err != nil {
			return err
		}
		nextPrimaryRoot = rootPage.Ref()
	}

stageCheckpointExactAndState:
	// Fold the overlay into durable exact pages in the same checkpoint
	// transaction that seals the graph. Per-mutation buffered edits only
	// append overlay records; this is where they resolve onto the base
	// through the read rule at the fold generation and re-encode ONLY the
	// dirty leaves — the runs and stripes the window's touched terms name —
	// via the same cutter+builder a bulk build uses (byte-identical output —
	// the identity anchor), becoming durable with the state root's
	// ExactIndexRoot advancing to match, so a crash after this checkpoint
	// recovers a consistent index without replay. Untouched leaves keep
	// their durable pages by reference and a quiet window — no overlay
	// records, the same-value replacement shape the mixed harness's update
	// lane is made of — rewrites only the small root and catalog pages,
	// which is what keeps the amortized indexed checkpoint within the
	// unindexed arm's class.
	var exactRoot storeio.PageRef
	var exactPrepared primaryExactPrepared
	var quietExact []primaryExactResident
	defer func() {
		if abort && exactPrepared.epoch != nil {
			c.unwindPrimaryExactPrepared(&exactPrepared)
		}
	}()
	exactActive := c.primaryExactActive()
	if exactActive {
		if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
			return err
		}
		c.recyclePrimaryExactEpochsLocked()
		staged := c.primaryEpoch.exact
		if !c.primaryEpoch.overlayEmpty() {
			exactPrepared, err = c.prepareDirtyPrimaryExactFold(
				generation, generation, nil,
			)
			if err != nil {
				return err
			}
			staged = exactPrepared.epoch.exact
		} else {
			// Staging assigns fresh root/catalog identities. Keep those writes
			// off the installed epoch until the transaction publishes: a later
			// free-log or state-root failure must leave retry metadata intact.
			quietExact = clonePrimaryExactResidentsForStaging(c.quietExactScratch, staged)
			defer c.releaseQuietExactScratch(quietExact)
			staged = quietExact
		}
		exactRoot, err = c.stagePrimaryExactPagesLocked(
			tx, base, generation, staged,
		)
		if err != nil {
			c.unwindPrimaryExactPrepared(&exactPrepared)
			return err
		}
	}

	freeLog, err := c.syncFreeLogFor(
		tx, base, c.options.freeFoldLimit,
	)
	if err != nil {
		return fmt.Errorf(
			"vibedb: persist primary checkpoint reusable extents: %w",
			err,
		)
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, base, generation, nextPrimaryRoot,
		freeLog.head, freeLog.inline,
		visible.root.DocumentCount,
	)
	if err != nil {
		return err
	}
	// Volatile primary frames begin at this exact persisted-address boundary.
	// Keep the normalization proof executable: if a future page kind or fold
	// geometry can append more than the byte-exact transaction budget, refuse
	// publication before it can alias an acknowledged frame. Reuse only lowers
	// tx.FileEnd, so the append high-water is the complete collision condition.
	reservationEnd, err := c.primaryVolatileReservationEnd(base.fileEnd)
	if err != nil {
		return err
	}
	if tx.FileEnd() > reservationEnd {
		return fmt.Errorf(
			"%w: primary checkpoint append high-water %d exceeds reserved boundary %d",
			storeio.ErrTooManyPages, tx.FileEnd(), reservationEnd,
		)
	}
	if exactActive {
		nextState.root.ExactIndexRoot = exactRoot
	}
	volatileRetirements := 0
	if tailFold != nil {
		volatileRetirements = len(tailFold)
	} else {
		for index := range c.primaryPendingParents {
			if c.primaryPendingParents[index].volatileRef != (storeio.PageRef{}) {
				volatileRetirements++
			}
		}
	}
	for _, ref := range c.primaryCheckpointVolatileOverflow {
		if ref != (storeio.PageRef{}) {
			volatileRetirements++
		}
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + volatileRetirements,
	); err != nil {
		// All volatile leaf and overflow references that will be retired are
		// known before PublishInline. Reserve their complete count against the
		// configured limit while the transaction can still abort atomically.
		return c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}
	if err := c.reserveFileRetirements(); err != nil {
		return fmt.Errorf(
			"vibedb: reserve primary checkpoint retirements: %w",
			err,
		)
	}
	retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			nextState.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(nextState.root, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed =
			c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	abort = false
	if promotedDirectLeaf && c.primaryNextCatalogLeafID == 0 {
		c.primaryNextCatalogLeafID = 1
	}
	router := c.primaryRouter.Load()
	if tailFold != nil {
		for index := range tailFold {
			leaf := &tailFold[index]
			router.UpdateLeaf(leaf.route, leaf.checkpoint, generation)
		}
	} else {
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			router.UpdateLeaf(
				pending.resident, pending.checkpointLeaf,
				generation,
			)
		}
	}
	// The fold's fresh epoch (empty overlay) publishes in the same gate +
	// fence section as the checkpointed state, retiring the consumed epoch
	// onto the generation-keyed pending list. A quiet window keeps its epoch
	// and overlay but adopts the newly published catalog/root identities now
	// that no fallible transaction step remains.
	if quietExact != nil {
		installPrimaryExactDurableMetadata(
			c.primaryEpoch.exact, quietExact,
		)
	}
	c.installPrimaryExactResidentLocked(exactPrepared)
	c.pageValidator.update(nextState)
	c.publishFileState(nextState)
	c.primaryUnifiedOverlay.markFolded(generation, retiring)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.cache.MarkUnreachable(c.primaryVolatileRetired)
		clear(c.primaryVolatileRetired)
		c.primaryVolatileRetired =
			c.primaryVolatileRetired[:0]
		c.extractNeverDurableRetirements(absorbedStart)
	}
	if tailFold != nil {
		for index := range tailFold {
			c.retirePrimaryVolatileRefLocked(
				tailFold[index].volatile,
			)
		}
		c.primaryTailSplit = nil
		c.refreshPrimaryTailSplitChargeLocked()
	} else {
		for index := range c.primaryPendingParents {
			c.retirePrimaryVolatileRefLocked(
				c.primaryPendingParents[index].volatileRef,
			)
		}
	}
	// Drop the memory-only frames of every volatile overflow chain this checkpoint
	// re-minted durable, deferring past an active reader exactly as the volatile
	// leaves above do (a snapshot pinning the pre-checkpoint leaf still resolves the
	// old chain until it releases).
	for _, ref := range c.primaryCheckpointVolatileOverflow {
		c.retirePrimaryVolatileRefLocked(ref)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	clear(c.primaryPendingParents)
	c.primaryPendingParents = c.primaryPendingParents[:0]
	c.clearPrimaryPendingOverflowRetireLocked()
	// Record the published cut so the next materialize derives its base from it
	// rather than a durableState a flush has not yet advanced. A following
	// checkpointBufferedLocked flush advances durableState past this generation,
	// and the base selection above then drops the pointer.
	c.primaryCheckpointBase = nextState
	return nil
}

// primaryVolatileReservationEnd returns the first address available to
// buffered primary frames while a durable checkpoint still allocates from
// fileEnd. The namespace remains the ordinary persisted file-offset namespace:
// identities survive journal replay and require no process-local discriminator.
//
// maxTransactionPhysicalBytes is the normalized sum of the transaction's
// actual persisted extent classes: variable leaf/overflow/index extents at
// their certified maxima plus the routing metadata's exact physical widths. A
// tail allocation advances by exactly its extent length and reusable allocations
// do not advance it, so this is a strict append bound. The publication check in
// materializePrimaryParentsOnceLocked keeps that derivation fail-closed as the
// transaction grammar evolves.
func (c *Table) primaryVolatileReservationEnd(fileEnd uint64) (uint64, error) {
	reserve := c.options.maxTransactionPhysicalBytes
	if reserve == 0 || fileEnd > math.MaxUint64-reserve {
		return 0, storeio.ErrInvalidWrite
	}
	return fileEnd + reserve, nil
}

// preparePrimaryLeafMutation applies the exceptional copy-on-write mutation
// path and re-encodes the complete row set into the sole VCS1 grammar. The
// ordinary VCS1 path publishes into the resident overlay; this rewrite is
// reserved for an empty leaf, overlay pressure, overflow values, and batch
// folding. Re-placement is allowed here because indexed callers rebuild the
// affected bucket's posting contribution in the same publication.
func (c *Table) preparePrimaryLeafMutation(
	path *filePrimaryMutationPath,
	generation uint64,
	key []byte,
	value storeio.CommonPrimaryLeafValue,
	deleting, found bool,
	slot uint8,
	bounds storeio.CommonPrimaryLeafBounds,
	largeUnindexed bool,
) ([]byte, int, uint8, error) {
	if path == nil {
		return nil, 0, 0, storeio.ErrInvalidWrite
	}
	if !c.options.OpaqueValues && !deleting && found && !value.IsOverflow() &&
		(len(path.compactSource) != 0 || len(path.leafLease.Page()) != 0) {
		source := path.compactSource
		bucket := path.leafRoute.Bucket
		var (
			stripe storeio.CompactPrimaryStripeView
			ok     bool
		)
		if len(source) == 0 {
			source = path.leafLease.Page()
			stripe, ok = storeio.AdmittedCachedCompactPrimaryStripePage(
				path.leafLease.Header(), source, c.storeID, bucket,
			)
		} else {
			bucket = path.leaf.Header().Bucket
			stripe, ok = storeio.AdmittedCompactPrimaryStripe(
				source, c.storeID, bucket,
			)
		}
		if !ok {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.HasStamps() {
			// A point Put carries no stamp, and the patch and the
			// same-value clone below would keep the row's old version.
			return nil, 0, 0, errUnstampedPutIntoStampedLeaf
		}
		rank, exists := stripe.FindKey(key)
		if !exists {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafNotFound
		}
		if _, overflow := stripe.OverflowRef(rank); overflow {
			goto rebuild
		}
		var decoded bool
		c.overflowValueScratch, decoded = stripe.AppendValue(
			c.overflowValueScratch[:0], rank,
		)
		if !decoded {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if bytes.Equal(c.overflowValueScratch, value.Inline) {
			image, err := storeio.CloneCompactPrimaryStripeGeneration(
				c.primaryLeafScratch, source, generation,
			)
			return image, len(image), slot, err
		}
		patchSlot := slot
		if admittedSlot, slotOK := stripe.PostingSlot(rank); slotOK {
			// The temporary raw mutation envelope is re-placed and may assign a
			// different hash slot. A compact column patch preserves the compact
			// source's posting identity, which is the slot the exact-index delta
			// must continue to name.
			patchSlot = admittedSlot
		}
		var replacement [1]storeio.CommonPrimaryUnifiedReplacement
		replacement[0] = storeio.CommonPrimaryUnifiedReplacement{
			Key: key, Value: value.Inline, Slot: patchSlot,
		}
		image, patched, patchErr :=
			stripe.PatchCompactPrimaryStripeReplacements(
				c.primaryLeafScratch, generation, replacement[:],
				c.primaryUnifiedBuilder,
			)
		c.primaryCompactColumnPatchAttempts.Add(1)
		if patchErr != nil {
			return nil, 0, 0, patchErr
		}
		if patched {
			c.primaryCompactColumnPatches.Add(1)
			return image, len(image), patchSlot, nil
		}
	}

rebuild:
	// A new key cannot fit a full leaf. Avoid copying all its borrowed
	// records before sending the writer through structural split planning.
	count := path.leaf.Len()
	if !found && !deleting {
		rowLimit := storeio.CommonPrimaryLeafWideSlots
		if largeUnindexed {
			rowLimit = storeio.CompactPrimaryStripeMaxRows
		}
		if count >= rowLimit {
			c.primaryLeafSplitRequired.Add(1)
			return nil, 0, 0, errPrimaryLeafCapacity
		}
		count++
	}
	rows := appendLeafRecords(slices.Grow(c.structuralRows[:0], count), &path.leaf)
	stamped, err := c.rejoinPrimaryMutationStamps(path, rows)
	if err != nil {
		return nil, 0, 0, err
	}
	if stamped && !deleting {
		return nil, 0, 0, errUnstampedPutIntoStampedLeaf
	}
	at := len(rows)
	for rank := range rows {
		order := bytes.Compare(rows[rank].Key, key)
		if order >= 0 {
			at = rank
			break
		}
	}
	newSlot := slot
	switch {
	case deleting:
		if at >= len(rows) || !bytes.Equal(rows[at].Key, key) {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafNotFound
		}
		copy(rows[at:], rows[at+1:])
		rows[len(rows)-1] = storeio.CommonPrimaryLeafRecord{}
		rows = rows[:len(rows)-1]
	case found:
		if at >= len(rows) || !bytes.Equal(rows[at].Key, key) {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafNotFound
		}
		rows[at].Value = value
	default:
		rows = append(rows, storeio.CommonPrimaryLeafRecord{})
		copy(rows[at+1:], rows[at:])
		rows[at] = storeio.CommonPrimaryLeafRecord{Key: key, Value: value}
	}
	c.structuralRows = rows
	if len(rows) <= storeio.CommonPrimaryLeafWideSlots {
		placeCompactSlots(rows)
	}
	if !deleting {
		newSlot = rows[at].Slot
	}
	page, err := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: generation,
			Bucket: path.leaf.Header().Bucket,
		},
		c.storeID, rows, c.primaryUnifiedBuilder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		c.primaryLeafSplitRequired.Add(1)
		return nil, 0, 0, errPrimaryLeafCapacity
	}
	if err != nil {
		return nil, 0, 0, err
	}
	return page, len(page), newSlot, nil
}

func (c *Table) primaryMutationBounds(
	tx *storeio.WriteTransaction,
) storeio.GlobalTabletCatalogBounds {
	return storeio.GlobalTabletCatalogBounds{
		StoreID: c.storeID, SelectedRootGeneration: tx.Generation(),
		FileEnd: tx.FileEnd(), NextLogicalID: tx.NextLogicalID(),
	}
}

// primaryLeafBounds are the leaf-admission bounds for the published state.
func (c *Table) primaryLeafBounds(
	state *fileStoreState,
) storeio.CommonPrimaryLeafBounds {
	return storeio.CommonPrimaryLeafBounds{
		FileEnd:           state.fileEnd,
		NextLogicalID:     state.root.NextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
}

// primaryMutationLeafBounds are the leaf-admission bounds for a leaf encoded
// mid-transaction: a value's overflow chain minted in tx advances FileEnd and
// NextLogicalID, so the leaf that embeds the fresh head reference must validate
// against the transaction's advanced ceilings, not the published state's.
func (c *Table) primaryMutationLeafBounds(
	tx *storeio.WriteTransaction,
) storeio.CommonPrimaryLeafBounds {
	return storeio.CommonPrimaryLeafBounds{
		FileEnd:           tx.FileEnd(),
		NextLogicalID:     tx.NextLogicalID(),
		AllocationQuantum: uint32(c.options.PageSize),
	}
}

func (c *Table) appendPrimaryRetirement(
	state *fileStoreState,
	ref storeio.PageRef,
) error {
	if ref == (storeio.PageRef{}) {
		return nil
	}
	if len(c.retireScratch) == cap(c.retireScratch) {
		return storeio.ErrRetiredExtentCapacity
	}
	c.retireScratch = append(c.retireScratch, storeio.FreeExtent{
		Offset: ref.Offset, Length: uint64(ref.Length),
		RetiredGeneration: state.root.Generation,
	})
	c.rememberRetiredRef(ref)
	return nil
}

// extractNeverDurableRetirements completes the one-publication-late handoff.
// PublishInlineRetiring appended only records whose exact older pending writes
// it transitioned to superseded under the committer checkpoint mutex. The
// caller has since made those refs unreachable in PageCache while the
// snapshot gate and direct-reader fence still exclude every old reader.
//
// The extents move into retirementAbsorbed rather than directly into the
// allocator. refreshReusableFor merges that bounded batch before the next
// transaction, so ordinary ReuseEdits record the mandatory free-log delete or
// shortened-set if the next generation consumes one.
func (c *Table) extractNeverDurableRetirements(start int) {
	if c == nil || c.reclaimer == nil ||
		start < 0 || start > len(c.retirementAbsorbed) {
		return
	}
	c.retirementAbsorbed = c.reclaimer.ExtractRetiredExact(
		c.retirementAbsorbed[:start],
		c.retirementAbsorbed[start:],
	)
	var reclaimed uint64
	for _, extent := range c.retirementAbsorbed[start:] {
		reclaimed += extent.Length
	}
	c.neverDurableReclaimedBytes.Add(reclaimed)
}

// neverDurableRetirementOutput caps the optimization by both its fixed scratch
// and the allocator's remaining authoritative free-set room. The transaction
// may already have consumed whole reusable entries whose zero lengths are not
// removed until finalizeReusable; counting those entries as still live is a
// conservative O(1) bound. It can delay a candidate by one publication, while
// scanning the entire free set here would tax every mutation merely to recover
// room that finalize creates immediately afterward. Candidates beyond the
// bound stay in the reclaimer and take the ordinary fallback-generation path.
func (c *Table) neverDurableRetirementOutput() []storeio.FreeExtent {
	if c == nil {
		return nil
	}
	used := len(c.retirementAbsorbed)
	// An exact-root bank may still select an older complete graph while this
	// process has already published a newer in-memory root. Keep the
	// never-durable fast path disabled across that interval: the ordinary
	// generation fence must see every candidate until both banks advance.
	//
	// A WAL-backed group member is the exception. Its banks name only roots
	// the member flushed before the root vector was written, and a candidate
	// is extracted only when the committer proves its write was never handed
	// to the worker (see PublishInlineRetiring). No bank can reference such an
	// extent, so it is reusable as soon as readers allow, without waiting for
	// the next checkpoint to advance the floor.
	if exactFloor := c.exactRootRecoveryFloor.Load(); exactFloor != 0 && !c.HasWALBackedCheckpointGroup() {
		current := c.visibleLogicalViewNoError().generation
		if exactFloor <= current {
			return c.retirementAbsorbed[:used:used]
		}
	}
	room := min(
		cap(c.retirementAbsorbed)-used,
		c.freeSetLimit-len(c.reusable)-used,
	)
	if room < 0 {
		room = 0
	}
	return c.retirementAbsorbed[: used : used+room]
}

func (c *Table) removePrimaryEmptyLeaf() {
	for {
		current := c.primaryEmptyLeaves.Load()
		if current == 0 ||
			c.primaryEmptyLeaves.CompareAndSwap(current, current-1) {
			return
		}
	}
}

func (c *Table) stagePrimaryState(
	tx *storeio.WriteTransaction,
	old *fileStoreState,
	generation uint64,
	primaryRoot, freeHead storeio.PageRef,
	inlineFree *storeio.InlineFreeDelta,
	documentCount uint64,
) (*fileStoreState, storeio.InlineFreeDelta, error) {
	value, err := c.primaryStateValue(tx, old, generation, primaryRoot, freeHead, inlineFree, documentCount)
	if err != nil {
		return nil, storeio.InlineFreeDelta{}, err
	}
	return c.nextFileState(value.root, value.fileEnd, value.freeHead), *inlineFree, nil
}

func (c *Table) primaryStateValue(
	tx *storeio.WriteTransaction,
	old *fileStoreState,
	generation uint64,
	primaryRoot, freeHead storeio.PageRef,
	inlineFree *storeio.InlineFreeDelta,
	documentCount uint64,
) (fileStoreState, error) {
	if inlineFree == nil || inlineFree.ExternalPrev() != freeHead {
		return fileStoreState{},
			storeio.ErrFreeLogCorrupt
	}
	root := old.root
	root.Generation = generation
	root.DocumentCount = documentCount
	root.NextLogicalID = tx.NextLogicalID()
	root.PrimaryRoot = primaryRoot
	if c.journalID != ([16]byte{}) {
		root.JournalID = c.journalID
	}
	return fileStoreState{root: root, fileEnd: tx.FileEnd(), freeHead: freeHead}, nil
}

func (c *Table) publishStagedPrimaryMutation(
	tx *storeio.WriteTransaction,
	nextState *fileStoreState,
	nextInline storeio.InlineFreeDelta,
	freeLog freeLogCommit,
	route storeio.ResidentPrimaryRoute,
	nextLeaf storeio.PageRef,
	preparedExact primaryExactPrepared,
) error {
	absorbedStart := len(c.retirementAbsorbed)
	publish := func(retiring bool) error {
		if retiring {
			absorbed := c.retirementAbsorbed
			var err error
			var extracted []storeio.FreeExtent
			extracted, err = tx.PublishInlineRetiring(
				nextState.root, nextInline,
				c.retireRefScratch, c.retireScratch,
				c.neverDurableRetirementOutput(),
			)
			c.retirementAbsorbed = absorbed[:len(extracted)]
			return err
		}
		return tx.PublishInline(nextState.root, nextInline)
	}
	if !c.buffered() {
		if err := publish(false); err != nil {
			return err
		}
		c.finalizeReusable()
		c.commitFreeLog(freeLog)
		c.inlineFree = nextInline
		c.snapshotGate.Lock()
		c.primaryRouter.Load().UpdateLeaf(
			route, nextLeaf, nextState.root.Generation,
		)
		c.installPrimaryExactResidentLocked(preparedExact)
		c.pageValidator.update(nextState)
		c.publishFileState(nextState)
		c.snapshotGate.Unlock()
		return nil
	}

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	if err := publish(retiring); err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed =
			c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	c.primaryRouter.Load().UpdateLeaf(
		route, nextLeaf, nextState.root.Generation,
	)
	c.installPrimaryExactResidentLocked(preparedExact)
	c.pageValidator.update(nextState)
	c.publishFileState(nextState)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	// A snapshot-contended buffered mutation publishes a fresh primary root with no
	// flush, exactly like a materialize. Record it as the checkpoint base so the
	// next materialize allocates past this cut's FileEnd and retires its root, not
	// a stale durableState's. See primaryCheckpointBase.
	c.primaryCheckpointBase = nextState
	return nil
}

// rejoinPrimaryMutationStamps restores the row stamps that the point-mutation
// workspace dropped. path.leaf holds the compact source's rows in key order,
// so the source's rank r is rows[r]. It reports whether the source is stamped.
func (c *Table) rejoinPrimaryMutationStamps(
	path *filePrimaryMutationPath,
	rows []storeio.CommonPrimaryLeafRecord,
) (bool, error) {
	var (
		stripe storeio.CompactPrimaryStripeView
		ok     bool
	)
	switch {
	case len(path.compactSource) != 0:
		stripe, ok = storeio.AdmittedCompactPrimaryStripe(
			path.compactSource, c.storeID, path.leaf.Header().Bucket,
		)
	case len(path.leafLease.Page()) != 0 &&
		storeio.PrimaryLeafClass(path.leafLease.Page()) == storeio.CommonPrimaryLeafCompact:
		stripe, ok = storeio.AdmittedCachedCompactPrimaryStripePage(
			path.leafLease.Header(), path.leafLease.Page(), c.storeID, path.leafRoute.Bucket,
		)
	default:
		return false, nil
	}
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if !stripe.HasStamps() {
		return false, nil
	}
	if stripe.Len() != len(rows) {
		return true, fmt.Errorf(
			"%w: stamped workspace has %d rows, source %d",
			storeio.ErrCommonPrimaryLeafCorrupt, len(rows), stripe.Len(),
		)
	}
	for rank := range rows {
		stamp, _ := stripe.StampAt(rank)
		rows[rank].SetStamp(stamp)
	}
	return true, nil
}
