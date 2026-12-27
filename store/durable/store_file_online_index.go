package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// ErrIndexBuildInProgress reports a second online index declaration against a
// table that is already reconciling and publishing another one.
var ErrIndexBuildInProgress = errors.New(
	"vibedb: durable table index build is already in progress",
)

type onlineIndexBuild struct {
	exact    *store.ExactIndex
	unique   bool
	buckets  map[storeio.BucketID]onlineIndexBucket
	nextRank int
	// order is that of the buckets' terms, for as long as none has changed since
	// validateUnique needed it.
	order *onlineIndexOrder
	// owners names the bucket with each term of a unique build.
	owners onlineUniqueOwners
	// uniqueDuplicate is the term a failed validateUnique found on more than
	// one row, with the rows each bucket held. The closing step decides from
	// the moved buckets alone whether the duplicate is still current.
	uniqueDuplicate     string
	uniqueDuplicateRows map[storeio.BucketID]int
	scratch             onlineIndexScratch
}

const onlineIndexRouteCheckBudget = 64

// CreateIndex builds and atomically publishes an exact index over a live
// table. Reads and writes continue during the scan. The builder repeatedly
// reconciles one primary leaf per bounded writer hold and retains leaves whose
// immutable references remain current. Publication proceeds only while the
// writer observes the same leaf vector, so no mutation-side change log or
// steady-state branch is required. The table's fixed transaction and
// resident arenas must already admit maintenance of the additional physical
// index; a deliberately tight configuration fails with
// ErrPrimaryCutoverUnsupported instead of growing steady-state resources. A
// definition with Unique set receives the same build validation and durable
// mutation enforcement as CreateUniqueIndex.
func (c *Table) CreateIndex(
	definition store.IndexDefinition,
) (store.IndexInfo, error) {
	return c.createIndexContext(
		context.Background(), definition, definition.Unique,
	)
}

// CreateIndexContext is CreateIndex with cancellation between bounded leaf
// visits and before the atomic publication transaction.
func (c *Table) CreateIndexContext(
	ctx context.Context,
	definition store.IndexDefinition,
) (store.IndexInfo, error) {
	return c.createIndexContext(ctx, definition, definition.Unique)
}

// CreateUniqueIndex builds and atomically publishes an exact index only when
// every existing non-NULL canonical term belongs to at most one live row. A
// compound term containing NULL is exempt, matching SQL unique-constraint
// semantics. The published durable alias is enforced on later writes.
func (c *Table) CreateUniqueIndex(
	definition store.IndexDefinition,
) (store.IndexInfo, error) {
	definition.Unique = true
	return c.createIndexContext(context.Background(), definition, true)
}

// CreateUniqueIndexContext is CreateUniqueIndex with cancellation between
// bounded leaf visits and before the atomic publication transaction. Once
// published, the durable unique alias is enforced on later point, batch, bulk,
// and recovery writes.
func (c *Table) CreateUniqueIndexContext(
	ctx context.Context,
	definition store.IndexDefinition,
) (store.IndexInfo, error) {
	definition.Unique = true
	return c.createIndexContext(ctx, definition, true)
}

func (c *Table) createIndexContext(
	ctx context.Context,
	definition store.IndexDefinition,
	unique bool,
) (store.IndexInfo, error) {
	return c.createIndexOwned(ctx, indexDDLOwner{}, definition, unique)
}

func (c *Table) createIndexOwned(
	ctx context.Context,
	owner indexDDLOwner,
	definition store.IndexDefinition,
	unique bool,
) (store.IndexInfo, error) {
	definition.Unique = unique
	if c == nil {
		return store.IndexInfo{}, ErrClosed
	}
	if err := owner.admit(c); err != nil {
		return store.IndexInfo{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return store.IndexInfo{}, err
	}
	// Tin declarations take the declare-only path below: postings build
	// lazily per generation on first query use, so publication only persists
	// the declaration, after repartitioning wide stripes into the 256-slot
	// geometry pruned masks address. Routing here (before the build slot)
	// keeps the exact pipeline from ever compiling a tin definition as
	// exact.
	if definition.Kind == store.IndexTin {
		return c.createTinIndexContext(ctx, owner, definition)
	}
	if !c.onlineIndexBuild.CompareAndSwap(false, true) {
		return store.IndexInfo{}, ErrIndexBuildInProgress
	}
	defer c.onlineIndexBuild.Store(false)

	owner.lock(c)
	if c.closed {
		owner.unlock(c)
		return store.IndexInfo{}, ErrClosed
	}
	if c.options.OpaqueValues {
		owner.unlock(c)
		return store.IndexInfo{}, fmt.Errorf(
			"%w: opaque values do not support JSON indexes",
			ErrPrimaryCutoverUnsupported,
		)
	}
	// An unindexed full compact stripe may keep its newest rows in the bounded
	// overlay with temporary posting slots. Those slots are local to the
	// overlay and may overlap every slot in the full physical stripe, so an
	// online exact scan must first fold that suffix into a wide physical leaf.
	// The repartitioner can then split the wide leaf into the exact index's
	// 256-slot geometry before any bucket is captured.
	if c.packedLogicalCutPending() || c.overlay().hasPending() {
		err := c.materializePrimaryOverlayPressureLocked()
		if err != nil {
			if err = owner.relieve(c, err); err == nil {
				err = c.materializePrimaryOverlayPressureLocked()
			}
		}
		if err != nil {
			owner.unlock(c)
			return store.IndexInfo{}, err
		}
	}
	if _, exists := lookupIndexNameID(c.options.indexNameIDs, definition.Name); exists {
		owner.unlock(c)
		return store.IndexInfo{}, store.ErrIndexExists
	}
	candidateOptions := c.options.Options
	candidateOptions.Indexes = append(
		slices.Clone(c.options.Indexes), store.IndexDefinition{
			Name: definition.Name, Paths: slices.Clone(definition.Paths),
			Unique: definition.Unique,
		},
	)
	// Re-normalization rebuilds the canonical catalog from Indexes alone,
	// so declared tin definitions ride along here or the published catalog
	// would silently drop them.
	candidateOptions.Indexes = append(
		candidateOptions.Indexes, slices.Clone(c.options.tinIndexes)...,
	)
	candidate, err := candidateOptions.normalized()
	if err != nil {
		owner.unlock(c)
		return store.IndexInfo{}, err
	}
	// The committer and fixed free-space arenas were constructed with the
	// original batch ceiling. Online publication and all currently supported
	// indexed mutations fit below that ceiling; retaining it avoids pretending
	// that immutable process resources grew with the catalog.
	if candidate.singleDocumentTransactionPages > c.options.maxTransactionPages {
		owner.unlock(c)
		return store.IndexInfo{}, fmt.Errorf(
			"%w: existing transaction arena cannot admit this index",
			ErrPrimaryCutoverUnsupported,
		)
	}
	candidate.maxTransactionPages = c.options.maxTransactionPages
	// Free-fold arenas are fixed, pointer-free process resources. A lower fold
	// ceiling is always safe (it rebuilds fewer free-image pages per
	// transaction). Indexed batches use the same arenas admitted at Create, so
	// retain both ceilings rather than growing heap-backed scratch at cutover.
	candidate.singleDocumentFreeFoldLimit =
		c.options.singleDocumentFreeFoldLimit
	candidate.freeFoldLimit = c.options.freeFoldLimit
	targetID, _ := lookupIndexNameID(candidate.indexNameIDs, definition.Name)
	target := candidate.indexes[targetID]
	oldTarget := exactIndexID(c.options.indexes, target)
	router := c.primaryRouter.Load()
	if router == nil {
		owner.unlock(c)
		return store.IndexInfo{}, storeio.ErrSegmentedTabletRouterCorrupt
	}
	routeCount := router.Len()
	owner.unlock(c)

	if oldTarget >= 0 && !unique {
		// A differently named index over the same ordered path vector is a
		// logical alias. It needs only a catalog/root transaction; no document
		// scan and no duplicate physical bytes.
		if err := ctx.Err(); err != nil {
			return store.IndexInfo{}, err
		}
		owner.lock(c)
		err = owner.publish(c, candidate, nil, targetID, nil, nil)
		owner.unlock(c)
		if err != nil {
			return store.IndexInfo{}, err
		}
		return onlineIndexInfo(definition), nil
	}

	build := &onlineIndexBuild{
		exact: target, unique: unique,
		buckets: make(
			map[storeio.BucketID]onlineIndexBucket, routeCount,
		),
	}
	// Leaves of a table without exact indexes may hold more rows than postings
	// address. Split those first, so that the scan meets each leaf once.
	owner.lock(c)
	err = c.repartitionPrimaryForExactIndexOwnedLocked(ctx, owner)
	owner.unlock(c)
	if err != nil {
		return store.IndexInfo{}, err
	}
	if err := build.scanSettled(ctx, c, owner); err != nil {
		return store.IndexInfo{}, err
	}
	// Scan the other buckets one by one under the writer.
	for {
		if err := ctx.Err(); err != nil {
			return store.IndexInfo{}, err
		}
		owner.lock(c)
		if err := owner.checkpointIfDue(c); err != nil {
			owner.unlock(c)
			return store.IndexInfo{}, err
		}
		complete, reconcileErr := build.reconcileOneLocked(c)
		if reconcileErr != nil {
			// The bucket is visited again after the group checkpoint.
			reconcileErr = owner.relieve(c, reconcileErr)
		}
		owner.unlock(c)
		if reconcileErr != nil {
			return store.IndexInfo{}, reconcileErr
		}
		if complete {
			break
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return store.IndexInfo{}, err
		}
		var uniqueErr error
		if unique {
			uniqueErr = build.validateUnique()
		}
		if onlineIndexAfterValidateHook != nil {
			onlineIndexAfterValidateHook()
		}

		// Bring the scan current under the writer. The work is proportional
		// to the buckets that moved since their previous scan.
		owner.lock(c)
		if err = owner.flushPendingForStructural(c); err != nil {
			owner.unlock(c)
			return store.IndexInfo{}, err
		}
		changes, reconcileErr := build.reconcileChangedLocked(c, nil)
		if reconcileErr != nil {
			owner.unlock(c)
			return store.IndexInfo{}, reconcileErr
		}
		if uniqueErr != nil {
			current := build.duplicateCurrent(changes)
			owner.unlock(c)
			if current {
				return store.IndexInfo{}, uniqueErr
			}
			continue
		}
		if unique {
			if err := build.validateUniqueDelta(changes); err != nil {
				owner.unlock(c)
				return store.IndexInfo{}, err
			}
		}
		if oldTarget >= 0 {
			err = owner.publish(c, candidate, nil, targetID, nil, nil)
			owner.unlock(c)
			if err != nil {
				return store.IndexInfo{}, err
			}
			return onlineIndexInfo(definition), nil
		}
		if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
			owner.unlock(c)
			return store.IndexInfo{}, err
		}
		currentIndexes := c.options.indexes
		currentEpoch := c.primaryEpoch
		if currentEpoch != nil && !currentEpoch.overlayEmpty() {
			owner.unlock(c)
			return store.IndexInfo{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		var epochLease storeio.GenerationLease
		if currentEpoch != nil {
			// The expensive resident preparation runs without the writer. Pin
			// this generation so a concurrent fold may retire currentEpoch but
			// cannot recycle/reset its immutable base while it is being copied.
			var leaseErr error
			epochLease, leaseErr = c.leases.Acquire(c.state.Load().root.Generation)
			if leaseErr != nil {
				owner.unlock(c)
				return store.IndexInfo{}, leaseErr
			}
		}
		fresh := c.takePrimaryExactEpochLocked(len(candidate.indexes))
		owner.unlock(c)

		prepared, err := build.prepareResident(
			c, currentIndexes, currentEpoch, candidate, targetID, fresh,
		)
		epochLease.Release()
		if err == nil && onlineIndexAfterPrepareHook != nil {
			onlineIndexAfterPrepareHook()
		}
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			owner.lock(c)
			c.recycleUnpublishedOnlineEpochLocked(fresh)
			owner.unlock(c)
			return store.IndexInfo{}, err
		}
		// Write the base's packs into a reserved region without the writer,
		// so the publication stages only what the closing fold re-cuts.
		staging, err := c.stageOnlineIndexOffWriter(owner, prepared.epoch, targetID)
		if err == nil && onlineIndexAfterStageHook != nil {
			if err = onlineIndexAfterStageHook(); err != nil {
				err = errors.Join(err, c.abandonOnlineIndexStaging(owner, staging))
			}
		}
		if err != nil {
			owner.lock(c)
			c.recycleUnpublishedOnlineEpochLocked(prepared.epoch)
			owner.unlock(c)
			return store.IndexInfo{}, err
		}

		// Close: fold in what moved while the base was prepared, then
		// publish. This never retries, so the build terminates at any write
		// rate.
		owner.lock(c)
		if err = owner.flushPendingForStructural(c); err != nil {
			c.recycleUnpublishedOnlineEpochLocked(prepared.epoch)
			owner.unlock(c)
			return store.IndexInfo{}, errors.Join(err, c.abandonOnlineIndexStaging(owner, staging))
		}
		closed, err := build.closeLocked(c, prepared.epoch, candidate, targetID)
		if err != nil {
			owner.unlock(c)
			return store.IndexInfo{}, errors.Join(err, c.abandonOnlineIndexStaging(owner, staging))
		}
		err = owner.publish(c, candidate, &closed, targetID, nil, staging)
		if err != nil && closed.epoch != nil {
			c.recycleUnpublishedOnlineEpochLocked(closed.epoch)
		}
		owner.unlock(c)
		if err != nil {
			return store.IndexInfo{}, errors.Join(err, c.abandonOnlineIndexStaging(owner, staging))
		}
		return onlineIndexInfo(definition), nil
	}
}

// createTinIndexContext declares a full-text index and atomically publishes
// its catalog declaration. Postings build lazily per generation on first
// query use (buildTinSnapshot scans the executing generation once), so
// unlike the exact path there is no document scan, no repartition, and no
// physical index: publication is always the alias-only lane. The build slot
// still serializes concurrent DDL, and generation publication still fences
// readers, so a concurrent query never observes a half-declared index.
func (c *Table) createTinIndexContext(
	ctx context.Context,
	owner indexDDLOwner,
	definition store.IndexDefinition,
) (store.IndexInfo, error) {
	if c == nil {
		return store.IndexInfo{}, ErrClosed
	}
	if err := owner.admit(c); err != nil {
		return store.IndexInfo{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return store.IndexInfo{}, err
	}
	// Fail fast on shape before claiming the build slot or touching arenas:
	// exactly one path, no uniqueness, compilable pointer.
	if _, err := store.CompileTinDefinition(definition); err != nil {
		return store.IndexInfo{}, err
	}
	if !c.onlineIndexBuild.CompareAndSwap(false, true) {
		return store.IndexInfo{}, ErrIndexBuildInProgress
	}
	defer c.onlineIndexBuild.Store(false)

	owner.lock(c)
	if c.closed {
		owner.unlock(c)
		return store.IndexInfo{}, ErrClosed
	}
	if c.options.OpaqueValues {
		owner.unlock(c)
		return store.IndexInfo{}, fmt.Errorf(
			"%w: opaque values do not support JSON indexes",
			ErrPrimaryCutoverUnsupported,
		)
	}
	if _, exists := lookupIndexNameID(c.options.indexNameIDs, definition.Name); exists {
		owner.unlock(c)
		return store.IndexInfo{}, store.ErrIndexExists
	}
	for _, existing := range c.options.tinIndexes {
		if existing.Name == definition.Name {
			owner.unlock(c)
			return store.IndexInfo{}, store.ErrIndexExists
		}
	}
	// Tin masks address the same 256-slot leaf geometry exact postings do,
	// so declaring tin repartitions scan-oriented stripes first, exactly
	// like the exact online build below. Without it a tin-only table
	// keeps arbitrarily wide leaves its probes could never address, and
	// every query would decline to the full scan.
	if err := c.repartitionPrimaryForExactIndexOwnedLocked(ctx, owner); err != nil {
		owner.unlock(c)
		return store.IndexInfo{}, err
	}
	// Re-normalization rebuilds the canonical catalog from Indexes alone,
	// so the new declaration rides with the existing tin definitions; the
	// normalizer splits the tin family back out and rejects any name the
	// early checks above could not see.
	candidateOptions := c.options.Options
	candidateOptions.Indexes = append(
		slices.Clone(c.options.Indexes), store.IndexDefinition{
			Name: definition.Name, Paths: slices.Clone(definition.Paths),
			Kind: store.IndexTin,
		},
	)
	candidateOptions.Indexes = append(
		candidateOptions.Indexes, slices.Clone(c.options.tinIndexes)...,
	)
	candidate, err := candidateOptions.normalized()
	if err != nil {
		owner.unlock(c)
		return store.IndexInfo{}, err
	}
	// The published catalog is one catalog-only transaction: it fits below
	// the exact-build ceiling by construction, but the arena guards still
	// apply — a table that cannot admit its own catalog cannot grow one.
	if candidate.singleDocumentTransactionPages > c.options.maxTransactionPages {
		owner.unlock(c)
		return store.IndexInfo{}, fmt.Errorf(
			"%w: existing transaction arena cannot admit this index",
			ErrPrimaryCutoverUnsupported,
		)
	}
	candidate.maxTransactionPages = c.options.maxTransactionPages
	candidate.singleDocumentFreeFoldLimit =
		c.options.singleDocumentFreeFoldLimit
	candidate.freeFoldLimit = c.options.freeFoldLimit
	owner.unlock(c)
	if err := ctx.Err(); err != nil {
		return store.IndexInfo{}, err
	}
	// Alias-only publication names no exact target: the exact set is
	// unchanged, so there may be no exact index at all. Target zero is a
	// placeholder the publication ignores on the alias lane.
	owner.lock(c)
	err = owner.publish(c, candidate, nil, 0, nil, nil)
	owner.unlock(c)
	if err != nil {
		return store.IndexInfo{}, err
	}
	return tinDeclaredIndexInfo(definition), nil
}

// tinDeclaredIndexInfo reports a newly declared tin index in catalog form.
// The declaration is usable immediately: the first query over a generation
// builds that generation's postings, exactly like the heap sidecar.
func tinDeclaredIndexInfo(definition store.IndexDefinition) store.IndexInfo {
	info := store.IndexInfo{
		Name: definition.Name, Kind: store.IndexTin, State: store.IndexReady,
		ColumnCount: 1,
	}
	if len(definition.Paths) == 1 {
		info.Columns[0] = definition.Paths[0]
	}
	return info
}

// repartitionPrimaryForExactIndexOwnedLocked converts scan-oriented unindexed
// stripes into the exact index's 256-slot geometry. The caller holds writer on
// entry and return, but each slice releases it before cancellation checks and
// does at most onlineIndexRouteCheckBudget leaf checks and one structural
// partition. The pass walks forward by key, not by rank: a partition or a
// concurrent split replaces the routing vector and shifts every later rank,
// but the keys already verified stay behind the cursor, so the pass finishes
// after one visit per leaf plus one per partition at any write rate.
func (c *Table) repartitionPrimaryForExactIndexOwnedLocked(
	ctx context.Context,
	owner indexDDLOwner,
) error {
	// cursor is the lower fence of the first leaf not yet verified; nil is
	// the table floor.
	var cursor []byte
	for {
		owner.unlock(c)
		err := ctx.Err()
		owner.lock(c)
		if err != nil {
			return err
		}
		if c.closed {
			return ErrClosed
		}
		if err := owner.admit(c); err != nil {
			return err
		}
		router := c.primaryRouter.Load()
		if router == nil {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		rank := 0
		if cursor != nil {
			route, ok := router.Route(cursor)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rank = route.Rank()
		}
		var splitKey []byte
		for checked := 0; rank < router.Len() && checked < onlineIndexRouteCheckBudget; checked++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			lease, err := router.AcquireLeaf(c.cache, route)
			if err != nil {
				return err
			}
			stripe, admitted := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), c.storeID, route.Bucket,
			)
			if !admitted {
				lease.Release()
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
				var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
				key, decoded := stripe.AppendKey(
					keyScratch[:0], stripe.Len()/2,
				)
				if !decoded {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
				splitKey = append(splitKey, key...)
				lease.Release()
				break
			}
			lease.Release()
			upper, more := router.UpperFence(route)
			if !more {
				return nil
			}
			cursor = append(cursor[:0], upper...)
			rank++
		}
		if splitKey == nil {
			if rank >= router.Len() {
				return nil
			}
			continue
		}
		// The cursor stays at the partitioned stripe's lower fence: its first
		// part keeps that fence, and a partial partition is revisited.
		if err := owner.checkpointIfDue(c); err != nil {
			return err
		}
		handled, err := c.partitionPrimaryTabletForIndex(splitKey)
		if err == nil && !handled {
			err = c.partitionPrimaryLeafForIndex(splitKey)
		}
		if err != nil {
			if err = owner.relieve(c, err); err != nil {
				return err
			}
		}
	}
}

func (c *Table) recycleUnpublishedOnlineEpochLocked(
	epoch *primaryExactEpoch,
) {
	c.returnPrimaryExactEpochLocked(epoch)
}

func onlineIndexInfo(definition store.IndexDefinition) store.IndexInfo {
	info := store.IndexInfo{
		Name: definition.Name, Kind: store.IndexExact, State: store.IndexReady,
		Unique:      definition.Unique,
		TotalChunks: 1, CoveredChunks: 1,
		ColumnCount: uint8(len(definition.Paths)),
	}
	copy(info.Columns[:], definition.Paths)
	return info
}

func exactIndexID(indexes []*store.ExactIndex, target *store.ExactIndex) int {
	for indexID, exact := range indexes {
		if exactIndexSpecsEqual(exact, target) {
			return indexID
		}
	}
	return -1
}

func exactIndexSpecsEqual(a, b *store.ExactIndex) bool {
	if a == nil || b == nil || a.N != b.N {
		return false
	}
	for i := 0; i < int(a.N); i++ {
		if a.Specs[i] != b.Specs[i] {
			return false
		}
	}
	return true
}

func (b *onlineIndexBuild) reconcileOneLocked(
	c *Table,
) (bool, error) {
	if c.closed {
		return false, ErrClosed
	}
	state := c.state.Load()
	router := c.primaryRouter.Load()
	if router == nil {
		return false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	checked := 0
	for b.nextRank < router.Len() &&
		checked < onlineIndexRouteCheckBudget {
		route, ok := router.RouteAtRank(b.nextRank)
		if !ok {
			return false, storeio.ErrSegmentedTabletRouterCorrupt
		}
		b.nextRank++
		checked++
		overlayVersion := c.overlay().bucketVersion(
			route.Bucket, state.root.Generation,
		)
		if previous, exists := b.buckets[route.Bucket]; exists &&
			previous.ref == route.Ref &&
			previous.overlayVersion == overlayVersion {
			continue
		}
		bucket, err := b.scanBucket(c, state, router, route)
		if err == errOnlineIndexWideBucket {
			// The split replaces the routing vector; the pass continues from
			// the same rank over the new vector.
			b.nextRank--
			return false, c.partitionPrimaryLeafForIndex(b.scratch.splitKey)
		}
		if err != nil {
			return false, err
		}
		b.buckets[route.Bucket] = bucket
		return false, nil
	}
	if b.nextRank < router.Len() {
		return false, nil
	}
	b.nextRank = 0
	if len(b.buckets) != router.Len() {
		present := make(map[storeio.BucketID]struct{}, router.Len())
		for rank := 0; rank < router.Len(); rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return false, storeio.ErrSegmentedTabletRouterCorrupt
			}
			present[route.Bucket] = struct{}{}
		}
		for bucketID := range b.buckets {
			if _, ok := present[bucketID]; !ok {
				delete(b.buckets, bucketID)
			}
		}
	}
	return true, nil
}

func (b *onlineIndexBuild) scanBucket(
	c *Table,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	route storeio.ResidentPrimaryRoute,
) (onlineIndexBucket, error) {
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return onlineIndexBucket{}, err
	}
	defer lease.Release()
	return b.scanLeaf(c, state, &lease, route, c.overlay(), &b.scratch)
}

// scanLeaf derives the terms of a leaf and of its rows in overlay, which is nil
// when none wait. It then needs no writer.
func (b *onlineIndexBuild) scanLeaf(
	c *Table, state *fileStoreState, lease *storeio.PageLease, route storeio.ResidentPrimaryRoute,
	overlay *primaryUnifiedOverlay, work *onlineIndexScratch,
) (bucket onlineIndexBucket, err error) {
	bucket.ref = route.Ref
	if overlay != nil {
		bucket.overlayVersion = overlay.bucketVersion(route.Bucket, state.root.Generation)
	}
	work.reset()
	var (
		components [store.MaxIndexColumns]storeio.IndexTermComponent
		canonical  [storeio.IndexTermMaxKeyBytes]byte
		overflow   = work.overflow[:0]
		scratch    = work.value[:0]
	)
	defer func() {
		work.overflow = overflow[:0]
		work.value = scratch[:0]
	}()
	bounds := c.primaryLeafBounds(state)
	visit := func(slot uint8, raw []byte, outOfLine bool) error {
		if outOfLine {
			var resolveErr error
			overflow, resolveErr = c.appendPrimaryOverflowValue(
				overflow[:0],
				storeio.DecodePrimaryOverflowRef(raw), bounds,
			)
			if resolveErr != nil {
				return resolveErr
			}
			raw = overflow
		}
		quadrant := slot >> 6
		bit := uint64(1) << uint(slot&63)
		bucket.live[quadrant] |= bit
		key, present, termErr := appendOnlineIndexDocumentTerm(
			canonical[:0], components[:], b.exact, c.TypedTupleSchema(), raw, b.unique,
		)
		if termErr != nil || !present {
			return termErr
		}
		work.add(key, slot)
		return nil
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), state.root.StoreID, route.Bucket,
	)
	if !ok {
		return onlineIndexBucket{}, storeio.ErrPrimaryExactIndexCorrupt
	}
	if stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
		// Writes to a table without exact indexes may grow stripes past the
		// 256-slot geometry postings address. The caller splits this one
		// under the writer and rescans its halves.
		var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		key, decoded := stripe.AppendKey(keyScratch[:0], stripe.Len()/2)
		if !decoded {
			return onlineIndexBucket{}, storeio.ErrCommonPrimaryLeafCorrupt
		}
		work.splitKey = append(work.splitKey[:0], key...)
		return onlineIndexBucket{}, errOnlineIndexWideBucket
	}
	var overlayIndexes [storeio.CommonPrimaryLeafWideSlots]uint32
	if overlay == nil {
		if done, err := b.scanColumns(&stripe, &bucket.live, work); err != nil {
			return onlineIndexBucket{}, err
		} else if done {
			bucket.postings, bucket.keys = work.postings()
			return bucket, nil
		}
		work.reset()
		bucket.live = [4]uint64{}
	}
	overlayCount := 0
	if overlay != nil {
		var overlayErr error
		overlayCount, overlayErr = overlay.latestBucketRecords(
			&overlayIndexes, route.Bucket, state.root.Generation,
		)
		if overlayErr != nil {
			return onlineIndexBucket{}, errors.Join(
				storeio.ErrPrimaryExactIndexCorrupt, overlayErr,
			)
		}
	}
	baseRank, overlayAt := 0, 0
	var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	for baseRank < stripe.Len() || overlayAt < overlayCount {
		var baseKey, baseValue []byte
		baseOverflow := false
		if baseRank < stripe.Len() {
			var valueOK bool
			if overlayAt < overlayCount {
				var keyOK bool
				baseKey, keyOK = stripe.AppendKey(keyScratch[:0], baseRank)
				if !keyOK {
					return onlineIndexBucket{},
						storeio.ErrPrimaryExactIndexCorrupt
				}
			}
			baseValue, baseOverflow, valueOK = stripe.AppendRawValue(scratch[:0], baseRank)
			if !valueOK {
				return onlineIndexBucket{},
					storeio.ErrPrimaryExactIndexCorrupt
			}
			scratch = baseValue
		}
		var record *primaryUnifiedOverlayRecord
		var overlayKey []byte
		if overlayAt < overlayCount {
			record = &overlay.records[overlayIndexes[overlayAt]]
			keyEnd := record.keyOffset + uint32(record.keyLen)
			if keyEnd > uint32(len(overlay.arena)) {
				return onlineIndexBucket{},
					storeio.ErrPrimaryExactIndexCorrupt
			}
			overlayKey = overlay.arena[record.keyOffset:keyEnd:keyEnd]
		}
		order := 0
		switch {
		case baseRank >= stripe.Len():
			order = 1
		case overlayAt >= overlayCount:
			order = -1
		default:
			order = bytes.Compare(baseKey, overlayKey)
		}
		if order < 0 {
			slot, slotOK := stripe.PostingSlot(baseRank)
			if !slotOK {
				return onlineIndexBucket{}, storeio.ErrPrimaryExactIndexCorrupt
			}
			err = visit(slot, baseValue, baseOverflow)
			if err != nil {
				return onlineIndexBucket{}, err
			}
			baseRank++
			continue
		}
		if record.kind == primaryUnifiedOverlayPut {
			valueEnd := record.valueOff + record.valueLen
			if record.valueLen == 0 ||
				valueEnd > uint32(len(overlay.arena)) {
				return onlineIndexBucket{},
					storeio.ErrPrimaryExactIndexCorrupt
			}
			err = visit(
				record.slot,
				overlay.arena[record.valueOff:valueEnd:valueEnd],
				false,
			)
			if err != nil {
				return onlineIndexBucket{}, err
			}
		} else if record.kind != primaryUnifiedOverlayDelete {
			return onlineIndexBucket{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		overlayAt++
		if order == 0 {
			baseRank++
		}
	}
	bucket.postings, bucket.keys = work.postings()
	return bucket, nil
}

func appendOnlineIndexDocumentTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	vrtSchema *TypedTupleSchema,
	raw []byte,
	unique bool,
) ([]byte, bool, error) {
	if vrtSchema != nil && IsTypedTuple(raw) {
		return appendVRT1ExactTermWithMode(dst, components, exact, vrtSchema, raw, false)
	}
	if !unique {
		return appendPrimaryExactDocumentTerm(dst, components, exact, raw)
	}
	prefixLen := 0
	stillPrefix := true
	for i := 0; i < int(exact.N); i++ {
		value, found, err := exact.Paths[i].GetRawTrusted(raw)
		if err != nil {
			return dst, false, err
		}
		if !found {
			stillPrefix = false
			continue
		}
		component, ok := primaryExactComponent(value)
		if !ok {
			return dst, false, fmt.Errorf(
				"%w: unique index path %q resolves to a container",
				store.ErrIndexScalar, exact.Specs[i],
			)
		}
		if stillPrefix {
			components[prefixLen] = component
			prefixLen++
		}
	}
	if prefixLen == 0 {
		return dst, false, nil
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:prefixLen])
	if !ok {
		return dst, false, fmt.Errorf(
			"%w: exact term exceeds ordered-primary bound",
			ErrPrimaryCutoverUnsupported,
		)
	}
	return key, true, nil
}

func (b *onlineIndexBuild) prepareResident(
	c *Table,
	currentIndexes []*store.ExactIndex,
	currentEpoch *primaryExactEpoch,
	candidate normalizedFileStoreOptions,
	targetID uint32,
	fresh *primaryExactEpoch,
) (primaryExactPrepared, error) {
	if fresh == nil {
		return primaryExactPrepared{}, storeio.ErrInvalidWrite
	}
	var live map[uint32]uint64
	if currentEpoch != nil && currentEpoch.live != nil {
		live = make(map[uint32]uint64, len(currentEpoch.live.slots))
		for at := range currentEpoch.live.slots {
			slot := &currentEpoch.live.slots[at]
			if slot.occupied && slot.word != 0 {
				live[slot.tileID] = slot.word
			}
		}
		for bucketID, bucket := range b.buckets {
			for quadrant, bits := range bucket.live {
				tileID := uint32(bucketID)<<2 | uint32(quadrant)
				if live[tileID] != bits {
					return primaryExactPrepared{},
						storeio.ErrPrimaryExactIndexCorrupt
				}
			}
		}
	} else {
		liveCount := 0
		for _, bucket := range b.buckets {
			for _, bits := range bucket.live {
				if bits != 0 {
					liveCount++
				}
			}
		}
		live = make(map[uint32]uint64, liveCount)
		for bucketID, bucket := range b.buckets {
			for quadrant, bits := range bucket.live {
				if bits == 0 {
					continue
				}
				tileID := uint32(bucketID)<<2 | uint32(quadrant)
				live[tileID] = bits
			}
		}
	}
	fresh.live = newPrimaryLiveTableWords(live)
	fresh.baseGen = 0
	for candidateID, candidateIndex := range candidate.indexes {
		if uint32(candidateID) == targetID {
			leaves, cutErr := b.cutLeaves(c, fresh, fresh.exact[candidateID].leaves[:0])
			if cutErr != nil {
				return primaryExactPrepared{}, cutErr
			}
			fresh.exact[candidateID].leaves = leaves
			continue
		}
		oldID := exactIndexID(
			currentIndexes, candidateIndex,
		)
		if oldID < 0 || currentEpoch == nil ||
			oldID >= len(currentEpoch.exact) {
			continue
		}
		old := &currentEpoch.exact[oldID]
		resident := &fresh.exact[candidateID]
		resident.leaves = resident.leaves[:0]
		for leafAt := range old.leaves {
			carried := old.leaves[leafAt]
			carried.view = carried.view.WithLive(fresh.live.lookup)
			resident.leaves = append(resident.leaves, carried)
		}
		resident.catalog = append(
			resident.catalog[:0], old.catalog...,
		)
	}
	return primaryExactPrepared{active: true, epoch: fresh}, nil
}
