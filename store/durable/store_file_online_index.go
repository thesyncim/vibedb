package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	mathbits "math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ErrIndexBuildInProgress reports a second online index declaration against a
// table that is already reconciling and publishing another one.
var ErrIndexBuildInProgress = errors.New(
	"vibedb: durable table index build is already in progress",
)

type onlineIndexBucket struct {
	ref            storeio.PageRef
	overlayVersion uint64
	live           [4]uint64
	terms          map[string]uint16
	termMasks      [][4]uint64
	keyArena       []byte
}

type onlineIndexTermEntry struct {
	key    string
	termID uint16
}

type onlineIndexTermSource struct {
	bucket    storeio.BucketID
	entries   []onlineIndexTermEntry
	termMasks [][4]uint64
	at        int
}

type onlineIndexTermHeap struct {
	sources []onlineIndexTermSource
	order   []int
}

func (h *onlineIndexTermHeap) less(left, right int) bool {
	a := &h.sources[h.order[left]]
	b := &h.sources[h.order[right]]
	aKey := a.entries[a.at].key
	bKey := b.entries[b.at].key
	return aKey < bKey || aKey == bKey && a.bucket < b.bucket
}

func (h *onlineIndexTermHeap) push(source int) {
	h.order = append(h.order, source)
	at := len(h.order) - 1
	for at > 0 {
		parent := (at - 1) >> 1
		if !h.less(at, parent) {
			break
		}
		h.order[at], h.order[parent] = h.order[parent], h.order[at]
		at = parent
	}
}

func (h *onlineIndexTermHeap) pop() int {
	source := h.order[0]
	last := len(h.order) - 1
	h.order[0] = h.order[last]
	h.order = h.order[:last]
	at := 0
	for {
		left := at*2 + 1
		if left >= len(h.order) {
			break
		}
		smallest := left
		if right := left + 1; right < len(h.order) &&
			h.less(right, left) {
			smallest = right
		}
		if !h.less(smallest, at) {
			break
		}
		h.order[at], h.order[smallest] =
			h.order[smallest], h.order[at]
		at = smallest
	}
	return source
}

type onlineIndexBuild struct {
	exact    *store.ExactIndex
	unique   bool
	buckets  map[storeio.BucketID]onlineIndexBucket
	nextRank int
	// uniqueOwners names, for a unique build, the one bucket holding each
	// non-exempt term when validateUnique last succeeded, stored in pointer-free
	// noscan flat slabs so GC never scans per-term string headers.
	uniqueOwners onlineUniqueOwners
	// uniqueDuplicate is the term a failed validateUnique found on more than
	// one row, with the rows each bucket held. The closing step decides from
	// the moved buckets alone whether the duplicate is still current.
	splitKey            []byte
	uniqueDuplicate     string
	uniqueDuplicateRows map[storeio.BucketID]int
	overflowScratch     []byte
	valueScratch        []byte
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
	if c.packedLogicalCutPending() || c.primaryUnifiedOverlay.hasPending() {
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
	if _, exists := c.options.indexNameIDs[definition.Name]; exists {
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
	targetID := candidate.indexNameIDs[definition.Name]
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
	// Scan every bucket once without holding the writer across buckets.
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
	if _, exists := c.options.indexNameIDs[definition.Name]; exists {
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

// repartitionPrimaryForExactIndexLocked converts scan-oriented unindexed
// stripes into the exact index's 256-slot geometry. The caller holds writer on
// entry and return, but each slice releases it before cancellation checks and
// does at most onlineIndexRouteCheckBudget leaf checks and one structural
// partition. The pass walks forward by key, not by rank: a partition or a
// concurrent split replaces the routing vector and shifts every later rank,
// but the keys already verified stay behind the cursor, so the pass finishes
// after one visit per leaf plus one per partition at any write rate.
func (c *Table) repartitionPrimaryForExactIndexLocked(ctx context.Context) error {
	return c.repartitionPrimaryForExactIndexOwnedLocked(ctx, indexDDLOwner{})
}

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
		if err := c.partitionPrimaryLeafForIndex(splitKey); err != nil {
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
		overlayVersion := c.primaryUnifiedOverlay.bucketVersion(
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
			return false, c.partitionPrimaryLeafForIndex(b.splitKey)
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
	bucket := onlineIndexBucket{
		ref: route.Ref,
		overlayVersion: c.primaryUnifiedOverlay.bucketVersion(
			route.Bucket, state.root.Generation,
		),
		terms:     make(map[string]uint16, 32),
		termMasks: make([][4]uint64, 0, 32),
		keyArena:  make([]byte, 0, 1024),
	}
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return onlineIndexBucket{}, err
	}
	defer lease.Release()
	var (
		components [store.MaxIndexColumns]storeio.IndexTermComponent
		canonical  [storeio.IndexTermMaxKeyBytes]byte
		overflow   = b.overflowScratch[:0]
		scratch    = b.valueScratch[:0]
	)
	defer func() {
		b.overflowScratch = overflow[:0]
		b.valueScratch = scratch[:0]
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
		identity := byteview.String(key)
		termID, exists := bucket.terms[identity]
		if !exists {
			if len(bucket.termMasks) == int(^uint16(0)) {
				return storeio.ErrInvalidWrite
			}
			termID = uint16(len(bucket.termMasks))
			start := len(bucket.keyArena)
			bucket.keyArena = append(bucket.keyArena, key...)
			stored := byteview.String(
				bucket.keyArena[start:len(bucket.keyArena):len(bucket.keyArena)],
			)
			bucket.terms[stored] = termID
			bucket.termMasks = append(
				bucket.termMasks, [4]uint64{},
			)
		}
		bucket.termMasks[termID][quadrant] |= bit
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
		b.splitKey = append(b.splitKey[:0], key...)
		return onlineIndexBucket{}, errOnlineIndexWideBucket
	}
	overlay := c.primaryUnifiedOverlay
	var overlayIndexes [storeio.CommonPrimaryLeafWideSlots]uint16
	overlayCount, overlayErr := overlay.latestBucketRecords(
		&overlayIndexes, route.Bucket, state.root.Generation,
	)
	if overlayErr != nil {
		return onlineIndexBucket{}, errors.Join(
			storeio.ErrPrimaryExactIndexCorrupt, overlayErr,
		)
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
	_ = scratch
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
	terms, err := c.buildOnlineIndexTerms(
		b.buckets, func(tileID uint32) bool {
			_, ok := fresh.live.lookupWord(tileID)
			return ok
		},
	)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	fresh.baseGen = 0
	for candidateID, candidateIndex := range candidate.indexes {
		if uint32(candidateID) == targetID {
			leaves, cutErr := c.foldEmitCutLeaves(
				fresh, terms,
				storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize)),
				fresh.exact[candidateID].leaves[:0], false,
			)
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

// buildOnlineIndexTerms merges sorted per-bucket contributions directly
// into the canonical codec input. It deliberately avoids constructing a second
// complete term->tile map: temporary space is the sorted string headers, the
// merge heap (one entry per leaf), and the final cutter input.
func (c *Table) buildOnlineIndexTerms(
	buckets map[storeio.BucketID]onlineIndexBucket,
	hasLive func(tileID uint32) bool,
) ([]storeio.IndexTermLeafTerm, error) {
	totalContributions := 0
	totalPostings := 0
	for _, bucket := range buckets {
		if len(bucket.terms) == 0 {
			continue
		}
		totalContributions += len(bucket.terms)
		for _, masks := range bucket.termMasks {
			for _, bits := range masks {
				if bits != 0 {
					totalPostings++
				}
			}
		}
	}
	if totalContributions == 0 {
		return nil, nil
	}
	allEntries := make([]onlineIndexTermEntry, 0, totalContributions)
	heap := onlineIndexTermHeap{
		sources: make([]onlineIndexTermSource, 0, len(buckets)),
		order:   make([]int, 0, len(buckets)),
	}
	for bucketID, bucket := range buckets {
		if len(bucket.terms) == 0 {
			continue
		}
		start := len(allEntries)
		for key, termID := range bucket.terms {
			if int(termID) >= len(bucket.termMasks) {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			allEntries = append(allEntries, onlineIndexTermEntry{
				key:    key,
				termID: termID,
			})
		}
		entries := allEntries[start:len(allEntries):len(allEntries)]
		slices.SortFunc(entries, func(a, b onlineIndexTermEntry) int {
			if a.key < b.key {
				return -1
			}
			if a.key > b.key {
				return 1
			}
			return 0
		})
		sourceID := len(heap.sources)
		heap.sources = append(heap.sources, onlineIndexTermSource{
			bucket: bucketID, entries: entries, termMasks: bucket.termMasks,
		})
		heap.push(sourceID)
	}
	if len(heap.order) == 0 {
		return nil, nil
	}

	terms := make(
		[]storeio.IndexTermLeafTerm, 0, min(totalContributions, 1024),
	)
	// Postings outnumber unique terms but their exact count is already known
	// from the contribution walk. One flat arena removes an allocation per
	// high-cardinality term without reserving a worst-case term×tile matrix.
	allPostings := make(
		[]storeio.IndexTermLeafPosting, 0, totalPostings,
	)
	for len(heap.order) != 0 {
		sourceID := heap.pop()
		source := &heap.sources[sourceID]
		key := source.entries[source.at].key
		postingStart := len(allPostings)
		for {
			masks := source.termMasks[source.entries[source.at].termID]
			for quadrant, bits := range masks {
				if bits == 0 {
					continue
				}
				tileID := uint32(source.bucket)<<2 | uint32(quadrant)
				if !hasLive(tileID) {
					return nil, storeio.ErrPrimaryExactIndexCorrupt
				}
				// Ordered-primary postings are chunk-0-only by construction.
				// Supplying that fact lets the canonical leaf builder choose
				// its direct codec without materializing a component payload,
				// exactly like the streamed checkpoint fold.
				allPostings = append(allPostings, storeio.IndexTermLeafPosting{
					Posting: storeio.TermPosting{
						TileID: tileID,
						Rows:   uint16(mathbits.OnesCount64(bits)),
					},
					Live:       &primaryExactChunk0LiveSentinel,
					Chunk0Bits: bits, Chunk0Only: true,
				})
			}
			source.at++
			if source.at < len(source.entries) {
				heap.push(sourceID)
			}
			if len(heap.order) == 0 {
				break
			}
			next := &heap.sources[heap.order[0]]
			if next.entries[next.at].key != key {
				break
			}
			sourceID = heap.pop()
			source = &heap.sources[sourceID]
		}
		record, ok := storeio.OpenIndexTermKeyRecord(
			c.storeID, byteview.Bytes(key),
		)
		if !ok {
			return nil, fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		terms = append(terms, storeio.IndexTermLeafTerm{
			Key:      record,
			Postings: allPostings[postingStart:len(allPostings):len(allPostings)],
		})
	}
	return terms, nil
}

// validateUnique performs a k-way merge over the per-primary-leaf canonical
// terms captured by the stable online build. It caps the row count at two and
// therefore does not need a second term-to-posting map. SQL unique constraints
// permit any number of rows when at least one compound component is NULL.
func (b *onlineIndexBuild) validateUnique() error {
	totalContributions := 0
	for _, bucket := range b.buckets {
		totalContributions += len(bucket.terms)
	}
	var owners onlineUniqueOwners
	owners.reserve(totalContributions)
	if totalContributions == 0 {
		b.uniqueOwners = owners
		return nil
	}
	allEntries := make([]onlineIndexTermEntry, 0, totalContributions)
	heap := onlineIndexTermHeap{
		sources: make([]onlineIndexTermSource, 0, len(b.buckets)),
		order:   make([]int, 0, len(b.buckets)),
	}
	for bucketID, bucket := range b.buckets {
		if len(bucket.terms) == 0 {
			continue
		}
		start := len(allEntries)
		for key, termID := range bucket.terms {
			if int(termID) >= len(bucket.termMasks) {
				return storeio.ErrPrimaryExactIndexCorrupt
			}
			allEntries = append(allEntries, onlineIndexTermEntry{
				key:    key,
				termID: termID,
			})
		}
		entries := allEntries[start:len(allEntries):len(allEntries)]
		slices.SortFunc(entries, func(a, b onlineIndexTermEntry) int {
			if a.key < b.key {
				return -1
			}
			if a.key > b.key {
				return 1
			}
			return 0
		})
		sourceID := len(heap.sources)
		heap.sources = append(heap.sources, onlineIndexTermSource{
			bucket: bucketID, entries: entries, termMasks: bucket.termMasks,
		})
		heap.push(sourceID)
	}

	for len(heap.order) != 0 {
		sourceID := heap.pop()
		source := &heap.sources[sourceID]
		key := source.entries[source.at].key
		arity, containsNull, valid := primaryExactTermArityAndNull(
			byteview.Bytes(key),
		)
		if !valid {
			return fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		exempt := containsNull || arity != int(b.exact.N)
		rows := 0
		owner := source.bucket
		for {
			if !exempt && rows == 0 {
				owner = source.bucket
			}
			if !exempt && rows < 2 {
				for _, bits := range source.termMasks[source.entries[source.at].termID] {
					rows += mathbits.OnesCount64(bits)
					if rows > 1 {
						break
					}
				}
			}
			source.at++
			if source.at < len(source.entries) {
				heap.push(sourceID)
			}
			if len(heap.order) == 0 {
				break
			}
			next := &heap.sources[heap.order[0]]
			if next.entries[next.at].key != key {
				break
			}
			sourceID = heap.pop()
			source = &heap.sources[sourceID]
		}
		if !containsNull && rows > 1 {
			b.recordDuplicate(key)
			return fmt.Errorf(
				"%w: duplicate canonical term",
				store.ErrUniqueIndexViolation,
			)
		}
		if !exempt && rows == 1 {
			owners.set(byteview.Bytes(key), owner)
		}
	}
	b.uniqueOwners = owners
	return nil
}

// encodeOnlineIndexBuckets preserves the single-leaf oracle used by focused
// merge tests. Production online index creation sends the same ordered terms
// through the shared deterministic cutter.
func (c *Table) encodeOnlineIndexBuckets(
	buckets map[storeio.BucketID]onlineIndexBucket,
	liveLookup storeio.IndexTermLeafLiveLookup,
) ([]byte, error) {
	terms, err := c.buildOnlineIndexTerms(buckets, func(tileID uint32) bool {
		return liveLookup(tileID) != nil
	})
	if err != nil {
		return nil, err
	}
	return storeio.AppendIndexTermLeaf(nil, c.storeID, terms)
}

func (c *Table) publishOnlineIndexLocked(
	owner indexDDLOwner,
	candidate normalizedFileStoreOptions,
	prepared *primaryExactPrepared,
	targetID uint32,
	drop *onlineIndexDrop,
	staging *onlineIndexStaging,
) (err error) {
	if err := owner.admitLocked(c); err != nil {
		return err
	}
	if c.closed {
		return ErrClosed
	}
	if drop != nil {
		if !drop.removes(c.options, candidate) {
			return store.ErrIndexNotFound
		}
		goto catalogChanges
	}
	for name := range candidate.indexNameIDs {
		if _, existed := c.options.indexNameIDs[name]; !existed {
			goto catalogAddsName
		}
	}
	// A tin declaration adds no exact alias; a new tin name is still a
	// catalog addition.
	for _, tin := range candidate.tinIndexes {
		known := false
		for _, existing := range c.options.tinIndexes {
			if existing.Name == tin.Name {
				known = true
				break
			}
		}
		if !known {
			goto catalogAddsName
		}
	}
	return store.ErrIndexExists

catalogAddsName:
catalogChanges:
	if err := owner.flushPendingForStructural(c); err != nil {
		return err
	}
	state := c.state.Load()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	if err := c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize),
			FileEnd:  state.fileEnd, NextLogicalID: state.root.NextLogicalID,
			Reusable: c.reusable, ReuseJournal: c.reuseJournal,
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
					state.root.Generation,
				)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]

	if prepared != nil {
		if prepared.epoch == nil {
			return storeio.ErrInvalidWrite
		}
	} else {
		// Alias-only publication can reuse the current physical residents and
		// liveness; canonical physical IDs are unchanged when no new path vector
		// is introduced. A tin declaration names no exact target and the exact
		// set may be empty, so the target bound only applies when exact
		// indexes exist.
		if len(candidate.indexes) != 0 &&
			int(targetID) >= len(candidate.indexes) {
			return storeio.ErrInvalidWrite
		}
	}
	var exactRoot storeio.PageRef
	if drop != nil {
		exactRoot, err = c.stageDroppedExactRootLocked(
			tx, state, generation, candidate, drop,
		)
	} else {
		exactRoot, err = c.stageOnlineExactRootLocked(
			tx, state, generation, candidate, prepared, targetID,
		)
	}
	if err != nil {
		return err
	}
	catalogHead, err := c.stageOnlineCatalogLocked(
		tx, state, generation, candidate.pageCatalog,
	)
	if err != nil {
		return err
	}
	// The published index references the staged packs the closing fold kept;
	// the rest of the region, or a region no build owns, retires now.
	var targetLeaves []primaryExactLeaf
	if prepared != nil && drop == nil && int(targetID) < len(prepared.epoch.exact) {
		targetLeaves = prepared.epoch.exact[targetID].leaves
	}
	if err := c.retireStagingLeftoversLocked(state, staging, targetLeaves); err != nil {
		return err
	}
	// stageOnlineCatalogLocked has already retired the outgoing catalog run
	// into c.retireScratch and staged the replacement run at catalogHead.
	// Evaluate free-log fold protection and tail-trim floors against the
	// incoming catalog run while keeping the outgoing Generation/FileEnd/
	// NextLogicalID so retirement fences and on-disk segment bounds remain
	// anchored to the pre-commit state.
	freeLogState := *state
	freeLogState.root.PageCatalogHead = catalogHead
	freeLogState.root.PageCatalogBytes =
		uint32(candidate.pageCatalog.CanonicalSize())
	freeLogState.root.PageCatalogDigest = candidate.pageCatalog.Digest()
	freeLog, err := c.syncFreeLogFor(
		tx, &freeLogState, c.options.freeFoldLimit,
	)
	if err != nil {
		return err
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, state, generation, state.root.PrimaryRoot,
		freeLog.head, freeLog.inline,
		state.root.DocumentCount,
	)
	if err != nil {
		return err
	}
	nextState.root.ExactIndexRoot = exactRoot
	nextState.root.PageCatalogHead = catalogHead
	nextState.root.PageCatalogBytes =
		uint32(candidate.pageCatalog.CanonicalSize())
	nextState.root.PageCatalogDigest = candidate.pageCatalog.Digest()
	nextState.root.IndexCount = uint32(len(candidate.indexes))
	nextState.root.IndexCatalogHash = candidate.indexCatalogHash
	nextState.root.StagingRegion = storeio.FreeExtent{}
	// The published catalog binds declared tin indexes. The root flag
	// must agree with the catalog or reopen rejects the generation as
	// corrupt, so dropping the last tin declaration clears it.
	if len(candidate.tinIndexes) != 0 {
		nextState.root.Options |= storeio.StateOptionTinIndexes
	} else {
		nextState.root.Options &^= storeio.StateOptionTinIndexes
	}
	clearsEpoch := drop != nil && drop.physical >= 0 && len(candidate.indexes) == 0
	if clearsEpoch && c.primaryEpoch != nil {
		c.primaryEpochRetired = slices.Grow(c.primaryEpochRetired, 1)
	}

	if prepared != nil {
		if c.primaryEpoch == nil && c.primaryEpochRetired == nil {
			// Match Open's warm epoch lifecycle shape for a table whose
			// first physical index is appearing now.
			c.primaryEpochRetired = make(
				[]retiredPrimaryExactEpoch, 0, 8,
			)
			c.primaryEpochPool = make([]*primaryExactEpoch, 0, primaryEpochPoolMaxSlabRetained)
		}
		if c.primaryEpoch != nil {
			// Keep the publish-gate epoch swap allocation-free even when a
			// long-lived snapshot delays recycling several DDL epochs.
			c.primaryEpochRetired = slices.Grow(c.primaryEpochRetired, 1)
		}
	}
	if err := c.reserveFileRetirements(); err != nil {
		return err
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
	if prepared != nil {
		prepared.gen = generation
		prepared.epoch.baseGen = generation
	}
	// Only catalog-dependent fields change. Assigning the whole normalized
	// struct would needlessly race lock-free readers of frozen admission limits
	// such as MaxDocumentBytes; those fields are intentionally untouched.
	c.options.Options.Indexes = candidate.Options.Indexes
	c.options.tinIndexes = candidate.tinIndexes
	c.options.snapshotDefinitions = candidate.snapshotDefinitions
	c.options.maxTransactionBytes = candidate.maxTransactionBytes
	c.options.maxTransactionPhysicalBytes =
		candidate.maxTransactionPhysicalBytes
	c.options.singleDocumentTransactionPages =
		candidate.singleDocumentTransactionPages
	c.options.singleDocumentTransactionBytes =
		candidate.singleDocumentTransactionBytes
	c.options.pageCatalog = candidate.pageCatalog
	c.options.indexes = candidate.indexes
	c.options.indexNameIDs = candidate.indexNameIDs
	c.options.uniqueIndexIDs = candidate.uniqueIndexIDs
	c.options.indexCatalogHash = candidate.indexCatalogHash
	c.invalidateExactIndexPlanLocked()
	if clearsEpoch {
		// The last physical index is gone. A snapshot pinned below this
		// generation still resolves through the old epoch until the reclaim
		// floor passes it.
		if old := c.primaryEpoch; old != nil {
			c.primaryEpoch = nil
			c.primaryEpochRetired = append(c.primaryEpochRetired,
				retiredPrimaryExactEpoch{epoch: old, gen: generation})
		}
		c.primaryExactReady.Store(false)
	}
	if prepared != nil {
		c.installPrimaryExactResidentLocked(*prepared)
		c.primaryExactReady.Store(true)
		// Ownership moved to the installed/retired epoch graph. Leaving nil is
		// also how the caller distinguishes an early publication failure from a
		// post-commit durability error.
		prepared.epoch = nil
	}
	c.primaryRouter.Load().AdvanceGeneration(generation)
	c.pageValidator.update(nextState)
	c.declareSameRows(nextState.root.Generation)
	c.publishFileState(nextState)
	// publishFileState installs the indexed physical root and resets any former
	// packed suffix. From this point onward indexes permanently exclude the
	// allocation-free publication lane, so make readers take the original
	// physical fast path before a post-commit Flush can report an error.
	c.packedLogicalCutDisabled.Store(true)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	if len(c.options.tinIndexes) != 0 && c.file != nil && c.file.Name() != "" {
		c.tinMu.Lock()
		needsPath := c.tinSidecarPath == ""
		c.tinMu.Unlock()
		if needsPath {
			c.setTinSidecarPath(tinSidecarPath(c.file.Name()))
		}
	}

	if owner.group != nil {
		// A WAL-backed member's catalog publication is an ordinary
		// device-silent generation: the next group checkpoint flushes it and
		// names it in checkpoint.roots. Until then the retired extents stay
		// fenced by effectiveRecoveryFloor, and a crash reopens the previous
		// catalog, where the replicated DDL builds the index again.
		c.primaryCheckpointBase = nextState
		return nil
	}
	if c.deferredCanonicalLane() {
		return c.flushPublishedPhysicalLocked()
	}
	return nil
}

// stageOnlineExactRootLocked performs a persistent-root update: every existing
// immutable exact leaf set and catalog remains referenced, only the newly built
// physical index receives cutter-produced leaves and a catalog, and aliases
// reuse the complete old root. This makes index creation write amplification
// proportional to the new index, independent of how many indexes the
// table already has.
func (c *Table) stageOnlineExactRootLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	candidate normalizedFileStoreOptions,
	prepared *primaryExactPrepared,
	targetID uint32,
) (storeio.PageRef, error) {
	if prepared == nil {
		return state.root.ExactIndexRoot, nil
	}
	if int(targetID) >= len(candidate.indexes) ||
		prepared.epoch == nil ||
		len(prepared.epoch.exact) != len(candidate.indexes) {
		return storeio.PageRef{}, storeio.ErrInvalidWrite
	}

	var oldRoot storeio.PrimaryExactRootView
	if state.root.ExactIndexRoot != (storeio.PageRef{}) {
		lease, err := c.cache.Acquire(state.root.ExactIndexRoot)
		if err != nil {
			return storeio.PageRef{}, err
		}
		var openErr error
		oldRoot, openErr = storeio.OpenPrimaryExactRootPage(
			lease.Page(), state.root.ExactIndexRoot, c.primaryExactBounds(state),
		)
		lease.Release()
		if openErr != nil {
			return storeio.PageRef{}, openErr
		}
	}

	rootEntries := make(
		[]storeio.PrimaryExactRootEntry, len(candidate.indexes),
	)
	for candidateID, index := range candidate.indexes {
		if uint32(candidateID) == targetID {
			resident := &prepared.epoch.exact[candidateID]
			if !resident.present() {
				resident.catalog = resident.catalog[:0]
				continue
			}
			staged, err := stagePackedExactLeaves(
				tx, uint32(c.options.PageSize),
				uint32(c.options.MaxPageSize), uint32(candidateID),
				resident.leaves, nil, &c.exactPackEncoder,
				&c.exactPackWire,
			)
			if err != nil {
				return storeio.PageRef{}, err
			}
			catalogRef, pages, err := stagePrimaryExactCatalog(
				tx, uint32(c.options.PageSize),
				uint32(c.options.MaxPageSize), staged,
				resident.catalog[:0],
			)
			if err != nil {
				return storeio.PageRef{}, err
			}
			resident.catalog = pages
			rootEntries[candidateID] = storeio.PrimaryExactRootEntry{
				Catalog: catalogRef, LeafCount: uint32(len(staged)),
			}
			continue
		}

		oldID := exactIndexID(c.options.indexes, index)
		if oldID < 0 || oldID >= oldRoot.Len() {
			return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		entry, ok := oldRoot.Entry(uint32(oldID))
		if !ok {
			return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		rootEntries[candidateID] = entry
	}

	rootPage, err := tx.Allocate(
		storeio.PagePrimaryExactRoot, uint32(c.options.PageSize), 0,
	)
	if err != nil {
		return storeio.PageRef{}, err
	}
	if _, err := storeio.EncodePrimaryExactRootPage(
		rootPage.Bytes(), c.storeID, generation,
		rootPage.Ref().LogicalID, rootEntries,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	if state.root.ExactIndexRoot != (storeio.PageRef{}) {
		if err := c.appendPrimaryRetirement(
			state, state.root.ExactIndexRoot,
		); err != nil {
			return storeio.PageRef{}, err
		}
	}
	return rootPage.Ref(), nil
}

func (c *Table) stageOnlineCatalogLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	catalog *storeio.CanonicalPageCatalog,
) (storeio.PageRef, error) {
	count, ok := catalog.SegmentCountFor(uint32(c.options.PageSize))
	if !ok {
		return storeio.PageRef{}, storeio.ErrInvalidWrite
	}
	if count == 0 {
		// Dropping the last definition leaves no catalog to stage.
		return storeio.PageRef{}, c.retireOnlineCatalogLocked(state)
	}
	// A one-page catalog can consume any best-fit free extent. Multi-page
	// catalogs are streamed as one contiguous run, so only that uncommon case
	// disables reuse before allocation.
	if count > 1 {
		tx.DisableReuse()
	}
	pages := make([]storeio.TransactionPage, count)
	for i := range pages {
		page, err := tx.Allocate(
			storeio.PageCatalogSegment,
			uint32(c.options.PageSize), 0,
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		pages[i] = page
	}
	layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if err != nil {
		return storeio.PageRef{}, err
	}
	bounds := storeio.PageCatalogBounds{
		StoreID: c.storeID, Generation: generation,
		PageSize: uint32(c.options.PageSize), DataStart: layout.DataStart,
		FileEnd: tx.FileEnd(), NextLogicalID: tx.NextLogicalID(),
		TotalBytes:     uint32(catalog.CanonicalSize()),
		ExpectedDigest: catalog.Digest(),
	}
	for i := range pages {
		var next storeio.PageRef
		if i+1 < len(pages) {
			next = pages[i+1].Ref()
		}
		if _, err := storeio.EncodePageCatalogSegment(
			pages[i].Bytes(),
			storeio.PageCatalogSegmentHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: pages[i].Ref().LogicalID,
				Ordinal:   uint16(i), Next: next,
			},
			catalog, bounds,
		); err != nil {
			return storeio.PageRef{}, err
		}
		if err := pages[i].Stage(); err != nil {
			return storeio.PageRef{}, err
		}
	}
	if err := c.retireOnlineCatalogLocked(state); err != nil {
		return storeio.PageRef{}, err
	}
	return pages[0].Ref(), nil
}

// retireOnlineCatalogLocked retires the outgoing catalog run.
func (c *Table) retireOnlineCatalogLocked(state *fileStoreState) error {
	if state.root.PageCatalogHead == (storeio.PageRef{}) {
		return nil
	}
	oldCount, ok := c.options.pageCatalog.SegmentCountFor(
		uint32(c.options.PageSize),
	)
	if !ok {
		return storeio.ErrInvalidWrite
	}
	for i := 0; i < oldCount; i++ {
		ref := state.root.PageCatalogHead
		ref.Offset += uint64(i * c.options.PageSize)
		ref.LogicalID += uint64(i)
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	return nil
}

// The build guard is deliberately absent from every mutation path. It is used
// only to serialize DDL; optimistic leaf-reference reconciliation is what makes
// ordinary reads and writes pay exactly zero for an online build.
func (c *Table) onlineIndexBuilding() bool {
	return c != nil && c.onlineIndexBuild.Load()
}
