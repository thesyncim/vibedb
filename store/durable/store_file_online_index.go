package durable

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

type onlineIndexBucketCount struct {
	bucket storeio.BucketID
	rows   int
}

func appendOnlineIndexOption(
	base, tin []store.IndexDefinition,
	next store.IndexDefinition,
) []store.IndexDefinition {
	if len(next.Paths) > 0 {
		paths := make([]string, len(next.Paths))
		copy(paths, next.Paths)
		next.Paths = paths
	}
	out := make([]store.IndexDefinition, 0, len(base)+1+len(tin))
	out = append(out, base...)
	out = append(out, next)
	out = append(out, tin...)
	return out
}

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
	uniqueDuplicateRows []onlineIndexBucketCount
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
	isTin := definition.Kind == store.IndexTin
	if isTin {
		// Fail fast on shape before claiming the build slot or touching arenas.
		if _, err := store.CompileTinDefinition(definition); err != nil {
			return store.IndexInfo{}, err
		}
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
	if !isTin && (c.packedLogicalCutPending() || c.overlay().hasPending()) {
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
	if isTin {
		for _, existing := range c.options.tinIndexes {
			if existing.Name == definition.Name {
				owner.unlock(c)
				return store.IndexInfo{}, store.ErrIndexExists
			}
		}
		if err := c.repartitionPrimaryForExactIndexOwnedLocked(ctx, owner); err != nil {
			owner.unlock(c)
			return store.IndexInfo{}, err
		}
	}
	candidateOptions := c.options.Options
	newDef := store.IndexDefinition{
		Name: definition.Name, Paths: definition.Paths,
		Unique: definition.Unique,
	}
	if isTin {
		newDef.Kind = store.IndexTin
		newDef.Unique = false
	}
	candidateOptions.Indexes = appendOnlineIndexOption(
		c.options.Indexes, c.options.tinIndexes, newDef,
	)
	candidate, err := candidateOptions.normalized()
	if err != nil {
		owner.unlock(c)
		return store.IndexInfo{}, err
	}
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
	if isTin {
		owner.unlock(c)
		if err := ctx.Err(); err != nil {
			return store.IndexInfo{}, err
		}
		owner.lock(c)
		err = owner.publish(c, candidate, nil, 0, nil, nil)
		owner.unlock(c)
		if err != nil {
			return store.IndexInfo{}, err
		}
		return tinDeclaredIndexInfo(definition), nil
	}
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

	return c.buildAndPublishOnlineExactIndex(ctx, owner, definition, unique, candidate, targetID, target, oldTarget, routeCount)
}

func (c *Table) buildAndPublishOnlineExactIndex(
	ctx context.Context,
	owner indexDDLOwner,
	definition store.IndexDefinition,
	unique bool,
	candidate normalizedFileStoreOptions,
	targetID uint32,
	target *store.ExactIndex,
	oldTarget int,
	routeCount int,
) (store.IndexInfo, error) {
	build := &onlineIndexBuild{
		exact: target, unique: unique,
		buckets: make(
			map[storeio.BucketID]onlineIndexBucket, routeCount,
		),
	}
	// Leaves of a table without exact indexes may hold more rows than postings
	// address. Split those first, so that the scan meets each leaf once.
	owner.lock(c)
	err := c.repartitionPrimaryForExactIndexOwnedLocked(ctx, owner)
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
