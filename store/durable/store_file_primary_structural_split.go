package durable

import (
	"bytes"
	"fmt"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// structuralSplitPrimaryLeaf splits the leaf routed by keyBytes at its lexical
// median into two leaves: the left keeps the source BucketID, the right takes a
// freshly allocated local ID. It flushes buffered pending parents first, then
// commits one bounded structural transaction. The caller retries the original
// mutation, which then routes into whichever half has room.
func (c *Table) structuralSplitPrimaryLeaf(keyBytes []byte) (retErr error) {
	// On the standalone journal-backed synchronous lane, defer the checkpoint
	// device flush from flushPendingForStructural so the pre-split fold and
	// the structural split commit share one terminal DataBarrier + RootSync +
	// JournalHeaderSync barrier instead of paying two back-to-back F_FULLFSYNC
	// sequences. The recovery journal still covers a crash before the terminal
	// barrier, and the defer flushes on any early return or abort.
	coalesced := c.deferredCanonicalLane() && c.journalEnabled() && c.checkpointGroup.Load() == nil && !c.deferTopologyRecycle
	if coalesced {
		if err := c.checkpointGroupPhysicalFence(); err != nil {
			return err
		}
		if failure := c.PersistenceError(); failure != nil {
			return failure
		}
		prev := c.primaryStructuralActive
		c.primaryStructuralActive = true
		err := c.materializePrimaryParentsLocked(primaryMaterializationStructural)
		c.primaryStructuralActive = prev
		if err != nil {
			return err
		}
		defer func() {
			if c.committer.PublishedGeneration() > c.committer.DurableGeneration() {
				if flushErr := c.flushPublishedPhysicalLocked(); retErr == nil && flushErr != nil {
					retErr = flushErr
				}
			}
		}()
	} else if err := c.flushPendingForStructural(); err != nil {
		return err
	}
	var path filePrimaryMutationPath
	state, route, current, sourceIndex, err := c.acquireStructuralTarget(keyBytes, &path, false)
	if err != nil {
		return err
	}
	defer path.Release()
	if _, ok := structuralFreeLocalID(current); !ok {
		if c.isColumnar() {
			return c.structuralSplitColumnarMacroTablet(state, &path, current)
		}
		return c.structuralSplitPrimaryMacroTablet(state, &path, current)
	}
	tabletID := path.tabletID()
	generation := state.root.Generation + 1
	commitErr := c.commitPrimaryStructural(
		state, &path, structuralSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			var rows []storeio.CommonPrimaryLeafRecord
			if c.isColumnar() {
				var decErr error
				rows, decErr = c.decodeColumnarLeafRecords(&path.leafLease, route.Bucket)
				if decErr != nil {
					return nil, nil, nil, decErr
				}
			} else {
				var renderErr error
				rows, renderErr = c.renderStructuralCompactRows(tx, &path, route.Bucket)
				if renderErr != nil {
					return nil, nil, nil, renderErr
				}
			}
			if len(rows) < 2 {
				return nil, nil, nil, fmt.Errorf(
					"%w: split needs at least two rows", storeio.ErrInvalidWrite,
				)
			}
			parts := c.structuralSplitParts(rows, 2)
			if parts > 2 {
				var idStack [16]uint16
				extraLocalIDs, ok := appendStructuralFreeLocalIDs(idStack[:0], current, parts-1)
				if !ok {
					c.primaryMacroSplitRequired.Add(1)
					return nil, nil, nil, ErrPrimaryMacroSplitRequired
				}
				return c.partitionReplacement(
					tx, generation, tabletID, route.Bucket, current,
					sourceIndex, rows, parts, extraLocalIDs,
				)
			}
			median := len(rows) / 2
			if len(rows) >= primarySplitFullLeafRows && bytes.Compare(keyBytes, rows[len(rows)-1].Key) > 0 {
				// Keys that keep growing never come back to this leaf, so
				// leave it nearly full.
				median = len(rows) - len(rows)/16
			}
			rightLocalID, ok := structuralFreeLocalID(current)
			if !ok {
				c.primaryMacroSplitRequired.Add(1)
				return nil, nil, nil, ErrPrimaryMacroSplitRequired
			}
			rightBucketU, ok := storeio.MakeTabletLocalIdentityBucket(
				tabletID, uint32(rightLocalID),
			)
			if !ok {
				return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
			}
			rightBucket := storeio.BucketID(rightBucketU)
			rightFence, fenceErr := c.structuralFence(rows[median-1].Key, rows[median].Key)
			if fenceErr != nil {
				return nil, nil, nil, fenceErr
			}
			var splitPlan storeio.GlobalTabletCatalogLeafSplitPlan
			requiresRebuild := path.directLeaf
			if !path.directLeaf {
				var geometryErr error
				splitPlan, geometryErr = path.tablet.PlanLeafSplit(
					&path.anchor, path.leafRoute, rightFence,
				)
				if geometryErr != nil {
					return nil, nil, nil, geometryErr
				}
				requiresRebuild = splitPlan.RequiresTabletRebuild()
			}
			leftRef, encErr := c.encodeStructuralLeaf(
				tx, generation, route.Bucket, rows[:median],
			)
			if encErr != nil {
				return nil, nil, nil, encErr
			}
			rightRef, encErr := c.encodeStructuralLeaf(
				tx, generation, rightBucket, rows[median:],
			)
			if encErr != nil {
				return nil, nil, nil, encErr
			}
			// A byte-full selected anchor normally spills into a fresh anchor. When
			// all 16 stable IDs already exist, or the two prospective halves and new
			// root floor cannot remain localized, rebuild this tablet's bounded
			// routing set so exact byte packing can choose every boundary together.
			if requiresRebuild {
				final := make(
					[]storeio.SegmentedTabletRouterLeaf, 0, len(current)+1,
				)
				for at := range current {
					if at != sourceIndex {
						final = append(final, structuralRouterLeaf(current[at]))
						continue
					}
					final = append(final,
						storeio.SegmentedTabletRouterLeaf{
							LocalID: current[at].localID, Fence: current[at].fence,
							Ref: leftRef, Zone: current[at].zone,
						},
						storeio.SegmentedTabletRouterLeaf{
							LocalID: rightLocalID, Fence: rightFence, Ref: rightRef,
						},
					)
				}
				return final, []storeio.PageRef{current[sourceIndex].ref}, nil, nil
			}
			// A split re-encodes both halves; their new posting contributions were
			// captured above. The parent edit is localized after this callback.
			return nil, []storeio.PageRef{current[sourceIndex].ref},
				&primaryLocalizedLeafSplit{
					plan:     splitPlan,
					resident: route, route: path.leafRoute,
					leftRef: leftRef, rightRef: rightRef,
					rightBucket: rightBucket, rightLocalID: rightLocalID,
					rightFence: rightFence,
				}, nil
		},
	)
	if c.shouldSpillMacroSplit(&path, len(current), commitErr) {
		// Exact whole-tablet packing can still exhaust all sixteen byte-packed
		// anchors while LocalIDs remain, or a multi-way split can need more
		// LocalIDs than remain in the tablet. Spill bounded trailing metadata
		// into a sibling, then let the caller retry the original leaf mutation.
		return c.structuralSplitPrimaryMacroTablet(state, &path, current)
	}
	return commitErr
}

// primaryMacroSpillLeaves bounds how many leaves one macro split re-encodes.
// Each moved leaf frees one local identity, so the fixed cost of the commit is
// paid once per this many later splits while the rewrite stays independent of
// tablet cardinality.
const primaryMacroSpillLeaves = 128

// macroSplitZoneBudget returns the maximum number of leaves a macro-split may
// relocate without overflowing c.cache's clean MaxPageSize zones. When free
// zones would cap the desired spill and published cuts await flush, it flushes
// them first so the split starts with maximum clean zones.
func (c *Table) macroSplitZoneBudget(wantSpill int) (budget int, limited bool, err error) {
	if c.cache == nil {
		return 0, false, nil
	}
	zoneSlots := max(c.options.MaxPageSize/c.options.PageSize, 1)
	freeLogQuanta := c.freeFoldLimit + storeio.FreeLogMaxIndexPages + storeio.FreeLogMaxDeltaPages
	freeLogZones := (freeLogQuanta + zoneSlots - 1) / zoneSlots
	exactZones := 0
	if c.primaryExactActive() {
		exactZones = c.options.exactIndexPages
	}
	// Each relocated leaf and >1-quantum routing/catalog/exact page can hold up
	// to one full MaxPageSize zone. The new sibling's anchors are bounded by
	// min(SegmentedTabletRouterMaxPages, spill) and charged below so tight
	// caches still make progress without overflowing FreeZones.
	fixedZones := (storeio.SegmentedTabletRouterMaxPages + 2) + // left tablet routing
		2 + // right tablet locator + root
		12 + // catalog path + headroom
		exactZones +
		freeLogZones
	const safetyMargin = 16
	calc := func(freeZones int) int {
		available := freeZones - fixedZones - safetyMargin
		if available >= 2*storeio.SegmentedTabletRouterMaxPages {
			return available - storeio.SegmentedTabletRouterMaxPages
		}
		if available >= 2 {
			return available / 2
		}
		return 0
	}
	budget = calc(c.cache.DirtyPlacement().FreeZones)
	if budget < wantSpill &&
		c.primaryFoldReliefAvailableLocked() &&
		c.checkpointGroup.Load() == nil &&
		!c.deferTopologyRecycle &&
		c.committer.PublishedGeneration() > c.committer.DurableGeneration() {
		if err := c.flushPublishedPhysicalLocked(); err != nil {
			return 0, true, err
		}
		budget = calc(c.cache.DirtyPlacement().FreeZones)
	}
	if budget < 1 {
		budget = 1
	}
	return budget, true, nil
}

// structuralSplitPrimaryMacroTablet creates one right sibling and moves up to
// primaryMacroSpillLeaves trailing leaves into it.
func (c *Table) structuralSplitPrimaryMacroTablet(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	current []structuralLeaf,
) error {
	spillLeaves := max(2, min(len(current)/2, primaryMacroSpillLeaves))
	for spillLeaves > 2 && c.structuralTxExceedsBudget(
		spillLeaves, spillLeaves, 2*(storeio.SegmentedTabletRouterMaxPages+2),
	) {
		spillLeaves /= 2
	}
	if zoneBudget, limited, err := c.macroSplitZoneBudget(spillLeaves); err != nil {
		return err
	} else if limited && zoneBudget < spillLeaves {
		spillLeaves = zoneBudget
	}
	if state == nil || path == nil || len(current) < spillLeaves+1 ||
		c.primaryNextTabletID >= storeio.TabletLocalIdentityTabletCount {
		c.primaryMacroSplitRequired.Add(1)
		return ErrPrimaryMacroSplitRequired
	}
	newTabletID := c.primaryNextTabletID
	moveAt := len(current) - spillLeaves
	floor := bytes.Clone(current[moveAt].fence)
	if len(floor) == 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	generation := state.root.Generation + 1
	return c.commitPrimaryStructural(
		state, path, structuralMacroSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			left := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, moveAt,
			)
			for at := 0; at < moveAt; at++ {
				left = append(left, structuralRouterLeaf(current[at]))
			}
			right := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, spillLeaves,
			)
			retired := make([]storeio.PageRef, 0, spillLeaves)
			removedBuckets := make([]storeio.BucketID, 0, spillLeaves)
			for rank := 0; rank < spillLeaves; rank++ {
				source := current[moveAt+rank]
				lease, err := c.cache.Acquire(source.ref)
				if err != nil {
					return nil, nil, nil, err
				}
				stripe, ok := lease.CompactPrimaryStripe(c.storeID, source.bucket)
				if !ok {
					lease.Release()
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				rows, renderErr := stripe.RenderRecordsWithScratch(
					c.primaryLeafMutationScratch,
				)
				if renderErr != nil {
					lease.Release()
					return nil, nil, nil, renderErr
				}
				bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
					newTabletID, uint32(rank),
				)
				if !bucketOK {
					lease.Release()
					return nil, nil, nil, ErrPrimaryMacroSplitRequired
				}
				ref, encodeErr := c.encodeStructuralLeaf(
					tx, generation, storeio.BucketID(bucketU), rows,
				)
				if encodeErr == nil && c.primaryExactActive() {
					// The source bucket vanishes with its rows relocated:
					// capture its pre-move contribution for the retraction
					// records before releasing the lease.
					encodeErr = c.captureStructuralOldLocked(
						source.bucket, lease.Page(), c.structuralLeafBounds(tx),
					)
				}
				lease.Release()
				if encodeErr != nil {
					return nil, nil, nil, encodeErr
				}
				var leafFloor []byte
				if rank != 0 {
					leafFloor = source.fence
				}
				right = append(right, storeio.SegmentedTabletRouterLeaf{
					LocalID: uint16(rank), Fence: leafFloor,
					Ref: ref, Zone: source.zone,
				})
				retired = append(retired, source.ref)
				removedBuckets = append(removedBuckets, source.bucket)
			}
			if c.primaryExactActive() {
				c.structuralExactOldReady = true
			}
			c.structuralRepairPostingsHook(removedBuckets)
			return left, retired, &primaryLocalizedLeafSplit{
				macro: &primaryMacroTabletSplit{
					tabletID: newTabletID, floor: floor, leaves: right,
				},
			}, nil
		},
	)
}
