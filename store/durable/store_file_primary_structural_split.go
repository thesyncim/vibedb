package durable

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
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
	state := c.state.Load()
	if state == nil {
		return ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, state, keyBytes, route,
	); err != nil {
		return err
	}
	defer path.Release()
	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return err
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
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
				stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
					path.leafLease.Header(), path.leafLease.Payload(), c.storeID, route.Bucket,
				)
				if !ok {
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				if c.primaryExactActive() {
					// The left half keeps the source bucket: capture its
					// pre-split contribution so the commit diffs old against
					// new. The right half is a fresh bucket.
					if err := c.captureStructuralOldLocked(
						route.Bucket, path.leafLease.Page(),
						storeio.CommonPrimaryLeafBounds{
							FileEnd:           tx.FileEnd(),
							NextLogicalID:     tx.NextLogicalID(),
							AllocationQuantum: uint32(c.options.PageSize),
						},
					); err != nil {
						return nil, nil, nil, err
					}
					c.structuralExactOldReady = true
				}
				var renderErr error
				rows, renderErr = stripe.RenderRecordsWithScratch(
					c.primaryLeafMutationScratch,
				)
				if renderErr != nil {
					return nil, nil, nil, renderErr
				}
			}
			if len(rows) < 2 {
				return nil, nil, nil, fmt.Errorf(
					"%w: split needs at least two rows", storeio.ErrInvalidWrite,
				)
			}
			parts := 2
			for parts < len(rows) && c.splitLeafNeedsMoreParts(rows, parts) {
				parts++
			}
			if parts > 2 {
				var idStack [16]uint16
				extraLocalIDs, ok := appendStructuralFreeLocalIDs(idStack[:0], current, parts-1)
				if !ok {
					c.primaryMacroSplitRequired.Add(1)
					return nil, nil, nil, ErrPrimaryMacroSplitRequired
				}
				var repStack [16]storeio.SegmentedTabletRouterLeaf
				replacements := repStack[:0]
				if parts > len(repStack) {
					replacements = make([]storeio.SegmentedTabletRouterLeaf, 0, parts)
				}
				var fenceStack [256]byte
				fenceArena := fenceStack[:0]
				totalFence := 0
				for p := 1; p < parts; p++ {
					totalFence += len(rows[len(rows)*p/parts].Key)
				}
				if totalFence > len(fenceStack) {
					fenceArena = make([]byte, 0, totalFence)
				}
				for p := range parts {
					start := len(rows) * p / parts
					end := len(rows) * (p + 1) / parts
					var (
						localID uint16
						bucket  storeio.BucketID
						fence   []byte
						zone    storeio.BucketZone
					)
					if p == 0 {
						localID = current[sourceIndex].localID
						bucket = route.Bucket
						fence = current[sourceIndex].fence
						zone = current[sourceIndex].zone
					} else {
						localID = extraLocalIDs[p-1]
						bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
							tabletID, uint32(localID),
						)
						if !bucketOK {
							return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
						}
						bucket = storeio.BucketID(bucketU)
						fStart := len(fenceArena)
						fEnd := fStart + len(rows[start].Key)
						fenceArena = fenceArena[:fEnd]
						var fenceErr error
						fence, fenceErr = storeio.ShortestPrimaryFence(
							fenceArena[fStart:fEnd:fEnd], rows[start-1].Key, rows[start].Key,
						)
						if fenceErr != nil {
							return nil, nil, nil, fenceErr
						}
					}
					partRef, encErr := c.encodeStructuralLeaf(
						tx, generation, bucket, rows[start:end],
					)
					if encErr != nil {
						return nil, nil, nil, encErr
					}
					replacements = append(replacements, storeio.SegmentedTabletRouterLeaf{
						LocalID: localID, Fence: fence, Ref: partRef, Zone: zone,
					})
				}
				final := make(
					[]storeio.SegmentedTabletRouterLeaf, 0, len(current)+parts-1,
				)
				for at := range current {
					if at != sourceIndex {
						final = append(final, storeio.SegmentedTabletRouterLeaf{
							LocalID: current[at].localID, Fence: current[at].fence,
							Ref: current[at].ref, Zone: current[at].zone,
						})
						continue
					}
					final = append(final, replacements...)
				}
				return final, []storeio.PageRef{current[sourceIndex].ref}, nil, nil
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
			var fenceBuf [128]byte
			var fenceScratch []byte
			if len(rows[median].Key) <= len(fenceBuf) {
				fenceScratch = fenceBuf[:len(rows[median].Key)]
			} else {
				fenceScratch = make([]byte, len(rows[median].Key))
			}
			rightFence, fenceErr := storeio.ShortestPrimaryFence(
				fenceScratch, rows[median-1].Key, rows[median].Key,
			)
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
						final = append(final, storeio.SegmentedTabletRouterLeaf{
							LocalID: current[at].localID, Fence: current[at].fence,
							Ref: current[at].ref, Zone: current[at].zone,
						})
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
	if errors.Is(commitErr, storeio.ErrSegmentedTabletRouterNoSpace) ||
		(!path.directLeaf && len(current) >= 3 && errors.Is(commitErr, ErrPrimaryMacroSplitRequired)) {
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
				left = append(left, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[at].localID, Fence: current[at].fence,
					Ref: current[at].ref, Zone: current[at].zone,
				})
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
						source.bucket, lease.Page(),
						storeio.CommonPrimaryLeafBounds{
							FileEnd:           tx.FileEnd(),
							NextLogicalID:     tx.NextLogicalID(),
							AllocationQuantum: uint32(c.options.PageSize),
						},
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
