package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// partitionPrimaryLeafForIndex cuts the wide stripe routed by keyBytes
// straight into leaves of the posting geometry (filled to three quarters of
// CommonPrimaryLeafWideSlots, leaving room for inserts) in one structural
// transaction. An
// online index build meets scan-oriented stripes many times wider than the
// geometry; halving them takes W/256-1 structural generations per stripe,
// each a committer cut and a retired source extent, while one partition takes
// one and retires the single source extent. When the tablet has fewer free
// local identities than the partition needs, the stripe is cut into as many
// parts as the tablet admits and the remaining wide parts are partitioned
// when the scan revisits them; a tablet with no room spills into a sibling
// first, exactly like an ordinary split.
func (c *Table) partitionPrimaryLeafForIndex(keyBytes []byte) error {
	if c.isColumnar() {
		return c.structuralSplitPrimaryLeaf(keyBytes)
	}
	if err := c.flushPendingForStructural(); err != nil {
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
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				path.leafLease.Header(), path.leafLease.Payload(), c.storeID, route.Bucket,
			)
			if !ok {
				return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
			}
			if c.primaryExactActive() {
				// The first part keeps the source bucket: capture its
				// pre-partition contribution so the commit diffs old against
				// new. Every other part is a fresh bucket.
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
			rows, renderErr := stripe.RenderRecordsWithScratch(
				c.primaryLeafMutationScratch,
			)
			if renderErr != nil {
				return nil, nil, nil, renderErr
			}
			if len(rows) < 2 {
				return nil, nil, nil, fmt.Errorf(
					"%w: partition needs at least two rows", storeio.ErrInvalidWrite,
				)
			}
			// Cut to three quarters of the geometry: a part at exactly 256
			// rows would go wide (or split again) on its next insert.
			const fill = storeio.CommonPrimaryLeafWideSlots * 3 / 4
			parts := max(2, (len(rows)+fill-1)/fill)
			for parts < len(rows) && c.splitLeafNeedsMoreParts(rows, parts) {
				parts++
			}
			if ids, ok := structuralFreeLocalIDs(current, parts-1); ok {
				return partitionReplacement(
					c, tx, generation, tabletID, route.Bucket, current,
					sourceIndex, rows, parts, ids,
				)
			}
			for free := parts - 2; free > 0; free-- {
				if ids, ok := structuralFreeLocalIDs(current, free); ok {
					return partitionReplacement(
						c, tx, generation, tabletID, route.Bucket, current,
						sourceIndex, rows, free+1, ids,
					)
				}
			}
			c.primaryMacroSplitRequired.Add(1)
			return nil, nil, nil, ErrPrimaryMacroSplitRequired
		},
	)
	if errors.Is(commitErr, storeio.ErrSegmentedTabletRouterNoSpace) ||
		(!path.directLeaf && len(current) >= 3 && errors.Is(commitErr, ErrPrimaryMacroSplitRequired)) {
		return c.structuralSplitPrimaryMacroTablet(state, &path, current)
	}
	return commitErr
}

// partitionReplacement encodes rows as parts equal slices: the first keeps
// the source leaf's identity, fence and zone, the others take ids in order.
func partitionReplacement(
	c *Table,
	tx *storeio.WriteTransaction,
	generation uint64,
	tabletID uint32,
	source storeio.BucketID,
	current []structuralLeaf,
	sourceIndex int,
	rows []storeio.CommonPrimaryLeafRecord,
	parts int,
	ids []uint16,
) ([]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error) {
	final := make([]storeio.SegmentedTabletRouterLeaf, 0, len(current)+parts-1)
	for at := range current {
		if at != sourceIndex {
			final = append(final, storeio.SegmentedTabletRouterLeaf{
				LocalID: current[at].localID, Fence: current[at].fence,
				Ref: current[at].ref, Zone: current[at].zone,
			})
			continue
		}
		for p := range parts {
			start := len(rows) * p / parts
			end := len(rows) * (p + 1) / parts
			leaf := storeio.SegmentedTabletRouterLeaf{
				LocalID: current[sourceIndex].localID,
				Fence:   current[sourceIndex].fence,
				Zone:    current[sourceIndex].zone,
			}
			bucket := source
			if p != 0 {
				leaf.LocalID, leaf.Zone = ids[p-1], storeio.BucketZone{}
				bucketU, ok := storeio.MakeTabletLocalIdentityBucket(
					tabletID, uint32(leaf.LocalID),
				)
				if !ok {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				bucket = storeio.BucketID(bucketU)
				fence, err := storeio.ShortestPrimaryFence(
					make([]byte, len(rows[start].Key)), rows[start-1].Key, rows[start].Key,
				)
				if err != nil {
					return nil, nil, nil, err
				}
				leaf.Fence = fence
			}
			ref, err := c.encodeStructuralLeaf(tx, generation, bucket, rows[start:end])
			if err != nil {
				return nil, nil, nil, err
			}
			leaf.Ref = ref
			final = append(final, leaf)
		}
	}
	return final, []storeio.PageRef{current[sourceIndex].ref}, nil, nil
}
