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
func (c *Table) acquireStructuralTarget(
	keyBytes []byte,
	path *filePrimaryMutationPath,
	flush bool,
) (*fileStoreState, storeio.ResidentPrimaryRoute, []structuralLeaf, int, error) {
	if flush {
		if err := c.flushPendingForStructural(); err != nil {
			return nil, storeio.ResidentPrimaryRoute{}, nil, -1, err
		}
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil, storeio.ResidentPrimaryRoute{}, nil, -1, ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return nil, storeio.ResidentPrimaryRoute{}, nil, -1, err
	}
	if err := c.acquirePrimaryRoutingPath(path, state, keyBytes, route); err != nil {
		return nil, storeio.ResidentPrimaryRoute{}, nil, -1, err
	}
	current, err := c.enumeratePathTabletLeaves(path)
	if err != nil {
		path.Release()
		return nil, storeio.ResidentPrimaryRoute{}, nil, -1, err
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		path.Release()
		return nil, storeio.ResidentPrimaryRoute{}, nil, -1, storeio.ErrSegmentedTabletRouterCorrupt
	}
	return state, route, current, sourceIndex, nil
}

func (c *Table) structuralLeafBounds(tx *storeio.WriteTransaction) storeio.CommonPrimaryLeafBounds {
	return storeio.CommonPrimaryLeafBounds{
		FileEnd:           tx.FileEnd(),
		NextLogicalID:     tx.NextLogicalID(),
		AllocationQuantum: uint32(c.options.PageSize),
	}
}

func structuralRouterLeaf(leaf structuralLeaf) storeio.SegmentedTabletRouterLeaf {
	return storeio.SegmentedTabletRouterLeaf{
		LocalID: leaf.localID, Fence: leaf.fence, Ref: leaf.ref, Zone: leaf.zone,
	}
}

func (c *Table) structuralFence(prev, next []byte) ([]byte, error) {
	var fenceBuf [128]byte
	scratch := fenceBuf[:0]
	if len(next) <= len(fenceBuf) {
		scratch = fenceBuf[:len(next)]
	} else {
		scratch = make([]byte, len(next))
	}
	return storeio.ShortestPrimaryFence(scratch, prev, next)
}

func (c *Table) structuralSplitParts(rows []storeio.CommonPrimaryLeafRecord, minParts int) int {
	parts := minParts
	for parts < len(rows) && c.splitLeafNeedsMoreParts(rows, parts) {
		parts++
	}
	return parts
}

func (c *Table) shouldSpillMacroSplit(path *filePrimaryMutationPath, leafCount int, err error) bool {
	return errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace) ||
		(!path.directLeaf && leafCount >= 3 && errors.Is(err, ErrPrimaryMacroSplitRequired))
}

func (c *Table) renderStructuralCompactRows(
	tx *storeio.WriteTransaction,
	path *filePrimaryMutationPath,
	bucket storeio.BucketID,
) ([]storeio.CommonPrimaryLeafRecord, error) {
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		path.leafLease.Header(), path.leafLease.Payload(), c.storeID, bucket,
	)
	if !ok {
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if c.primaryExactActive() {
		// The first/left half keeps the source bucket: capture its pre-change
		// contribution so the commit diffs old against new.
		if err := c.captureStructuralOldLocked(
			bucket, path.leafLease.Page(), c.structuralLeafBounds(tx),
		); err != nil {
			return nil, err
		}
		c.structuralExactOldReady = true
	}
	return stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
}

func (c *Table) partitionPrimaryLeafForIndex(keyBytes []byte) error {
	if c.isColumnar() {
		return c.structuralSplitPrimaryLeaf(keyBytes)
	}
	var path filePrimaryMutationPath
	state, route, current, sourceIndex, err := c.acquireStructuralTarget(keyBytes, &path, true)
	if err != nil {
		return err
	}
	defer path.Release()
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
			rows, renderErr := c.renderStructuralCompactRows(tx, &path, route.Bucket)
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
			parts := c.structuralSplitParts(rows, max(2, (len(rows)+fill-1)/fill))
			if ids, ok := structuralFreeLocalIDs(current, parts-1); ok {
				return c.partitionReplacement(tx, generation, tabletID, route.Bucket, current,
					sourceIndex, rows, parts, ids,
				)
			}
			for free := parts - 2; free > 0; free-- {
				if ids, ok := structuralFreeLocalIDs(current, free); ok {
					return c.partitionReplacement(tx, generation, tabletID, route.Bucket, current,
						sourceIndex, rows, free+1, ids,
					)
				}
			}
			c.primaryMacroSplitRequired.Add(1)
			return nil, nil, nil, ErrPrimaryMacroSplitRequired
		},
	)
	if c.shouldSpillMacroSplit(&path, len(current), commitErr) {
		return c.structuralSplitPrimaryMacroTablet(state, &path, current)
	}
	return commitErr
}

// partitionReplacement encodes rows as parts equal slices: the first keeps
// the source leaf's identity, fence and zone, the others take ids in order.
func (c *Table) partitionReplacement(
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
			final = append(final, structuralRouterLeaf(current[at]))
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
				fence, err := c.structuralFence(rows[start-1].Key, rows[start].Key)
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

// partitionPrimaryTabletForIndex cuts the wide stripes of a tablet, from the
// one routed by keyBytes on, in one transaction. It encodes the new leaves from
// the stripes' columns, on all cores. handled is false, and nothing changed,
// when the first stripe has to be partitioned on its own.
func (c *Table) partitionPrimaryTabletForIndex(keyBytes []byte) (handled bool, err error) {
	if c.isColumnar() || c.primaryExactActive() {
		return false, nil
	}
	var path filePrimaryMutationPath
	state, _, current, first, err := c.acquireStructuralTarget(keyBytes, &path, true)
	if err != nil {
		return false, err
	}
	defer path.Release()

	free := storeio.TabletLocalIdentityLocalCount - len(current)
	cuts := make([]runCut, 0, partitionStripesAtOnce)
	sources := make([]int, 0, partitionStripesAtOnce)
	defer func() {
		for i := range cuts {
			cuts[i].release()
		}
	}()
	parts := 0
	for at := first; at < len(current) && len(cuts) < cap(cuts); at++ {
		lease, err := c.cache.Acquire(current[at].ref)
		if err != nil {
			break // The cache has no room for more of them at once.
		}
		stripe, ok := lease.CompactPrimaryStripe(c.storeID, current[at].bucket)
		if !ok {
			lease.Release()
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() <= storeio.CommonPrimaryLeafWideSlots {
			lease.Release()
			continue
		}
		cuts = append(cuts, runCut{
			lease: lease, stripe: stripe, header: stripe.Header(),
			rows: stripe.Len(), perLeaf: storeio.CommonPrimaryLeafWideSlots,
		})
		cut := &cuts[len(cuts)-1]
		if stripe.HasOverflowRows() || !storeio.CanMergeCompactPrimaryStripe(&stripe, c.primaryUnifiedBuilder) {
			cut.perLeaf = 0
		} else {
			cut.plan()
		}
		parts += len(cut.parts)
		if !cut.planned || parts-len(cuts) > free ||
			c.structuralTxExceedsBudget(parts, len(cuts), storeio.SegmentedTabletRouterMaxPages) {
			lease.Release()
			cuts = cuts[:len(cuts)-1]
			break
		}
		sources = append(sources, at)
	}
	generation := state.root.Generation + 1
	if err := c.encodeRunCuts(cuts, generation); err != nil {
		return false, err
	}
	// Stripes whose rows compress worse apart may have become more leaves.
	parts = 0
	for i := range cuts {
		more := len(cuts[i].parts) - 1
		if parts += more; !cuts[i].planned || parts > free ||
			c.structuralTxExceedsBudget(parts+i+1, i+1, storeio.SegmentedTabletRouterMaxPages) {
			for at := i; at < len(cuts); at++ {
				cuts[at].release()
			}
			cuts, sources = cuts[:i], sources[:i]
			parts -= more
			break
		}
	}
	if len(cuts) == 0 {
		return false, nil
	}
	ids, ok := structuralFreeLocalIDs(current, parts)
	if !ok {
		return false, nil
	}
	err = c.commitPrimaryStructural(state, &path, structuralSplit, func(tx *storeio.WriteTransaction) (
		[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error,
	) {
		final := make([]storeio.SegmentedTabletRouterLeaf, 0, len(current)+parts)
		retired := make([]storeio.PageRef, 0, len(cuts))
		for at := range current {
			leaf := structuralRouterLeaf(current[at])
			if len(retired) == len(sources) || sources[len(retired)] != at {
				final = append(final, leaf)
				continue
			}
			cut := &cuts[len(retired)]
			retired = append(retired, leaf.Ref)
			for rank := range cut.parts {
				if rank != 0 {
					leaf = storeio.SegmentedTabletRouterLeaf{LocalID: ids[0], Fence: cut.floors[rank]}
					ids = ids[1:]
				}
				bucket, ok := storeio.MakeTabletLocalIdentityBucket(path.tabletID(), uint32(leaf.LocalID))
				if !ok {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				image, err := cut.seal(c.primaryLeafScratch, rank, generation, storeio.BucketID(bucket))
				if err != nil {
					return nil, nil, nil, err
				}
				if leaf.Ref, err = c.stageStructuralLeaf(tx, storeio.BucketID(bucket), image); err != nil {
					return nil, nil, nil, err
				}
				final = append(final, leaf)
			}
		}
		return final, retired, nil, nil
	})
	if errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace) || errors.Is(err, ErrPrimaryMacroSplitRequired) {
		return false, nil
	}
	return err == nil, err
}

// partitionStripesAtOnce bounds the stripes one transaction partitions, and
// with them how long it holds the writer.
const partitionStripesAtOnce = 64
