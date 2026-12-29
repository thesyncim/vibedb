package durable

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// spillPrimaryBatchTopologyTablet frees local identities for a batch topology
// whose tablet cannot hold the replacement leaves. The macro spill re-encodes
// the tablet's two trailing leaves from their published images under the
// sibling tablet's bucket identities and never marks the row overlay folded,
// so it cannot run while the batch means to absorb a pending overlay: were the
// source leaf one of the two, its acknowledged overlay rows would stay keyed by
// a bucket the router no longer names. Fold the overlay instead and let the
// caller re-plan; the next attempt has nothing to absorb and takes the spill.
func (c *Table) spillPrimaryBatchTopologyTablet(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	currentLeaves []structuralLeaf,
	absorb bool,
) error {
	if absorb {
		path.Release()
		return c.flushPendingForStructural()
	}
	if c.isColumnar() {
		return c.structuralSplitColumnarMacroTablet(state, path, currentLeaves)
	}
	return c.structuralSplitPrimaryMacroTablet(state, path, currentLeaves)
}

// appendPrimaryTopologyKeyBounded grows geometrically but never beyond
// maxCapacity, so planner scratch has an admission bound before the first
// materialization. The planner keeps its existing sort-and-compact pass.
func appendPrimaryTopologyKeyBounded(
	dst [][]byte, key []byte, maxCapacity int,
) ([][]byte, bool) {
	if maxCapacity < len(dst)+1 {
		return dst, false
	}
	if len(dst) == cap(dst) {
		newCapacity := maxCapacity
		if cap(dst) <= maxCapacity/2 {
			newCapacity = max(1, cap(dst)*2)
		}
		if newCapacity < len(dst)+1 {
			return dst, false
		}
		grown := make([][]byte, len(dst), newCapacity)
		copy(grown, dst)
		dst = grown
	}
	return append(dst, key), true
}

// planPrimaryBatchTopologyCuts returns the cut set for a batch topology: the
// canonical cuts, rebalanced by balancePrimaryBatchTopologyCuts when that is
// legal. Every resulting key range is one canonical VCS1 span for both the
// currently published rows and the prospective post-batch rows.
func (c *Table) planPrimaryBatchTopologyCuts(
	current, prospective []storeio.CommonPrimaryLeafRecord,
	maintainSlots bool,
) (cuts, unionKeys [][]byte, err error) {
	cuts, unionKeys, err = c.planPrimaryBatchTopologyCanonicalCuts(
		current, prospective, maintainSlots,
	)
	if err != nil || len(cuts) == 0 {
		return cuts, unionKeys, err
	}
	if balanced, ok := c.balancePrimaryBatchTopologyCuts(
		current, prospective, cuts, unionKeys, maintainSlots,
	); ok {
		c.primaryBalancedTopologyCuts.Add(1)
		return balanced, unionKeys, nil
	}
	return cuts, unionKeys, nil
}

// primaryBatchTopologyStarts is the canonical span planner for the selected
// leaf geometry.
func (c *Table) primaryBatchTopologyStarts(
	dst []int, rows []storeio.CommonPrimaryLeafRecord, maintainSlots bool,
) ([]int, error) {
	if maintainSlots {
		return storeio.AppendCommonPrimaryUnifiedLeafStarts(
			dst, c.primaryUnifiedBuilder, c.storeID, rows,
		)
	}
	return storeio.AppendCommonPrimaryCompactLeafStarts(
		dst, c.primaryUnifiedBuilder, c.storeID, rows,
	)
}

func firstOversizedTopologyRowError(
	planStarts func([]int, []storeio.CommonPrimaryLeafRecord) ([]int, error),
	rows []storeio.CommonPrimaryLeafRecord,
) error {
	for at := range rows {
		if _, singleErr := planStarts(nil, rows[at:at+1]); singleErr != nil {
			return fmt.Errorf(
				"%w: primary row %q cannot fit one leaf: %v",
				ErrDocumentTooLarge, rows[at].Key, singleErr,
			)
		}
	}
	return nil
}

// planPrimaryBatchTopologyCanonicalCuts refines a shared cut set until every
// resulting key range is one canonical VCS1 span for both the currently
// published rows and the prospective post-batch rows. Planning only the latter
// is insufficient: a delete or a size-changing replacement can remove the
// compression context that made the content-equivalent intermediate fit.
// Planning only the former fails symmetrically for inserts and growth.
func (c *Table) planPrimaryBatchTopologyCanonicalCuts(
	current, prospective []storeio.CommonPrimaryLeafRecord,
	maintainSlots bool,
) (cuts, unionKeys [][]byte, err error) {
	planStarts := func(
		dst []int, rows []storeio.CommonPrimaryLeafRecord,
	) ([]int, error) {
		return c.primaryBatchTopologyStarts(dst, rows, maintainSlots)
	}
	// The sparse-empty case is important enough to keep direct: the prospective
	// image is already strictly sorted and its canonical spans are self-validating.
	// There is no current content for another dataset's cuts to subdivide, so a
	// second complete planner pass could not refine the answer.
	if len(current) == 0 {
		unionKeys = slices.Grow(c.topologyUnionKeys[:0], len(prospective))[:len(prospective)]
		for at := range prospective {
			unionKeys[at] = prospective[at].Key
		}
		c.topologyUnionKeys = unionKeys
		starts, planErr := planStarts(
			slices.Grow(c.topologyStarts[:0], len(prospective))[:0], prospective,
		)
		c.topologyStarts = starts
		if planErr != nil {
			if err := firstOversizedTopologyRowError(planStarts, prospective); err != nil {
				return nil, nil, err
			}
			return nil, nil, planErr
		}
		cuts = slices.Grow(c.topologyCuts[:0], max(0, len(starts)-1))[:0]
		for at := 1; at < len(starts); at++ {
			cuts = append(cuts, prospective[starts[at]].Key)
		}
		c.topologyCuts = cuts
		return cuts, unionKeys, nil
	}

	maxInt := int(^uint(0) >> 1)
	if len(current) > maxInt-len(prospective) {
		return nil, nil, storeio.ErrInvalidWrite
	}
	keyCapacity := len(current) + len(prospective)
	if keyCapacity == 0 || keyCapacity > maxInt/2 {
		return nil, nil, storeio.ErrInvalidWrite
	}
	unionKeys = slices.Grow(c.topologyUnionKeys[:0], keyCapacity)[:0]
	for i, j := 0, 0; i < len(current) || j < len(prospective); {
		var key []byte
		switch {
		case i == len(current):
			key = prospective[j].Key
			j++
		case j == len(prospective):
			key = current[i].Key
			i++
		default:
			cmp := bytes.Compare(current[i].Key, prospective[j].Key)
			switch {
			case cmp < 0:
				key = current[i].Key
				i++
			case cmp > 0:
				key = prospective[j].Key
				j++
			default:
				key = current[i].Key
				i++
				j++
			}
		}
		if len(unionKeys) == 0 || !bytes.Equal(unionKeys[len(unionKeys)-1], key) {
			unionKeys = append(unionKeys, key)
		}
	}
	c.topologyUnionKeys = unionKeys
	if len(unionKeys) == 0 {
		return nil, nil, storeio.ErrInvalidWrite
	}

	starts := slices.Grow(c.topologyStarts[:0], max(len(current), len(prospective)))[:0]
	cuts = c.topologyCuts[:0]
	datasets := [...]struct {
		rows        []storeio.CommonPrimaryLeafRecord
		prospective bool
	}{
		{rows: current},
		{rows: prospective, prospective: true},
	}
	additions := c.topologyAdditions[:0]
	for {
		before := len(cuts)
		additions = additions[:0]
		for _, dataset := range datasets {
			at := 0
			for rangeIndex := 0; rangeIndex <= len(cuts); rangeIndex++ {
				end := len(dataset.rows)
				if rangeIndex < len(cuts) {
					end = primaryBatchTopologyLowerBound(
						dataset.rows, at, cuts[rangeIndex],
					)
				}
				if end > at {
					starts, err = planStarts(starts[:0], dataset.rows[at:end])
					c.topologyStarts = starts
					if err != nil {
						if dataset.prospective {
							if singleErr := firstOversizedTopologyRowError(planStarts, dataset.rows[at:end]); singleErr != nil {
								return nil, nil, singleErr
							}
						}
						return nil, nil, err
					}
					for startAt := 1; startAt < len(starts); startAt++ {
						var inserted bool
						additions, inserted = appendPrimaryTopologyKeyBounded(
							additions,
							dataset.rows[at+starts[startAt]].Key,
							keyCapacity,
						)
						if !inserted {
							return nil, nil, storeio.ErrInvalidWrite
						}
					}
				}
				at = end
			}
		}
		for _, addition := range additions {
			var appended bool
			cuts, appended = appendPrimaryTopologyKeyBounded(
				cuts, addition, 2*keyCapacity,
			)
			if !appended {
				return nil, nil, storeio.ErrInvalidWrite
			}
		}
		slices.SortFunc(cuts, bytes.Compare)
		cuts = slices.CompactFunc(cuts, bytes.Equal)
		c.topologyCuts = cuts
		c.topologyAdditions = additions
		if len(cuts) == before {
			break
		}
		if len(cuts) >= len(unionKeys) {
			return nil, nil, storeio.ErrInvalidWrite
		}
	}
	return cuts, unionKeys, nil
}

// primaryBatchTopologyRowWeight approximates one row's share of an encoded
// leaf: its key, its inline value or overflow descriptor, and a fixed
// per-row directory charge. It only positions candidate cuts; the canonical
// planner remains the sole judge of whether a range fits.
func primaryBatchTopologyRowWeight(row *storeio.CommonPrimaryLeafRecord) uint64 {
	const rowOverhead = 8
	value := len(row.Value.Inline)
	if row.Value.IsOverflow() {
		value = storeio.PageRefSize
	}
	return uint64(len(row.Key)+value) + rowOverhead
}

// balancePrimaryBatchTopologyCuts replaces the canonical cut set with the same
// number of cuts placed at equal-weight quantiles of the union keys.
//
// The canonical fixed point cuts each range at a prefix that fills its leaf.
// That is the right density for append-shaped batches, whose later rows
// keep arriving beyond the last leaf. For any other batch it leaves the left
// range at its hard cap, so the next key routed into it splits again: one
// structural split, with its checkpoints and syncs, per insert. Equal-weight
// ranges leave every output leaf room to absorb later inserts.
//
// canonical supplies the range count and stays the fallback. Append-shaped
// batches (at least one new key, and every new key beyond the current leaf's
// last row) keep it unchanged, as does the 256-slot geometry. Every balanced range must be exactly one canonical span for both
// the current and the prospective rows under the same planner, which is the
// invariant the canonical cuts satisfy; otherwise ok is false and the caller
// keeps the canonical cuts. The result reuses writer-owned scratch.
func (c *Table) balancePrimaryBatchTopologyCuts(
	current, prospective []storeio.CommonPrimaryLeafRecord,
	canonical, unionKeys [][]byte, maintainSlots bool,
) (cuts [][]byte, ok bool) {
	if len(canonical) == 0 || len(current) == 0 ||
		len(unionKeys) < 2 {
		return nil, false
	}
	// Merge once: weigh every union key by the larger of its current and
	// prospective row, and note whether any new key precedes the current
	// leaf's last row. A batch with no new key at all (replacements that grow
	// rows in place) is not append-shaped: its growth lands inside the leaf.
	weights := slices.Grow(c.topologyWeights[:0], len(unionKeys))[:0]
	last := current[len(current)-1].Key
	appendShaped := true
	newKeys := 0
	var total uint64
	for i, j := 0, 0; i < len(current) || j < len(prospective); {
		var weight uint64
		switch {
		case j == len(prospective):
			weight = primaryBatchTopologyRowWeight(&current[i])
			i++
		case i == len(current):
			weight = primaryBatchTopologyRowWeight(&prospective[j])
			j++
			newKeys++
		default:
			switch cmp := bytes.Compare(current[i].Key, prospective[j].Key); {
			case cmp < 0:
				weight = primaryBatchTopologyRowWeight(&current[i])
				i++
			case cmp > 0:
				if bytes.Compare(prospective[j].Key, last) < 0 {
					appendShaped = false
				}
				newKeys++
				weight = primaryBatchTopologyRowWeight(&prospective[j])
				j++
			default:
				weight = max(
					primaryBatchTopologyRowWeight(&current[i]),
					primaryBatchTopologyRowWeight(&prospective[j]),
				)
				i++
				j++
			}
		}
		weights = append(weights, weight)
		total += weight
	}
	c.topologyWeights = weights
	if appendShaped && newKeys != 0 || len(weights) != len(unionKeys) {
		return nil, false
	}

	// Cut rank r starts at the first union key whose preceding weight reaches
	// r/K of the total, keeping at least one union key in every range.
	ranges := len(canonical) + 1
	cuts = slices.Grow(c.topologyBalancedCuts[:0], len(canonical))[:0]
	var prefix uint64
	at, previous := 0, 0
	for rank := 1; rank < ranges; rank++ {
		target := total / uint64(ranges) * uint64(rank)
		for at < len(unionKeys) && (at <= previous || prefix < target) {
			prefix += weights[at]
			at++
		}
		previous = at
		if at > len(unionKeys)-(ranges-rank) {
			c.topologyBalancedCuts = cuts
			return nil, false
		}
		cuts = append(cuts, unionKeys[at])
	}
	c.topologyBalancedCuts = cuts
	if slices.EqualFunc(cuts, canonical, bytes.Equal) {
		return nil, false
	}
	for _, rows := range [...][]storeio.CommonPrimaryLeafRecord{current, prospective} {
		first := 0
		for rangeIndex := 0; rangeIndex <= len(cuts); rangeIndex++ {
			end := len(rows)
			if rangeIndex < len(cuts) {
				end = primaryBatchTopologyLowerBound(rows, first, cuts[rangeIndex])
			}
			if end > first {
				if !c.fitsSinglePrimaryLeaf(rows[first:end], maintainSlots) {
					return nil, false
				}
			}
			first = end
		}
	}
	return cuts, true
}

func (c *Table) fitsSinglePrimaryLeaf(
	rows []storeio.CommonPrimaryLeafRecord, maintainSlots bool,
) bool {
	if len(rows) == 0 {
		return true
	}
	if !maintainSlots {
		starts, err := c.primaryBatchTopologyStarts(
			c.topologyStarts[:0], rows, false,
		)
		c.topologyStarts = starts
		return err == nil && len(starts) == 1
	}
	if len(rows) > storeio.CommonPrimaryLeafWideSlots {
		return false
	}
	placeCompactSlots(rows)
	_, err := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: 1, Bucket: 1,
		},
		c.storeID, rows, c.primaryUnifiedBuilder,
	)
	return err == nil
}

func primaryBatchTopologyLowerBound(
	rows []storeio.CommonPrimaryLeafRecord, first int, key []byte,
) int {
	lo, hi := first, len(rows)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(rows[mid].Key, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func primaryBatchTopologyLocalIDs(result []uint16,
	current []structuralLeaf, source uint16, count int,
) ([]uint16, bool) {
	if count < 1 || count > storeio.TabletLocalIdentityLocalCount {
		return nil, false
	}
	var used [storeio.TabletLocalIdentityLocalCount / 64]uint64
	for at := range current {
		id := current[at].localID
		used[id>>6] |= uint64(1) << (id & 63)
	}
	result = slices.Grow(result[:0], count)[:count]
	result[0] = source
	at := 1
	for id := 0; id < storeio.TabletLocalIdentityLocalCount && at < count; id++ {
		if used[id>>6]&(uint64(1)<<uint(id&63)) != 0 {
			continue
		}
		result[at] = uint16(id)
		used[id>>6] |= uint64(1) << uint(id&63)
		at++
	}
	return result, at == count
}

// preflightPrimaryBatchTopologyCapacity proves the K-way primary topology fits
// the fixed transaction and retirement arenas before its stager writes a leaf.
// Exact-index and free-log staging retain their own complete bounded checks in
// commitPrimaryStructural; option normalization guarantees those maxima fit the
// same transaction reservation.
func (c *Table) preflightPrimaryBatchTopologyCapacity(
	path *filePrimaryMutationPath,
	newLeaves, stagedAnchors, retiredAnchors int,
) error {
	// K leaves, the staged anchor COW set, locator, tablet root, catalog leaf,
	// optional branch, and the global primary root. The retirement set mirrors
	// the actual localized or full-tablet replacement rather than charging the
	// whole live anchor set to a localized split.
	pages := newLeaves + stagedAnchors + 4
	retirements := 1 + retiredAnchors + 4
	if path.hasBranch {
		pages++
		retirements++
	}
	if pages > c.options.maxTransactionPages {
		return fmt.Errorf(
			"%w: primary topology needs %d of %d transaction pages",
			storeio.ErrTooManyPages, pages, c.options.maxTransactionPages,
		)
	}
	if retirements > cap(c.retireScratch) ||
		retirements > c.options.MaxRetiredExtents {
		return fmt.Errorf(
			"%w: primary topology needs %d retirement slots",
			storeio.ErrRetiredExtentCapacity, retirements,
		)
	}
	return nil
}

// Reuse one anchor's leaf descriptors and flattened fences while the writer
// holds the mutation path. Wider routers retain the general allocation path.
func (c *Table) enumerateRewriteLeaves(path *filePrimaryMutationPath, scratch *primaryBatchSplitScratch) ([]structuralLeaf, error) {
	if path.directLeaf {
		if cap(scratch.leaves) == 0 {
			scratch.leaves = make([]structuralLeaf, 1)
		}
		scratch.leaves[0] = structuralLeaf{bucket: path.leafRoute.Bucket, ref: path.leafRoute.Ref}
		return scratch.leaves[:1], nil
	}
	anchorCount := path.tablet.AnchorCount()
	needLeaves := min(
		anchorCount*storeio.SegmentedTabletRouterRowsPerPage,
		storeio.TabletLocalIdentityLocalCount,
	)
	if anchorCount == 1 {
		count := path.anchor.Count()
		needLeaves = min(storeio.SegmentedTabletRouterRowsPerPage, max(16, count*2))
	}
	if cap(scratch.leaves) < needLeaves {
		scratch.leaves = make([]structuralLeaf, needLeaves)
	}
	needArena := anchorCount * storeio.SegmentedTabletRouterAnchorPageBytes
	if cap(scratch.arena) < needArena {
		scratch.arena = make([]byte, 0, needArena)
	}
	return c.enumerateTabletLeavesInto(&path.tablet, scratch)
}
