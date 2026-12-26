package durable

import "github.com/thesyncim/vibedb/internal/storeio"

// A checkpoint in several parts leaves the exact indexes to its last commit, so
// a crash between two parts leaves a file whose leaves are newer than its
// indexes. Which postings are missing can't be told from the leaves alone, so
// Open derives the indexes again before it replays the journal over them.

// rebuildPrimaryExactLocked replaces the resident indexes by what the leaves
// hold. The file's pages of the old ones retire with the next checkpoint.
func (c *Table) rebuildPrimaryExactLocked() error {
	state, router, stale := c.state.Load(), c.primaryRouter.Load(), c.primaryEpoch
	if stale == nil {
		return nil
	}
	if state == nil || router == nil {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	fresh := newPrimaryExactEpoch(len(stale.exact))
	fresh.recordLimit, fresh.baseGen = stale.recordLimit, state.root.Generation
	collectors := make([]exactBulkTermCollector, len(stale.exact))
	live := make([]primaryExactProbeTile, 0, 4*router.Len())
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID, AllocationQuantum: state.root.PageSize,
	}
	work := new(structuralPostingScratch)
	for rank := range router.Len() {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			return err
		}
		words, byIndex, err := c.derivePublishedContribution(lease.Page(), route.Bucket, bounds, nil, work)
		lease.Release()
		if err != nil {
			return err
		}
		for quadrant, word := range words {
			if word != 0 {
				live = append(live, primaryExactProbeTile{tileID: uint32(route.Bucket)<<2 | uint32(quadrant), bits: word})
			}
		}
		for indexID := range byIndex {
			terms := &byIndex[indexID]
			for id := range terms.masks {
				for quadrant, mask := range terms.masks[id] {
					if mask == 0 {
						continue
					}
					if err := collectors[indexID].add(
						terms.termBytes(uint16(id)), uint32(route.Bucket)<<2|uint32(quadrant), mask,
					); err != nil {
						return err
					}
				}
			}
		}
		work.put(byIndex)
	}
	c.installPatchedLiveTable(nil, fresh, live)
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))
	for indexID := range collectors {
		terms, err := collectors[indexID].buildTerms(c.storeID)
		if err != nil {
			return err
		}
		collectors[indexID] = exactBulkTermCollector{}
		if len(terms) == 0 {
			continue
		}
		if fresh.exact[indexID].leaves, err = c.foldEmitCutLeaves(fresh, terms, budget, nil, false); err != nil {
			return err
		}
	}
	if err := c.supersedeLazyExactLocked(stale, fresh); err != nil {
		return err
	}
	c.primaryEpoch = fresh
	c.primaryExactReady.Store(true)
	return nil
}

// supersedeLazyExactLocked notes the pages of stale, which no reader has
// hydrated, as replaced by fresh.
func (c *Table) supersedeLazyExactLocked(stale, fresh *primaryExactEpoch) error {
	if stale.lazy == nil {
		fresh.inheritSuperseded(stale)
		return nil
	}
	lease, err := c.cache.Acquire(stale.lazy.state.root.ExactIndexRoot)
	if err != nil {
		return err
	}
	root, err := storeio.OpenPrimaryExactRootPage(
		lease.Page(), stale.lazy.state.root.ExactIndexRoot, stale.lazy.bounds,
	)
	lease.Release()
	if err != nil {
		return err
	}
	old := newPrimaryExactEpoch(root.Len())
	var entries []storeio.PrimaryExactCatalogEntry
	var prefixes []byte
	for indexID := range root.Len() {
		entry, ok := root.Entry(uint32(indexID))
		if !ok {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		if entry.LeafCount == 0 {
			continue
		}
		if entries, prefixes, err = c.collectPrimaryExactCatalog(
			entry.Catalog, stale.lazy.bounds, entries[:0], prefixes[:0], &old.exact[indexID].catalog,
		); err != nil {
			return err
		}
		for i := range entries {
			old.exact[indexID].leaves = append(old.exact[indexID].leaves, primaryExactLeaf{ref: entries[i].Leaf})
		}
	}
	fresh.inheritSuperseded(old)
	return nil
}
