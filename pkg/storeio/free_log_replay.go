package storeio

import "github.com/thesyncim/vibekit/freeext"

const (
	// FreeLogMaxChainPages is the delta-chain length at which the writer folds
	// the chain back into a fresh image.
	FreeLogMaxChainPages = freeext.FreeLogMaxChainPages
	// FreeLogMaxFoldSegments is the single-document baseline for how many image
	// segments one fold rewrites.
	FreeLogMaxFoldSegments = freeext.FreeLogMaxFoldSegments
	// FreeLogMaxDeltaPages bounds one commit's diff.
	FreeLogMaxDeltaPages = freeext.FreeLogMaxDeltaPages
)

// FreeLogBounds are the physical and logical high-water marks the selected
// superblock and state root publish.
type FreeLogBounds = freeext.FreeLogBounds

// FreeLogPages are the pages that carry the current durable free set, and the
// segment descriptors the index published.
type FreeLogPages struct {
	Index    []PageRef
	Delta    []PageRef
	Segments []FreeSegment
	Resident []bool
}

// FreeLogReplayDemand returns the replay capacity needed to hold
// namedSegmentExtents alongside records without growing dst.
func FreeLogReplayDemand(namedSegmentExtents, records int) int {
	return freeext.FreeLogReplayDemand(namedSegmentExtents, records)
}

type freeextCacheAdapter struct {
	c *PageCache
}

func (a freeextCacheAdapter) Acquire(ref freeext.PageRef) (freeext.PageLease, error) {
	lease, err := a.c.Acquire(fromFreeextPageRef(ref))
	if err != nil {
		return nil, err
	}
	return &lease, nil
}

type freeextInlineAdapter struct {
	d *InlineFreeDelta
}

func (a freeextInlineAdapter) ExternalPrev() freeext.PageRef {
	return toFreeextPageRef(a.d.ExternalPrev())
}

func (a freeextInlineAdapter) IndexHead() freeext.PageRef {
	return toFreeextPageRef(a.d.IndexHead())
}

func (a freeextInlineAdapter) Len() int { return a.d.Len() }

func (a freeextInlineAdapter) DeltaAt(rank int) (freeext.FreeDelta, bool) {
	return a.d.DeltaAt(rank)
}

func fromFreeextPages(fp freeext.FreeLogPages) FreeLogPages {
	var pages FreeLogPages
	if len(fp.Index) > 0 {
		pages.Index = make([]PageRef, len(fp.Index))
		for i, r := range fp.Index {
			pages.Index[i] = fromFreeextPageRef(r)
		}
	}
	if len(fp.Delta) > 0 {
		pages.Delta = make([]PageRef, len(fp.Delta))
		for i, r := range fp.Delta {
			pages.Delta[i] = fromFreeextPageRef(r)
		}
	}
	if len(fp.Segments) > 0 {
		pages.Segments = make([]FreeSegment, len(fp.Segments))
		for i, s := range fp.Segments {
			pages.Segments[i] = fromFreeextSegment(s)
		}
	}
	pages.Resident = fp.Resident
	return pages
}

func (cache *PageCache) replayExternalFreeLog(
	head PageRef, bounds FreeLogBounds, dst []FreeExtent, limit, segmentBudget int,
) ([]FreeExtent, FreeLogPages, error) {
	var store freeext.PageStore
	if cache != nil {
		store = freeextCacheAdapter{c: cache}
	}
	out, fp, err := freeext.ReplayExternalFreeLog(store, toFreeextPageRef(head), bounds, dst, limit, segmentBudget)
	return out, fromFreeextPages(fp), mapFreeextErr(err)
}

// ReplayInlineFreeLog reconstructs the complete durable free set rooted at the
// state root's inline delta.
func ReplayInlineFreeLog(
	cache *PageCache, inline *InlineFreeDelta, bounds FreeLogBounds,
	dst []FreeExtent, limit, segmentBudget int,
) ([]FreeExtent, FreeLogPages, error) {
	var store freeext.PageStore
	if cache != nil {
		store = freeextCacheAdapter{c: cache}
	}
	var src freeext.InlineFreeDeltaSource
	if inline != nil {
		src = freeextInlineAdapter{d: inline}
	}
	out, fp, err := freeext.ReplayInlineFreeLog(store, src, bounds, dst, limit, segmentBudget)
	return out, fromFreeextPages(fp), mapFreeextErr(err)
}
