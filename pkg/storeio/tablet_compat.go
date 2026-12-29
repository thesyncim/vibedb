package storeio

import (
	"errors"

	"github.com/thesyncim/vibecodec/tablet"
)

func mapTabletErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, tablet.ErrInvalidWrite) && !errors.Is(err, ErrInvalidWrite) {
		return errors.Join(ErrInvalidWrite, err)
	}
	return err
}

func toTabletRef(r PageRef) tablet.PageRef {
	return tablet.PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       tablet.PageKind(r.Kind),
	}
}

func fromTabletRef(r tablet.PageRef) PageRef {
	return PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       PageKind(r.Kind),
	}
}

func toTabletHeader(h PageHeader) tablet.PageHeader {
	return tablet.PageHeader{
		StoreID:       h.StoreID,
		Generation:    h.Generation,
		LogicalID:     h.LogicalID,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          tablet.PageKind(h.Kind),
	}
}

func fromTabletHeader(h tablet.PageHeader) PageHeader {
	return PageHeader{
		StoreID:       h.StoreID,
		Generation:    h.Generation,
		LogicalID:     h.LogicalID,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          PageKind(h.Kind),
	}
}

func toTabletBounds(b GlobalTabletCatalogBounds) tablet.GlobalTabletCatalogBounds {
	return tablet.GlobalTabletCatalogBounds{
		StoreID:                b.StoreID,
		SelectedRootGeneration: b.SelectedRootGeneration,
		FileEnd:                b.FileEnd,
		NextLogicalID:          b.NextLogicalID,
	}
}

func toTabletRefs(refs []PageRef) []tablet.PageRef {
	if len(refs) == 0 {
		return nil
	}
	out := make([]tablet.PageRef, len(refs))
	for i, r := range refs {
		out[i] = toTabletRef(r)
	}
	return out
}

func toTabletLeaves(leaves []SegmentedTabletRouterLeaf) []tablet.SegmentedTabletRouterLeaf {
	if len(leaves) == 0 {
		return nil
	}
	out := make([]tablet.SegmentedTabletRouterLeaf, len(leaves))
	for i, l := range leaves {
		out[i] = tablet.SegmentedTabletRouterLeaf{
			LocalID: l.LocalID,
			Fence:   l.Fence,
			Ref:     toTabletRef(l.Ref),
			Zone:    tablet.BucketZone(l.Zone),
		}
	}
	return out
}

func fromTabletSegmentedRoute(r tablet.SegmentedTabletRouterRoute) SegmentedTabletRouterRoute {
	return SegmentedTabletRouterRoute{
		Bucket:  BucketID(r.Bucket),
		Hash:    r.Hash,
		PageID:  r.PageID,
		RowSlot: r.RowSlot,
		Ref:     fromTabletRef(r.Ref),
		Zone:    BucketZone(r.Zone),
	}
}

func toTabletPageFetcher(cache *PageCache) tablet.PageFetcher {
	return func(ref tablet.PageRef) ([]byte, func(), error) {
		lease, err := cache.Acquire(fromTabletRef(ref))
		if err != nil {
			return nil, nil, err
		}
		return lease.Page(), lease.Release, nil
	}
}
