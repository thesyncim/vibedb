package storeio

import (
	"fmt"

	"github.com/thesyncim/vibecodec/primaryexact"
	"github.com/thesyncim/vibecodec/storeframe"
)

// VisitPrimaryExactIndexRefs authenticates and streams every page reachable
// from one exact-index root. The walk keeps at most the root and catalog depth
// leased, allowing a post-publication retirement driver to enqueue extents
// without retaining a graph-sized reference set.
func VisitPrimaryExactIndexRefs(
	cache *PageCache,
	root PageRef,
	bounds PrimaryExactIndexBounds,
	visit func(PageRef) error,
) error {
	if cache == nil || root == (PageRef{}) || visit == nil {
		return fmt.Errorf("%w: exact-index graph visitor", ErrInvalidWrite)
	}
	err := primaryexact.VisitRefs(
		toFramePageRef(root),
		toExactBounds(bounds),
		func(ref storeframe.PageRef, read func(page []byte) error) error {
			lease, err := cache.Acquire(fromFramePageRef(ref))
			if err != nil {
				return err
			}
			defer lease.Release()
			return read(lease.Page())
		},
		func(ref storeframe.PageRef) error {
			return visit(fromFramePageRef(ref))
		},
	)
	return mapPrimaryExactErr(err)
}
